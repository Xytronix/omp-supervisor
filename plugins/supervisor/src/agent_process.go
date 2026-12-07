package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"
)

type agentCommand struct {
	Argv        []string
	Env         map[string]string
	Path        []string
	Dir         string
	SSHHost     string
	SecretEnv   string
	SecretValue string
}

type agentLink struct {
	stdin  io.WriteCloser
	stdout io.Reader
	stderr *tailBuffer
	done   chan struct{}
	stopFn func()

	mu      sync.Mutex
	exitErr error
}

func (l *agentLink) exitError() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.exitErr
}

func (l *agentLink) stop(grace time.Duration) {
	_ = l.stdin.Close()
	select {
	case <-l.done:
		return
	case <-time.After(grace):
	}
	if l.stopFn != nil {
		l.stopFn()
	}
}

func (l *agentLink) stderrTail() string {
	if l.stderr == nil {
		return ""
	}
	return strings.TrimSpace(l.stderr.String())
}

type agentLauncher func(cmd agentCommand) (*agentLink, error)

type agentToken struct {
	Token     string
	AccountID string
	PlanType  string
}

func runTokenCommand(ctx context.Context, command string) (agentToken, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", "-c", command)
	tail := &tailBuffer{max: 1024}
	cmd.Stderr = tail
	out, err := cmd.Output()
	if err != nil {
		return agentToken{}, fmt.Errorf("token_command failed: %v %s", err, boundedMetadata(lastLines(tail.String(), 2), 200))
	}
	text := strings.TrimSpace(string(out))
	if strings.HasPrefix(text, "{") {
		var m map[string]any
		if json.Unmarshal([]byte(text), &m) != nil {
			return agentToken{}, errors.New("token_command printed malformed JSON")
		}
		str := func(keys ...string) string {
			for _, k := range keys {
				if v, ok := m[k].(string); ok && v != "" {
					return v
				}
			}
			return ""
		}
		t := agentToken{Token: str("access_token", "accessToken", "token", "api_key"), AccountID: str("account_id", "accountId", "chatgptAccountId"), PlanType: str("plan_type", "planType", "chatgptPlanType")}
		if t.Token == "" {
			return agentToken{}, errors.New("token_command JSON has no access_token")
		}
		return t, nil
	}
	if text == "" || strings.ContainsAny(text, " \t\r\n") {
		return agentToken{}, errors.New("token_command must print one token or a JSON object")
	}
	return agentToken{Token: text}, nil
}

type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = append([]byte(nil), t.buf[len(t.buf)-t.max:]...)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

func posixQuote(s string) string {
	if s != "" && strings.IndexFunc(s, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-_./=:@%+,", r))
	}) < 0 {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func shellPathWord(p string) string {
	if p == "~" {
		return `"$HOME"`
	}
	if strings.HasPrefix(p, "~/") {
		return `"$HOME"/` + posixQuote(p[2:])
	}
	return posixQuote(p)
}

func (c agentCommand) remoteShell() string {
	var b strings.Builder
	if c.SecretEnv != "" {
		b.WriteString("IFS= read -r " + c.SecretEnv + " && export " + c.SecretEnv + " && ")
	}
	if c.Dir != "" {
		b.WriteString("cd " + shellPathWord(c.Dir) + " && ")
	}
	b.WriteString("exec env")
	if len(c.Path) > 0 {
		words := make([]string, len(c.Path))
		for i, p := range c.Path {
			words[i] = shellPathWord(p)
		}
		b.WriteString(" PATH=" + strings.Join(words, ":") + `:"$PATH"`)
	}
	keys := make([]string, 0, len(c.Env))
	for k := range c.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		b.WriteString(" " + posixQuote(k+"="+c.Env[k]))
	}
	for _, a := range c.Argv {
		b.WriteString(" " + shellPathWord(a))
	}
	return b.String()
}

func validEnvName(k string) bool {
	if k == "" || k[0] >= '0' && k[0] <= '9' {
		return false
	}
	for _, r := range k {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

func (c agentCommand) execCommand() (*exec.Cmd, error) {
	if len(c.Argv) == 0 || c.Argv[0] == "" {
		return nil, errors.New("agent command is empty")
	}
	if c.SSHHost != "" {
		if strings.HasPrefix(c.SSHHost, "-") || strings.ContainsAny(c.SSHHost, " \t\r\n\x00") {
			return nil, fmt.Errorf("invalid ssh host %q", c.SSHHost)
		}
		return exec.Command("ssh", "-T", "-o", "BatchMode=yes", "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=20", "-o", "ServerAliveCountMax=3", "--", c.SSHHost, c.remoteShell()), nil
	}
	env := os.Environ()
	if len(c.Path) > 0 {
		dirs := make([]string, len(c.Path))
		for i, p := range c.Path {
			dirs[i] = expandHome(p)
		}
		env = append(env, "PATH="+strings.Join(dirs, ":")+":"+os.Getenv("PATH"))
	}
	for k, v := range c.Env {
		env = append(env, k+"="+v)
	}
	if c.SecretEnv != "" {
		env = append(env, c.SecretEnv+"="+c.SecretValue)
	}
	bin := expandHome(c.Argv[0])
	if !strings.Contains(bin, "/") && len(c.Path) > 0 {
		for _, dir := range c.Path {
			cand := expandHome(dir) + "/" + bin
			if st, err := os.Stat(cand); err == nil && !st.IsDir() {
				bin = cand
				break
			}
		}
	}
	cmd := exec.Command(bin, c.Argv[1:]...)
	cmd.Env = env
	if c.Dir != "" {
		cmd.Dir = expandHome(c.Dir)
	}
	return cmd, nil
}

func launchAgentProcess(c agentCommand) (*agentLink, error) {
	cmd, err := c.execCommand()
	if err != nil {
		return nil, err
	}
	configureChildProcess(cmd)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, stdoutW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdout = stdoutW
	tail := &tailBuffer{max: 4096}
	cmd.Stderr = tail
	err = cmd.Start()
	stdoutW.Close()
	if err != nil {
		stdout.Close()
		return nil, fmt.Errorf("start agent %s: %w", c.Argv[0], err)
	}
	if c.SSHHost != "" && c.SecretEnv != "" {
		if _, err := io.WriteString(stdin, c.SecretValue+"\n"); err != nil {
			_ = cmd.Process.Kill()
			return nil, fmt.Errorf("pass token to agent: %w", err)
		}
	}
	link := &agentLink{stdin: stdin, stdout: stdout, stderr: tail, done: make(chan struct{})}
	pid := cmd.Process.Pid
	link.stopFn = func() {
		terminateProcessGroup(pid)
		select {
		case <-link.done:
		case <-time.After(3 * time.Second):
			killProcessGroup(pid)
		}
	}
	go func() {
		err := cmd.Wait()
		link.mu.Lock()
		link.exitErr = err
		link.mu.Unlock()
		close(link.done)
	}()
	return link, nil
}
