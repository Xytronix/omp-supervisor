package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type acpFake struct {
	*fakeAgent
	caps        map[string]any
	authMethods []any
	newErr      *rpcWireError
	thought     bool
	canceled    chan struct{}
	release     chan struct{}
	permission  []string
	cancelOnce  sync.Once
}

var acpModelOption = map[string]any{
	"id": "model", "name": "Model", "category": "model", "type": "select", "currentValue": "m-small",
	"options": []any{map[string]any{"value": "m-small", "name": "Small"}, map[string]any{"value": "m-large", "name": "Large"}},
}

var acpThoughtOption = map[string]any{
	"id": "effort", "name": "Effort", "category": "thought_level", "type": "select", "currentValue": "high",
	"options": []any{map[string]any{"value": "low", "name": "Low"}, map[string]any{"value": "high", "name": "High"}},
}

func newACPFake(t *testing.T) *acpFake {
	a := &acpFake{
		fakeAgent: newFakeAgent(t, "acp-v1-schema.json", true),
		caps:      map[string]any{"loadSession": false, "sessionCapabilities": map[string]any{"resume": map[string]any{}, "close": map[string]any{}, "list": map[string]any{}}},
		canceled:  make(chan struct{}),
		release:   make(chan struct{}),
	}
	a.handle = a.serveRequest
	a.notify = func(c *fakeConn, method string, params json.RawMessage) {
		if method == "session/cancel" {
			a.cancelOnce.Do(func() { close(a.canceled) })
		}
	}
	return a
}

func (a *acpFake) update(c *fakeConn, u map[string]any) {
	c.sendNotification("session/update", map[string]any{"sessionId": "sess-1", "update": u})
}

func (a *acpFake) serveRequest(c *fakeConn, method string, params json.RawMessage) (any, *rpcWireError) {
	f := c.f
	switch method {
	case "initialize":
		return map[string]any{"protocolVersion": 1, "agentCapabilities": a.caps, "authMethods": append([]any{}, a.authMethods...), "agentInfo": map[string]any{"name": "fake-acp", "version": "9"}}, nil
	case "session/new":
		if a.newErr != nil {
			return nil, a.newErr
		}
		opts := []any{acpModelOption}
		if a.thought {
			opts = append(opts, acpThoughtOption)
		}
		return map[string]any{"sessionId": "sess-1", "configOptions": opts}, nil
	case "session/resume", "session/close", "session/set_mode":
		return map[string]any{}, nil
	case "session/set_config_option":
		return map[string]any{"configOptions": []any{acpModelOption}}, nil
	case "session/list":
		return map[string]any{"sessions": []any{map[string]any{"sessionId": "sess-1", "cwd": "/work", "title": "earlier"}}}, nil
	case "session/prompt":
		var p struct {
			Prompt []struct {
				Text string `json:"text"`
			} `json:"prompt"`
		}
		_ = json.Unmarshal(params, &p)
		text := p.Prompt[0].Text
		if strings.Contains(text, "CRASH") {
			c.out.Close()
			return nil, nil
		}
		a.update(c, map[string]any{"sessionUpdate": "agent_thought_chunk", "content": map[string]any{"type": "text", "text": "thinking"}})
		a.update(c, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "Run tests", "status": "pending", "kind": "execute"})
		ans := c.ask("session/request_permission", map[string]any{"sessionId": "sess-1", "toolCall": map[string]any{"toolCallId": "t1", "title": "Run tests"},
			"options": []any{map[string]any{"optionId": "no", "name": "Reject", "kind": "reject_once"}, map[string]any{"optionId": "yes", "name": "Allow", "kind": "allow_once"}}})
		var out struct {
			Outcome struct {
				OptionID string `json:"optionId"`
			} `json:"outcome"`
		}
		_ = json.Unmarshal(ans, &out)
		f.mu.Lock()
		a.permission = append(a.permission, out.Outcome.OptionID)
		f.mu.Unlock()
		a.update(c, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": "completed"})
		a.update(c, map[string]any{"sessionUpdate": "agent_message_chunk", "messageId": "m1", "content": map[string]any{"type": "text", "text": "Hel"}})
		a.update(c, map[string]any{"sessionUpdate": "agent_message_chunk", "messageId": "m1", "content": map[string]any{"type": "text", "text": "lo " + text}})
		a.update(c, map[string]any{"sessionUpdate": "usage_update", "used": 1200, "size": 200000, "cost": map[string]any{"amount": 0.5, "currency": "USD"}})
		a.update(c, map[string]any{"sessionUpdate": "session_info_update", "title": "Fake title"})
		switch {
		case strings.Contains(text, "WAIT"):
			<-a.canceled
			return map[string]any{"stopReason": "cancelled"}, nil
		case strings.Contains(text, "GATE"):
			<-a.release
		}
		return map[string]any{"stopReason": "end_turn"}, nil
	}
	return nil, &rpcWireError{Code: rpcMethodNotFound, Message: "no " + method}
}

func testACPBackend(t *testing.T, a *acpFake, opts map[string]any) *selfHostedBackend {
	t.Helper()
	t.Setenv("SUPERVISOR_REMOTE_MACHINES_FILE", filepath.Join(t.TempDir(), "none.json"))
	if opts == nil {
		opts = map[string]any{}
	}
	if _, ok := opts["agent"]; !ok {
		opts["agent"] = "grok"
	}
	if _, ok := opts["cwd"]; !ok {
		opts["cwd"] = "/work"
	}
	b, err := newACPBackend("acp", "farm-acp", opts)
	if err != nil {
		t.Fatal(err)
	}
	b.launch = a.launcher()
	b.pollInterval = 10 * time.Millisecond
	t.Cleanup(func() {
		liveAgentSessions.mu.Lock()
		var ss []*agentSession
		for _, s := range liveAgentSessions.m {
			if s.b == b {
				ss = append(ss, s)
			}
		}
		liveAgentSessions.mu.Unlock()
		for _, s := range ss {
			s.shutdown(context.Background())
		}
	})
	return b
}

func TestACPBackendTurnSteerAndRelease(t *testing.T) {
	a := newACPFake(t)
	b := testACPBackend(t, a, map[string]any{"model": "m-large"})
	if !reflect.DeepEqual(b.cmd.Argv, []string{"grok", "agent", "stdio"}) {
		t.Fatalf("argv = %v", b.cmd.Argv)
	}
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp1", Prompt: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != "running" || snap.SessionID != "sess-1" || snap.Model != "m-large" {
		t.Fatalf("spawn snapshot = %+v", snap)
	}
	state, snap, events := refreshUntilDone(t, b, state)
	if snap.Status != "done" || snap.Report != "Hello hi" || snap.Detail != "end_turn" {
		t.Fatalf("done snapshot = %+v", snap)
	}
	if snap.Usage == nil || snap.Usage.Used != 1200 || snap.Usage.Limit != 200000 || snap.Usage.CostUSD == nil || *snap.Usage.CostUSD != 0.5 {
		t.Fatalf("usage = %+v", snap.Usage)
	}
	if snap.Fields["agent"] != "fake-acp 9" || snap.Fields["agent_title"] != "Fake title" || snap.Fields["stop_reason"] != "end_turn" {
		t.Fatalf("fields = %v", snap.Fields)
	}
	want := []string{"user: hi", "assistant: Tool: Run tests (completed)", "assistant: Hello hi"}
	if got := eventTexts(events); !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %q", got)
	}
	init := a.lastParams("initialize")
	caps := init["clientCapabilities"].(map[string]any)
	if caps["terminal"] != false || caps["fs"].(map[string]any)["writeTextFile"] != false {
		t.Fatalf("client capabilities = %v", caps)
	}
	if p := a.lastParams("session/new"); p["cwd"] != "/work" {
		t.Fatalf("session/new = %v", p)
	}
	if p := a.lastParams("session/set_config_option"); p["configId"] != "model" || p["value"] != "m-large" {
		t.Fatalf("set_config_option = %v", p)
	}
	if !reflect.DeepEqual(a.permission, []string{"yes"}) {
		t.Fatalf("permission answers = %v", a.permission)
	}

	state, snap, err = b.Steer(context.Background(), state, "again")
	if err != nil || snap.Status != "running" {
		t.Fatalf("steer = %+v, %v", snap, err)
	}
	state, snap, _ = refreshUntilDone(t, b, state)
	if snap.Report != "Hello again" || a.called("session/prompt") != 2 || a.launches != 1 {
		t.Fatalf("second turn = %+v prompts=%d launches=%d", snap, a.called("session/prompt"), a.launches)
	}

	_, snap, err = b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "done" {
		t.Fatalf("release = %+v, %v", snap, err)
	}
	waitUntil(t, "agent stop", func() bool {
		select {
		case <-a.stopped:
			return true
		default:
			return false
		}
	})
	if a.called("session/close") != 1 || lookupAgentSession("sub_acp1") != nil {
		t.Fatal("session not closed and dropped")
	}
	a.assertClean()
}

func TestACPSteerDuringTurnWaitsForIt(t *testing.T) {
	a := newACPFake(t)
	b := testACPBackend(t, a, nil)
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp2", Prompt: "GATE one"})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "first prompt", func() bool { return a.called("session/prompt") == 1 })
	state, snap, err := b.Steer(context.Background(), state, "two")
	if err != nil || snap.Status != "running" || !strings.Contains(snap.Detail, "1 queued") {
		t.Fatalf("steer during turn = %+v, %v", snap, err)
	}
	if a.called("session/prompt") != 1 {
		t.Fatal("steer sent a prompt while a turn was running")
	}
	close(a.release)
	_, snap, events := refreshUntilDone(t, b, state)
	if snap.Status != "done" || snap.Report != "Hello two" || a.called("session/prompt") != 2 {
		t.Fatalf("after queue = %+v prompts=%d", snap, a.called("session/prompt"))
	}
	var users []string
	for _, e := range events {
		if e.Role == "user" {
			users = append(users, e.Text)
		}
	}
	if !reflect.DeepEqual(users, []string{"GATE one", "two"}) {
		t.Fatalf("user events = %q", users)
	}
	a.assertClean()
}

func TestACPCancelInterruptsRunningTurn(t *testing.T) {
	a := newACPFake(t)
	b := testACPBackend(t, a, nil)
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp3", Prompt: "WAIT"})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "prompt", func() bool { return a.called("session/prompt") == 1 })
	_, snap, err := b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" {
		t.Fatalf("cancel = %+v, %v", snap, err)
	}
	if a.called("session/cancel") != 1 {
		t.Fatal("session/cancel not sent")
	}
	<-a.stopped
	a.assertClean()
}

func TestACPResumeAfterLostConnection(t *testing.T) {
	a := newACPFake(t)
	b := testACPBackend(t, a, nil)
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp4", Prompt: "WAIT"})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "prompt", func() bool { return a.called("session/prompt") == 1 })
	s := lookupAgentSession("sub_acp4")
	dropAgentSession(s)
	t.Cleanup(func() { s.shutdown(context.Background()) })
	state, snap, _, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "error" || !strings.Contains(snap.Detail, "steer the job to resume") {
		t.Fatalf("lost refresh = %+v, %v", snap, err)
	}
	a.cancelOnce.Do(func() { close(a.canceled) })
	state, snap, err = b.Steer(context.Background(), state, "continue")
	if err != nil || snap.Status != "running" {
		t.Fatalf("resume steer = %+v, %v", snap, err)
	}
	if a.launches != 2 || a.lastParams("session/resume")["sessionId"] != "sess-1" || a.called("session/new") != 1 {
		t.Fatalf("resume launches=%d params=%v", a.launches, a.lastParams("session/resume"))
	}
	_, snap, _ = refreshUntilDone(t, b, state)
	if snap.Status != "done" || snap.Report != "Hello continue" {
		t.Fatalf("resumed turn = %+v", snap)
	}
	a.assertClean()
}

func TestACPAgentExitMidTurnFailsJob(t *testing.T) {
	a := newACPFake(t)
	b := testACPBackend(t, a, nil)
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp5", Prompt: "CRASH"})
	if err != nil {
		t.Fatal(err)
	}
	_, snap, _ := refreshUntilDone(t, b, state)
	if snap.Status != "error" || !strings.Contains(snap.Detail, "agent exited") {
		t.Fatalf("crash snapshot = %+v", snap)
	}
	if lookupAgentSession("sub_acp5") != nil {
		t.Fatal("dead session kept after it was reported")
	}
}

func TestACPRejectPolicyAndAuthHint(t *testing.T) {
	a := newACPFake(t)
	b := testACPBackend(t, a, map[string]any{"permissions": "reject"})
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp6", Prompt: "x"})
	if err != nil {
		t.Fatal(err)
	}
	refreshUntilDone(t, b, state)
	if !reflect.DeepEqual(a.permission, []string{"no"}) {
		t.Fatalf("permission answers = %v", a.permission)
	}

	auth := newACPFake(t)
	auth.authMethods = []any{map[string]any{"id": "grok.com", "name": "Grok"}}
	auth.newErr = &rpcWireError{Code: -32000, Message: "Authentication required"}
	b2 := testACPBackend(t, auth, nil)
	_, _, err = b2.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp7", Prompt: "x"})
	if err == nil || !strings.Contains(err.Error(), "auth_method") || !strings.Contains(err.Error(), "grok.com") {
		t.Fatalf("auth error = %v", err)
	}
	if lookupAgentSession("sub_acp7") != nil {
		t.Fatal("failed spawn left a live session")
	}
	a.assertClean()
	auth.assertClean()
}

func TestACPInventories(t *testing.T) {
	a := newACPFake(t)
	b := testACPBackend(t, a, map[string]any{"models": []any{"m-small", "m-large"}})
	items, err := b.List(context.Background(), "sessions", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if list := items.([]map[string]any); len(list) != 1 || list[0]["sessionId"] != "sess-1" {
		t.Fatalf("sessions = %v", items)
	}
	models, err := b.List(context.Background(), "models", nil)
	if err != nil || !reflect.DeepEqual(models, []string{"m-small", "m-large"}) {
		t.Fatalf("models = %v, %v", models, err)
	}
	if _, err := b.List(context.Background(), "secrets", nil); err == nil {
		t.Fatal("unknown inventory accepted")
	}
	a.assertClean()
}

func TestSelfHostedOptionsAndCommandLine(t *testing.T) {
	dir := t.TempDir()
	machines := filepath.Join(dir, "machines.json")
	if err := os.WriteFile(machines, []byte(`{"farm-acp":{"kind":"acp","sshHost":"farm","home":"/home/u","options":{"agent":"devin"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_REMOTE_MACHINES_FILE", machines)
	if b, err := newACPAgentBackend("acp", nil); b != nil || err != nil {
		t.Fatalf("implicit backend = %v, %v", b, err)
	}
	for _, bad := range []map[string]any{
		{"agent": "nope"},
		{},
		{"agent": "grok", "permissions": "maybe"},
		{"agent": "grok", "env": map[string]any{"1BAD": "x"}},
		{"agent": "grok", "idle_timeout": "soon"},
	} {
		if _, err := newACPBackend("acp", "x", bad); err == nil {
			t.Errorf("options %v accepted", bad)
		}
	}
	b, err := newACPBackend("acp", "farm-acp", map[string]any{"agent": "devin", "args": []any{"--model", "opus"}, "path": "~/selfhosted-agents/bin", "env": map[string]any{"DEVIN_MODEL": "a b"}})
	if err != nil {
		t.Fatal(err)
	}
	if b.cmd.SSHHost != "farm" || b.home != "/home/u" {
		t.Fatalf("machine entry not applied: %+v", b.cmd)
	}
	cwd, err := b.resolveCWD("~/repo")
	if err != nil || cwd != "/home/u/repo" {
		t.Fatalf("cwd = %q, %v", cwd, err)
	}
	if def, _ := b.resolveCWD(""); def != "/home/u" {
		t.Fatalf("default cwd = %q", def)
	}
	if _, err := b.resolveCWD("rel/dir"); err == nil {
		t.Fatal("relative cwd accepted")
	}
	b.cmd.Dir = "/home/u/my repo"
	want := `cd '/home/u/my repo' && exec env PATH="$HOME"/selfhosted-agents/bin:"$PATH" 'DEVIN_MODEL=a b' devin acp --model opus`
	if got := b.cmd.remoteShell(); got != want {
		t.Fatalf("remote shell =\n%s\nwant\n%s", got, want)
	}
	b.cmd.SecretEnv, b.cmd.SecretValue = "FACTORY_API_KEY", "fk-secret"
	if got := b.cmd.remoteShell(); got != "IFS= read -r FACTORY_API_KEY && export FACTORY_API_KEY && "+want || strings.Contains(got, "fk-secret") {
		t.Fatalf("remote shell with token = %s", got)
	}
	b.cmd.SecretEnv, b.cmd.SecretValue = "", ""
	cmd, err := b.cmd.execCommand()
	if err != nil {
		t.Fatal(err)
	}
	if args := cmd.Args; args[0] != "ssh" || args[len(args)-2] != "farm" || args[len(args)-1] != want {
		t.Fatalf("ssh argv = %q", args)
	}
	b.cmd.SSHHost = "-oProxyCommand=x"
	if _, err := b.cmd.execCommand(); err == nil {
		t.Fatal("option-like ssh host accepted")
	}
}

func TestACPHelperProcess(t *testing.T) {
	if os.Getenv("SUPERVISOR_ACP_HELPER") != "1" {
		return
	}
	in := bufio.NewReader(os.Stdin)
	write := func(v map[string]any) {
		v["jsonrpc"] = "2.0"
		data, _ := json.Marshal(v)
		fmt.Fprintf(os.Stdout, "%s\n", data)
	}
	fmt.Fprintln(os.Stderr, "helper agent ready")
	for {
		line, err := in.ReadBytes('\n')
		if err != nil {
			os.Exit(0)
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params map[string]any  `json:"params"`
		}
		if json.Unmarshal(line, &req) != nil || len(req.ID) == 0 {
			continue
		}
		switch req.Method {
		case "initialize":
			write(map[string]any{"id": req.ID, "result": map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{}, "authMethods": []any{}}})
		case "session/new":
			cwd, _ := os.Getwd()
			write(map[string]any{"id": req.ID, "result": map[string]any{"sessionId": "real-1", "_meta": map[string]any{"cwd": cwd}}})
		case "session/prompt":
			cwd, _ := os.Getwd()
			text := "pong from " + filepath.Base(cwd)
			if os.Getenv("SUPERVISOR_HELPER_TOKEN") == "tok-123" {
				text += " with token"
			}
			write(map[string]any{"method": "session/update", "params": map[string]any{"sessionId": "real-1", "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": text}}}})
			write(map[string]any{"id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})
		default:
			write(map[string]any{"id": req.ID, "error": map[string]any{"code": -32601, "message": "no"}})
		}
	}
}

func TestACPLocalProcessEndToEnd(t *testing.T) {
	t.Setenv("SUPERVISOR_REMOTE_MACHINES_FILE", filepath.Join(t.TempDir(), "none.json"))
	work := filepath.Join(t.TempDir(), "workdir")
	if err := os.Mkdir(work, 0o700); err != nil {
		t.Fatal(err)
	}
	b, err := newACPBackend("acp", "local-acp", map[string]any{
		"command":       []any{os.Args[0], "-test.run=^TestACPHelperProcess$"},
		"env":           map[string]any{"SUPERVISOR_ACP_HELPER": "1"},
		"cwd":           work,
		"token_command": `printf '{"access_token":"tok-123"}'`,
		"token_env":     "SUPERVISOR_HELPER_TOKEN",
	})
	if err != nil {
		t.Fatal(err)
	}
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp_real", Prompt: "ping"})
	if err != nil {
		t.Fatal(err)
	}
	state, snap, _ := refreshUntilDone(t, b, state)
	if snap.Status != "done" || snap.Report != "pong from workdir with token" || snap.SessionID != "real-1" {
		t.Fatalf("real process = %+v", snap)
	}
	s := lookupAgentSession("sub_acp_real")
	if s == nil {
		t.Fatal("no live session")
	}
	if _, _, err := b.Cancel(context.Background(), state); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.link.done:
	case <-time.After(10 * time.Second):
		t.Fatal("agent process still running after release")
	}
}

func TestRunTokenCommand(t *testing.T) {
	ctx := context.Background()
	tok, err := runTokenCommand(ctx, "echo bare-token")
	if err != nil || tok.Token != "bare-token" {
		t.Fatalf("bare = %+v, %v", tok, err)
	}
	tok, err = runTokenCommand(ctx, `printf '{"access_token":"a","account_id":"acct","plan_type":"pro"}'`)
	if err != nil || tok != (agentToken{Token: "a", AccountID: "acct", PlanType: "pro"}) {
		t.Fatalf("json = %+v, %v", tok, err)
	}
	for _, bad := range []string{"echo two words", `printf '{"refresh_token":"r"}'`, "echo secret-out; exit 3", "printf '{broken'"} {
		_, err := runTokenCommand(ctx, bad)
		if err == nil {
			t.Errorf("%q accepted", bad)
		} else if strings.Contains(err.Error(), "secret-out") || strings.Contains(err.Error(), "words") {
			t.Errorf("%q leaked stdout: %v", bad, err)
		}
	}
	if _, err := newACPBackend("acp", "x", map[string]any{"agent": "grok", "token_env": "X"}); err == nil {
		t.Fatal("token_env without token_command accepted")
	}
}

func TestACPSpawnThinkingMapsToThoughtLevel(t *testing.T) {
	a := newACPFake(t)
	a.thought = true
	b := testACPBackend(t, a, map[string]any{"effort": "high"})
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp_eff", Prompt: "x", Thinking: "low"})
	if err != nil {
		t.Fatal(err)
	}
	var sets []map[string]any
	a.mu.Lock()
	for _, raw := range a.params["session/set_config_option"] {
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		sets = append(sets, m)
	}
	a.mu.Unlock()
	if len(sets) != 1 || sets[0]["configId"] != "effort" || sets[0]["value"] != "low" || snap.Fields["effort"] != "low" {
		t.Fatalf("thought_level sets = %v fields=%v", sets, snap.Fields)
	}
	refreshUntilDone(t, b, state)

	plain := newACPFake(t)
	b2 := testACPBackend(t, plain, nil)
	state, snap, err = b2.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp_eff2", Prompt: "x", Model: "m-large:xhigh"})
	if err != nil || !strings.Contains(fmt.Sprint(snap.Fields["effort_note"]), "xhigh") || snap.Model != "m-large" {
		t.Fatalf("unsupported thinking = %+v, %v", snap, err)
	}
	refreshUntilDone(t, b2, state)
	b3 := testACPBackend(t, newACPFake(t), map[string]any{"effort": "high"})
	if _, _, err := b3.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_acp_eff3", Prompt: "x"}); err == nil || !strings.Contains(err.Error(), "thought_level") {
		t.Fatalf("machine effort without option: %v", err)
	}
	a.assertClean()
	plain.assertClean()
}
