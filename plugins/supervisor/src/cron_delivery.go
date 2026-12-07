package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

type cronDeliverer interface {
	validate(t *DeliveryTarget) error
	deliver(ctx context.Context, t DeliveryTarget, m cronMessage) (string, error)
}

var cronDeliverers = map[string]cronDeliverer{
	"file":    fileDeliverer{},
	"agent":   agentDeliverer{},
	"webhook": webhookDeliverer{},
	"mcp":     mcpDeliverer{},
	"email":   emailDeliverer{},
}

func knownDeliveryTypes() []string {
	out := make([]string, 0, len(cronDeliverers))
	for name := range cronDeliverers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func deliverCronMessage(ctx context.Context, t DeliveryTarget, m cronMessage) (string, error) {
	d, ok := cronDeliverers[t.Type]
	if !ok {
		return "", fmt.Errorf("unknown delivery type %q", t.Type)
	}
	return d.deliver(ctx, t, m)
}

type cronMessage struct {
	CronID       string    `json:"cron_id"`
	CronName     string    `json:"name"`
	Status       string    `json:"status"`
	Trigger      string    `json:"trigger"`
	JobID        string    `json:"job_id,omitempty"`
	SessionID    string    `json:"session_id,omitempty"`
	Machine      string    `json:"machine,omitempty"`
	ScheduledFor time.Time `json:"scheduled_for"`
	EndedAt      time.Time `json:"ended_at"`
	Error        string    `json:"error,omitempty"`
	Report       string    `json:"report"`
	ReportFile   string    `json:"report_file,omitempty"`
}

func newCronMessage(c *Cron, run CronRun) cronMessage {
	report := run.Report
	if run.ReportFile != "" {
		if data, err := os.ReadFile(run.ReportFile); err == nil {
			report = string(data)
		}
	}
	return cronMessage{
		CronID: c.ID, CronName: c.Name, Status: run.Status, Trigger: run.Trigger, JobID: run.JobID,
		SessionID: run.SessionID, Machine: run.Machine, ScheduledFor: run.ScheduledFor, EndedAt: run.EndedAt,
		Error: run.Error, Report: report, ReportFile: run.ReportFile,
	}
}

func (m cronMessage) title() string {
	if m.Status == "done" {
		return fmt.Sprintf("Cron %s: report", m.CronName)
	}
	return fmt.Sprintf("Cron %s: %s", m.CronName, m.Status)
}

func (m cronMessage) text() string {
	var b strings.Builder
	fmt.Fprintf(&b, "## %s\n\n", m.title())
	fmt.Fprintf(&b, "Cron %s, %s run scheduled for %s, ended %s.", m.CronID, m.Trigger, m.ScheduledFor.Format(time.RFC3339), m.EndedAt.Format(time.RFC3339))
	if m.JobID != "" {
		fmt.Fprintf(&b, " Supervisor job %s", m.JobID)
		if m.Machine != "" {
			fmt.Fprintf(&b, " on %s", m.Machine)
		}
		if m.SessionID != "" {
			fmt.Fprintf(&b, ", session %s", m.SessionID)
		}
		b.WriteString(".")
	}
	b.WriteString("\n\n")
	if m.Error != "" {
		fmt.Fprintf(&b, "Error: %s\n\n", m.Error)
	}
	if strings.TrimSpace(m.Report) != "" {
		b.WriteString(strings.TrimSpace(m.Report))
		b.WriteString("\n")
	}
	return b.String()
}

var envReference = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func expandEnv(value string) string {
	return envReference.ReplaceAllStringFunc(value, func(ref string) string {
		return os.Getenv(envReference.FindStringSubmatch(ref)[1])
	})
}

func expandHome(path string) string {
	if path == "~" || strings.HasPrefix(path, "~/") {
		return filepath.Join(homeDir(), strings.TrimPrefix(path, "~"))
	}
	return path
}

type fileDeliverer struct{}

func (fileDeliverer) validate(t *DeliveryTarget) error {
	t.Mode = strings.ToLower(strings.TrimSpace(t.Mode))
	if t.Mode == "" {
		t.Mode = "append"
	}
	if t.Mode != "append" && t.Mode != "overwrite" {
		return fmt.Errorf("mode must be append or overwrite")
	}
	if t.Path = strings.TrimSpace(t.Path); t.Path != "" && !filepath.IsAbs(expandHome(t.Path)) {
		return fmt.Errorf("path must be absolute (or start with ~/)")
	}
	return nil
}

func (fileDeliverer) deliver(_ context.Context, t DeliveryTarget, m cronMessage) (string, error) {
	path := expandHome(t.Path)
	if path == "" {
		if globalCrons == nil {
			return "", fmt.Errorf("no path and no cron store")
		}
		path = filepath.Join(globalCrons.reportsDir, m.CronID, "deliveries.md")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return "", err
	}
	flags := os.O_CREATE | os.O_WRONLY | os.O_APPEND
	if t.Mode == "overwrite" {
		flags = os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return "", err
	}
	_, err = f.WriteString(m.text() + "\n")
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return "", err
	}
	return path, nil
}

type agentDeliverer struct{}

func (agentDeliverer) validate(t *DeliveryTarget) error {
	if t.To = strings.TrimSpace(t.To); t.To == "" {
		return fmt.Errorf("to is required (agent id, session name, sub_ job id or grok peer)")
	}
	if t.Mode != "" {
		mode, err := normalizeDeliveryMode(t.Mode)
		if err != nil {
			return err
		}
		t.Mode = mode
	}
	return nil
}

func (agentDeliverer) deliver(ctx context.Context, t DeliveryTarget, m cronMessage) (string, error) {
	mode := t.Mode
	if mode == "" {
		mode = "aside"
	}
	from := "cron/" + m.CronName
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{
		"agent_id": t.To, "text": m.text(), "mode": mode, "from": from,
		"wait_for": "none", "wait_seconds": 0,
		"source": map[string]any{"kind": "agent", "from": from, "route": "supervisor"},
	}
	res, err := handleAgentPrompt(ctx, req, true)
	if err != nil {
		return "", err
	}
	text := ""
	if len(res.Content) > 0 {
		if content, ok := res.Content[0].(mcp.TextContent); ok {
			text = content.Text
		}
	}
	if res.IsError {
		return "", fmt.Errorf("%s", text)
	}
	var payload map[string]any
	if json.Unmarshal([]byte(text), &payload) == nil {
		parts := []string{}
		for _, key := range []string{"agent_id", "job_id", "status", "delivery_id", "request_id"} {
			if v, ok := payload[key]; ok && v != nil && fmt.Sprint(v) != "" {
				parts = append(parts, fmt.Sprintf("%s=%v", key, v))
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, " "), nil
		}
	}
	return truncateRunes(text, 200), nil
}

type webhookDeliverer struct{}

func validateHTTPURL(raw string) error {
	if !strings.HasPrefix(raw, "http://") && !strings.HasPrefix(raw, "https://") {
		return fmt.Errorf("url must be http(s)")
	}
	return nil
}

func (webhookDeliverer) validate(t *DeliveryTarget) error {
	t.URL = strings.TrimSpace(t.URL)
	return validateHTTPURL(t.URL)
}

func (webhookDeliverer) deliver(ctx context.Context, t DeliveryTarget, m cronMessage) (string, error) {
	body := map[string]any{}
	data, _ := json.Marshal(m)
	_ = json.Unmarshal(data, &body)
	body["event"], body["title"], body["text"] = "cron.run", m.title(), m.text()
	payload, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, expandEnv(t.URL), bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range t.Headers {
		req.Header.Set(k, expandEnv(v))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	if resp.StatusCode/100 != 2 {
		return "", fmt.Errorf("webhook answered %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	return fmt.Sprintf("HTTP %d", resp.StatusCode), nil
}

type mcpDeliverer struct{}

func (mcpDeliverer) validate(t *DeliveryTarget) error {
	t.URL, t.Tool = strings.TrimSpace(t.URL), strings.TrimSpace(t.Tool)
	if err := validateHTTPURL(t.URL); err != nil {
		return err
	}
	if t.Tool == "" {
		return fmt.Errorf("tool is required")
	}
	return nil
}

func fillTemplate(v any, m cronMessage) any {
	switch value := v.(type) {
	case string:
		return strings.NewReplacer("{{title}}", m.title(), "{{text}}", m.text(), "{{report}}", m.Report, "{{status}}", m.Status, "{{name}}", m.CronName, "{{job_id}}", m.JobID).Replace(value)
	case map[string]any:
		out := make(map[string]any, len(value))
		for k, item := range value {
			out[k] = fillTemplate(item, m)
		}
		return out
	case []any:
		out := make([]any, len(value))
		for i, item := range value {
			out[i] = fillTemplate(item, m)
		}
		return out
	}
	return v
}

func (mcpDeliverer) deliver(ctx context.Context, t DeliveryTarget, m cronMessage) (string, error) {
	client := &mcpHTTPClient{url: expandEnv(t.URL), headers: t.Headers}
	if err := client.initialize(ctx); err != nil {
		return "", err
	}
	args, _ := fillTemplate(map[string]any(t.Arguments), m).(map[string]any)
	if args == nil {
		args = map[string]any{"text": m.text()}
	}
	text, err := client.callTool(ctx, t.Tool, args)
	if err != nil {
		return "", err
	}
	return truncateRunes(text, 200), nil
}

type mcpHTTPClient struct {
	url     string
	headers map[string]string
	session string
	nextID  int
}

func (c *mcpHTTPClient) post(ctx context.Context, method string, params any, notify bool) (map[string]any, error) {
	msg := map[string]any{"jsonrpc": "2.0", "method": method}
	if params != nil {
		msg["params"] = params
	}
	id := 0
	if !notify {
		c.nextID++
		id = c.nextID
		msg["id"] = id
	}
	payload, _ := json.Marshal(msg)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if c.session != "" {
		req.Header.Set("Mcp-Session-Id", c.session)
	}
	for k, v := range c.headers {
		req.Header.Set(k, expandEnv(v))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if sid := resp.Header.Get("Mcp-Session-Id"); sid != "" {
		c.session = sid
	}
	if resp.StatusCode/100 != 2 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("MCP %s answered %d: %s", method, resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	if notify {
		return nil, nil
	}
	var bodies [][]byte
	if strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
		for scanner.Scan() {
			if line := scanner.Text(); strings.HasPrefix(line, "data:") {
				bodies = append(bodies, []byte(strings.TrimSpace(strings.TrimPrefix(line, "data:"))))
			}
		}
	} else {
		data, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
		if err != nil {
			return nil, err
		}
		bodies = append(bodies, data)
	}
	for _, body := range bodies {
		var reply map[string]any
		if json.Unmarshal(body, &reply) != nil {
			continue
		}
		if rid, ok := reply["id"].(float64); !ok || int(rid) != id {
			continue
		}
		if e, ok := reply["error"].(map[string]any); ok {
			return nil, fmt.Errorf("MCP %s error: %v", method, e["message"])
		}
		result, _ := reply["result"].(map[string]any)
		return result, nil
	}
	return nil, fmt.Errorf("MCP %s: no reply", method)
}

func (c *mcpHTTPClient) initialize(ctx context.Context) error {
	_, err := c.post(ctx, "initialize", map[string]any{
		"protocolVersion": "2025-03-26", "capabilities": map[string]any{},
		"clientInfo": map[string]any{"name": "supervisor-cron", "version": "1"},
	}, false)
	if err != nil {
		return err
	}
	_, err = c.post(ctx, "notifications/initialized", nil, true)
	return err
}

func (c *mcpHTTPClient) toolNames(ctx context.Context) ([]string, error) {
	var names []string
	cursor := ""
	for range 20 {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		result, err := c.post(ctx, "tools/list", params, false)
		if err != nil {
			return nil, err
		}
		tools, _ := result["tools"].([]any)
		for _, tool := range tools {
			if entry, ok := tool.(map[string]any); ok {
				if name, ok := entry["name"].(string); ok {
					names = append(names, name)
				}
			}
		}
		next, _ := result["nextCursor"].(string)
		if next == "" {
			break
		}
		cursor = next
	}
	return names, nil
}

func (c *mcpHTTPClient) callTool(ctx context.Context, name string, args map[string]any) (string, error) {
	result, err := c.post(ctx, "tools/call", map[string]any{"name": name, "arguments": args}, false)
	if err != nil {
		return "", err
	}
	var parts []string
	if content, ok := result["content"].([]any); ok {
		for _, item := range content {
			if entry, ok := item.(map[string]any); ok {
				if text, ok := entry["text"].(string); ok {
					parts = append(parts, text)
				}
			}
		}
	}
	text := strings.Join(parts, "\n")
	if isError, _ := result["isError"].(bool); isError {
		return "", fmt.Errorf("%s failed: %s", name, truncateRunes(text, 500))
	}
	return text, nil
}

type emailDeliverer struct{}

func (emailDeliverer) validate(t *DeliveryTarget) error {
	var to []string
	for _, addr := range strings.Split(t.To, ",") {
		if addr = strings.TrimSpace(addr); addr != "" {
			if !strings.Contains(addr, "@") {
				return fmt.Errorf("%q is not an email address", addr)
			}
			to = append(to, addr)
		}
	}
	if len(to) == 0 {
		return fmt.Errorf("to is required (comma-separated addresses)")
	}
	t.To = strings.Join(to, ",")
	t.URL = strings.TrimSpace(t.URL)
	if t.URL == "" && os.Getenv("SUPERVISOR_EMAIL_MCP_URL") == "" {
		return fmt.Errorf("set url on the target or SUPERVISOR_EMAIL_MCP_URL on the Supervisor")
	}
	if t.URL != "" {
		return validateHTTPURL(t.URL)
	}
	return nil
}

func emailHeaders(t DeliveryTarget) (map[string]string, error) {
	headers := map[string]string{}
	if raw := strings.TrimSpace(os.Getenv("SUPERVISOR_EMAIL_MCP_HEADERS")); raw != "" && t.URL == "" {
		if err := json.Unmarshal([]byte(raw), &headers); err != nil {
			return nil, fmt.Errorf("SUPERVISOR_EMAIL_MCP_HEADERS must be a JSON object of strings: %w", err)
		}
	}
	for k, v := range t.Headers {
		headers[k] = v
	}
	return headers, nil
}

var sendEmailSuffix = regexp.MustCompile(`(^|[_.:/-])send_email$`)

func (emailDeliverer) deliver(ctx context.Context, t DeliveryTarget, m cronMessage) (string, error) {
	url := t.URL
	if url == "" {
		url = os.Getenv("SUPERVISOR_EMAIL_MCP_URL")
	}
	headers, err := emailHeaders(t)
	if err != nil {
		return "", err
	}
	client := &mcpHTTPClient{url: expandEnv(url), headers: headers}
	if err := client.initialize(ctx); err != nil {
		return "", err
	}
	subject := t.Subject
	if subject == "" {
		subject = m.title()
	}
	args := map[string]any{"to": strings.Split(t.To, ","), "subject": subject, "body": m.text(), "body_format": "markdown"}
	if t.Mailbox != "" {
		args["target_mailbox"] = t.Mailbox
	}
	names, err := client.toolNames(ctx)
	if err != nil {
		return "", err
	}
	codeMode := false
	for _, name := range names {
		if sendEmailSuffix.MatchString(name) {
			text, err := client.callTool(ctx, name, args)
			if err != nil {
				return "", err
			}
			return "sent via " + name + ": " + truncateRunes(text, 160), nil
		}
		codeMode = codeMode || name == "executeToolCode"
	}
	if !codeMode {
		return "", fmt.Errorf("the MCP server exposes neither send_email nor executeToolCode")
	}
	server := strings.TrimSpace(os.Getenv("SUPERVISOR_EMAIL_MCP_SERVER"))
	if server == "" {
		server = "email"
	}
	encoded, _ := json.Marshal(args)
	code := fmt.Sprintf("args = json.decode(%s)\nr = %s.send_email(**args)\nif hasattr(r, \"error\"):\n    fail(r.error)\nprint(json.encode(r))\n", strconv.Quote(string(encoded)), server)
	text, err := client.callTool(ctx, "executeToolCode", map[string]any{"code": code})
	if err != nil {
		return "", err
	}
	return "sent via " + server + ".send_email: " + truncateRunes(text, 160), nil
}
