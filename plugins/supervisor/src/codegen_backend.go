package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const codegenKind = "codegen"

var codegenVendor = keyedVendor{
	kind:        codegenKind,
	label:       "Codegen",
	keyEnv:      "CODEGEN_API_KEY",
	urlEnv:      "CODEGEN_API_URL",
	intervalEnv: "CODEGEN_POLL_INTERVAL",
	defaultURL:  "https://api.codegen.com",
	interval:    15 * time.Second,
}

const (
	codegenLogPage  = 100
	codegenLogPages = 10
)

func init() { backendFactories[codegenKind] = newCodegenBackend }

type codegenBackend struct {
	alias        string
	client       *cloudHTTP
	pollInterval time.Duration
	org          string
	defaultModel string
}

func newCodegenBackend(alias string, options map[string]any) (agentBackend, error) {
	client, interval, err := codegenVendor.build(options)
	if err != nil || client == nil {
		return nil, err
	}
	org := cloudSetting(options, "org_id", "CODEGEN_ORG_ID")
	if org == "" {
		if options == nil {
			return nil, nil
		}
		return nil, errors.New("codegen: no organization id: set org_id or CODEGEN_ORG_ID")
	}
	return &codegenBackend{
		alias:        alias,
		client:       client,
		pollInterval: interval,
		org:          org,
		defaultModel: cloudSetting(options, "default_model", ""),
	}, nil
}

func (b *codegenBackend) Kind() string                { return codegenKind }
func (b *codegenBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *codegenBackend) Inventories() []string       { return []string{"sessions"} }

func (b *codegenBackend) Capabilities() backendCaps {
	return backendCaps{Steer: true, Resume: true, Cancel: false, Events: true}
}

func (b *codegenBackend) Models() []string {
	out := []string{"default"}
	if b.defaultModel != "" {
		out = append(out, b.defaultModel)
	}
	return out
}

type codegenPullRequest struct {
	ID             int64  `json:"id"`
	Title          string `json:"title"`
	URL            string `json:"url"`
	HeadBranchName string `json:"head_branch_name"`
}

type codegenRunWire struct {
	ID                 int64                `json:"id"`
	OrganizationID     int64                `json:"organization_id"`
	Status             string               `json:"status"`
	CreatedAt          string               `json:"created_at"`
	WebURL             string               `json:"web_url"`
	Result             string               `json:"result"`
	Summary            string               `json:"summary"`
	SourceType         string               `json:"source_type"`
	GithubPullRequests []codegenPullRequest `json:"github_pull_requests"`
}

type codegenLog struct {
	CreatedAt   string `json:"created_at"`
	ToolName    string `json:"tool_name"`
	MessageType string `json:"message_type"`
	Thought     string `json:"thought"`
	Observation any    `json:"observation"`
}

type codegenCreateRequest struct {
	Prompt    string            `json:"prompt"`
	RepoID    *int              `json:"repo_id,omitempty"`
	Model     string            `json:"model,omitempty"`
	AgentType string            `json:"agent_type,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

type codegenResumeRequest struct {
	AgentRunID int64  `json:"agent_run_id"`
	Prompt     string `json:"prompt"`
}

func (b *codegenBackend) orgPath(r *agentRun) string {
	return "/v1/organizations/" + url.PathEscape(firstNonEmpty(r.ref("org_id"), b.org))
}

func (b *codegenBackend) modelFor(model string) (string, error) {
	m := strings.TrimPrefix(strings.TrimSpace(model), codegenKind+"/")
	if m == "" || m == "default" {
		m = b.defaultModel
	}
	if strings.ContainsAny(m, " \t\n") {
		return "", fmt.Errorf("codegen: invalid model id %q", model)
	}
	return m, nil
}

func codegenRunID(id string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(id), 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("codegen: agent run id %q is not a number", id)
	}
	return n, nil
}

func (b *codegenBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("prompt is required")
	}
	args := spec.Options
	model, err := b.modelFor(spec.Model)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	req := codegenCreateRequest{Prompt: spec.Prompt, Model: model}
	if spec.JobID != "" {
		req.Metadata = map[string]string{"supervisor_job": spec.JobID}
	}
	repoID, set, err := cloudInt(args, "repo_id")
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if set {
		req.RepoID = &repoID
	}
	if agentType := cloudString(args, "agent_type"); agentType != "" {
		if agentType != "codegen" && agentType != "claude_code" {
			return nil, backendSnapshot{}, fmt.Errorf("agent_type %q must be codegen or claude_code", agentType)
		}
		req.AgentType = agentType
	}
	r := &agentRun{Model: model}
	r.setRef("org_id", b.org)
	var run codegenRunWire
	if err := b.client.do(ctx, "POST", b.orgPath(r)+"/agent/run", nil, req, &run); err != nil {
		return nil, backendSnapshot{}, err
	}
	if run.ID == 0 {
		return nil, backendSnapshot{}, errors.New("codegen: create returned no agent run id")
	}
	r.ID = strconv.FormatInt(run.ID, 10)
	r.sent()
	b.apply(r, run, true)
	return r.encode(codegenKind)
}

func (b *codegenBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if _, err := codegenRunID(sessionID); err != nil {
		return nil, backendSnapshot{}, err
	}
	model, err := b.modelFor(spec.Model)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	r := &agentRun{ID: strings.TrimSpace(sessionID), Model: model}
	r.setRef("org_id", b.org)
	if err := b.resume(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(codegenKind)
}

func (b *codegenBackend) resume(ctx context.Context, r *agentRun, prompt string) error {
	if strings.TrimSpace(prompt) == "" {
		return errors.New("message is empty")
	}
	id, err := codegenRunID(r.ID)
	if err != nil {
		return err
	}
	var run codegenRunWire
	if err := b.client.do(ctx, "POST", b.orgPath(r)+"/agent/run/resume", nil, codegenResumeRequest{AgentRunID: id, Prompt: prompt}, &run); err != nil {
		return err
	}
	r.Canceled = false
	r.sent()
	b.apply(r, run, false)
	return nil
}

func codegenResultKey(result string) string {
	sum := sha256.Sum256([]byte(result))
	return "result:" + hex.EncodeToString(sum[:8])
}

func (b *codegenBackend) apply(r *agentRun, run codegenRunWire, answers bool) []backendEvent {
	if run.Status != "" {
		r.State = run.Status
	}
	if run.WebURL != "" {
		r.URL = run.WebURL
	}
	for _, pr := range run.GithubPullRequests {
		r.addPR(pr.URL)
	}
	var events []backendEvent
	status := strings.ToUpper(r.State)
	detail := strings.ToLower(r.State)
	switch status {
	case "COMPLETE", "PAUSED":
		result := strings.TrimSpace(run.Result)
		key := codegenResultKey(result)
		freshResult := result != "" && r.fresh(key)
		if r.AwaitTurn {
			if answers && freshResult {
				r.assistant(result)
				events = append(events, backendEvent{ID: key, Role: "assistant", Text: result, Time: time.Now().UTC()})
			} else if !answers || result != "" {

				r.observe("running", "queued")
				return events
			}
		}
		r.AwaitTurn = false
		if status == "PAUSED" {
			r.observe("done", "paused")
		} else {
			r.observe("done", "complete")
		}
	case "FAILED", "ERROR":
		r.observe("error", firstNonEmpty(strings.TrimSpace(run.Result), detail))
	case "CANCELLED", "STOPPED":
		r.observe("canceled", detail)
	default:
		r.observe("running", firstNonEmpty(detail, "working"))
	}
	return events
}

func (b *codegenBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(codegenKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	events, _, err := b.refresh(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	raw, snap, err := r.encode(codegenKind)
	return raw, snap, events, err
}

func (b *codegenBackend) refresh(ctx context.Context, r *agentRun) ([]backendEvent, codegenRunWire, error) {
	var run codegenRunWire
	if err := b.client.do(ctx, "GET", b.orgPath(r)+"/agent/run/"+url.PathEscape(r.ID), nil, nil, &run); err != nil {
		return nil, run, err
	}
	events, err := b.logs(ctx, r)
	if err != nil {
		return nil, run, err
	}
	events = append(events, b.apply(r, run, true)...)
	return events, run, nil
}

func (b *codegenBackend) logs(ctx context.Context, r *agentRun) ([]backendEvent, error) {
	var events []backendEvent
	for range codegenLogPages {
		q := url.Values{}
		q.Set("skip", strconv.Itoa(r.Offset))
		q.Set("limit", strconv.Itoa(codegenLogPage))
		var resp struct {
			Logs []codegenLog `json:"logs"`
		}
		path := "/v1/alpha" + strings.TrimPrefix(b.orgPath(r), "/v1") + "/agent/run/" + url.PathEscape(r.ID) + "/logs"
		if err := b.client.do(ctx, "GET", path, q, nil, &resp); err != nil {
			return nil, err
		}
		for i, entry := range resp.Logs {
			id := "log:" + strconv.Itoa(r.Offset+i)
			if !r.fresh(id) {
				continue
			}
			if text := codegenLogText(entry); text != "" {
				if strings.ToUpper(entry.MessageType) == "FINAL_ANSWER" {
					r.assistant(text)
				}
				events = append(events, backendEvent{ID: id, Role: "assistant", Text: text, Time: cloudTime(entry.CreatedAt)})
			}
		}
		r.Offset += len(resp.Logs)
		if len(resp.Logs) < codegenLogPage {
			break
		}
	}
	return events, nil
}

func codegenLogText(entry codegenLog) string {
	switch strings.ToUpper(entry.MessageType) {
	case "FINAL_ANSWER":
		return codegenObservation(entry.Observation)
	case "ERROR":
		if text := codegenObservation(entry.Observation); text != "" {
			return "error: " + text
		}
	case "ACTION", "PLAN_EVALUATION":
		return strings.TrimSpace(entry.Thought)
	}
	return ""
}

func codegenObservation(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(t)
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(raw)
}

func (b *codegenBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(codegenKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.resume(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(codegenKind)
}

func (b *codegenBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(codegenKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	_, run, err := b.refresh(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	extras := map[string]any{}
	if r.URL != "" {
		extras["url"] = r.URL
	}
	if s := strings.TrimSpace(run.Summary); s != "" {
		extras["summary"] = s
	}
	if len(run.GithubPullRequests) > 0 {
		extras["github_pull_requests"] = run.GithubPullRequests
	}
	raw, snap, err := r.encode(codegenKind)
	return raw, snap, extras, err
}

func (b *codegenBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(codegenKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Status == "" || r.Status == "running" {
		r.Canceled = true
		r.AwaitTurn = false
		r.observe("canceled", "stopped tracking; Codegen has no stop route")
	}
	return r.encode(codegenKind)
}

func (b *codegenBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	if what != "sessions" {
		return nil, fmt.Errorf("unknown %s inventory %q; use sessions", codegenKind, what)
	}
	limit := cloudLimit(args, 20, 100)
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	if skip := getIntArg(args, "skip", 0); skip > 0 {
		q.Set("skip", strconv.Itoa(skip))
	}
	var resp struct {
		Items []map[string]any `json:"items"`
		Total int              `json:"total"`
		Page  int              `json:"page"`
		Pages int              `json:"pages"`
	}
	r := &agentRun{}
	if err := b.client.do(ctx, "GET", b.orgPath(r)+"/agent/runs", q, nil, &resp); err != nil {
		return nil, err
	}
	return map[string]any{"items": cloudFilter(resp.Items, getStringArg(args, "query", ""), limit), "total": resp.Total, "page": resp.Page, "pages": resp.Pages}, nil
}
