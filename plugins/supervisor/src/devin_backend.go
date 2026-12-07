package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

var devinModes = []string{"lite", "normal", "fast", "fusion", "ultra", "fast-ultra", "swe-2-medium", "swe-2-high", "swe-2-max"}

var devinInventories = []string{"sessions", "session", "playbooks", "knowledge", "secrets", "snapshots", "blueprints", "platform"}

const (
	devinDefaultPollInterval = 15 * time.Second
	devinMessageKeep         = 200
)

type devinRun struct {
	SessionID     string             `json:"session_id"`
	URL           string             `json:"url"`
	Mode          string             `json:"mode,omitempty"`
	Status        string             `json:"status,omitempty"`
	StatusDetail  string             `json:"status_detail,omitempty"`
	ACUsConsumed  float64            `json:"acus_consumed"`
	OnDemandUSD   *float64           `json:"on_demand_usd,omitempty"`
	MaxACULimit   int                `json:"max_acu_limit,omitempty"`
	PullRequests  []devinPullRequest `json:"pull_requests,omitempty"`
	ChildSessions []string           `json:"child_session_ids,omitempty"`
	Cursor        string             `json:"cursor,omitempty"`
	Messages      []devinMessage     `json:"messages,omitempty"`
	Canceled      bool               `json:"canceled,omitempty"`
	Archived      bool               `json:"archived,omitempty"`

	CredentialID int64 `json:"credential_id,omitempty"`
}

type devinBackend struct {
	client       *devinClient
	pollInterval time.Duration
	defaultMode  string
	defaultACU   int
}

func devinSetting(options map[string]any, key, env string) string {
	if v, ok := options[key]; ok && v != nil {
		switch t := v.(type) {
		case string:
			return strings.TrimSpace(t)
		case float64:
			return strconv.FormatFloat(t, 'f', -1, 64)
		}
	}
	return strings.TrimSpace(os.Getenv(env))
}

func newDevinAgentBackend(alias string, options map[string]any) (agentBackend, error) {
	keyEnv := firstNonEmpty(devinSetting(options, "api_key_env", ""), "DEVIN_API_KEY")
	tokenEnv := firstNonEmpty(devinSetting(options, "session_token_env", ""), "DEVIN_SESSION_TOKEN")
	auth := devinAuth{
		apiKey:           strings.TrimSpace(os.Getenv(keyEnv)),
		sessionToken:     strings.TrimSpace(os.Getenv(tokenEnv)),
		sessionTokenFile: devinSetting(options, "session_token_file", "DEVIN_SESSION_TOKEN_FILE"),
	}
	if !auth.configured() {
		login, err := newOmpLogin("devin", options)
		if err != nil {
			return nil, err
		}
		if login == nil {
			if options == nil {
				return nil, nil
			}
			return nil, fmt.Errorf("no Devin credential: set %s (service user or personal API key)%s", keyEnv, ompLoginHint("devin"))
		}
		auth.omp = login
	}
	c := newDevinClient(firstNonEmpty(devinSetting(options, "api_url", "DEVIN_API_URL"), devinDefaultAPIURL), auth)
	c.orgID = devinSetting(options, "org_id", "DEVIN_ORG_ID")
	b := &devinBackend{client: c, pollInterval: devinDefaultPollInterval}
	if mode := devinSetting(options, "default_mode", "DEVIN_DEFAULT_MODE"); mode != "" {
		m, err := devinModeFor(mode)
		if err != nil {
			return nil, err
		}
		b.defaultMode = m
	}
	if v := devinSetting(options, "poll_interval", "DEVIN_POLL_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second {
			return nil, fmt.Errorf("poll_interval %q must be a duration of at least 1s", v)
		}
		b.pollInterval = d
	}
	if v := devinSetting(options, "max_acu_limit", "DEVIN_MAX_ACU_LIMIT"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("max_acu_limit %q must be a positive integer", v)
		}
		b.defaultACU = n
	}
	return b, nil
}

func (b *devinBackend) Kind() string                { return "devin" }
func (b *devinBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *devinBackend) Models() []string            { return append([]string(nil), devinModes...) }
func (b *devinBackend) usesOmpLogin() bool          { return b.client.auth.omp != nil }

func (b *devinBackend) Inventories() []string {
	out := append([]string(nil), devinInventories...)
	if b.usesOmpLogin() {
		out = append(out, "accounts")
	}
	return out
}

func devinOption(args map[string]any, key string) (any, bool) {
	if opts, ok := args["options"].(map[string]any); ok {
		if v, ok := opts[key]; ok && v != nil {
			return v, true
		}
	}
	v, ok := args[key]
	return v, ok && v != nil
}

func devinStringOption(args map[string]any, key string) string {
	v, ok := devinOption(args, key)
	if !ok {
		return ""
	}
	s, _ := v.(string)
	return strings.TrimSpace(s)
}

func devinListOption(args map[string]any, key string) ([]string, error) {
	v, ok := devinOption(args, key)
	if !ok {
		return nil, nil
	}
	list, _, err := stringListArg(map[string]any{key: v}, key)
	return list, err
}

func devinModeFor(model string) (string, error) {
	m := strings.ToLower(strings.TrimSpace(model))
	m = strings.TrimPrefix(m, "devin/")
	if m == "" || m == "default" {
		return "", nil
	}
	for _, mode := range devinModes {
		if m == mode {
			return mode, nil
		}
	}
	return "", fmt.Errorf("unknown Devin mode %q; use one of %s", model, strings.Join(devinModes, ", "))
}

func (b *devinBackend) devinSpawnRequest(args map[string]any, prompt, model, title, jobID string) (devinCreateRequest, error) {
	req := devinCreateRequest{Prompt: prompt, Title: title}
	mode, err := devinModeFor(model)
	if err != nil {
		return req, err
	}
	req.DevinMode = firstNonEmpty(mode, b.defaultMode)
	for key, dst := range map[string]*[]string{
		"repos": &req.Repos, "knowledge_ids": &req.KnowledgeIDs, "secret_ids": &req.SecretIDs,
		"attachment_urls": &req.AttachmentURLs, "tags": &req.Tags, "session_links": &req.SessionLinks,
	} {
		list, err := devinListOption(args, key)
		if err != nil {
			return req, err
		}
		*dst = list
	}
	req.Tags = append(req.Tags, "supervisor")
	if jobID != "" {
		req.Tags = append(req.Tags, "supervisor-job:"+jobID)
	}
	req.PlaybookID = devinStringOption(args, "playbook_id")
	req.ChildPlaybookID = devinStringOption(args, "child_playbook_id")
	req.Platform = devinStringOption(args, "platform")
	names, err := devinListOption(args, "secret_env")
	if err != nil {
		return req, err
	}
	for _, name := range names {
		val, ok := os.LookupEnv(name)
		if !ok || val == "" {
			return req, fmt.Errorf("secret_env %s is not set on the Supervisor host", name)
		}
		req.SessionSecrets = append(req.SessionSecrets, devinSecretInput{Key: name, Value: val, Sensitive: true})
	}
	if v, ok := devinOption(args, "max_acu_limit"); ok {
		n := getIntArg(map[string]any{"v": v}, "v", 0)
		if n <= 0 {
			return req, errors.New("max_acu_limit must be a positive integer")
		}
		req.MaxACULimit = &n
	} else if b.defaultACU > 0 {
		n := b.defaultACU
		req.MaxACULimit = &n
	}
	if v, ok := devinOption(args, "resumable"); ok {
		req.Resumable = getBoolArg(map[string]any{"v": v}, "v", false)
	}
	if v, ok := devinOption(args, "memory_enabled"); ok {
		enabled := getBoolArg(map[string]any{"v": v}, "v", true)
		req.MemoryEnabled = &enabled
	}
	if v, ok := devinOption(args, "structured_output_schema"); ok {
		raw, err := json.Marshal(v)
		if err != nil {
			return req, fmt.Errorf("structured_output_schema: %w", err)
		}
		req.StructuredOutputSchema = raw
	}
	return req, nil
}

func (r *devinRun) observe(s *devinSession) {
	r.Status = s.Status
	r.StatusDetail = s.StatusDetail
	r.ACUsConsumed = s.ACUsConsumed
	r.OnDemandUSD = s.OnDemandUsage
	r.PullRequests = append([]devinPullRequest(nil), s.PullRequests...)
	r.ChildSessions = append([]string(nil), s.ChildSessionIDs...)
	if s.URL != "" {
		r.URL = s.URL
	}
	if s.DevinMode != "" {
		r.Mode = s.DevinMode
	}
	if s.IsArchived {
		r.Archived = true
	}
}

func (r *devinRun) jobStatus() (string, string) {
	return devinJobState(&devinSession{Status: r.Status, StatusDetail: r.StatusDetail}, r.Canceled)
}

func (r *devinRun) report() string {
	start := 0
	for i, m := range r.Messages {
		if m.Source == "user" {
			start = i + 1
		}
	}
	var parts []string
	for _, m := range r.Messages[start:] {
		if m.Source == "devin" && strings.TrimSpace(m.Message) != "" {
			parts = append(parts, m.Message)
		}
	}
	return strings.Join(parts, "\n\n")
}

func (r *devinRun) snapshot() backendSnapshot {
	status, detail := r.jobStatus()
	fields := map[string]any{"url": r.URL, "devin_status": r.Status}
	if r.CredentialID != 0 {
		fields["credential_id"] = r.CredentialID
	}
	if r.Mode != "" {
		fields["devin_mode"] = r.Mode
	}
	if len(r.PullRequests) > 0 {
		fields["pull_requests"] = r.PullRequests
	}
	if len(r.ChildSessions) > 0 {
		fields["child_session_ids"] = r.ChildSessions
	}
	if r.Archived {
		fields["archived"] = true
	}
	usage := &backendUsage{Unit: "acu", Used: r.ACUsConsumed, Limit: float64(r.MaxACULimit), CostUSD: r.OnDemandUSD}
	model := ""
	if r.Mode != "" {
		model = "devin/" + r.Mode
	}
	return backendSnapshot{Status: status, Detail: detail, SessionID: r.SessionID, Model: model, Report: r.report(), Fields: fields, Usage: usage}
}

func decodeDevinRun(ctx context.Context, state json.RawMessage) (context.Context, *devinRun, error) {
	var run devinRun
	if err := json.Unmarshal(state, &run); err != nil || run.SessionID == "" {
		return ctx, nil, fmt.Errorf("devin: job state is unreadable")
	}
	return withOmpLogin(ctx, run.CredentialID), &run, nil
}

func (r *devinRun) encode() (json.RawMessage, backendSnapshot, error) {
	raw, err := json.Marshal(r)
	return raw, r.snapshot(), err
}

func (b *devinBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	ctx, credID, err := b.client.auth.omp.pin(ctx, spec.Options)
	if err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("devin: %w", err)
	}
	req, err := b.devinSpawnRequest(spec.Options, spec.Prompt, spec.Model, spec.Title, spec.JobID)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	s, err := b.client.createSession(ctx, req)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	run := &devinRun{SessionID: s.SessionID, Mode: req.DevinMode, CredentialID: credID}
	if req.MaxACULimit != nil {
		run.MaxACULimit = *req.MaxACULimit
	}
	run.observe(s)
	return run.encode()
}

func (b *devinBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if _, err := devinModeFor(spec.Model); err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx, credID, err := b.client.auth.omp.pin(ctx, spec.Options)
	if err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("devin: %w", err)
	}
	_, cursor, err := b.client.listMessages(ctx, sessionID, "")
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	s, err := b.client.sendMessage(ctx, sessionID, spec.Prompt)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	run := &devinRun{SessionID: sessionID, Cursor: cursor, CredentialID: credID}
	run.observe(s)
	run.Status, run.StatusDetail = "running", "working"
	return run.encode()
}

func (b *devinBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	ctx, run, err := decodeDevinRun(ctx, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	s, err := b.client.getSession(ctx, run.SessionID)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	msgs, cursor, err := b.client.listMessages(ctx, run.SessionID, run.Cursor)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	run.observe(s)
	run.Cursor = cursor
	run.Messages = append(run.Messages, msgs...)
	if extra := len(run.Messages) - devinMessageKeep; extra > 0 {
		run.Messages = append([]devinMessage(nil), run.Messages[extra:]...)
	}
	raw, snap, err := run.encode()
	return raw, snap, devinEvents(msgs), err
}

func (b *devinBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	ctx, run, err := decodeDevinRun(ctx, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if run.Canceled {
		return nil, backendSnapshot{}, errors.New("devin session was canceled; spawn a new job")
	}
	s, err := b.client.sendMessage(ctx, run.SessionID, message)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	run.observe(s)
	run.Status, run.StatusDetail = "running", "working"
	return run.encode()
}

func (b *devinBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	ctx, run, err := decodeDevinRun(ctx, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	extra := map[string]any{}
	s, err := b.client.getSession(ctx, run.SessionID)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	msgs, cursor, err := b.client.listMessages(ctx, run.SessionID, run.Cursor)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	run.observe(s)
	run.Cursor = cursor
	run.Messages = append(run.Messages, msgs...)
	if len(s.StructuredOutput) > 0 && string(s.StructuredOutput) != "null" {
		extra["structured_output"] = s.StructuredOutput
	}
	atts, err := b.client.attachments(ctx, run.SessionID)
	if err != nil && !devinIsNotFound(err) {
		return nil, backendSnapshot{}, nil, err
	}
	if len(atts) > 0 {
		extra["attachments"] = atts
	}
	raw, snap, err := run.encode()
	return raw, snap, extra, err
}

func (b *devinBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	ctx, run, err := decodeDevinRun(ctx, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if status, _ := run.jobStatus(); status == "running" {
		run.Canceled = true
	}
	s, err := b.client.terminate(ctx, run.SessionID)
	switch {
	case err == nil:
		run.observe(s)
		run.Archived = true
	case devinIsNotFound(err):
		run.Archived = true
	default:
		return nil, backendSnapshot{}, err
	}
	return run.encode()
}

func devinEvents(msgs []devinMessage) []backendEvent {
	out := make([]backendEvent, 0, len(msgs))
	for _, m := range msgs {
		role := "assistant"
		if m.Source == "user" {
			role = "user"
		}
		out = append(out, backendEvent{ID: m.EventID, Role: role, Text: m.Message, Time: devinTime(m.CreatedAt)})
	}
	return out
}

func devinTime(v int64) time.Time {
	if v > 1e12 {
		return time.UnixMilli(v).UTC()
	}
	return time.Unix(v, 0).UTC()
}

func (b *devinBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	if what == "accounts" && b.usesOmpLogin() {
		return b.client.auth.omp.accounts(ctx)
	}
	ctx, _, err := b.client.auth.omp.pin(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("devin: %w", err)
	}
	limit := getIntArg(args, "limit", 50)
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	query := strings.ToLower(getStringArg(args, "query", ""))
	q := url.Values{}
	var path string
	switch what {
	case "sessions":
		path = "/sessions"
		q.Set("is_archived", "false")
		if tag := getStringArg(args, "tag", ""); tag != "" {
			q.Set("tags", tag)
		}
	case "session":
		id := getStringArg(args, "session_id", "")
		if id == "" {
			return nil, errors.New("session_id is required")
		}
		s, err := b.client.getSession(ctx, id)
		if err != nil {
			return nil, err
		}
		msgs, _, err := b.client.listMessages(ctx, id, "")
		if err != nil {
			return nil, err
		}
		if len(msgs) > limit {
			msgs = msgs[len(msgs)-limit:]
		}
		return map[string]any{"session": s, "messages": msgs}, nil
	case "playbooks":
		path = "/playbooks"
	case "knowledge":
		path = "/knowledge/notes"
		if query != "" {
			q.Set("search", query)
		}
	case "secrets":
		path = "/secrets"
	case "snapshots":
		path = "/snapshot-setup/builds"
	case "blueprints":
		org, err := b.client.org(ctx)
		if err != nil {
			return nil, err
		}
		var out struct {
			Data []map[string]any `json:"data"`
		}
		if err := b.client.do(ctx, http.MethodGet, "/v3/organizations/"+url.PathEscape(org)+"/snapshot-setup/blueprints", nil, nil, &out); err != nil {
			return nil, err
		}
		return devinFilterItems(out.Data, query, limit), nil
	case "platform":
		org, err := b.client.org(ctx)
		if err != nil {
			return nil, err
		}
		var out map[string]any
		err = b.client.do(ctx, http.MethodGet, "/v3beta1/organizations/"+url.PathEscape(org)+"/default-platform", nil, nil, &out)
		return out, err
	default:
		return nil, fmt.Errorf("unknown Devin inventory %q; use one of %s", what, strings.Join(b.Inventories(), ", "))
	}
	items, err := b.client.listOrgItems(ctx, path, q, limit)
	if err != nil {
		return nil, err
	}
	return devinFilterItems(items, query, limit), nil
}

func devinFilterItems(items []map[string]any, query string, limit int) []map[string]any {
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if query != "" {
			raw, _ := json.Marshal(item)
			if !strings.Contains(strings.ToLower(string(raw)), query) {
				continue
			}
		}
		for _, key := range []string{"body", "value"} {
			if text, ok := item[key].(string); ok {
				if key == "value" {
					delete(item, key)
				} else if cut, truncated := headCut(text, 1000); truncated {
					item[key] = cut
				}
			}
		}
		out = append(out, item)
		if len(out) >= limit {
			break
		}
	}
	return out
}
