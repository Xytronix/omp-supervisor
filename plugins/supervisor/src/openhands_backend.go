package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const openhandsKind = "openhands"

var openhandsVendor = keyedVendor{
	kind:        openhandsKind,
	label:       "OpenHands Cloud API",
	keyEnv:      "OPENHANDS_API_KEY",
	urlEnv:      "OPENHANDS_API_URL",
	intervalEnv: "OPENHANDS_POLL_INTERVAL",
	defaultURL:  "https://app.all-hands.dev",
	interval:    15 * time.Second,
}

var openhandsInventories = []string{"sessions", "sandboxes"}

const openhandsTurnRef = "_turn"

func init() {
	backendFactories[openhandsKind] = newOpenHandsBackend
}

type openhandsBackend struct {
	client       *cloudHTTP
	pollInterval time.Duration
	base         string
}

func newOpenHandsBackend(_ string, options map[string]any) (agentBackend, error) {
	client, interval, err := openhandsVendor.build(options)
	if client == nil || err != nil {
		return nil, err
	}
	base := firstNonEmpty(cloudSetting(options, "base_url", openhandsVendor.urlEnv), openhandsVendor.defaultURL)
	return &openhandsBackend{client: client, pollInterval: interval, base: strings.TrimSuffix(base, "/")}, nil
}

func (b *openhandsBackend) Kind() string                { return openhandsKind }
func (b *openhandsBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *openhandsBackend) Models() []string            { return []string{"default"} }
func (b *openhandsBackend) Inventories() []string {
	return append([]string(nil), openhandsInventories...)
}

type openhandsStartTask struct {
	ID                string `json:"id"`
	Status            string `json:"status"`
	Detail            string `json:"detail"`
	AppConversationID string `json:"app_conversation_id"`
	SandboxID         string `json:"sandbox_id"`
}

type openhandsConversation struct {
	ID              string         `json:"id"`
	SandboxID       string         `json:"sandbox_id"`
	SandboxStatus   string         `json:"sandbox_status"`
	ExecutionStatus string         `json:"execution_status"`
	ConversationURL string         `json:"conversation_ui_url"`
	AccumulatedCost *float64       `json:"accumulated_cost"`
	Metrics         map[string]any `json:"metrics"`
}

type openhandsEvent struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Timestamp  string `json:"timestamp"`
	Source     string `json:"source"`
	LLMMessage *struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"llm_message"`
	Action *struct {
		Kind    string `json:"kind"`
		Message string `json:"message"`
	} `json:"action"`
}

func openhandsMessage(text string) map[string]any {
	return map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": text}}, "run": true}
}

func openhandsList[T any](raw json.RawMessage) ([]T, error) {
	var list []T
	if err := json.Unmarshal(raw, &list); err == nil {
		return list, nil
	}
	var wrapped struct {
		Items []T `json:"items"`
	}
	if err := json.Unmarshal(raw, &wrapped); err != nil {
		return nil, fmt.Errorf("openhands: unexpected list response: %w", err)
	}
	return wrapped.Items, nil
}

func openhandsTime(v string) time.Time {
	if t := cloudTime(v); !t.IsZero() {
		return t
	}
	if t, err := time.Parse("2006-01-02T15:04:05.999999999", v); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

func (b *openhandsBackend) conversationID(r *agentRun) string { return r.ref("conversation_id") }

func (b *openhandsBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("openhands: prompt is required")
	}
	if m := strings.TrimPrefix(strings.TrimSpace(spec.Model), openhandsKind+"/"); m != "" && m != "default" {
		return nil, backendSnapshot{}, fmt.Errorf("openhands: model %q is not selectable; the OpenHands account settings pick the model", spec.Model)
	}
	args := spec.Options
	repo, err := repoOption(args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	req := map[string]any{"initial_message": openhandsMessage(spec.Prompt)}
	if repo != "" {
		req["selected_repository"] = repo
	}
	if branch := cloudString(args, "branch"); branch != "" {
		req["selected_branch"] = branch
	}
	if spec.Title != "" {
		req["title"] = spec.Title
	}
	var task openhandsStartTask
	if err := b.client.do(ctx, http.MethodPost, "/api/v1/app-conversations", nil, req, &task); err != nil {
		return nil, backendSnapshot{}, err
	}
	r := &agentRun{ID: firstNonEmpty(task.AppConversationID, task.ID)}
	if r.ID == "" {
		return nil, backendSnapshot{}, errors.New("openhands: create conversation returned no id")
	}
	r.setRef("start_task_id", task.ID)
	r.sent()
	b.observeStartTask(r, task)
	return r.encode(openhandsKind)
}

func (b *openhandsBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, backendSnapshot{}, errors.New("openhands: sessionId (conversation id) is required")
	}
	r := &agentRun{ID: sessionID}
	r.setRef("conversation_id", sessionID)
	if err := b.refreshConversation(ctx, r); err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.skipHistory(ctx, r); err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.send(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(openhandsKind)
}

func (b *openhandsBackend) observeStartTask(r *agentRun, task openhandsStartTask) {
	r.State = task.Status
	r.setRef("sandbox_id", task.SandboxID)
	switch task.Status {
	case "READY":
		r.observe("running", "ready")
	case "ERROR":
		r.AwaitTurn = false
		r.observe("error", firstNonEmpty(boundedMetadata(task.Detail, 300), "start task failed"))
	case "":
		r.observe("running", "queued")
	default:
		r.observe("running", strings.ToLower(task.Status))
	}
	if cid := task.AppConversationID; cid != "" && r.ref("conversation_id") == "" {
		r.ID = cid
		r.setRef("conversation_id", cid)
	}
}

func (b *openhandsBackend) pollStartTask(ctx context.Context, r *agentRun) error {
	id := r.ref("start_task_id")
	if id == "" {
		return errors.New("openhands: job state has neither a start task nor a conversation")
	}
	var raw json.RawMessage
	if err := b.client.do(ctx, http.MethodGet, "/api/v1/app-conversations/start-tasks", url.Values{"ids": {id}}, nil, &raw); err != nil {
		return err
	}
	tasks, err := openhandsList[*openhandsStartTask](raw)
	if err != nil {
		return err
	}
	for _, t := range tasks {
		if t != nil && t.ID == id {
			b.observeStartTask(r, *t)
			return nil
		}
	}
	return nil
}

func openhandsJobState(c *openhandsConversation) (string, string) {
	switch c.SandboxStatus {
	case "ERROR", "MISSING":
		return "error", "sandbox_" + strings.ToLower(c.SandboxStatus)
	}
	switch c.ExecutionStatus {
	case "finished":
		return "done", "finished"
	case "waiting_for_confirmation":
		return "done", "waiting_for_confirmation"
	case "error", "stuck":
		return "error", c.ExecutionStatus
	case "":
		return "running", firstNonEmpty(strings.ToLower(c.SandboxStatus), "queued")
	}
	return "running", c.ExecutionStatus
}

func (b *openhandsBackend) observeConversation(r *agentRun, c *openhandsConversation) {
	cid := b.conversationID(r)
	r.State = c.ExecutionStatus
	r.setRef("sandbox_id", c.SandboxID)
	r.URL = firstNonEmpty(c.ConversationURL, b.base+"/conversations/"+url.PathEscape(cid))
	cost, ok := 0.0, false
	if c.AccumulatedCost != nil {
		cost, ok = *c.AccumulatedCost, true
	} else if c.Metrics != nil {
		cost, ok = numberField(c.Metrics, "accumulated_cost")
	}
	if ok {
		usd := cost
		r.Usage = &backendUsage{Unit: "usd", Used: cost, CostUSD: &usd}
	}
	status, detail := openhandsJobState(c)
	if c.ExecutionStatus == "running" {
		r.setRef(openhandsTurnRef, "started")
	}
	if status == "done" && r.AwaitTurn && r.ref(openhandsTurnRef) == "" {
		r.observe("running", "queued")
		return
	}
	if status != "running" {
		r.AwaitTurn = false
	}
	r.observe(status, detail)
}

func (b *openhandsBackend) refreshConversation(ctx context.Context, r *agentRun) error {
	cid := b.conversationID(r)
	var raw json.RawMessage
	if err := b.client.do(ctx, http.MethodGet, "/api/v1/app-conversations", url.Values{"ids": {cid}}, nil, &raw); err != nil {
		return err
	}
	list, err := openhandsList[*openhandsConversation](raw)
	if err != nil {
		return err
	}
	for _, c := range list {
		if c != nil && (c.ID == cid || c.ID == "") {
			b.observeConversation(r, c)
			return nil
		}
	}
	return fmt.Errorf("openhands: conversation %s was not found", cid)
}

func (b *openhandsBackend) events(ctx context.Context, r *agentRun) ([]openhandsEvent, error) {
	var out []openhandsEvent
	path := "/api/v1/conversation/" + url.PathEscape(b.conversationID(r)) + "/events/search"
	for range 20 {
		q := url.Values{"limit": {"100"}}
		if r.Cursor != "" {
			q.Set("page_id", r.Cursor)
		}
		var resp struct {
			Items      []openhandsEvent `json:"items"`
			NextPageID string           `json:"next_page_id"`
		}
		if err := b.client.do(ctx, http.MethodGet, path, q, nil, &resp); err != nil {
			if cloudStatusIs(err, http.StatusNotFound) {
				return out, nil
			}
			return out, err
		}
		out = append(out, resp.Items...)
		if resp.NextPageID == "" || resp.NextPageID == r.Cursor {
			break
		}
		r.Cursor = resp.NextPageID
	}
	return out, nil
}

func openhandsEventText(e openhandsEvent) (string, string, bool) {
	switch e.Kind {
	case "MessageEvent":
		if e.LLMMessage == nil {
			return "", "", false
		}
		text := strings.TrimSpace(textBlocks(e.LLMMessage.Content))
		if text == "" {
			return "", "", false
		}
		switch e.Source {
		case "agent":
			return "assistant", text, true
		case "user":
			return "user", text, true
		}
	case "ActionEvent":
		if e.Action != nil && e.Action.Kind == "FinishAction" {
			if text := strings.TrimSpace(e.Action.Message); text != "" {
				return "assistant", text, true
			}
		}
	}
	return "", "", false
}

func (b *openhandsBackend) skipHistory(ctx context.Context, r *agentRun) error {
	evs, err := b.events(ctx, r)
	if err != nil {
		return err
	}
	for _, e := range evs {
		if _, _, ok := openhandsEventText(e); ok {
			r.fresh(e.ID)
		}
	}
	return nil
}

func (b *openhandsBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(openhandsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	if r.Canceled {
		raw, snap, err := r.encode(openhandsKind)
		return raw, snap, nil, err
	}
	if b.conversationID(r) == "" {
		if err := b.pollStartTask(ctx, r); err != nil {
			return nil, backendSnapshot{}, nil, err
		}
		if b.conversationID(r) == "" {
			raw, snap, err := r.encode(openhandsKind)
			return raw, snap, nil, err
		}
	}
	evs, err := b.events(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	var events []backendEvent
	for _, e := range evs {
		role, text, ok := openhandsEventText(e)
		if !ok || !r.fresh(e.ID) {
			continue
		}
		if role == "assistant" {
			r.assistant(text)
		}
		events = append(events, backendEvent{ID: e.ID, Role: role, Text: text, Time: openhandsTime(e.Timestamp)})
	}
	if err := b.refreshConversation(ctx, r); err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	raw, snap, err := r.encode(openhandsKind)
	return raw, snap, events, err
}

func (b *openhandsBackend) send(ctx context.Context, r *agentRun, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("openhands: message is empty")
	}
	var out struct {
		Success       *bool  `json:"success"`
		SandboxStatus string `json:"sandbox_status"`
	}
	path := "/api/v1/app-conversations/" + url.PathEscape(b.conversationID(r)) + "/send-message"
	if err := b.client.do(ctx, http.MethodPost, path, nil, openhandsMessage(text), &out); err != nil {
		return err
	}
	if out.Success != nil && !*out.Success {
		return fmt.Errorf("openhands: the conversation did not accept the message (sandbox %s)", firstNonEmpty(strings.ToLower(out.SandboxStatus), "unknown"))
	}
	delete(r.Refs, openhandsTurnRef)
	r.sent()
	return nil
}

func (b *openhandsBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(openhandsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Canceled {
		return nil, backendSnapshot{}, errors.New("openhands: the job was canceled; spawn with sessionId set to the conversation id to continue it")
	}
	if b.conversationID(r) == "" {
		if err := b.pollStartTask(ctx, r); err != nil {
			return nil, backendSnapshot{}, err
		}
		if b.conversationID(r) == "" {
			return nil, backendSnapshot{}, errors.New("openhands: the conversation is still starting; steer again once it is ready")
		}
	}
	if err := b.send(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(openhandsKind)
}

func (b *openhandsBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(openhandsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	extra := map[string]any{}
	if cid := b.conversationID(r); cid != "" {
		if !r.Canceled {
			if err := b.refreshConversation(ctx, r); err != nil {
				return nil, backendSnapshot{}, nil, err
			}
		}
		var changes json.RawMessage
		err := b.client.do(ctx, http.MethodGet, "/api/v1/app-conversations/"+url.PathEscape(cid)+"/git/changes", nil, nil, &changes)
		switch {
		case err == nil && len(changes) > 0:
			extra["git_changes"] = changes
		case err != nil && !cloudStatusIs(err, http.StatusNotFound):
			return nil, backendSnapshot{}, nil, err
		}
	}
	raw, snap, err := r.encode(openhandsKind)
	return raw, snap, extra, err
}

func (b *openhandsBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(openhandsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Canceled {
		return r.encode(openhandsKind)
	}
	if r.ref("sandbox_id") == "" && b.conversationID(r) != "" {
		if err := b.refreshConversation(ctx, r); err != nil && !cloudStatusIs(err, http.StatusNotFound) {
			return nil, backendSnapshot{}, err
		}
	}
	detail := "untracked"
	if sandbox := r.ref("sandbox_id"); sandbox != "" {
		if err := b.client.do(ctx, http.MethodPost, "/api/v1/sandboxes/"+url.PathEscape(sandbox)+"/pause", nil, nil, nil); err != nil && !cloudStatusIs(err, http.StatusNotFound) {
			return nil, backendSnapshot{}, err
		}
		detail = "paused"
	}
	r.Canceled = true
	r.AwaitTurn = false
	r.observe("canceled", detail)
	return r.encode(openhandsKind)
}

func (b *openhandsBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	limit := cloudLimit(args, 20, 100)
	query := getStringArg(args, "query", "")
	var path string
	switch what {
	case "sessions":
		path = "/api/v1/app-conversations/search"
	case "sandboxes":
		path = "/api/v1/sandboxes/search"
	default:
		return nil, fmt.Errorf("unknown openhands inventory %q; use one of %s", what, strings.Join(openhandsInventories, ", "))
	}
	q := url.Values{"limit": {fmt.Sprint(limit)}}
	if page := getStringArg(args, "page_id", ""); page != "" {
		q.Set("page_id", page)
	}
	var out map[string]any
	if err := b.client.do(ctx, http.MethodGet, path, q, nil, &out); err != nil {
		return nil, err
	}
	var items []map[string]any
	if list, ok := out["items"].([]any); ok {
		for _, it := range list {
			if m, ok := it.(map[string]any); ok {
				items = append(items, m)
			}
		}
	}
	result := map[string]any{what: cloudFilter(items, query, limit)}
	if next := stringField(out, "next_page_id"); next != "" {
		result["next_page_id"] = next
	}
	return result, nil
}
