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

var ampVendor = keyedVendor{
	kind:        "amp",
	label:       "Amp",
	keyEnv:      "AMP_API_KEY",
	urlEnv:      "AMP_API_URL",
	intervalEnv: "AMP_POLL_INTERVAL",
	defaultURL:  "https://ampcode.com/api/v2",
	interval:    10 * time.Second,
}

var ampInventories = []string{"sessions", "projects"}

const ampMessagePages = 20

func init() {
	backendFactories["amp"] = newAmpBackend
}

type ampBackend struct {
	alias        string
	client       *cloudHTTP
	pollInterval time.Duration
	project      string
	agentMode    string
	orbSize      string
	orbProvider  string
	orbSandbox   any
}

func newAmpBackend(alias string, options map[string]any) (agentBackend, error) {
	client, interval, err := ampVendor.build(options)
	if err != nil || client == nil {
		return nil, err
	}
	b := &ampBackend{
		alias:        alias,
		client:       client,
		pollInterval: interval,
		project:      cloudSetting(options, "project", "AMP_PROJECT"),
		agentMode:    cloudSetting(options, "agent_mode", ""),
		orbSize:      cloudSetting(options, "orb_size", ""),
		orbProvider:  cloudSetting(options, "orb_provider", ""),
	}
	if v, ok := options["orb_sandbox"]; ok && v != nil {
		b.orbSandbox = v
	}
	return b, nil
}

func (b *ampBackend) Kind() string                { return ampVendor.kind }
func (b *ampBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *ampBackend) Inventories() []string       { return append([]string(nil), ampInventories...) }

func (b *ampBackend) Models() []string {
	out := []string{"default"}
	if b.agentMode != "" {
		out = append(out, b.agentMode)
	}
	return out
}

func (b *ampBackend) Capabilities() backendCaps {
	return backendCaps{Steer: true, Resume: true, Cancel: false, Events: true}
}

type ampCreateRequest struct {
	Project     string   `json:"project,omitempty"`
	Message     string   `json:"message"`
	AgentMode   string   `json:"agentMode,omitempty"`
	Title       string   `json:"title,omitempty"`
	Labels      []string `json:"labels,omitempty"`
	OrbProvider string   `json:"orbProvider,omitempty"`
	OrbSize     string   `json:"orbSize,omitempty"`
	OrbSandbox  any      `json:"orbSandbox,omitempty"`
	SpaceID     string   `json:"spaceID,omitempty"`
}

type ampThread struct {
	ID         string `json:"id"`
	Title      string `json:"title"`
	URL        string `json:"url"`
	AgentMode  string `json:"agentMode"`
	Archived   bool   `json:"archived"`
	AgentState *struct {
		State string `json:"state"`
	} `json:"agentState"`
}

func (b *ampBackend) threadPath(id string, rest ...string) string {
	p := "/threads/" + url.PathEscape(id)
	for _, r := range rest {
		p += "/" + r
	}
	return p
}

func (b *ampBackend) createRequest(spec backendSpawnSpec) (ampCreateRequest, error) {
	args := spec.Options
	if strings.TrimSpace(spec.Prompt) == "" {
		return ampCreateRequest{}, errors.New("prompt is required")
	}
	mode := cloudString(args, "agent_mode")
	if mode == "" {
		if m := strings.TrimPrefix(strings.TrimSpace(spec.Model), ampVendor.kind+"/"); m != "default" {
			mode = m
		}
	}
	req := ampCreateRequest{
		Project:     firstNonEmpty(cloudString(args, "project"), b.project),
		Message:     spec.Prompt,
		AgentMode:   firstNonEmpty(mode, b.agentMode),
		Labels:      []string{"supervisor"},
		OrbProvider: firstNonEmpty(cloudString(args, "orb_provider"), b.orbProvider),
		OrbSize:     firstNonEmpty(cloudString(args, "orb_size"), b.orbSize),
		OrbSandbox:  b.orbSandbox,
		SpaceID:     cloudString(args, "space_id"),
	}
	if spec.Title != "" {
		req.Title = boundedMetadata(spec.Title, 100)
	}
	if v, ok := cloudOption(args, "orb_sandbox"); ok {
		req.OrbSandbox = v
	}
	if _, ok := cloudOption(args, "labels"); ok {
		labels, err := devinListOption(args, "labels")
		if err != nil {
			return req, err
		}
		req.Labels = labels
	}
	return req, nil
}

func (b *ampBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	req, err := b.createRequest(spec)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	var resp struct {
		Thread ampThread `json:"thread"`
	}
	if err := b.client.do(ctx, http.MethodPost, "/threads", nil, req, &resp); err != nil {
		return nil, backendSnapshot{}, err
	}
	if resp.Thread.ID == "" {
		return nil, backendSnapshot{}, errors.New("amp: create thread returned no thread id")
	}
	r := &agentRun{ID: resp.Thread.ID, URL: resp.Thread.URL, Model: firstNonEmpty(resp.Thread.AgentMode, req.AgentMode)}
	r.sent()
	return r.encode(ampVendor.kind)
}

func (b *ampBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, backendSnapshot{}, errors.New("session_id (the Amp thread id) is required")
	}
	r := &agentRun{ID: sessionID}
	thread, err := b.metadata(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	b.observe(r, thread)
	if err := b.messages(ctx, r, func(string, string, string, time.Time) {}); err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.post(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(ampVendor.kind)
}

func (b *ampBackend) metadata(ctx context.Context, r *agentRun) (ampThread, error) {
	var thread ampThread
	if err := b.client.do(ctx, http.MethodGet, b.threadPath(r.ID, "metadata"), nil, nil, &thread); err != nil {
		return ampThread{}, err
	}
	return thread, nil
}

func (b *ampBackend) messages(ctx context.Context, r *agentRun, visit func(id, role, text string, at time.Time)) error {
	for range ampMessagePages {
		q := url.Values{}
		q.Set("limit", "50")
		if r.Cursor != "" {
			q.Set("cursor", r.Cursor)
		}
		var resp struct {
			Messages   []map[string]any `json:"messages"`
			NextCursor string           `json:"nextCursor"`
		}
		if err := b.client.do(ctx, http.MethodGet, b.threadPath(r.ID, "messages"), q, nil, &resp); err != nil {
			return err
		}
		for _, m := range resp.Messages {
			id := firstNonEmpty(stringField(m, "messageID"), stringField(m, "id"))
			role := firstNonEmpty(stringField(m, "role"), stringField(m, "type"))
			if role != "user" && role != "assistant" {
				continue
			}
			text := strings.TrimSpace(textBlocks(m["content"]))
			if text == "" || !r.fresh(id) {
				continue
			}
			at := cloudTime(m["createdAt"])
			if at.IsZero() {
				at = time.Now()
			}
			visit(id, role, text, at)
		}
		if resp.NextCursor == "" || resp.NextCursor == r.Cursor {
			return nil
		}
		r.Cursor = resp.NextCursor
	}
	return nil
}

func (b *ampBackend) post(ctx context.Context, r *agentRun, message string) error {
	if strings.TrimSpace(message) == "" {
		return errors.New("message is empty")
	}
	body := map[string]any{"message": message}
	if r.State == "working" {
		body["steer"] = true
	}
	var resp struct {
		MessageID string `json:"messageID"`
	}
	if err := b.client.do(ctx, http.MethodPost, b.threadPath(r.ID, "messages"), nil, body, &resp); err != nil {
		return err
	}
	r.Canceled = false
	r.setRef("message_id", resp.MessageID)
	r.sent()
	return nil
}

func (b *ampBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(ampVendor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	thread, err := b.metadata(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	var events []backendEvent
	err = b.messages(ctx, r, func(id, role, text string, at time.Time) {
		if role == "assistant" {
			r.assistant(text)
		}
		events = append(events, backendEvent{ID: id, Role: role, Text: text, Time: at})
	})
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	b.observe(r, thread)
	raw, snap, err := r.encode(ampVendor.kind)
	return raw, snap, events, err
}

func (b *ampBackend) observe(r *agentRun, thread ampThread) {
	if thread.URL != "" {
		r.URL = thread.URL
	}
	if thread.AgentMode != "" {
		r.Model = thread.AgentMode
	}
	if thread.Archived {
		r.setRef("archived", "true")
	}
	if thread.AgentState != nil && thread.AgentState.State != "" {
		r.State = thread.AgentState.State
	}
	switch r.State {
	case "idle":
		if r.AwaitTurn {
			r.observe("running", "queued")
		} else {
			r.observe("done", "idle")
		}
	case "awaiting_approval":
		r.observe("done", "awaiting_approval")
	case "error":
		r.observe("error", "error")
	case "working":
		r.observe("running", "working")
	default:
		r.observe("running", firstNonEmpty(r.State, "working"))
	}
}

func (b *ampBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(ampVendor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.post(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(ampVendor.kind)
}

func (b *ampBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(ampVendor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	thread, err := b.metadata(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	b.observe(r, thread)
	extras := map[string]any{}
	if r.URL != "" {
		extras["url"] = r.URL
	}
	var usage json.RawMessage
	if err := b.client.do(ctx, http.MethodGet, b.threadPath(r.ID, "usage"), nil, nil, &usage); err == nil && len(usage) > 0 {
		extras["usage"] = usage
	}
	raw, snap, err := r.encode(ampVendor.kind)
	return raw, snap, extras, err
}

func (b *ampBackend) Cancel(_ context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(ampVendor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Status == "" || r.Status == "running" {
		r.Canceled = true
		r.observe("canceled", "stopped tracking; the Amp thread is not stopped (the API cannot stop threads)")
	}
	return r.encode(ampVendor.kind)
}

func (b *ampBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	limit := cloudLimit(args, 20, 100)
	query := getStringArg(args, "query", "")
	var path string
	q := url.Values{}
	switch what {
	case "", "sessions":
		path = "/threads"
		q.Set("limit", fmt.Sprint(limit))
	case "projects":
		path = "/workspace/projects"
	default:
		return nil, fmt.Errorf("unknown amp inventory %q; use one of %s", what, strings.Join(ampInventories, ", "))
	}
	var out any
	if err := b.client.do(ctx, http.MethodGet, path, q, nil, &out); err != nil {
		return nil, err
	}
	result := map[string]any{"items": cloudFilter(inventoryItemsOf(out, "threads", what), query, limit)}
	if m, ok := out.(map[string]any); ok && m["nextCursor"] != nil {
		result["next_cursor"] = m["nextCursor"]
	}
	return result, nil
}
