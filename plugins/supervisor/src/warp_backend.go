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

var warpVendor = keyedVendor{
	kind:        "warp",
	label:       "Warp",
	keyEnv:      "WARP_API_KEY",
	urlEnv:      "WARP_API_URL",
	intervalEnv: "WARP_POLL_INTERVAL",
	defaultURL:  "https://app.warp.dev/api/v1",
	interval:    10 * time.Second,
}

var warpInventories = []string{"sessions", "environments", "models"}

func init() {
	backendFactories["warp"] = newWarpBackend
}

type warpBackend struct {
	alias         string
	client        *cloudHTTP
	pollInterval  time.Duration
	defaultModel  string
	environmentID string
}

func newWarpBackend(alias string, options map[string]any) (agentBackend, error) {
	vendor := warpVendor
	if team := cloudSetting(options, "team_uid", "WARP_TEAM_UID"); team != "" {
		vendor.extra = http.Header{"X-Warp-Team-Uid": {team}}
	}
	client, interval, err := vendor.build(options)
	if err != nil || client == nil {
		return nil, err
	}
	return &warpBackend{
		alias:         alias,
		client:        client,
		pollInterval:  interval,
		defaultModel:  cloudSetting(options, "default_model", ""),
		environmentID: cloudSetting(options, "environment_id", "WARP_ENVIRONMENT_ID"),
	}, nil
}

func (b *warpBackend) Kind() string                { return warpVendor.kind }
func (b *warpBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *warpBackend) Inventories() []string       { return append([]string(nil), warpInventories...) }

func (b *warpBackend) Models() []string {
	out := []string{"default"}
	if b.defaultModel != "" {
		out = append(out, b.defaultModel)
	}
	return out
}

func (b *warpBackend) modelFor(model string) string {
	m := strings.TrimPrefix(strings.TrimSpace(model), warpVendor.kind+"/")
	if m == "" || m == "default" {
		return b.defaultModel
	}
	return m
}

type warpRunConfig struct {
	ModelID       string `json:"model_id,omitempty"`
	EnvironmentID string `json:"environment_id,omitempty"`
}

type warpCreateRequest struct {
	Prompt   string            `json:"prompt"`
	Title    string            `json:"title,omitempty"`
	Mode     string            `json:"mode,omitempty"`
	Skill    string            `json:"skill,omitempty"`
	Config   *warpRunConfig    `json:"config,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

type warpCreateResponse struct {
	RunID      string `json:"run_id"`
	State      string `json:"state"`
	TaskID     string `json:"task_id"`
	AtCapacity bool   `json:"at_capacity"`
}

type warpRunItem struct {
	RunID          string `json:"run_id"`
	State          string `json:"state"`
	Title          string `json:"title"`
	SessionLink    string `json:"session_link"`
	ConversationID string `json:"conversation_id"`
	StatusMessage  *struct {
		Message string `json:"message"`
	} `json:"status_message"`
	Artifacts []struct {
		ArtifactType string         `json:"artifact_type"`
		Data         map[string]any `json:"data"`
	} `json:"artifacts"`
	RequestUsage map[string]any `json:"request_usage"`
	AgentConfig  *struct {
		ModelID string `json:"model_id"`
	} `json:"agent_config"`
}

type warpStep struct {
	ID       string `json:"id"`
	Messages []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
	Steps []warpStep `json:"steps"`
}

type warpConversation struct {
	ConversationID string     `json:"conversation_id"`
	Steps          []warpStep `json:"steps"`
}

func (b *warpBackend) runPath(id string, rest ...string) string {
	p := "/agent/runs/" + url.PathEscape(id)
	for _, r := range rest {
		p += "/" + r
	}
	return p
}

func (b *warpBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	args := spec.Options
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("prompt is required")
	}
	req := warpCreateRequest{Prompt: spec.Prompt, Skill: cloudString(args, "skill")}
	if spec.Title != "" {
		req.Title = boundedMetadata(spec.Title, 100)
	}
	if mode := cloudString(args, "mode"); mode != "" {
		switch mode {
		case "normal", "plan", "orchestrate":
			req.Mode = mode
		default:
			return nil, backendSnapshot{}, fmt.Errorf("mode %q must be normal, plan or orchestrate", mode)
		}
	}
	cfg := warpRunConfig{ModelID: b.modelFor(spec.Model), EnvironmentID: firstNonEmpty(cloudString(args, "environment_id"), b.environmentID)}
	if cfg != (warpRunConfig{}) {
		req.Config = &cfg
	}
	if spec.JobID != "" {
		req.Metadata = map[string]string{"supervisor-job": spec.JobID}
	}
	var resp warpCreateResponse
	if err := b.client.do(ctx, http.MethodPost, "/agent/runs", nil, req, &resp); err != nil {
		return nil, backendSnapshot{}, err
	}
	if resp.RunID == "" {
		return nil, backendSnapshot{}, errors.New("warp: create run returned no run id")
	}
	r := &agentRun{ID: resp.RunID, Model: cfg.ModelID, State: resp.State}
	r.setRef("task_id", resp.TaskID)
	r.sent()
	if resp.AtCapacity {
		r.observe("running", "queued (team at capacity)")
	} else if resp.State != "" {
		r.observe("running", strings.ToLower(resp.State))
	}
	return r.encode(warpVendor.kind)
}

func (b *warpBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, backendSnapshot{}, errors.New("session_id (the Warp run id) is required")
	}
	r := &agentRun{ID: sessionID}
	var item warpRunItem
	if err := b.client.do(ctx, http.MethodGet, b.runPath(sessionID), nil, nil, &item); err != nil {
		return nil, backendSnapshot{}, err
	}
	b.observe(r, item)
	conv, err := b.conversation(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	walkWarpSteps(conv.Steps, func(id, _, _ string) { r.fresh(id) })
	if err := b.followUp(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(warpVendor.kind)
}

func (b *warpBackend) followUp(ctx context.Context, r *agentRun, message string) error {
	if strings.TrimSpace(message) == "" {
		return errors.New("message is empty")
	}
	var resp struct {
		FollowupID string `json:"followup_id"`
	}
	if err := b.client.do(ctx, http.MethodPost, b.runPath(r.ID, "followups"), nil, map[string]string{"message": message}, &resp); err != nil {
		return err
	}
	r.Canceled = false
	r.setRef("followup_id", resp.FollowupID)
	r.sent()
	if r.Refs != nil {
		delete(r.Refs, "sent_state")
	}
	r.setRef("sent_state", r.State)
	return nil
}

func (b *warpBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(warpVendor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	var item warpRunItem
	if err := b.client.do(ctx, http.MethodGet, b.runPath(r.ID), nil, nil, &item); err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	conv, err := b.conversation(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	now := time.Now()
	var events []backendEvent
	walkWarpSteps(conv.Steps, func(id, role, text string) {
		if !r.fresh(id) {
			return
		}
		if role == "assistant" {
			r.assistant(text)
		}
		events = append(events, backendEvent{ID: id, Role: role, Text: text, Time: now})
	})
	b.observe(r, item)
	raw, snap, err := r.encode(warpVendor.kind)
	return raw, snap, events, err
}

func (b *warpBackend) conversation(ctx context.Context, r *agentRun) (warpConversation, error) {
	var conv warpConversation
	if err := b.client.do(ctx, http.MethodGet, b.runPath(r.ID, "conversation"), nil, nil, &conv); err != nil {
		if cloudStatusIs(err, http.StatusNotFound) {
			return warpConversation{}, nil
		}
		return warpConversation{}, err
	}
	r.setRef("conversation_id", conv.ConversationID)
	return conv, nil
}

func walkWarpSteps(steps []warpStep, visit func(id, role, text string)) {
	for _, s := range steps {
		for i, m := range s.Messages {
			if m.Role != "user" && m.Role != "assistant" {
				continue
			}
			text := strings.TrimSpace(textBlocks(m.Content))
			if text == "" {
				continue
			}
			visit(fmt.Sprintf("%s/%d", s.ID, i), m.Role, text)
		}
		walkWarpSteps(s.Steps, visit)
	}
}

func (b *warpBackend) observe(r *agentRun, item warpRunItem) {
	if item.State != "" {
		r.State = item.State
	}
	if item.SessionLink != "" {
		r.URL = item.SessionLink
	}
	if item.AgentConfig != nil && item.AgentConfig.ModelID != "" {
		r.Model = item.AgentConfig.ModelID
	}
	r.setRef("conversation_id", item.ConversationID)
	for _, a := range item.Artifacts {
		if a.ArtifactType == "PULL_REQUEST" {
			r.addPR(stringField(a.Data, "url"))
		}
	}
	if item.RequestUsage != nil {
		inference, ok1 := numberField(item.RequestUsage, "inference_cost_usd")
		compute, ok2 := numberField(item.RequestUsage, "compute_cost_usd")
		if ok1 || ok2 {
			cost := inference + compute
			r.Usage = &backendUsage{Unit: "usd", Used: cost, CostUSD: &cost}
		}
	}
	state := strings.ToUpper(r.State)
	if sent := r.ref("sent_state"); sent != "" {
		if r.AwaitTurn && strings.EqualFold(sent, state) && !warpRunActive(state) {
			r.observe("running", "queued")
			return
		}
		delete(r.Refs, "sent_state")
	}
	message := ""
	if item.StatusMessage != nil {
		message = item.StatusMessage.Message
	}
	switch {
	case warpRunActive(state):
		r.observe("running", strings.ToLower(state))
	case state == "SUCCEEDED":
		r.observe("done", "succeeded")
	case state == "BLOCKED":
		r.observe("done", "blocked")
	case state == "FAILED" || state == "ERROR":
		r.observe("error", firstNonEmpty(message, strings.ToLower(state)))
	case state == "CANCELLED":
		r.Canceled = true
		r.observe("canceled", "cancelled")
	default:
		r.observe("running", strings.ToLower(state))
	}
}

func warpRunActive(state string) bool {
	switch state {
	case "QUEUED", "PENDING", "CLAIMED", "INPROGRESS", "":
		return true
	}
	return false
}

func (b *warpBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(warpVendor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.followUp(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(warpVendor.kind)
}

func (b *warpBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(warpVendor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	var raw map[string]any
	if err := b.client.do(ctx, http.MethodGet, b.runPath(r.ID), nil, nil, &raw); err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	var item warpRunItem
	if buf, err := json.Marshal(raw); err == nil {
		_ = json.Unmarshal(buf, &item)
	}
	b.observe(r, item)
	extras := map[string]any{}
	if r.URL != "" {
		extras["url"] = r.URL
	}
	if arts, ok := raw["artifacts"].([]any); ok && len(arts) > 0 {
		extras["artifacts"] = arts
	}
	next, snap, err := r.encode(warpVendor.kind)
	return next, snap, extras, err
}

func (b *warpBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(warpVendor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Status == "" || r.Status == "running" {
		err := b.client.do(ctx, http.MethodPost, b.runPath(r.ID, "cancel"), nil, map[string]any{}, nil)
		if err != nil && !cloudStatusIs(err, http.StatusNotFound, http.StatusConflict) {
			return nil, backendSnapshot{}, err
		}
		r.Canceled = true
		r.observe("canceled", "canceled")
	}
	return r.encode(warpVendor.kind)
}

func (b *warpBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	limit := cloudLimit(args, 20, 100)
	query := getStringArg(args, "query", "")
	var path string
	q := url.Values{}
	switch what {
	case "", "sessions":
		path = "/agent/runs"
		q.Set("limit", fmt.Sprint(limit))
	case "environments":
		path = "/agent/environments"
	case "models":
		path = "/agent/models"
	default:
		return nil, fmt.Errorf("unknown warp inventory %q; use one of %s", what, strings.Join(warpInventories, ", "))
	}
	var out any
	if err := b.client.do(ctx, http.MethodGet, path, q, nil, &out); err != nil {
		return nil, err
	}
	result := map[string]any{"items": cloudFilter(inventoryItemsOf(out, "runs", what), query, limit)}
	if m, ok := out.(map[string]any); ok && m["page_info"] != nil {
		result["page_info"] = m["page_info"]
	}
	return result, nil
}

func inventoryItemsOf(resp any, keys ...string) []map[string]any {
	list, _ := resp.([]any)
	out, _ := resp.(map[string]any)
	for _, k := range keys {
		if list != nil {
			break
		}
		if l, ok := out[k].([]any); ok {
			list = l
		}
	}
	if list == nil {
		for _, k := range []string{"items", "data"} {
			if l, ok := out[k].([]any); ok {
				list = l
				break
			}
		}
	}
	items := make([]map[string]any, 0, len(list))
	for _, it := range list {
		if m, ok := it.(map[string]any); ok {
			items = append(items, m)
		}
	}
	return items
}
