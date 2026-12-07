package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const onaKind = "ona"

var onaVendor = keyedVendor{
	kind:        onaKind,
	label:       "Ona API",
	keyEnv:      "ONA_API_KEY",
	urlEnv:      "ONA_API_URL",
	intervalEnv: "ONA_POLL_INTERVAL",
	defaultURL:  "https://app.ona.com/api",
	interval:    15 * time.Second,
}

var onaInventories = []string{"sessions"}

const (
	onaTurnRef     = "_turn"
	onaActivityRef = "_activity"
)

func init() {
	backendFactories[onaKind] = newOnaBackend
}

type onaBackend struct {
	client       *cloudHTTP
	pollInterval time.Duration
	agentID      string
	projectID    string
}

func newOnaBackend(_ string, options map[string]any) (agentBackend, error) {
	client, interval, err := onaVendor.build(options)
	if client == nil || err != nil {
		return nil, err
	}
	return &onaBackend{
		client:       client,
		pollInterval: interval,
		agentID:      cloudSetting(options, "agent_id", "ONA_AGENT_ID"),
		projectID:    cloudSetting(options, "project_id", "ONA_PROJECT_ID"),
	}, nil
}

func (b *onaBackend) Kind() string                { return onaKind }
func (b *onaBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *onaBackend) Models() []string            { return []string{"default"} }
func (b *onaBackend) Inventories() []string       { return append([]string(nil), onaInventories...) }

type onaCount int64

func (c *onaCount) UnmarshalJSON(data []byte) error {
	s := strings.Trim(strings.TrimSpace(string(data)), `"`)
	if s == "" || s == "null" {
		*c = 0
		return nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("ona: counter %q: %w", s, err)
	}
	*c = onaCount(n)
	return nil
}

type onaExecution struct {
	ID     string `json:"id"`
	Status struct {
		Phase            string         `json:"phase"`
		FailureMessage   string         `json:"failureMessage"`
		CurrentActivity  string         `json:"currentActivity"`
		Judgement        string         `json:"judgement"`
		ConversationURL  string         `json:"conversationUrl"`
		Outputs          map[string]any `json:"outputs"`
		InputTokensUsed  onaCount       `json:"inputTokensUsed"`
		OutputTokensUsed onaCount       `json:"outputTokensUsed"`
		SupportedModel   string         `json:"supportedModel"`
		StatusVersion    onaCount       `json:"statusVersion"`
	} `json:"status"`
}

func (b *onaBackend) call(ctx context.Context, method string, body, out any) error {
	return b.client.do(ctx, http.MethodPost, "/gitpod.v1.AgentService/"+method, nil, body, out)
}

func (b *onaBackend) onaCodeContext(args map[string]any) (map[string]any, error) {
	repo, err := repoOption(args)
	if err != nil {
		return nil, err
	}
	var set []map[string]any
	if v := cloudString(args, "project_id"); v != "" {
		set = append(set, map[string]any{"projectId": v})
	}
	if v := cloudString(args, "environment_id"); v != "" {
		set = append(set, map[string]any{"environmentId": v})
	}
	if v := cloudString(args, "context_url"); v != "" {
		set = append(set, map[string]any{"contextUrl": map[string]any{"url": v}})
	}
	if repo != "" {
		set = append(set, map[string]any{"contextUrl": map[string]any{"url": "https://github.com/" + repo}})
	}
	switch {
	case len(set) > 1:
		return nil, errors.New("ona: set only one of project_id, environment_id, context_url or repo")
	case len(set) == 1:
		return set[0], nil
	case b.projectID != "":
		return map[string]any{"projectId": b.projectID}, nil
	}
	return nil, errors.New("ona: set project_id, environment_id, context_url or repo (or the project_id machine option)")
}

func (b *onaBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("ona: prompt is required")
	}
	if m := strings.TrimPrefix(strings.TrimSpace(spec.Model), onaKind+"/"); m != "" && m != "default" {
		return nil, backendSnapshot{}, fmt.Errorf("ona: model %q is not selectable; the Ona agent picks its model", spec.Model)
	}
	args := spec.Options
	codeContext, err := b.onaCodeContext(args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	req := map[string]any{"codeContext": codeContext}
	if b.agentID != "" {
		req["agentId"] = b.agentID
	}
	if spec.Title != "" {
		req["name"] = boundedMetadata(spec.Title, 100)
	}
	switch mode := strings.ToLower(cloudString(args, "mode")); mode {
	case "":
	case "execution":
		req["mode"] = "AGENT_MODE_EXECUTION"
	case "planning":
		req["mode"] = "AGENT_MODE_PLANNING"
	default:
		return nil, backendSnapshot{}, fmt.Errorf("ona: mode %q must be execution or planning", mode)
	}
	var out struct {
		AgentExecutionID string `json:"agentExecutionId"`
	}
	if err := b.call(ctx, "StartAgent", req, &out); err != nil {
		return nil, backendSnapshot{}, err
	}
	if out.AgentExecutionID == "" {
		return nil, backendSnapshot{}, errors.New("ona: StartAgent returned no agentExecutionId")
	}
	r := &agentRun{ID: out.AgentExecutionID}
	if err := b.send(ctx, r, spec.Prompt); err != nil {
		_ = b.call(ctx, "StopAgentExecution", map[string]any{"agentExecutionId": r.ID}, nil)
		return nil, backendSnapshot{}, err
	}
	return r.encode(onaKind)
}

func (b *onaBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, backendSnapshot{}, errors.New("ona: sessionId (agent execution id) is required")
	}
	r := &agentRun{ID: sessionID}
	e, err := b.get(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, err
	}

	r.setRef(onaActivityRef, strings.TrimSpace(e.Status.CurrentActivity))
	if j := strings.TrimSpace(e.Status.Judgement); j != "" {
		r.fresh("judgement:" + onaTextHash(j))
	}
	b.observe(r, e)
	if err := b.send(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(onaKind)
}

func (b *onaBackend) send(ctx context.Context, r *agentRun, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("ona: message is empty")
	}
	req := map[string]any{
		"agentExecutionId": r.ID,
		"userInput":        map[string]any{"inputs": []any{map[string]any{"text": map[string]any{"content": text}}}},
	}
	if err := b.call(ctx, "SendToAgentExecution", req, nil); err != nil {
		return err
	}
	delete(r.Refs, onaTurnRef)
	r.sent()
	return nil
}

func (b *onaBackend) get(ctx context.Context, r *agentRun) (*onaExecution, error) {
	var out struct {
		AgentExecution *onaExecution `json:"agentExecution"`
	}
	if err := b.call(ctx, "GetAgentExecution", map[string]any{"agentExecutionId": r.ID}, &out); err != nil {
		return nil, err
	}
	if out.AgentExecution == nil {
		return nil, fmt.Errorf("ona: agent execution %s returned no data", r.ID)
	}
	return out.AgentExecution, nil
}

func onaTextHash(text string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(text))
	return fmt.Sprintf("%x", h.Sum64())
}

func (b *onaBackend) observe(r *agentRun, e *onaExecution) {
	s := e.Status
	r.State = s.Phase
	if s.ConversationURL != "" {
		r.URL = s.ConversationURL
	}
	if m := strings.ToLower(strings.TrimSpace(s.SupportedModel)); m != "" {
		r.Model = m
	}
	if used := float64(s.InputTokensUsed) + float64(s.OutputTokensUsed); used > 0 {
		r.Usage = &backendUsage{Unit: "tokens", Used: used}
	}
	detail := strings.ToLower(strings.TrimPrefix(s.Phase, "PHASE_"))
	switch s.Phase {
	case "PHASE_PENDING", "PHASE_RUNNING":
		if s.Phase == "PHASE_RUNNING" {
			r.setRef(onaTurnRef, "started")
		}
		r.observe("running", detail)
	case "PHASE_WAITING_FOR_INPUT":
		if r.AwaitTurn && r.ref(onaTurnRef) == "" {
			r.observe("running", "queued")
			return
		}
		r.AwaitTurn = false
		r.observe("done", detail)
	case "PHASE_STOPPED":
		r.AwaitTurn = false
		if msg := strings.TrimSpace(s.FailureMessage); msg != "" {
			r.observe("error", boundedMetadata(msg, 300))
			return
		}
		r.observe("done", detail)
	case "":
		r.observe("running", "queued")
	default:
		r.observe("running", detail)
	}
}

func (b *onaBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(onaKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	if r.Canceled {
		raw, snap, err := r.encode(onaKind)
		return raw, snap, nil, err
	}
	e, err := b.get(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	now := time.Now().UTC()
	var events []backendEvent
	if act := strings.TrimSpace(e.Status.CurrentActivity); act != "" && act != r.ref(onaActivityRef) {
		r.setRef(onaActivityRef, act)
		id := fmt.Sprintf("activity:%d:%s", e.Status.StatusVersion, onaTextHash(act))
		if r.fresh(id) {
			events = append(events, backendEvent{ID: id, Role: "assistant", Text: act, Time: now})
		}
	}
	if j := strings.TrimSpace(e.Status.Judgement); j != "" {
		if id := "judgement:" + onaTextHash(j); r.fresh(id) {
			r.assistant(j)
			events = append(events, backendEvent{ID: id, Role: "assistant", Text: j, Time: now})
		}
	}
	b.observe(r, e)
	raw, snap, err := r.encode(onaKind)
	return raw, snap, events, err
}

func (b *onaBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(onaKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Canceled {
		return nil, backendSnapshot{}, errors.New("ona: the agent execution was stopped; spawn a new job")
	}
	if err := b.send(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(onaKind)
}

func (b *onaBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(onaKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	e, err := b.get(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	if !r.Canceled {
		b.observe(r, e)
	}
	extra := map[string]any{}
	if len(e.Status.Outputs) > 0 {
		extra["outputs"] = e.Status.Outputs
	}
	if j := strings.TrimSpace(e.Status.Judgement); j != "" {
		extra["judgement"] = j
	}
	raw, snap, err := r.encode(onaKind)
	return raw, snap, extra, err
}

func (b *onaBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(onaKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Canceled {
		return r.encode(onaKind)
	}
	if err := b.call(ctx, "StopAgentExecution", map[string]any{"agentExecutionId": r.ID}, nil); err != nil && !cloudStatusIs(err, http.StatusNotFound) {
		return nil, backendSnapshot{}, err
	}
	r.Canceled = true
	r.AwaitTurn = false
	r.observe("canceled", "stopped")
	return r.encode(onaKind)
}

func (b *onaBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	if what != "sessions" {
		return nil, fmt.Errorf("unknown ona inventory %q; use one of %s", what, strings.Join(onaInventories, ", "))
	}
	limit := cloudLimit(args, 20, 100)
	query := getStringArg(args, "query", "")
	pagination := map[string]any{"pageSize": limit}
	if tok := getStringArg(args, "page_token", ""); tok != "" {
		pagination["token"] = tok
	}
	var out map[string]any
	if err := b.call(ctx, "ListAgentExecutions", map[string]any{"pagination": pagination}, &out); err != nil {
		return nil, err
	}
	var items []map[string]any
	if list, ok := out["agentExecutions"].([]any); ok {
		for _, it := range list {
			if m, ok := it.(map[string]any); ok {
				items = append(items, m)
			}
		}
	}
	result := map[string]any{"sessions": cloudFilter(items, query, limit)}
	if p, ok := out["pagination"].(map[string]any); ok {
		if next := stringField(p, "nextToken"); next != "" {
			result["next_page_token"] = next
		}
	}
	return result, nil
}
