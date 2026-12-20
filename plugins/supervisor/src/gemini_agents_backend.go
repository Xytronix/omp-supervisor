package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"
)

const (
	geminiAgentsKind        = "gemini-agents"
	geminiAgentsAgent       = "antigravity-preview-09-2026"
	geminiAgentsAPIRevision = "2026-05-20"
)

var geminiAgentsModels = []string{"default", "gemini-4-hydrogen", "gemini-4-carbon", "gemini-4-neon", "gemini-3.8-flash", "gemini-3.6-flash", "gemini-3.5-flash-lite"}

var geminiAgentsInventories = []string{"session", "environments", "agents", "credentials", "models"}

func init() { backendFactories[geminiAgentsKind] = newGeminiAgentsBackend }

type geminiAgentsBackend struct {
	client       *cloudHTTP
	pollInterval time.Duration
}

func newGeminiAgentsBackend(_ string, options map[string]any) (agentBackend, error) {
	revision := cloudSetting(options, "api_revision", "GEMINI_AGENTS_API_REVISION")
	if revision == "" {
		revision = geminiAgentsAPIRevision
	}
	vendor := keyedVendor{
		kind:           geminiAgentsKind,
		label:          "Gemini Managed Agents",
		keyEnv:         "GEMINI_AGENTS_API_KEY",
		fallbackKeyEnv: "GEMINI_API_KEY",
		urlEnv:         "GEMINI_AGENTS_API_URL",
		intervalEnv:    "GEMINI_AGENTS_POLL_INTERVAL",
		defaultURL:     "https://generativelanguage.googleapis.com/v1beta",
		interval:       10 * time.Second,
		header:         func(h http.Header, key string) { h.Set("x-goog-api-key", key) },
		extra:          http.Header{http.CanonicalHeaderKey("Api-Revision"): {revision}},
	}
	client, interval, err := vendor.build(options)
	if client == nil || err != nil {
		return nil, err
	}
	return &geminiAgentsBackend{client: client, pollInterval: interval}, nil
}

func (b *geminiAgentsBackend) Kind() string                { return geminiAgentsKind }
func (b *geminiAgentsBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *geminiAgentsBackend) Models() []string            { return append([]string(nil), geminiAgentsModels...) }
func (b *geminiAgentsBackend) usesOmpLogin() bool          { return b.client.login != nil }

func (b *geminiAgentsBackend) Inventories() []string {
	out := append([]string(nil), geminiAgentsInventories...)
	if b.usesOmpLogin() {
		out = append(out, "accounts")
	}
	return out
}

// A running interaction takes no mid-turn input, and a follow-up interaction may only chain
// from a finished one, so steering a running job queues the text for the next turn.
func (b *geminiAgentsBackend) Capabilities() backendCaps {
	return backendCaps{Steer: true, Resume: true, Cancel: true, Events: true, SteerMode: steerModeFollowUp}
}

type geminiAgentsInteraction struct {
	ID                string           `json:"id"`
	Status            string           `json:"status"`
	Agent             string           `json:"agent"`
	Model             string           `json:"model"`
	EnvironmentID     string           `json:"environment_id"`
	ContinuationToken string           `json:"continuation_token"`
	Updated           string           `json:"updated"`
	Steps             []map[string]any `json:"steps"`
	Usage             *struct {
		TotalTokens float64 `json:"total_tokens"`
	} `json:"usage"`
	Errors []struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"errors"`
}

func geminiAgentsPath(id string) string { return "/interactions/" + url.PathEscape(id) }

// geminiAgentsModel maps the job model to agent_config.model; "" keeps the agent's default.
func geminiAgentsModel(model string) string {
	m := strings.TrimPrefix(strings.TrimSpace(model), geminiAgentsKind+"/")
	if m == "default" {
		return ""
	}
	return m
}

func geminiAgentsBuiltinAgent(agent string) bool {
	return strings.HasPrefix(agent, "antigravity-preview-")
}

func geminiAgentsAgentConfig(agent, model string, budget int) (map[string]any, error) {
	if model != "" && !geminiAgentsBuiltinAgent(agent) {
		return nil, fmt.Errorf("%s: managed agent %s has a fixed model; spawn without model", geminiAgentsKind, agent)
	}
	if model == "" && budget == 0 {
		return nil, nil
	}
	cfg := map[string]any{"type": "antigravity"}
	if model != "" {
		cfg["model"] = model
	}
	if budget > 0 {
		cfg["max_total_tokens"] = budget
	}
	return cfg, nil
}

func geminiAgentsBudget(args map[string]any) (int, error) {
	n, set, err := cloudInt(args, "max_total_tokens")
	if err != nil {
		return 0, err
	}
	if set && n <= 0 {
		return 0, errors.New("option max_total_tokens must be positive")
	}
	return n, nil
}

func geminiAgentsSource(repo string) (map[string]any, error) {
	if u, err := url.Parse(repo); err == nil && u.Scheme != "" && u.Host != "" && !strings.EqualFold(strings.TrimPrefix(u.Host, "www."), "github.com") {
		name := strings.TrimSuffix(path.Base(strings.TrimSuffix(u.Path, "/")), ".git")
		if name == "" || name == "." || name == "/" {
			return nil, fmt.Errorf("repo %q has no repository name", repo)
		}
		return map[string]any{"type": "repository", "source": repo, "target": "/workspace/" + name}, nil
	}
	r := normalizeGitHubRepo(repo)
	if strings.Count(r, "/") != 1 || strings.HasPrefix(r, "/") || strings.HasSuffix(r, "/") {
		return nil, fmt.Errorf("repo %q must be owner/repo or a repository URL", repo)
	}
	return map[string]any{"type": "repository", "source": "https://github.com/" + r, "target": "/workspace/" + path.Base(r)}, nil
}

// geminiAgentsEnvironment builds the environment parameter: "remote", an existing environment ID,
// or an EnvironmentConfig with repository and raw sources plus network rules.
func geminiAgentsEnvironment(args map[string]any) (any, error) {
	repos, err := devinListOption(args, "repos")
	if err != nil {
		return nil, err
	}
	if r := cloudString(args, "repo"); r != "" {
		repos = append([]string{r}, repos...)
	}
	var sources []any
	for _, r := range repos {
		if strings.TrimSpace(r) == "" {
			continue
		}
		s, err := geminiAgentsSource(r)
		if err != nil {
			return nil, err
		}
		sources = append(sources, s)
	}
	if raw, ok := cloudOption(args, "sources"); ok {
		list, ok := raw.([]any)
		if !ok {
			return nil, errors.New("option sources must be an array of source objects")
		}
		for _, s := range list {
			if _, ok := s.(map[string]any); !ok {
				return nil, errors.New("option sources must be an array of source objects")
			}
		}
		sources = append(sources, list...)
	}
	network, hasNetwork := cloudOption(args, "network")
	envID := cloudString(args, "environment")
	if envID != "" && envID != "remote" {
		if len(sources) > 0 {
			return nil, errors.New("repo, repos and sources apply to a new environment, not to an existing environment")
		}
		if !hasNetwork {
			return envID, nil
		}
		return map[string]any{"type": "remote", "environment_id": envID, "network": network}, nil
	}
	if len(sources) == 0 && !hasNetwork {
		return "remote", nil
	}
	cfg := map[string]any{"type": "remote"}
	if len(sources) > 0 {
		cfg["sources"] = sources
	}
	if hasNetwork {
		cfg["network"] = network
	}
	return cfg, nil
}

func (b *geminiAgentsBackend) create(ctx context.Context, req map[string]any) (*geminiAgentsInteraction, error) {
	req["background"] = true
	var it geminiAgentsInteraction
	if err := b.client.do(ctx, http.MethodPost, "/interactions", nil, req, &it); err != nil {
		return nil, err
	}
	if it.ID == "" {
		return nil, fmt.Errorf("%s: create interaction returned no id", geminiAgentsKind)
	}
	return &it, nil
}

func (b *geminiAgentsBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("prompt is required")
	}
	args := spec.Options
	agent := firstNonEmpty(cloudString(args, "agent"), geminiAgentsAgent)
	model := geminiAgentsModel(spec.Model)
	budget, err := geminiAgentsBudget(args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	cfg, err := geminiAgentsAgentConfig(agent, model, budget)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	env, err := geminiAgentsEnvironment(args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	req := map[string]any{"agent": agent, "input": spec.Prompt, "environment": env}
	if cfg != nil {
		req["agent_config"] = cfg
	}
	ctx, credID, err := b.client.login.pin(ctx, args)
	if err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("%s: %w", geminiAgentsKind, err)
	}
	it, err := b.create(ctx, req)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	r := &agentRun{ID: it.ID, Model: firstNonEmpty(model, it.Model), CredentialID: credID}
	r.setRef("agent", agent)
	if budget > 0 {
		r.setRef("_max_total_tokens", strconv.Itoa(budget))
	}
	r.sent()
	b.observe(r, it)
	return r.encode(geminiAgentsKind)
}

func (b *geminiAgentsBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, backendSnapshot{}, errors.New("session id (an interaction id) is required")
	}
	args := spec.Options
	for _, key := range []string{"environment", "repo", "repos", "sources", "network"} {
		if _, ok := cloudOption(args, key); ok {
			return nil, backendSnapshot{}, fmt.Errorf("%s: option %s does not apply when continuing an interaction; the follow-up runs in its environment", geminiAgentsKind, key)
		}
	}
	budget, err := geminiAgentsBudget(args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx, credID, err := b.client.login.pin(ctx, args)
	if err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("%s: %w", geminiAgentsKind, err)
	}
	var prev geminiAgentsInteraction
	if err := b.client.do(ctx, http.MethodGet, geminiAgentsPath(sessionID), nil, nil, &prev); err != nil {
		return nil, backendSnapshot{}, err
	}
	if s := strings.ToLower(prev.Status); s == "" || s == "in_progress" {
		return nil, backendSnapshot{}, fmt.Errorf("%s: interaction %s is still running; steer the job that runs it or wait until it ends", geminiAgentsKind, sessionID)
	}
	r := &agentRun{ID: sessionID, Model: firstNonEmpty(geminiAgentsModel(spec.Model), prev.Model), CredentialID: credID}
	r.setRef("agent", firstNonEmpty(cloudString(args, "agent"), prev.Agent, geminiAgentsAgent))
	r.setRef("environment_id", prev.EnvironmentID)
	r.setRef("_continuation_token", prev.ContinuationToken)
	if budget > 0 {
		r.setRef("_max_total_tokens", strconv.Itoa(budget))
	}
	if err := b.followUp(ctx, r, spec.Prompt, geminiAgentsModel(spec.Model)); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(geminiAgentsKind)
}

// followUp starts the next turn: a new interaction chained to r.ID in the same environment.
func (b *geminiAgentsBackend) followUp(ctx context.Context, r *agentRun, text, model string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("message is empty")
	}
	agent := firstNonEmpty(r.ref("agent"), geminiAgentsAgent)
	budget, _ := strconv.Atoi(r.ref("_max_total_tokens"))
	if model == "" && geminiAgentsBuiltinAgent(agent) {
		model = geminiAgentsModel(r.Model)
	}
	if !geminiAgentsBuiltinAgent(agent) {
		model = ""
	}
	cfg, err := geminiAgentsAgentConfig(agent, model, budget)
	if err != nil {
		return err
	}
	req := map[string]any{"agent": agent, "input": text, "previous_interaction_id": r.ID, "environment": firstNonEmpty(r.ref("environment_id"), "remote")}
	if cfg != nil {
		req["agent_config"] = cfg
	}
	if tok := r.ref("_continuation_token"); tok != "" {
		req["continuation_token"] = tok
	}
	it, err := b.create(ctx, req)
	if err != nil {
		return err
	}
	b.closeTurn(r)
	r.ID = it.ID
	r.Offset = 0
	r.Canceled = false
	if model != "" {
		r.Model = model
	}
	for _, k := range []string{"_continuation_token", "_queued", "pending_function_calls", "error"} {
		delete(r.Refs, k)
	}
	r.sent()
	b.observe(r, it)
	return nil
}

// closeTurn folds the finished interaction's tokens into the job total before the next turn starts.
func (b *geminiAgentsBackend) closeTurn(r *agentRun) {
	turn, _ := strconv.ParseFloat(r.ref("_turn_tokens"), 64)
	base, _ := strconv.ParseFloat(r.ref("_base_tokens"), 64)
	if turn > 0 {
		r.setRef("_base_tokens", strconv.FormatFloat(base+turn, 'f', -1, 64))
	}
	delete(r.Refs, "_turn_tokens")
}

func geminiAgentsJobState(status string) (string, string) {
	switch status {
	case "completed":
		return "done", "completed"
	case "incomplete":
		return "done", "incomplete: token budget reached; steer to continue"
	case "requires_continuation":
		return "done", "requires_continuation: steer to continue"
	case "requires_action":
		return "error", "requires_action"
	case "failed":
		return "error", "failed"
	case "cancelled":
		return "canceled", "cancelled"
	case "":
		return "running", "queued"
	}
	return "running", status
}

func (b *geminiAgentsBackend) observe(r *agentRun, it *geminiAgentsInteraction) {
	r.State = it.Status
	r.setRef("environment_id", it.EnvironmentID)
	r.setRef("_continuation_token", it.ContinuationToken)
	if it.Usage != nil {
		r.setRef("_turn_tokens", strconv.FormatFloat(it.Usage.TotalTokens, 'f', -1, 64))
		base, _ := strconv.ParseFloat(r.ref("_base_tokens"), 64)
		r.Usage = &backendUsage{Unit: "tokens", Used: base + it.Usage.TotalTokens}
	}
	status, detail := geminiAgentsJobState(strings.ToLower(it.Status))
	if status == "running" {
		if r.ref("_queued") != "" {
			detail = "working; a follow-up is queued for the next turn"
		}
		r.observe(status, detail)
		return
	}
	r.AwaitTurn = false
	if text := geminiAgentsFinalText(it.Steps); text != "" {
		r.Report = text
	}
	switch status {
	case "error":
		msg := geminiAgentsErrorText(it)
		if strings.ToLower(it.Status) == "requires_action" {
			calls := geminiAgentsPendingCalls(it.Steps)
			r.setRef("pending_function_calls", strings.Join(calls, ", "))
			msg = "the agent called function(s) " + firstNonEmpty(strings.Join(calls, ", "), "unknown") + ", which the Supervisor cannot answer"
		}
		r.setRef("error", msg)
		if msg != "" {
			detail += ": " + msg
		}
	case "canceled":
		r.Canceled = true
	}
	r.observe(status, detail)
}

func geminiAgentsErrorText(it *geminiAgentsInteraction) string {
	var parts []string
	for _, e := range it.Errors {
		if m := strings.TrimSpace(firstNonEmpty(e.Message, e.Code)); m != "" {
			parts = append(parts, m)
		}
	}
	return boundedMetadata(strings.Join(parts, "; "), 500)
}

func geminiAgentsPendingCalls(steps []map[string]any) []string {
	answered := map[string]bool{}
	for _, s := range steps {
		if stringField(s, "type") == "function_result" {
			answered[stringField(s, "call_id")] = true
		}
	}
	var out []string
	for _, s := range steps {
		if stringField(s, "type") == "function_call" && !answered[stringField(s, "id")] {
			out = append(out, stringField(s, "name"))
		}
	}
	return out
}

// geminiAgentsFinalText reads the text of the trailing model_output steps, which REST clients
// use in place of the SDK-only output_text.
func geminiAgentsFinalText(steps []map[string]any) string {
	var parts []string
	for i := len(steps) - 1; i >= 0; i-- {
		switch stringField(steps[i], "type") {
		case "model_output":
			if t := strings.TrimSpace(textBlocks(steps[i]["content"])); t != "" {
				parts = append([]string{t}, parts...)
			}
		case "thought":
		default:
			return strings.Join(parts, "\n\n")
		}
	}
	return strings.Join(parts, "\n\n")
}

func geminiAgentsStepText(s map[string]any) (role, text string) {
	args, _ := s["arguments"].(map[string]any)
	list := func(key string) string {
		var out []string
		if items, ok := args[key].([]any); ok {
			for _, it := range items {
				if v, ok := it.(string); ok {
					out = append(out, v)
				}
			}
		}
		return strings.Join(out, ", ")
	}
	switch stringField(s, "type") {
	case "user_input":
		return "user", textBlocks(s["content"])
	case "model_output":
		return "assistant", textBlocks(s["content"])
	case "thought":
		if t := strings.TrimSpace(textBlocks(s["summary"])); t != "" {
			return "assistant", "Thought: " + t
		}
	case "code_execution_call":
		return "assistant", fmt.Sprintf("Ran %s:\n%s", firstNonEmpty(stringField(args, "language"), "code"), boundedMetadata(stringField(args, "code"), 2000))
	case "code_execution_result", "function_result", "mcp_server_tool_result", "google_search_result", "url_context_result":
		if b, _ := s["is_error"].(bool); b {
			return "assistant", "Tool error: " + boundedMetadata(firstNonEmpty(textBlocks(s["result"]), stringField(s, "name")), 1000)
		}
	case "function_call":
		raw, _ := json.Marshal(args)
		return "assistant", fmt.Sprintf("Called %s(%s)", stringField(s, "name"), boundedMetadata(string(raw), 1000))
	case "mcp_server_tool_call":
		raw, _ := json.Marshal(args)
		return "assistant", fmt.Sprintf("Called %s/%s(%s)", stringField(s, "server_name"), stringField(s, "name"), boundedMetadata(string(raw), 1000))
	case "google_search_call":
		return "assistant", "Searched: " + list("queries")
	case "url_context_call":
		return "assistant", "Fetched: " + list("urls")
	}
	return "", ""
}

// steps turns the steps the job has not seen yet into transcript entries. Steps carry no
// stable IDs, so the run keeps a per-interaction offset and keys entries by position.
func (b *geminiAgentsBackend) steps(r *agentRun, it *geminiAgentsInteraction) []backendEvent {
	if r.Offset > len(it.Steps) {
		r.Offset = len(it.Steps)
	}
	at := eventTimeOrNow(it.Updated)
	var out []backendEvent
	for i := r.Offset; i < len(it.Steps); i++ {
		role, text := geminiAgentsStepText(it.Steps[i])
		if text = strings.TrimSpace(text); text != "" {
			out = append(out, backendEvent{ID: it.ID + "#" + strconv.Itoa(i), Role: role, Text: text, Time: at})
		}
	}
	r.Offset = len(it.Steps)
	return out
}

func (b *geminiAgentsBackend) fetch(ctx context.Context, r *agentRun) (*geminiAgentsInteraction, error) {
	var it geminiAgentsInteraction
	if err := b.client.do(ctx, http.MethodGet, geminiAgentsPath(r.ID), nil, nil, &it); err != nil {
		return nil, err
	}
	return &it, nil
}

func (b *geminiAgentsBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(geminiAgentsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	it, err := b.fetch(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	events := b.steps(r, it)
	b.observe(r, it)
	if queued := r.ref("_queued"); queued != "" && r.Status != "running" && !r.Canceled {
		if r.Status == "error" && r.ref("pending_function_calls") != "" {
			delete(r.Refs, "_queued")
			r.observe("error", r.Detail+"; the queued follow-up was not sent")
		} else if err := b.followUp(ctx, r, queued, ""); err != nil {
			delete(r.Refs, "_queued")
			r.observe("error", "queued follow-up failed: "+err.Error())
		}
	}
	raw, snap, err := r.encode(geminiAgentsKind)
	return raw, snap, events, err
}

func (b *geminiAgentsBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(geminiAgentsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if strings.TrimSpace(message) == "" {
		return nil, backendSnapshot{}, errors.New("message is empty")
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	if r.Status == "running" && !r.Canceled {
		queued := r.ref("_queued")
		if queued != "" {
			queued += "\n\n"
		}
		r.setRef("_queued", queued+message)
		r.observe("running", "working; a follow-up is queued for the next turn")
		return r.encode(geminiAgentsKind)
	}
	if err := b.followUp(ctx, r, message, ""); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(geminiAgentsKind)
}

func (b *geminiAgentsBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(geminiAgentsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	it, err := b.fetch(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	b.observe(r, it)
	extras := map[string]any{"interaction_id": it.ID}
	if it.EnvironmentID != "" {
		extras["environment_id"] = it.EnvironmentID
	}
	raw, snap, err := r.encode(geminiAgentsKind)
	return raw, snap, extras, err
}

func (b *geminiAgentsBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(geminiAgentsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	if r.Status == "running" || r.Status == "" {
		var it geminiAgentsInteraction
		err := b.client.do(ctx, http.MethodPost, geminiAgentsPath(r.ID)+"/cancel", nil, nil, &it)
		if err != nil && !cloudStatusIs(err, http.StatusNotFound, http.StatusConflict) {
			return nil, backendSnapshot{}, err
		}
		if err == nil && it.ID != "" {
			b.observe(r, &it)
		}
	}
	delete(r.Refs, "_queued")
	r.Canceled = true
	r.AwaitTurn = false
	r.observe("canceled", "cancelled")
	return r.encode(geminiAgentsKind)
}

// geminiAgentsRedact strips secrets the API echoes back: self-hosted environment keys and the
// header values of network transforms and MCP server tools.
func geminiAgentsRedact(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			switch k {
			case "environment_key":
				continue
			case "transform", "headers":
				if m, ok := val.(map[string]any); ok {
					red := make(map[string]any, len(m))
					for h := range m {
						red[h] = "[redacted]"
					}
					out[k] = red
					continue
				}
			}
			out[k] = geminiAgentsRedact(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = geminiAgentsRedact(val)
		}
		return out
	}
	return v
}

func (b *geminiAgentsBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	if what == "accounts" && b.usesOmpLogin() {
		return b.client.login.accounts(ctx)
	}
	if what == "models" {
		return map[string]any{"models": geminiAgentsModels[1:], "default": "gemini-4-hydrogen"}, nil
	}
	var path, key string
	switch what {
	case "session":
	case "environments":
		path, key = "/environments", "environments"
	case "agents":
		path, key = "/agents", "agents"
	case "credentials":
		path, key = "/credentials", "credentials"
	default:
		return nil, fmt.Errorf("unknown %s inventory %q; use one of %s", geminiAgentsKind, what, strings.Join(b.Inventories(), ", "))
	}
	ctx, _, err := b.client.login.pin(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", geminiAgentsKind, err)
	}
	limit := cloudLimit(args, 20, 100)
	if what == "session" {
		return b.session(ctx, getStringArg(args, "session_id", ""), limit)
	}
	q := url.Values{"page_size": {strconv.Itoa(limit)}}
	if tok := getStringArg(args, "page_token", ""); tok != "" {
		q.Set("page_token", tok)
	}
	var out map[string]any
	if err := b.client.do(ctx, http.MethodGet, path, q, nil, &out); err != nil {
		return nil, err
	}
	var items []map[string]any
	if list, ok := out[key].([]any); ok {
		for _, it := range list {
			m, ok := it.(map[string]any)
			if !ok {
				continue
			}
			if what == "credentials" {
				meta := map[string]any{}
				for _, k := range []string{"id", "type", "status", "create_time", "update_time"} {
					if v, ok := m[k]; ok {
						meta[k] = v
					}
				}
				m = meta
			}
			items = append(items, geminiAgentsRedact(m).(map[string]any))
		}
	}
	result := map[string]any{key: cloudFilter(items, getStringArg(args, "query", ""), limit)}
	if tok := stringField(out, "next_page_token"); tok != "" {
		result["next_page_token"] = tok
	}
	return result, nil
}

func (b *geminiAgentsBackend) session(ctx context.Context, id string, limit int) (any, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, errors.New("session_id (an interaction id) is required")
	}
	var raw map[string]any
	if err := b.client.do(ctx, http.MethodGet, geminiAgentsPath(id), nil, nil, &raw); err != nil {
		return nil, err
	}
	var messages []map[string]any
	if steps, ok := raw["steps"].([]any); ok {
		for _, s := range steps {
			m, ok := s.(map[string]any)
			if !ok {
				continue
			}
			if role, text := geminiAgentsStepText(m); strings.TrimSpace(text) != "" {
				messages = append(messages, map[string]any{"role": role, "text": strings.TrimSpace(text)})
			}
		}
	}
	if len(messages) > limit {
		messages = messages[len(messages)-limit:]
	}
	delete(raw, "steps")
	return map[string]any{"session": geminiAgentsRedact(raw), "messages": messages}, nil
}
