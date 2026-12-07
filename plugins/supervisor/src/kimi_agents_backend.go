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

const (
	kimiAgentsKind       = "kimi-agents"
	kimiAgentsAPIVersion = "2026-09-01-beta"
	kimiAgentsEventPage  = 100
	kimiAgentsEventPages = 10
)

var kimiAgentsInventories = []string{"sessions", "agents", "environments"}

func init() { backendFactories[kimiAgentsKind] = newKimiAgentsBackend }

type kimiAgentsBackend struct {
	alias         string
	client        *cloudHTTP
	pollInterval  time.Duration
	agentID       string
	environmentID string
	agentVersion  string
	defaultModel  string
}

func newKimiAgentsBackend(alias string, options map[string]any) (agentBackend, error) {
	version := cloudSetting(options, "api_version", "KIMI_API_VERSION")
	if version == "" {
		version = kimiAgentsAPIVersion
	}
	vendor := keyedVendor{
		kind:        kimiAgentsKind,
		label:       "Kimi Hosted Agents",
		keyEnv:      "KIMI_API_KEY",
		urlEnv:      "KIMI_API_URL",
		intervalEnv: "KIMI_POLL_INTERVAL",
		defaultURL:  "https://api.moonshot.ai/v1",
		interval:    10 * time.Second,
		extra:       http.Header{http.CanonicalHeaderKey("kimi-api-version"): {version}},
	}
	client, interval, err := vendor.build(options)
	if err != nil || client == nil {
		return nil, err
	}
	return &kimiAgentsBackend{
		alias:         alias,
		client:        client,
		pollInterval:  interval,
		agentID:       cloudSetting(options, "agent_id", "KIMI_AGENT_ID"),
		environmentID: cloudSetting(options, "environment_id", "KIMI_ENVIRONMENT_ID"),
		agentVersion:  cloudSetting(options, "agent_version", ""),
		defaultModel:  cloudSetting(options, "default_model", ""),
	}, nil
}

func (b *kimiAgentsBackend) Kind() string                { return kimiAgentsKind }
func (b *kimiAgentsBackend) PollInterval() time.Duration { return b.pollInterval }

func (b *kimiAgentsBackend) usesOmpLogin() bool { return b.client.login != nil }

func (b *kimiAgentsBackend) Inventories() []string {
	out := append([]string(nil), kimiAgentsInventories...)
	if b.usesOmpLogin() {
		out = append(out, "accounts")
	}
	return out
}

func (b *kimiAgentsBackend) Models() []string {
	out := []string{"default"}
	if b.defaultModel != "" {
		out = append(out, b.defaultModel)
	}
	return out
}

type kimiAgentsSession struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Title  string `json:"title"`
}

type kimiAgentsCheckout struct {
	Type string `json:"type"`
	Name string `json:"name"`
}

type kimiAgentsResource struct {
	Type               string              `json:"type"`
	URL                string              `json:"url"`
	AuthorizationToken string              `json:"authorization_token,omitempty"`
	Checkout           *kimiAgentsCheckout `json:"checkout,omitempty"`
	MountPath          string              `json:"mount_path,omitempty"`
}

type kimiAgentsCreateRequest struct {
	AgentID       string               `json:"agent_id"`
	EnvironmentID string               `json:"environment_id"`
	AgentVersion  string               `json:"agent_version,omitempty"`
	Title         string               `json:"title,omitempty"`
	Resources     []kimiAgentsResource `json:"resources,omitempty"`
}

type kimiAgentsEvent struct {
	ID          string         `json:"id"`
	Type        string         `json:"type"`
	ProcessedAt any            `json:"processed_at"`
	Data        map[string]any `json:"data"`
}

func kimiAgentsUserMessage(text string) map[string]any {
	return map[string]any{"events": []any{map[string]any{
		"type": "user.message",
		"data": map[string]any{"content": []any{map[string]any{"type": "text", "text": text}}},
	}}}
}

func kimiAgentsSessionPath(id string, rest ...string) string {
	p := "/sessions/" + url.PathEscape(id)
	for _, r := range rest {
		p += "/" + r
	}
	return p
}

func (b *kimiAgentsBackend) modelFor(model string) (string, error) {
	m := strings.TrimPrefix(strings.TrimSpace(model), kimiAgentsKind+"/")
	if m == "" || m == "default" || m == b.defaultModel {
		return b.defaultModel, nil
	}
	return "", fmt.Errorf("%s: model %q is not selectable; the hosted agent sets the model (use default)", kimiAgentsKind, model)
}

func (b *kimiAgentsBackend) createRequest(spec backendSpawnSpec) (kimiAgentsCreateRequest, error) {
	if b.agentID == "" || b.environmentID == "" {
		return kimiAgentsCreateRequest{}, errors.New("kimi-agents: spawn needs agent_id and environment_id: set them in the machine options or KIMI_AGENT_ID and KIMI_ENVIRONMENT_ID")
	}
	req := kimiAgentsCreateRequest{AgentID: b.agentID, EnvironmentID: b.environmentID, AgentVersion: b.agentVersion, Title: strings.TrimSpace(spec.Title)}
	args := spec.Options
	repo, err := repoOption(args)
	if err != nil {
		return req, err
	}
	branch := cloudString(args, "branch")
	mountPath := cloudString(args, "mount_path")
	tokenEnv := cloudString(args, "github_token_env")
	if repo == "" {
		if branch != "" || mountPath != "" || tokenEnv != "" {
			return req, errors.New("options branch, mount_path and github_token_env need repo")
		}
		return req, nil
	}
	if strings.Count(repo, "/") != 1 {
		return req, fmt.Errorf("repo %q must be owner/repo", repo)
	}
	res := kimiAgentsResource{Type: "github_repository", URL: "https://github.com/" + repo, MountPath: mountPath}
	if branch != "" {
		res.Checkout = &kimiAgentsCheckout{Type: "branch", Name: branch}
	}
	if tokenEnv != "" {
		token, ok := os.LookupEnv(tokenEnv)
		if !ok || strings.TrimSpace(token) == "" {
			return req, fmt.Errorf("github_token_env %s is not set on the Supervisor host", tokenEnv)
		}
		res.AuthorizationToken = strings.TrimSpace(token)
	}
	req.Resources = []kimiAgentsResource{res}
	return req, nil
}

func (b *kimiAgentsBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("prompt is required")
	}
	model, err := b.modelFor(spec.Model)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	req, err := b.createRequest(spec)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx, credID, err := b.client.login.pin(ctx, spec.Options)
	if err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("%s: %w", kimiAgentsKind, err)
	}
	var session kimiAgentsSession
	if err := b.client.do(ctx, "POST", "/sessions", nil, req, &session); err != nil {
		return nil, backendSnapshot{}, err
	}
	if session.ID == "" {
		return nil, backendSnapshot{}, errors.New("kimi-agents: create returned no session id")
	}
	r := &agentRun{ID: session.ID, Model: model, State: session.Status, CredentialID: credID}
	r.setRef("agent_id", b.agentID)
	r.setRef("environment_id", b.environmentID)
	if err := b.send(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("kimi-agents: session %s created but the prompt failed: %w", session.ID, err)
	}
	return r.encode(kimiAgentsKind)
}

func (b *kimiAgentsBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, backendSnapshot{}, errors.New("session id is required")
	}
	model, err := b.modelFor(spec.Model)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx, credID, err := b.client.login.pin(ctx, spec.Options)
	if err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("%s: %w", kimiAgentsKind, err)
	}
	var session kimiAgentsSession
	if err := b.client.do(ctx, "GET", kimiAgentsSessionPath(sessionID), nil, nil, &session); err != nil {
		return nil, backendSnapshot{}, err
	}
	r := &agentRun{ID: sessionID, Model: model, State: session.Status, CredentialID: credID}
	if err := b.send(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(kimiAgentsKind)
}

func (b *kimiAgentsBackend) send(ctx context.Context, r *agentRun, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("message is empty")
	}
	if err := b.client.do(ctx, "POST", kimiAgentsSessionPath(r.ID, "events"), nil, kimiAgentsUserMessage(text), nil); err != nil {
		return err
	}
	r.Canceled = false
	delete(r.Refs, "error")
	r.sent()
	return nil
}

func (b *kimiAgentsBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(kimiAgentsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	events, _, err := b.refresh(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	raw, snap, err := r.encode(kimiAgentsKind)
	return raw, snap, events, err
}

func (b *kimiAgentsBackend) refresh(ctx context.Context, r *agentRun) ([]backendEvent, kimiAgentsSession, error) {
	var session kimiAgentsSession
	if err := b.client.do(ctx, "GET", kimiAgentsSessionPath(r.ID), nil, nil, &session); err != nil {
		return nil, session, err
	}
	if session.Status != "" {
		r.State = session.Status
	}
	events, err := b.events(ctx, r)
	if err != nil {
		return nil, session, err
	}
	b.observe(r)
	return events, session, nil
}

func (b *kimiAgentsBackend) events(ctx context.Context, r *agentRun) ([]backendEvent, error) {
	var out []backendEvent
	for range kimiAgentsEventPages {
		q := url.Values{}
		q.Set("limit", strconv.Itoa(kimiAgentsEventPage))
		if r.Cursor != "" {
			q.Set("page_token", r.Cursor)
		}
		var resp struct {
			Items         []kimiAgentsEvent `json:"items"`
			NextPageToken string            `json:"next_page_token"`
		}
		if err := b.client.do(ctx, "GET", kimiAgentsSessionPath(r.ID, "events"), q, nil, &resp); err != nil {
			return nil, err
		}
		for _, ev := range resp.Items {
			if ev.ID == "" || !r.fresh(ev.ID) {
				continue
			}
			if e, ok := kimiAgentsApply(r, ev); ok {
				out = append(out, e)
			}
		}
		if resp.NextPageToken == "" || resp.NextPageToken == r.Cursor {
			break
		}
		r.Cursor = resp.NextPageToken
	}
	return out, nil
}

func kimiAgentsApply(r *agentRun, ev kimiAgentsEvent) (backendEvent, bool) {
	entry := backendEvent{ID: ev.ID, Time: cloudTime(ev.ProcessedAt)}
	switch ev.Type {
	case "user.message":
		entry.Role, entry.Text = "user", strings.TrimSpace(textBlocks(ev.Data["content"]))
	case "agent.message":
		entry.Role, entry.Text = "assistant", strings.TrimSpace(textBlocks(ev.Data["content"]))
		if entry.Text != "" {
			delete(r.Refs, "error")
			r.assistant(entry.Text)
		}
	case "session.error":
		msg := strings.TrimSpace(stringField(ev.Data, "message"))
		if msg == "" {
			raw, _ := json.Marshal(ev.Data)
			msg = string(raw)
		}
		entry.Role, entry.Text = "assistant", "error: "+msg
		r.setRef("error", msg)
		r.AwaitTurn = false
	case "session.status":

		if stringField(ev.Data, "status") == "running" {
			r.AwaitTurn = false
		}
	}
	return entry, entry.Text != ""
}

func (b *kimiAgentsBackend) observe(r *agentRun) {
	switch strings.ToLower(r.State) {
	case "idle":
		switch {
		case r.AwaitTurn:
			r.observe("running", "queued")
		case r.ref("error") != "":
			r.observe("error", r.ref("error"))
		default:
			r.observe("done", "idle")
		}
	case "terminated":
		r.AwaitTurn = false
		if msg := r.ref("error"); msg != "" {
			r.observe("error", msg)
		} else {
			r.observe("done", "terminated")
		}
	default:
		r.observe("running", firstNonEmpty(strings.ToLower(r.State), "working"))
	}
}

func (b *kimiAgentsBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(kimiAgentsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	if err := b.send(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(kimiAgentsKind)
}

func (b *kimiAgentsBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(kimiAgentsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	_, session, err := b.refresh(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	extras := map[string]any{}
	if session.Title != "" {
		extras["title"] = session.Title
	}
	raw, snap, err := r.encode(kimiAgentsKind)
	return raw, snap, extras, err
}

func (b *kimiAgentsBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(kimiAgentsKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	body := map[string]any{"events": []any{map[string]any{"type": "user.interrupt"}}}
	if err := b.client.do(ctx, "POST", kimiAgentsSessionPath(r.ID, "events"), nil, body, nil); err != nil && !cloudStatusIs(err, http.StatusNotFound, http.StatusConflict) {
		return nil, backendSnapshot{}, err
	}
	r.Canceled = true
	r.AwaitTurn = false
	r.observe("canceled", "interrupted")
	return r.encode(kimiAgentsKind)
}

func (b *kimiAgentsBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	if what == "accounts" && b.usesOmpLogin() {
		return b.client.login.accounts(ctx)
	}
	switch what {
	case "sessions", "agents", "environments":
	default:
		return nil, fmt.Errorf("unknown %s inventory %q; use one of %s", kimiAgentsKind, what, strings.Join(b.Inventories(), ", "))
	}
	ctx, _, err := b.client.login.pin(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", kimiAgentsKind, err)
	}
	limit := cloudLimit(args, 20, 100)
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	if c := getStringArg(args, "cursor", ""); c != "" {
		q.Set("page_token", c)
	}
	var resp struct {
		Items         []map[string]any `json:"items"`
		NextPageToken string           `json:"next_page_token"`
	}
	if err := b.client.do(ctx, "GET", "/"+what, q, nil, &resp); err != nil {
		return nil, err
	}
	return map[string]any{"items": cloudFilter(resp.Items, getStringArg(args, "query", ""), limit), "next_cursor": resp.NextPageToken}, nil
}
