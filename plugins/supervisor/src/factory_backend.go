package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const factoryDefaultPollInterval = 5 * time.Second

var factoryInventories = []string{"sessions", "computers", "environments"}

type factoryBackend struct {
	client       *factoryClient
	defaults     map[string]any
	pollInterval time.Duration
}

func factorySetting(options map[string]any, key, env string) string {
	if v, ok := options[key]; ok && v != nil {
		switch t := v.(type) {
		case string:
			return strings.TrimSpace(t)
		case bool:
			return strconv.FormatBool(t)
		case float64:
			return strconv.FormatFloat(t, 'f', -1, 64)
		}
	}
	if env != "" {
		return strings.TrimSpace(os.Getenv(env))
	}
	return ""
}

func newFactoryAgentBackend(alias string, options map[string]any) (agentBackend, error) {
	c := newFactoryClientFromEnv()
	if keyEnv := factorySetting(options, "api_key_env", ""); keyEnv != "" {
		c.apiKey = strings.TrimSpace(os.Getenv(keyEnv))
	}
	if !c.configured() {
		login, err := newOmpLogin("factory", options)
		if err != nil {
			return nil, err
		}
		if login == nil {
			if options == nil {
				return nil, nil
			}
			return nil, errors.New("no Factory credential: set FACTORY_API_KEY (an API key from app.factory.ai) or FACTORY_API_KEY_FILE" + ompLoginHint("factory"))
		}
		c.omp = login
	}
	if u := factorySetting(options, "api_url", ""); u != "" {
		c.baseURL = strings.TrimRight(u, "/")
	}
	b := &factoryBackend{client: c, defaults: options, pollInterval: factoryDefaultPollInterval}
	if v := factorySetting(options, "poll_interval", "FACTORY_POLL_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second {
			return nil, fmt.Errorf("poll_interval %q must be a duration of at least 1s", v)
		}
		b.pollInterval = d
	}
	if _, err := normalizeFactoryPolicy(factorySetting(options, "approval_policy", "")); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *factoryBackend) Kind() string                { return "factory" }
func (b *factoryBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *factoryBackend) usesOmpLogin() bool          { return b.client.omp != nil }
func (b *factoryBackend) Inventories() []string {
	out := append([]string(nil), factoryInventories...)
	if b.usesOmpLogin() {
		out = append(out, "accounts")
	}
	return out
}

func (b *factoryBackend) Models() []string {
	if list, ok := b.defaults["models"].([]any); ok {
		var out []string
		for _, v := range list {
			if s, ok := v.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	return []string{}
}

func (b *factoryBackend) option(args map[string]any, key string) string {
	if opts, ok := args["options"].(map[string]any); ok {
		if v := factorySetting(opts, key, ""); v != "" {
			return v
		}
	}
	if v := factorySetting(args, key, ""); v != "" {
		return v
	}
	return factorySetting(b.defaults, key, "")
}

func (b *factoryBackend) spec(spec backendSpawnSpec) (factorySpec, error) {
	model, effort := strings.TrimSpace(spec.Model), b.option(spec.Options, "reasoning_effort")
	if i := strings.LastIndex(model, ":"); i > 0 && effort == "" {
		model, effort = model[:i], model[i+1:]
	}
	keep := false
	if v := b.option(spec.Options, "keep"); v != "" {
		parsed, err := strconv.ParseBool(v)
		if err != nil {
			return factorySpec{}, fmt.Errorf("keep %q must be true or false", v)
		}
		keep = parsed
	}
	fs := factorySpec{
		Prompt: spec.Prompt, Model: model, ReasoningEffort: effort,
		Environment: b.option(spec.Options, "environment"),
		Computer:    b.option(spec.Options, "computer"),
		Session:     b.option(spec.Options, "session"),
		Keep:        keep,
		Policy:      b.option(spec.Options, "approval_policy"),
		Autonomy:    b.option(spec.Options, "autonomy"),
	}

	if fs.Session != "" {
		fs.Computer, fs.Environment = "", ""
	} else if fs.Computer != "" {
		fs.Environment = ""
	}
	return fs, nil
}

func decodeFactoryState(state json.RawMessage) (*factoryJobState, error) {
	var s factoryJobState
	if err := json.Unmarshal(state, &s); err != nil || s.SessionID == "" {
		return nil, fmt.Errorf("invalid Factory job state: %v", err)
	}
	return &s, nil
}

func factoryJobStatus(status string) string {
	switch status {
	case factoryStatusDone, factoryStatusError, factoryStatusCanceled:
		return status
	default:
		return "running"
	}
}

func (b *factoryBackend) snapshot(s *factoryJobState) backendSnapshot {
	fields := map[string]any{
		"factory_session_id":  s.SessionID,
		"factory_computer_id": s.ComputerID,
		"factory_target":      s.TargetKind,
		"approval_policy":     s.Policy,
		"session_url":         "https://app.factory.ai/sessions/" + s.SessionID,
	}
	if s.CredentialID != 0 {
		fields["credential_id"] = s.CredentialID
	}
	if s.FreshComputer {
		fields["fresh_computer"] = true
		fields["computer_kept"] = s.Keep
		fields["computer_deleted"] = s.Cleaned && !s.Keep
	}
	if len(s.Pending) > 0 {
		var pending []map[string]any
		for _, p := range s.Pending {
			pending = append(pending, map[string]any{"request_id": p.RequestID, "type": p.Type, "summary": factoryDescribe(p)})
		}
		fields["pending_approvals"] = pending
	}
	snap := backendSnapshot{Status: factoryJobStatus(s.Status), Detail: s.Status, SessionID: s.SessionID, Model: s.Model, Report: s.Result, Fields: fields}
	if s.Credits > 0 {
		snap.Usage = &backendUsage{Unit: "factory_credits", Used: s.Credits}
	}
	if s.Error != "" {
		fields["error"] = s.Error
	}
	return snap
}

func (b *factoryBackend) encode(s *factoryJobState) (json.RawMessage, backendSnapshot, error) {
	raw, err := json.Marshal(s)
	return raw, b.snapshot(s), err
}

func factoryBackendEvents(events []factoryEvent) []backendEvent {
	out := make([]backendEvent, 0, len(events))
	for _, e := range events {
		role := e.Kind
		if role == "status" || role == "approval" || role == "error" {
			role = "system"
		}
		out = append(out, backendEvent{ID: e.ID, Role: role, Text: e.Text, Time: e.Time})
	}
	return out
}

func (b *factoryBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	fs, err := b.spec(spec)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx, credID, err := b.client.omp.pin(ctx, spec.Options)
	if err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("factory: %w", err)
	}
	s, _, err := factoryStart(ctx, b.client, fs)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	s.CredentialID = credID
	return b.encode(s)
}

func (b *factoryBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	fs, err := b.spec(spec)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	fs.Session, fs.Computer, fs.Environment, fs.Model, fs.ReasoningEffort = sessionID, "", "", "", ""
	ctx, credID, err := b.client.omp.pin(ctx, spec.Options)
	if err != nil {
		return nil, backendSnapshot{}, fmt.Errorf("factory: %w", err)
	}
	s, _, err := factoryStart(ctx, b.client, fs)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	s.CredentialID = credID
	return b.encode(s)
}

func (b *factoryBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	s, err := decodeFactoryState(state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	ctx = withOmpLogin(ctx, s.CredentialID)
	events, done, pollErr := factoryPoll(ctx, b.client, s)
	if done {
		more, err := factoryCleanup(ctx, b.client, s)
		events = append(events, more...)
		pollErr = errors.Join(pollErr, err)
	}
	raw, snap, err := b.encode(s)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	return raw, snap, factoryBackendEvents(events), pollErr
}

func (b *factoryBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	s, err := decodeFactoryState(state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx = withOmpLogin(ctx, s.CredentialID)
	if _, _, err := factorySteer(ctx, b.client, s, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return b.encode(s)
}

func (b *factoryBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	s, err := decodeFactoryState(state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	ctx = withOmpLogin(ctx, s.CredentialID)
	if !factoryTerminal(s.Status) {
		if _, done, err := factoryPoll(ctx, b.client, s); err == nil && done {
			_, _ = factoryCleanup(ctx, b.client, s)
		}
	}
	raw, snap, err := b.encode(s)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	extras := map[string]any{"session_url": snap.Fields["session_url"]}
	return raw, snap, extras, nil
}

func (b *factoryBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	s, err := decodeFactoryState(state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx = withOmpLogin(ctx, s.CredentialID)
	_, cancelErr := factoryCancel(ctx, b.client, s)
	raw, snap, err := b.encode(s)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	return raw, snap, cancelErr
}

func (b *factoryBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	if what == "accounts" && b.usesOmpLogin() {
		return b.client.omp.accounts(ctx)
	}
	ctx, _, err := b.client.omp.pin(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("factory: %w", err)
	}
	switch what {
	case "", "sessions":
		var out struct {
			Sessions []factorySession `json:"sessions"`
		}
		limit := 20
		if v := factorySetting(args, "limit", ""); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 100 {
				limit = n
			}
		}
		if err := b.client.do(ctx, "GET", "/api/v0/sessions", url.Values{"limit": {strconv.Itoa(limit)}}, nil, &out); err != nil {
			return nil, err
		}
		return out.Sessions, nil
	case "computers":
		return b.client.listComputers(ctx)
	case "environments":
		return b.client.listEnvironments(ctx)
	default:
		return nil, fmt.Errorf("unknown Factory inventory %q (%s)", what, strings.Join(b.Inventories(), ", "))
	}
}
