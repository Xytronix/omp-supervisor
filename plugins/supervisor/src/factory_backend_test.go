package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"
)

func testFactoryBackend(t *testing.T, defaults map[string]any) (*factoryFake, *factoryBackend) {
	f, c := newFactoryFake(t)
	return f, &factoryBackend{client: c, defaults: defaults, pollInterval: time.Second}
}

func TestFactoryBackendFactoryCredentials(t *testing.T) {
	t.Setenv("FACTORY_API_KEY", "")
	t.Setenv("FACTORY_API_KEY_FILE", "")
	if b, err := newFactoryAgentBackend("factory", nil); b != nil || err != nil {
		t.Fatalf("implicit machine without credential = %v, %v", b, err)
	}
	if _, err := newFactoryAgentBackend("factory", map[string]any{}); err == nil {
		t.Fatal("configured machine without credential accepted")
	}
	t.Setenv("FACTORY_API_KEY", "fk-x")
	if _, err := newFactoryAgentBackend("factory", map[string]any{"approval_policy": "sometimes"}); err == nil {
		t.Fatal("unknown approval policy accepted")
	}
	b, err := newFactoryAgentBackend("factory", map[string]any{"poll_interval": "10s"})
	if err != nil || b.PollInterval() != 10*time.Second || b.Kind() != "factory" {
		t.Fatalf("backend = %v, %v", b, err)
	}
}

func TestFactoryBackendLifecycleDeletesFreshComputer(t *testing.T) {
	f, b := testFactoryBackend(t, map[string]any{"environment": "droid-environment"})
	f.elicits = []string{factoryLowExec}
	ctx := context.Background()
	state, snap, err := b.Spawn(ctx, backendSpawnSpec{JobID: "sub_1", Prompt: "say PONG", Model: "glm-5.3-flash:low"})
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != "running" || snap.SessionID != "sess-1" || snap.Model != "glm-5.3-flash" {
		t.Fatalf("spawn snapshot = %+v", snap)
	}
	var exec factoryExecuteRequest
	_ = json.Unmarshal(f.bodies["POST /api/v0/droid/execute"][0], &exec)
	if exec.ReasoningEffort != "low" || exec.Target.Kind != "environment" {
		t.Fatalf("execute = %+v", exec)
	}
	var events []backendEvent
	for range 10 {
		var more []backendEvent
		state, snap, more, err = b.Refresh(ctx, state)
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, more...)
		if snap.Status != "running" {
			break
		}
	}
	if snap.Status != "done" || snap.Report != "PONG" || snap.Fields["computer_deleted"] != true {
		t.Fatalf("final snapshot = %+v", snap)
	}
	if len(f.deleted) != 1 || f.deleted[0] != "comp-1" {
		t.Fatalf("deleted = %v", f.deleted)
	}
	roles := map[string]int{}
	for _, e := range events {
		roles[e.Role]++
	}
	if roles["assistant"] != 1 || roles["system"] == 0 {
		t.Fatalf("event roles = %v", roles)
	}
	_, rsnap, extras, err := b.Result(ctx, state)
	if err != nil || rsnap.Report != "PONG" || extras["session_url"] != "https://app.factory.ai/sessions/sess-1" {
		t.Fatalf("result = %+v %v %v", rsnap, extras, err)
	}
}

func TestFactoryBackendSpawnTargetOverridesMachineDefault(t *testing.T) {
	f, b := testFactoryBackend(t, map[string]any{"environment": "droid-environment", "approval_policy": "deny"})
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"options": map[string]any{"computer": "box", "approval_policy": "escalate"}}})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(f.bodies["POST /api/v0/droid/execute"][0], []byte(`"kind":"computer","computerId":"comp-box"`)) {
		t.Fatalf("execute = %s", f.bodies["POST /api/v0/droid/execute"][0])
	}
	s, _ := decodeFactoryState(state)
	if s.Policy != factoryPolicyEscalate || s.FreshComputer {
		t.Fatalf("state = %+v", s)
	}
	_, snap, err := b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" || len(f.deleted) != 0 {
		t.Fatalf("cancel = %+v %v deleted %v", snap, err, f.deleted)
	}
}

func TestFactoryBackendResumeSendsFollowUpWithoutModel(t *testing.T) {
	f, b := testFactoryBackend(t, map[string]any{"environment": "droid-environment"})
	_, snap, err := b.Resume(context.Background(), "sess-1", backendSpawnSpec{Prompt: "continue", Model: "claude-opus-5-5"})
	if err != nil {
		t.Fatal(err)
	}
	var exec factoryExecuteRequest
	_ = json.Unmarshal(f.bodies["POST /api/v0/droid/execute"][0], &exec)
	if exec.Target.Kind != "session" || exec.Target.SessionID != "sess-1" || exec.Model != "" || snap.SessionID != "sess-1" {
		t.Fatalf("resume execute = %+v snap %+v", exec, snap)
	}
}
