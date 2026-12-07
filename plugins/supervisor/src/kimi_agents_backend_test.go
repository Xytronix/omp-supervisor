package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func testKimiAgentsBackend(t *testing.T, options map[string]any) (*cloudFake, *kimiAgentsBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("KIMI_API_KEY", "key_kimi")
	for _, v := range []string{"KIMI_API_VERSION", "KIMI_AGENT_ID", "KIMI_ENVIRONMENT_ID"} {
		t.Setenv(v, "")
	}
	opts := map[string]any{"base_url": srv.URL, "agent_id": "agent_1", "environment_id": "env_1"}
	for k, v := range options {
		opts[k] = v
	}
	b, err := newKimiAgentsBackend("kimi-agents", opts)
	if err != nil {
		t.Fatal(err)
	}
	kb := b.(*kimiAgentsBackend)
	kb.client.sleep = noSleep
	return f, kb
}

func kimiMessage(id, typ, text string) map[string]any {
	return map[string]any{"id": id, "type": typ, "processed_at": "2026-12-07T10:00:00Z", "data": map[string]any{"content": []any{map[string]any{"type": "text", "text": text}}}}
}

func TestKimiAgentsFactoryKeys(t *testing.T) {
	t.Setenv("KIMI_API_KEY", "")
	t.Setenv("KIMI_API_KEY_FILE", "")
	if b, err := backendFactories["kimi-agents"]("kimi-agents", nil); b != nil || err != nil {
		t.Fatalf("no key must stay hidden: %v %v", b, err)
	}
	if _, err := backendFactories["kimi-agents"]("kimi-agents", map[string]any{}); err == nil {
		t.Fatal("machine entry without a key accepted")
	}
	t.Setenv("KIMI_API_KEY", "k")
	b, err := backendFactories["kimi-agents"]("kimi-agents", nil)
	if err != nil || b == nil || b.Kind() != "kimi-agents" || b.Inventories()[0] != "sessions" {
		t.Fatalf("env backend = %v %v", b, err)
	}
}

func TestKimiAgentsSpawnCreatesSessionAndSendsPrompt(t *testing.T) {
	f, b := testKimiAgentsBackend(t, nil)
	f.reply("POST /sessions", http.StatusOK, map[string]any{"id": "sess_1", "status": "idle"})
	f.reply("POST /sessions/sess_1/events", http.StatusAccepted, nil)
	t.Setenv("KIMI_TEST_GH_TOKEN", "ghp_secret")
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it", Title: "Fix",
		Options: map[string]any{"options": map[string]any{"repo": "github.com/o/r", "branch": "dev", "mount_path": "/work/r", "github_token_env": "KIMI_TEST_GH_TOKEN"}}})
	if err != nil {
		t.Fatal(err)
	}
	create := f.last("POST /sessions")
	if create.Header.Get("Authorization") != "Bearer key_kimi" || create.Header.Get("kimi-api-version") != "2026-09-01-beta" {
		t.Fatalf("headers = %v", create.Header)
	}
	body := create.Body
	if body["agent_id"] != "agent_1" || body["environment_id"] != "env_1" || body["title"] != "Fix" {
		t.Fatalf("create body = %v", body)
	}
	res := body["resources"].([]any)[0].(map[string]any)
	if res["type"] != "github_repository" || res["url"] != "https://github.com/o/r" || res["authorization_token"] != "ghp_secret" || res["mount_path"] != "/work/r" || res["checkout"].(map[string]any)["name"] != "dev" {
		t.Fatalf("resource = %v", res)
	}
	ev := f.last("POST /sessions/sess_1/events").Body["events"].([]any)
	msg := ev[0].(map[string]any)
	if len(ev) != 1 || msg["type"] != "user.message" || textBlocks(msg["data"].(map[string]any)["content"]) != "fix it" {
		t.Fatalf("prompt event = %v", ev)
	}
	if snap.Status != "running" || snap.SessionID != "sess_1" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if strings.Contains(string(state), "key_kimi") || strings.Contains(string(state), "ghp_secret") {
		t.Fatalf("state holds a credential: %s", state)
	}
	_, b2 := testKimiAgentsBackend(t, map[string]any{"agent_id": "", "api_version": "2026-10-01"})
	if _, _, err := b2.Spawn(context.Background(), backendSpawnSpec{Prompt: "p"}); err == nil {
		t.Fatal("spawn without agent_id accepted")
	}
}

func TestKimiAgentsRefreshQueuedThenAnswerOnce(t *testing.T) {
	f, b := testKimiAgentsBackend(t, nil)
	state, _ := json.Marshal(agentRun{ID: "sess_1", Status: "running", AwaitTurn: true})
	f.reply("GET /sessions/sess_1", http.StatusOK, map[string]any{"id": "sess_1", "status": "idle"})
	pages := map[string]any{
		"":   map[string]any{"items": []any{kimiMessage("e1", "user.message", "fix it")}, "next_page_token": "p2"},
		"p2": map[string]any{"items": []any{}},
	}
	f.on("GET /sessions/sess_1/events", func(r *http.Request, _ map[string]any) (int, any) {
		return http.StatusOK, pages[r.URL.Query().Get("page_token")]
	})
	next, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || snap.Detail != "queued" || len(events) != 1 || events[0].Role != "user" {
		t.Fatalf("queued refresh: %v %+v %v", err, snap, events)
	}
	pages["p2"] = map[string]any{"items": []any{
		map[string]any{"id": "e2", "type": "session.status", "data": map[string]any{"status": "running"}},
		kimiMessage("e3", "agent.message", "All fixed."),
	}}
	next, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "done" || snap.Report != "All fixed." || len(events) != 1 || events[0].Role != "assistant" || events[0].Text != "All fixed." {
		t.Fatalf("answer refresh: %v %+v %v", err, snap, events)
	}
	if q := f.last("GET /sessions/sess_1/events").Query; !strings.Contains(q, "page_token=p2") || !strings.Contains(q, "limit=100") {
		t.Fatalf("events query = %q", q)
	}
	_, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || len(events) != 0 || snap.Status != "done" {
		t.Fatalf("re-emitted: %v %+v %v", err, snap, events)
	}
	f.reply("GET /sessions/sess_1", http.StatusOK, map[string]any{"id": "sess_1", "status": "idle"})
	pages["p2"] = map[string]any{"items": []any{map[string]any{"id": "e4", "type": "session.error", "data": map[string]any{"message": "quota"}}}}
	_, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "error" || len(events) != 1 || events[0].Text != "error: quota" {
		t.Fatalf("error refresh: %v %+v %v", err, snap, events)
	}
}

func TestKimiAgentsSteerCancelAndList(t *testing.T) {
	f, b := testKimiAgentsBackend(t, nil)
	state, _ := json.Marshal(agentRun{ID: "sess_1", Status: "done", Report: "old"})
	f.reply("POST /sessions/sess_1/events", http.StatusAccepted, nil)
	next, snap, err := b.Steer(context.Background(), state, "now tests")
	if err != nil || snap.Status != "running" || snap.Report != "" {
		t.Fatalf("steer: %v %+v", err, snap)
	}
	msg := f.last("POST /sessions/sess_1/events").Body["events"].([]any)[0].(map[string]any)
	if msg["type"] != "user.message" || textBlocks(msg["data"].(map[string]any)["content"]) != "now tests" {
		t.Fatalf("steer event = %v", msg)
	}
	_, snap, err = b.Cancel(context.Background(), next)
	if err != nil || snap.Status != "canceled" {
		t.Fatalf("cancel: %v %+v", err, snap)
	}
	ev := f.last("POST /sessions/sess_1/events").Body["events"].([]any)
	if len(ev) != 1 || ev[0].(map[string]any)["type"] != "user.interrupt" {
		t.Fatalf("cancel events = %v", ev)
	}
	f.reply("GET /agents", http.StatusOK, map[string]any{"items": []any{map[string]any{"id": "agent_1", "name": "coder"}, map[string]any{"id": "agent_2", "name": "reviewer"}}, "next_page_token": "n"})
	out, err := b.List(context.Background(), "agents", map[string]any{"limit": float64(3), "query": "review"})
	if err != nil {
		t.Fatal(err)
	}
	m := out.(map[string]any)
	if items := m["items"].([]map[string]any); len(items) != 1 || items[0]["id"] != "agent_2" || m["next_cursor"] != "n" || !strings.Contains(f.last("GET /agents").Query, "limit=3") {
		t.Fatalf("list = %v", out)
	}
	if _, err := b.List(context.Background(), "runs", nil); err == nil {
		t.Fatal("unknown inventory accepted")
	}
}
