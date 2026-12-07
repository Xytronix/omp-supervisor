package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func testWarpBackend(t *testing.T, options map[string]any) (*cloudFake, *warpBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("WARP_API_KEY", "key_warp")
	t.Setenv("WARP_TEAM_UID", "")
	t.Setenv("WARP_ENVIRONMENT_ID", "")
	opts := map[string]any{"base_url": srv.URL}
	for k, v := range options {
		opts[k] = v
	}
	b, err := newWarpBackend("warp", opts)
	if err != nil {
		t.Fatal(err)
	}
	wb := b.(*warpBackend)
	wb.client.sleep = noSleep
	return f, wb
}

func warpConversationJSON(steps ...any) map[string]any {
	return map[string]any{"conversation_id": "conv-1", "steps": steps}
}

func warpMessage(role, text string) map[string]any {
	return map[string]any{"role": role, "content": []any{map[string]any{"type": "text", "text": text}}}
}

func TestWarpFactoryKeys(t *testing.T) {
	t.Setenv("WARP_API_KEY", "")
	t.Setenv("WARP_API_KEY_FILE", "")
	if b, err := backendFactories["warp"]("warp", nil); b != nil || err != nil {
		t.Fatalf("warp without a key must stay hidden: %v %v", b, err)
	}
	if _, err := backendFactories["warp"]("warp", map[string]any{}); err == nil {
		t.Fatal("warp machine entry without a key accepted")
	}
	t.Setenv("WARP_API_KEY", "k")
	b, err := backendFactories["warp"]("warp", map[string]any{"default_model": "claude-x"})
	if err != nil || b == nil || b.Kind() != "warp" || strings.Join(b.Models(), ",") != "default,claude-x" {
		t.Fatalf("warp with key = %v %v", b, err)
	}
}

func TestWarpSpawnSendsDocumentedCreateBody(t *testing.T) {
	f, b := testWarpBackend(t, map[string]any{"team_uid": "team-1", "environment_id": "env-machine"})
	f.reply("POST /agent/runs", http.StatusOK, map[string]any{"run_id": "run-1", "state": "QUEUED", "task_id": "task-1"})
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it", Model: "warp/gpt-x", Title: "Fix",
		Options: map[string]any{"options": map[string]any{"environment_id": "env-2", "mode": "plan", "skill": "review"}}})
	if err != nil {
		t.Fatal(err)
	}
	req := f.last("POST /agent/runs")
	if req.Header.Get("Authorization") != "Bearer key_warp" || req.Header.Get("X-Warp-Team-Uid") != "team-1" {
		t.Fatalf("headers = %v", req.Header)
	}
	body := req.Body
	cfg := body["config"].(map[string]any)
	meta := body["metadata"].(map[string]any)
	if body["prompt"] != "fix it" || body["title"] != "Fix" || body["mode"] != "plan" || body["skill"] != "review" || cfg["model_id"] != "gpt-x" || cfg["environment_id"] != "env-2" || meta["supervisor-job"] != "sub_1" {
		t.Fatalf("create body = %v", body)
	}
	if snap.Status != "running" || snap.SessionID != "run-1" || snap.Model != "gpt-x" || snap.Fields["task_id"] != "task-1" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if strings.Contains(string(state), "key_warp") {
		t.Fatalf("state holds the key: %s", state)
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"mode": "chaos"}}); err == nil {
		t.Fatal("invalid mode accepted")
	}
}

func TestWarpRefreshMapsStatesAndEmitsEventsOnce(t *testing.T) {
	f, b := testWarpBackend(t, nil)
	state, _ := json.Marshal(agentRun{ID: "run-1", Status: "running", AwaitTurn: true})
	f.reply("GET /agent/runs/run-1", http.StatusOK, map[string]any{"run_id": "run-1", "state": "INPROGRESS"})
	f.reply("GET /agent/runs/run-1/conversation", http.StatusNotFound, `{"error":{"code":"not_found","message":"no conversation"}}`)
	next, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || snap.Detail != "inprogress" || len(events) != 0 {
		t.Fatalf("in progress: %v %+v %v", err, snap, events)
	}
	f.reply("GET /agent/runs/run-1", http.StatusOK, map[string]any{
		"run_id": "run-1", "state": "SUCCEEDED", "session_link": "https://warp.example/s/1", "conversation_id": "conv-1",
		"artifacts":     []any{map[string]any{"artifact_type": "PULL_REQUEST", "data": map[string]any{"url": "https://github.com/o/r/pull/3", "branch": "b"}}},
		"request_usage": map[string]any{"inference_cost_usd": 0.5, "compute_cost_usd": 0.25},
		"agent_config":  map[string]any{"model_id": "gpt-x"},
	})
	f.reply("GET /agent/runs/run-1/conversation", http.StatusOK, warpConversationJSON(
		map[string]any{"id": "s1", "messages": []any{warpMessage("user", "fix it"), warpMessage("tool", "ls"), warpMessage("assistant", "Looking.")},
			"steps": []any{map[string]any{"id": "s1a", "messages": []any{warpMessage("assistant", "Done.")}}}},
	))
	next, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "done" || len(events) != 3 {
		t.Fatalf("succeeded: %v %+v %v", err, snap, events)
	}
	if events[0].ID != "s1/0" || events[0].Role != "user" || events[1].ID != "s1/2" || events[2].ID != "s1a/0" || events[2].Text != "Done." {
		t.Fatalf("events = %+v", events)
	}
	if snap.Report != "Looking.\n\nDone." || snap.Fields["url"] != "https://warp.example/s/1" || snap.Model != "gpt-x" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if prs, _ := snap.Fields["pull_requests"].([]string); len(prs) != 1 || snap.Usage == nil || snap.Usage.Unit != "usd" || snap.Usage.Used != 0.75 {
		t.Fatalf("prs/usage = %v %+v", snap.Fields, snap.Usage)
	}
	_, _, events, err = b.Refresh(context.Background(), next)
	if err != nil || len(events) != 0 {
		t.Fatalf("events re-emitted: %v %v", err, events)
	}
	for vendor, want := range map[string]string{"BLOCKED": "done", "FAILED": "error", "CANCELLED": "canceled", "CLAIMED": "running"} {
		st, _ := json.Marshal(agentRun{ID: "run-2"})
		f.reply("GET /agent/runs/run-2", http.StatusOK, map[string]any{"run_id": "run-2", "state": vendor, "status_message": map[string]any{"message": "boom"}})
		f.reply("GET /agent/runs/run-2/conversation", http.StatusOK, warpConversationJSON())
		_, snap, _, err := b.Refresh(context.Background(), st)
		if err != nil || snap.Status != want {
			t.Fatalf("%s -> %v %+v", vendor, err, snap)
		}
		if vendor == "FAILED" && snap.Detail != "boom" {
			t.Fatalf("failed detail = %q", snap.Detail)
		}
	}
}

func TestWarpSteerSendsFollowUpAndWaitsForNewTurn(t *testing.T) {
	f, b := testWarpBackend(t, nil)
	state, _ := json.Marshal(agentRun{ID: "run-1", State: "SUCCEEDED", Status: "done", Report: "old", Seen: []string{"s1/0"}})
	f.reply("POST /agent/runs/run-1/followups", http.StatusOK, map[string]any{"followup_id": "fu-1"})
	next, snap, err := b.Steer(context.Background(), state, "now tests")
	if err != nil || snap.Status != "running" || snap.Report != "" {
		t.Fatalf("steer: %v %+v", err, snap)
	}
	if body := f.last("POST /agent/runs/run-1/followups").Body; body["message"] != "now tests" {
		t.Fatalf("followup body = %v", body)
	}

	f.reply("GET /agent/runs/run-1", http.StatusOK, map[string]any{"run_id": "run-1", "state": "SUCCEEDED"})
	f.reply("GET /agent/runs/run-1/conversation", http.StatusOK, warpConversationJSON(map[string]any{"id": "s1", "messages": []any{warpMessage("assistant", "old")}}))
	next, snap, events, err := b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "running" || snap.Detail != "queued" || len(events) != 0 {
		t.Fatalf("stale state: %v %+v %v", err, snap, events)
	}
	f.reply("GET /agent/runs/run-1/conversation", http.StatusOK, warpConversationJSON(
		map[string]any{"id": "s1", "messages": []any{warpMessage("assistant", "old")}},
		map[string]any{"id": "s2", "messages": []any{warpMessage("user", "now tests"), warpMessage("assistant", "tests pass")}},
	))
	_, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "done" || snap.Report != "tests pass" || len(events) != 2 {
		t.Fatalf("answered: %v %+v %v", err, snap, events)
	}
}

func TestWarpCancelAndList(t *testing.T) {
	f, b := testWarpBackend(t, nil)
	state, _ := json.Marshal(agentRun{ID: "run-1", State: "INPROGRESS", Status: "running"})
	f.reply("POST /agent/runs/run-1/cancel", http.StatusOK, map[string]any{})
	_, snap, err := b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" || len(f.calls("POST /agent/runs/run-1/cancel")) != 1 {
		t.Fatalf("cancel: %v %+v", err, snap)
	}
	f.reply("GET /agent/runs", http.StatusOK, map[string]any{"runs": []any{map[string]any{"run_id": "a", "title": "alpha"}, map[string]any{"run_id": "b", "title": "beta"}}, "page_info": map[string]any{"has_next_page": false}})
	out, err := b.List(context.Background(), "sessions", map[string]any{"query": "beta", "limit": float64(5)})
	if err != nil {
		t.Fatal(err)
	}
	items := out.(map[string]any)["items"].([]map[string]any)
	if len(items) != 1 || items[0]["run_id"] != "b" || f.last("GET /agent/runs").Query != "limit=5" {
		t.Fatalf("sessions = %v query %q", out, f.last("GET /agent/runs").Query)
	}
	f.reply("GET /agent/models", http.StatusOK, []any{map[string]any{"id": "gpt-x"}})
	out, err = b.List(context.Background(), "models", nil)
	if err != nil || len(out.(map[string]any)["items"].([]map[string]any)) != 1 {
		t.Fatalf("models = %v %v", out, err)
	}
	if _, err := b.List(context.Background(), "bogus", nil); err == nil {
		t.Fatal("unknown inventory accepted")
	}
}
