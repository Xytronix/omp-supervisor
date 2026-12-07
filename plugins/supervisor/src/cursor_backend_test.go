package main

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"testing"
)

func testCursorBackend(t *testing.T, flavor cursorFlavor) (*cloudFake, *cursorBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv(flavor.keyEnv, "key_"+flavor.kind)
	b, err := newCursorBackend(flavor, flavor.kind, map[string]any{"base_url": srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	cb := b.(*cursorBackend)
	cb.client.sleep = noSleep
	return f, cb
}

func cursorRunJSON(id, status, result string) map[string]any {
	out := map[string]any{"id": id, "agentId": "bc-a", "status": status, "createdAt": "2026-12-07T10:00:00Z", "updatedAt": "2026-12-07T10:01:00Z"}
	if result != "" {
		out["result"] = result
	}
	return out
}

func TestCursorFactoryKeys(t *testing.T) {
	t.Setenv("CURSOR_API_KEY", "")
	t.Setenv("CURSOR_API_KEY_FILE", "")
	t.Setenv("GROK_CLOUD_API_KEY", "")
	t.Setenv("GROK_CLOUD_API_KEY_FILE", "")
	for _, kind := range []string{"cursor", "grok-cloud"} {
		if b, err := backendFactories[kind](kind, nil); b != nil || err != nil {
			t.Fatalf("%s without a key must stay hidden: %v %v", kind, b, err)
		}
		if _, err := backendFactories[kind](kind, map[string]any{}); err == nil {
			t.Fatalf("%s machine entry without a key accepted", kind)
		}
	}
	t.Setenv("GROK_CLOUD_API_KEY", "gk")
	b, err := backendFactories["grok-cloud"]("grok-cloud", nil)
	if err != nil || b == nil || b.Kind() != "grok-cloud" {
		t.Fatalf("grok-cloud with key = %v %v", b, err)
	}
}

func TestCursorSpawnSendsDocumentedCreateBody(t *testing.T) {
	f, b := testCursorBackend(t, cursorFlavorGrok)
	f.reply("POST /v1/agents", http.StatusCreated, map[string]any{
		"agent": map[string]any{"id": "bc-a", "status": "ACTIVE", "url": "https://grok.example/agents/bc-a", "env": map[string]any{"type": "cloud"}, "createdAt": "x", "updatedAt": "x"},
		"run":   cursorRunJSON("run-1", "CREATING", ""),
	})
	t.Setenv("CURSOR_TEST_SECRET", "v1")
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it", Model: "grok-cloud/composer-2", Title: "Fix",
		Options: map[string]any{"options": map[string]any{"repos": []any{"github.com/o/r@dev"}, "auto_create_pr": true, "secret_env": "CURSOR_TEST_SECRET", "mode": "plan"}}})
	if err != nil {
		t.Fatal(err)
	}
	req := f.last("POST /v1/agents")
	if req.Header.Get("Authorization") != "Bearer key_grok-cloud" {
		t.Fatalf("auth header = %q", req.Header.Get("Authorization"))
	}
	body := req.Body
	if body["prompt"].(map[string]any)["text"] != "fix it" || body["model"].(map[string]any)["id"] != "composer-2" || body["name"] != "Fix" || body["autoCreatePR"] != true || body["mode"] != "plan" {
		t.Fatalf("create body = %v", body)
	}
	if !regexp.MustCompile(`^bc-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`).MatchString(body["agentId"].(string)) || body["agentId"] != cursorAgentID("sub_1") {
		t.Fatalf("agentId = %v", body["agentId"])
	}
	repo := body["repos"].([]any)[0].(map[string]any)
	if repo["url"] != "https://github.com/o/r" || repo["startingRef"] != "dev" || body["envVars"].(map[string]any)["CURSOR_TEST_SECRET"] != "v1" {
		t.Fatalf("repos/env = %v %v", repo, body["envVars"])
	}
	if _, set := body["env"]; set {
		t.Fatalf("env sent without env options: %v", body["env"])
	}
	if snap.Status != "running" || snap.SessionID != "bc-a" || snap.Model != "composer-2" || snap.Fields["url"] != "https://grok.example/agents/bc-a" {
		t.Fatalf("snapshot = %+v", snap)
	}
	var r cursorRun
	_ = json.Unmarshal(state, &r)
	if r.RunID != "run-1" || strings.Contains(string(state), "key_") {
		t.Fatalf("state = %s", state)
	}
}

func TestCursorRefreshReportsResultOnceWithUsage(t *testing.T) {
	f, b := testCursorBackend(t, cursorFlavorCursor)
	state, _ := json.Marshal(cursorRun{AgentID: "bc-a", RunID: "run-1", RunStatus: "RUNNING"})
	f.reply("GET /v1/agents/bc-a/runs/run-1", http.StatusOK, cursorRunJSON("run-1", "RUNNING", ""))
	next, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || len(events) != 0 || snap.Report != "" {
		t.Fatalf("running refresh: %v %+v %v", err, snap, events)
	}
	done := cursorRunJSON("run-1", "FINISHED", "All set.")
	done["git"] = map[string]any{"branches": []any{map[string]any{"repoUrl": "github.com/o/r", "branch": "cursor/fix", "prUrl": "https://github.com/o/r/pull/7"}}}
	f.reply("GET /v1/agents/bc-a/runs/run-1", http.StatusOK, done)
	f.reply("GET /v1/agents/bc-a", http.StatusOK, map[string]any{"id": "bc-a", "status": "ACTIVE", "url": "u", "latestRunId": "run-1"})
	f.reply("GET /v1/agents/bc-a/usage", http.StatusOK, map[string]any{"totalUsage": map[string]any{"inputTokens": 10, "outputTokens": 5, "cacheWriteTokens": 0, "cacheReadTokens": 1, "totalTokens": 16}, "runs": []any{}})
	next, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "done" || snap.Report != "All set." || len(events) != 1 || events[0].Text != "All set." || events[0].Role != "assistant" {
		t.Fatalf("finished refresh: %v %+v %v", err, snap, events)
	}
	if snap.Usage == nil || snap.Usage.Unit != "tokens" || snap.Usage.Used != 16 || snap.Fields["git"] == nil {
		t.Fatalf("usage/git = %+v %v", snap.Usage, snap.Fields)
	}
	_, _, events, err = b.Refresh(context.Background(), next)
	if err != nil || len(events) != 0 {
		t.Fatalf("result re-emitted: %v %v", err, events)
	}
}

func TestCursorSteerFollowUpAndQueuedSteer(t *testing.T) {
	f, b := testCursorBackend(t, cursorFlavorCursor)
	finished, _ := json.Marshal(cursorRun{AgentID: "bc-a", RunID: "run-1", RunStatus: "FINISHED", Result: "old", Reported: "run-1"})
	f.reply("POST /v1/agents/bc-a/runs", http.StatusCreated, map[string]any{"run": cursorRunJSON("run-2", "CREATING", "")})
	next, snap, err := b.Steer(context.Background(), finished, "now tests")
	if err != nil || snap.Status != "running" || snap.Report != "" {
		t.Fatalf("follow-up: %v %+v", err, snap)
	}
	if body := f.last("POST /v1/agents/bc-a/runs").Body; body["delivery"] != nil || body["prompt"].(map[string]any)["text"] != "now tests" {
		t.Fatalf("follow-up body = %v", body)
	}
	var r cursorRun
	_ = json.Unmarshal(next, &r)
	if r.RunID != "run-2" {
		t.Fatalf("run not switched: %+v", r)
	}
	f.reply("POST /v1/agents/bc-a/runs", http.StatusAccepted, map[string]any{"delivery": "queued"})
	next, snap, err = b.Steer(context.Background(), next, "also lint")
	if err != nil || snap.Status != "running" || snap.Detail != "queued" {
		t.Fatalf("queued steer: %v %+v", err, snap)
	}
	if body := f.last("POST /v1/agents/bc-a/runs").Body; body["delivery"] != "steer" {
		t.Fatalf("steer body = %v", body)
	}
	f.reply("GET /v1/agents/bc-a/runs/run-2", http.StatusOK, cursorRunJSON("run-2", "FINISHED", "tests pass"))
	f.reply("GET /v1/agents/bc-a", http.StatusOK, map[string]any{"id": "bc-a", "status": "ACTIVE", "url": "u", "latestRunId": "run-3"})
	f.reply("GET /v1/agents/bc-a/runs/run-3", http.StatusOK, cursorRunJSON("run-3", "RUNNING", ""))
	next, snap, events, err := b.Refresh(context.Background(), next)
	_ = json.Unmarshal(next, &r)
	if err != nil || snap.Status != "running" || r.RunID != "run-3" || r.Queued || len(events) != 1 || events[0].Text != "tests pass" {
		t.Fatalf("queued run not adopted: %v %+v %+v %v", err, snap, r, events)
	}
}

func TestCursorCancelStopsActiveRunAndIdempotentCreate(t *testing.T) {
	f, b := testCursorBackend(t, cursorFlavorCursor)
	state, _ := json.Marshal(cursorRun{AgentID: "bc-a", RunID: "run-1", RunStatus: "RUNNING"})
	f.reply("POST /v1/agents/bc-a/runs/run-1/cancel", http.StatusOK, map[string]any{"id": "run-1"})
	_, snap, err := b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" || len(f.calls("POST /v1/agents/bc-a/runs/run-1/cancel")) != 1 {
		t.Fatalf("cancel: %v %+v", err, snap)
	}
	id := cursorAgentID("sub_9")
	f.reply("POST /v1/agents", http.StatusConflict, `{"error":{"code":"conflict","message":"agent exists"}}`)
	f.reply("GET /v1/agents/"+id, http.StatusOK, map[string]any{"id": id, "status": "ACTIVE", "url": "u", "latestRunId": "run-9"})
	_, snap, err = b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_9", Prompt: "p"})
	if err != nil || snap.SessionID != id {
		t.Fatalf("idempotent create: %v %+v", err, snap)
	}
}
