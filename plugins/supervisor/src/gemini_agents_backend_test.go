package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func clearGeminiAgentsKeys(t *testing.T) {
	t.Helper()
	for _, v := range []string{"GEMINI_AGENTS_API_KEY", "GEMINI_AGENTS_API_KEY_FILE", "GEMINI_API_KEY", "GEMINI_API_KEY_FILE", "GEMINI_AGENTS_API_URL", "GEMINI_AGENTS_POLL_INTERVAL", "GEMINI_AGENTS_API_REVISION"} {
		t.Setenv(v, "")
	}
}

func testGeminiAgentsBackend(t *testing.T) (*cloudFake, *geminiAgentsBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	clearGeminiAgentsKeys(t)
	t.Setenv("GEMINI_AGENTS_API_KEY", "ga-key")
	b, err := newGeminiAgentsBackend(geminiAgentsKind, map[string]any{"base_url": srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ab := b.(*geminiAgentsBackend)
	ab.client.sleep = noSleep
	return f, ab
}

func interactionStep(typ, text string) map[string]any {
	return map[string]any{"type": typ, "content": []any{map[string]any{"type": "text", "text": text}}}
}

func TestGeminiAgentsFactoryKeys(t *testing.T) {
	clearGeminiAgentsKeys(t)
	if b, err := backendFactories[geminiAgentsKind](geminiAgentsKind, nil); b != nil || err != nil {
		t.Fatalf("implicit machine without key = %v %v", b, err)
	}
	if _, err := backendFactories[geminiAgentsKind](geminiAgentsKind, map[string]any{}); err == nil || !strings.Contains(err.Error(), "GEMINI_AGENTS_API_KEY") || !strings.Contains(err.Error(), "GEMINI_API_KEY") {
		t.Fatalf("configured machine without key err = %v", err)
	}

	f, srv := newCloudFake(t)
	f.reply("GET /agents", http.StatusOK, map[string]any{"agents": []any{}})
	keyFile := filepath.Join(t.TempDir(), "gemini.key")
	if err := os.WriteFile(keyFile, []byte("gemini-one\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GEMINI_API_KEY_FILE", keyFile)
	b, err := backendFactories[geminiAgentsKind](geminiAgentsKind, map[string]any{"base_url": srv.URL})
	if err != nil || b == nil {
		t.Fatalf("GEMINI_API_KEY_FILE fallback = %v %v", b, err)
	}
	if _, err := b.List(context.Background(), "agents", nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, []byte("gemini-two"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := b.List(context.Background(), "agents", nil); err != nil {
		t.Fatal(err)
	}
	if got := f.last("GET /agents").Header.Get("X-Goog-Api-Key"); got != "gemini-two" {
		t.Fatalf("key file must be re-read per request: %q", got)
	}

	t.Setenv("GEMINI_AGENTS_API_KEY", "ga-wins")
	b, err = backendFactories[geminiAgentsKind](geminiAgentsKind, map[string]any{"base_url": srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.List(context.Background(), "agents", nil); err != nil {
		t.Fatal(err)
	}
	req := f.last("GET /agents")
	if req.Header.Get("X-Goog-Api-Key") != "ga-wins" || req.Header.Get("Authorization") != "" || req.Header.Get("Api-Revision") != geminiAgentsAPIRevision {
		t.Fatalf("headers = %v", req.Header)
	}
	caps := capabilitiesOf(b)
	if !caps.Steer || !caps.Resume || !caps.Cancel || !caps.Events || caps.SteerMode != steerModeFollowUp {
		t.Fatalf("capabilities = %+v", caps)
	}
}

func TestGeminiAgentsSpawnSendsDocumentedBody(t *testing.T) {
	f, b := testGeminiAgentsBackend(t)
	f.reply("POST /interactions", http.StatusOK, map[string]any{"id": "ia_1", "status": "in_progress", "environment_id": "env_1"})
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix the tests", Model: "gemini-agents/gemini-4-carbon",
		Options: map[string]any{"options": map[string]any{
			"repos":            []any{"github.com/o/r", "https://gitlab.example.com/g/lib.git"},
			"sources":          []any{map[string]any{"type": "inline", "target": "/workspace/notes.md", "content": "hi"}},
			"network":          map[string]any{"allowlist": []any{map[string]any{"domain": "github.com", "transform": map[string]any{"Authorization": "Basic c2VjcmV0"}}}},
			"max_total_tokens": float64(50000),
		}}})
	if err != nil {
		t.Fatal(err)
	}
	body := f.last("POST /interactions").Body
	cfg := body["agent_config"].(map[string]any)
	env := body["environment"].(map[string]any)
	srcs := env["sources"].([]any)
	if body["agent"] != geminiAgentsAgent || body["input"] != "fix the tests" || body["background"] != true ||
		cfg["type"] != "antigravity" || cfg["model"] != "gemini-4-carbon" || cfg["max_total_tokens"] != float64(50000) {
		t.Fatalf("body = %v", body)
	}
	gh, gl, inline := srcs[0].(map[string]any), srcs[1].(map[string]any), srcs[2].(map[string]any)
	if env["type"] != "remote" || len(srcs) != 3 || gh["type"] != "repository" || gh["source"] != "https://github.com/o/r" || gh["target"] != "/workspace/r" ||
		gl["source"] != "https://gitlab.example.com/g/lib.git" || gl["target"] != "/workspace/lib" || inline["type"] != "inline" || env["network"] == nil {
		t.Fatalf("environment = %v", env)
	}
	if snap.Status != "running" || snap.SessionID != "ia_1" || snap.Model != "gemini-4-carbon" || snap.Fields["environment_id"] != "env_1" || snap.Fields["agent"] != geminiAgentsAgent {
		t.Fatalf("snapshot = %+v", snap)
	}
	if s := string(state); strings.Contains(s, "ga-key") || strings.Contains(s, "c2VjcmV0") {
		t.Fatalf("state holds a credential: %s", s)
	}

	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"environment": "env_9"}}); err != nil {
		t.Fatal(err)
	}
	if body := f.last("POST /interactions").Body; body["environment"] != "env_9" || body["agent_config"] != nil {
		t.Fatalf("existing environment body = %v", body)
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"environment": "env_9", "repo": "o/r"}}); err == nil {
		t.Fatal("sources on an existing environment accepted")
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Model: "gemini-4-neon", Options: map[string]any{"agent": "data-analyst"}}); err == nil {
		t.Fatal("model override on a managed agent accepted")
	}
	if n := len(f.calls("POST /interactions")); n != 2 {
		t.Fatalf("invalid spawns reached the API: %d creates", n)
	}
}

func TestGeminiAgentsRefreshEmitsStepsOnceAndCompletes(t *testing.T) {
	f, b := testGeminiAgentsBackend(t)
	state, _ := json.Marshal(agentRun{ID: "ia_1", Status: "running", Refs: map[string]string{"agent": geminiAgentsAgent}})
	steps := []any{interactionStep("user_input", "fix the tests"), map[string]any{"type": "code_execution_call", "id": "c1", "arguments": map[string]any{"language": "bash", "code": "go test ./..."}}}
	f.on("GET /interactions/ia_1", func(*http.Request, map[string]any) (int, any) {
		return http.StatusOK, map[string]any{"id": "ia_1", "status": "in_progress", "environment_id": "env_1", "steps": steps}
	})
	next, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || len(events) != 2 || events[0].Role != "user" || !strings.Contains(events[1].Text, "go test ./...") {
		t.Fatalf("running refresh: %v %+v %v", err, snap, events)
	}
	next, _, events, err = b.Refresh(context.Background(), next)
	if err != nil || len(events) != 0 {
		t.Fatalf("re-emitted steps: %v %v", err, events)
	}
	steps = append(steps,
		map[string]any{"type": "code_execution_result", "call_id": "c1", "result": "ok"},
		map[string]any{"type": "thought", "summary": []any{map[string]any{"type": "text", "text": "tests pass"}}},
		interactionStep("model_output", "All tests pass."),
		interactionStep("model_output", "Done."))
	f.on("GET /interactions/ia_1", func(*http.Request, map[string]any) (int, any) {
		return http.StatusOK, map[string]any{"id": "ia_1", "status": "completed", "environment_id": "env_1", "steps": steps, "usage": map[string]any{"total_tokens": 1234}}
	})
	next, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "done" || snap.Report != "All tests pass.\n\nDone." || len(events) != 3 || events[0].Text != "Thought: tests pass" {
		t.Fatalf("completed refresh: %v %+v %v", err, snap, events)
	}
	if snap.Usage == nil || snap.Usage.Unit != "tokens" || snap.Usage.Used != 1234 {
		t.Fatalf("usage = %+v", snap.Usage)
	}
	_, _, events, err = b.Refresh(context.Background(), next)
	if err != nil || len(events) != 0 {
		t.Fatalf("re-emitted after completion: %v %v", err, events)
	}
}

func TestGeminiAgentsStatusMapping(t *testing.T) {
	f, b := testGeminiAgentsBackend(t)
	cases := []struct {
		vendor   map[string]any
		status   string
		contains string
	}{
		{map[string]any{"status": "incomplete"}, "done", "incomplete"},
		{map[string]any{"status": "requires_continuation", "continuation_token": "tok"}, "done", "steer to continue"},
		{map[string]any{"status": "failed", "errors": []any{map[string]any{"code": "x", "message": "sandbox crashed"}}}, "error", "sandbox crashed"},
		{map[string]any{"status": "requires_action", "steps": []any{map[string]any{"type": "function_call", "id": "f1", "name": "get_weather", "arguments": map[string]any{}}}}, "error", "get_weather"},
		{map[string]any{"status": "cancelled"}, "canceled", "cancelled"},
	}
	for _, c := range cases {
		c.vendor["id"] = "ia_1"
		f.reply("GET /interactions/ia_1", http.StatusOK, c.vendor)
		state, _ := json.Marshal(agentRun{ID: "ia_1", Status: "running"})
		_, snap, _, err := b.Refresh(context.Background(), state)
		if err != nil || snap.Status != c.status || !strings.Contains(snap.Detail, c.contains) {
			t.Fatalf("%v: %v %+v", c.vendor["status"], err, snap)
		}
	}
}

func TestGeminiAgentsSteerChainsFollowUpInSameEnvironment(t *testing.T) {
	f, b := testGeminiAgentsBackend(t)
	f.reply("POST /interactions", http.StatusOK, map[string]any{"id": "ia_2", "status": "in_progress", "environment_id": "env_1"})
	done, _ := json.Marshal(agentRun{ID: "ia_1", Status: "done", Model: "gemini-4-neon", Report: "old", Offset: 7,
		Refs: map[string]string{"agent": geminiAgentsAgent, "environment_id": "env_1", "_continuation_token": "tok", "_max_total_tokens": "9000", "_turn_tokens": "100"}})
	next, snap, err := b.Steer(context.Background(), done, "now add docs")
	if err != nil || snap.Status != "running" || snap.SessionID != "ia_2" || snap.Report != "" {
		t.Fatalf("steer: %v %+v", err, snap)
	}
	body := f.last("POST /interactions").Body
	cfg := body["agent_config"].(map[string]any)
	if body["previous_interaction_id"] != "ia_1" || body["environment"] != "env_1" || body["input"] != "now add docs" || body["continuation_token"] != "tok" ||
		body["background"] != true || cfg["model"] != "gemini-4-neon" || cfg["max_total_tokens"] != float64(9000) {
		t.Fatalf("follow-up body = %v", body)
	}

	f.reply("GET /interactions/ia_2", http.StatusOK, map[string]any{"id": "ia_2", "status": "in_progress", "environment_id": "env_1", "steps": []any{interactionStep("user_input", "now add docs")},
		"usage": map[string]any{"total_tokens": 50}})
	next, snap, events, err := b.Refresh(context.Background(), next)
	if err != nil || len(events) != 1 || events[0].ID != "ia_2#0" || snap.Usage == nil || snap.Usage.Used != 150 {
		t.Fatalf("follow-up refresh: %v %+v %v", err, snap, events)
	}

	next, snap, err = b.Steer(context.Background(), next, "and a changelog")
	if err != nil || snap.Status != "running" || !strings.Contains(snap.Detail, "queued") || len(f.calls("POST /interactions")) != 1 {
		t.Fatalf("steer while running must queue: %v %+v", err, snap)
	}
	if _, ok := snap.Fields["_queued"]; ok {
		t.Fatalf("queued text leaked into status fields: %v", snap.Fields)
	}
	f.reply("GET /interactions/ia_2", http.StatusOK, map[string]any{"id": "ia_2", "status": "completed", "environment_id": "env_1",
		"steps": []any{interactionStep("user_input", "now add docs"), interactionStep("model_output", "Docs added.")}})
	f.reply("POST /interactions", http.StatusOK, map[string]any{"id": "ia_3", "status": "in_progress", "environment_id": "env_1"})
	_, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "running" || snap.SessionID != "ia_3" || len(events) != 1 || events[0].Text != "Docs added." {
		t.Fatalf("queued delivery: %v %+v %v", err, snap, events)
	}
	if body := f.last("POST /interactions").Body; body["previous_interaction_id"] != "ia_2" || body["environment"] != "env_1" || body["input"] != "and a changelog" {
		t.Fatalf("queued follow-up body = %v", body)
	}
}

func TestGeminiAgentsResumeContinuesInteraction(t *testing.T) {
	f, b := testGeminiAgentsBackend(t)
	f.reply("GET /interactions/ia_old", http.StatusOK, map[string]any{"id": "ia_old", "status": "completed", "agent": "data-analyst", "environment_id": "env_7"})
	f.reply("POST /interactions", http.StatusOK, map[string]any{"id": "ia_new", "status": "in_progress", "environment_id": "env_7"})
	_, snap, err := b.Resume(context.Background(), "ia_old", backendSpawnSpec{Prompt: "continue"})
	if err != nil || snap.SessionID != "ia_new" || snap.Status != "running" {
		t.Fatalf("resume: %v %+v", err, snap)
	}
	body := f.last("POST /interactions").Body
	if body["agent"] != "data-analyst" || body["previous_interaction_id"] != "ia_old" || body["environment"] != "env_7" || body["agent_config"] != nil {
		t.Fatalf("resume body = %v", body)
	}
	f.reply("GET /interactions/ia_busy", http.StatusOK, map[string]any{"id": "ia_busy", "status": "in_progress"})
	if _, _, err := b.Resume(context.Background(), "ia_busy", backendSpawnSpec{Prompt: "p"}); err == nil {
		t.Fatal("resume of a running interaction accepted")
	}
}

func TestGeminiAgentsCancel(t *testing.T) {
	f, b := testGeminiAgentsBackend(t)
	f.reply("POST /interactions/ia_1/cancel", http.StatusOK, map[string]any{"id": "ia_1", "status": "cancelled", "usage": map[string]any{"total_tokens": 77}})
	state, _ := json.Marshal(agentRun{ID: "ia_1", Status: "running", Refs: map[string]string{"_queued": "later"}})
	next, snap, err := b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" || len(f.calls("POST /interactions/ia_1/cancel")) != 1 || snap.Usage == nil || snap.Usage.Used != 77 {
		t.Fatalf("cancel: %v %+v", err, snap)
	}
	if strings.Contains(string(next), "later") {
		t.Fatalf("queued follow-up survived cancel: %s", next)
	}
	f.reply("POST /interactions/ia_2/cancel", http.StatusNotFound, `{"error":{"code":404,"message":"gone"}}`)
	gone, _ := json.Marshal(agentRun{ID: "ia_2", Status: "running"})
	if _, snap, err := b.Cancel(context.Background(), gone); err != nil || snap.Status != "canceled" {
		t.Fatalf("cancel of a vanished interaction: %v %+v", err, snap)
	}
}

func TestGeminiAgentsInventoriesRedactSecrets(t *testing.T) {
	f, b := testGeminiAgentsBackend(t)
	f.reply("GET /environments", http.StatusOK, map[string]any{"environments": []any{map[string]any{"id": "env_1", "status": "active", "environment_key": "ek-secret",
		"network": map[string]any{"allowlist": []any{map[string]any{"domain": "github.com", "transform": map[string]any{"Authorization": "Bearer ghp-secret"}}}}}}, "next_page_token": "n"})
	f.reply("GET /credentials", http.StatusOK, map[string]any{"credentials": []any{map[string]any{"id": "github-production", "type": "bearer_token", "status": "active", "value": "cred-secret"}}})
	f.reply("GET /interactions/ia_1", http.StatusOK, map[string]any{"id": "ia_1", "status": "completed",
		"tools":       []any{map[string]any{"type": "mcp_server", "name": "w", "headers": map[string]any{"Authorization": "Bearer mcp-secret"}}},
		"environment": map[string]any{"type": "remote", "network": map[string]any{"allowlist": []any{map[string]any{"domain": "x", "transform": map[string]any{"X-Key": "net-secret"}}}}},
		"steps":       []any{interactionStep("user_input", "hi"), interactionStep("model_output", "hello")}})
	ctx := context.Background()
	envs, err := b.List(ctx, "environments", map[string]any{"limit": float64(5)})
	if err != nil || !strings.Contains(f.last("GET /environments").Query, "page_size=5") || envs.(map[string]any)["next_page_token"] != "n" {
		t.Fatalf("environments: %v %v", envs, err)
	}
	creds, err := b.List(ctx, "credentials", nil)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := b.List(ctx, "session", map[string]any{"session_id": "ia_1"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal([]any{envs, creds, sess})
	for _, secret := range []string{"ek-secret", "ghp-secret", "cred-secret", "mcp-secret", "net-secret", "ga-key"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("inventory leaked %s: %s", secret, raw)
		}
	}
	if msgs := sess.(map[string]any)["messages"].([]map[string]any); len(msgs) != 2 || msgs[1]["text"] != "hello" {
		t.Fatalf("session messages = %v", msgs)
	}
	models, err := b.List(ctx, "models", nil)
	if err != nil || !containsString(models.(map[string]any)["models"].([]string), "gemini-4-carbon") {
		t.Fatalf("models = %v %v", models, err)
	}
	if _, err := b.List(ctx, "sessions", nil); err == nil {
		t.Fatal("sessions inventory accepted without a list endpoint")
	}
}

func TestGeminiAgentsUsesOmpGoogleKey(t *testing.T) {
	resetBackendCaches(t)
	clearGeminiAgentsKeys(t)
	_, opts := fakeBroker(t, []map[string]any{brokerKeyEntry(80, "google", "AIza-omp")}, nil)
	vendor, srv := newCloudFake(t)
	vendor.reply("GET /agents", http.StatusOK, map[string]any{"agents": []any{}})
	t.Setenv("SUPERVISOR_AUTH_BROKER_URL", opts["auth_broker_url"].(string))
	t.Setenv("GEMINI_AGENTS_API_URL", srv.URL)
	b, err := backendFactories[geminiAgentsKind](geminiAgentsKind, nil)
	if err != nil || b == nil {
		t.Fatalf("an omp google API key must enable the implicit machine: %v, %v", b, err)
	}
	if _, err := b.List(context.Background(), "agents", nil); err != nil {
		t.Fatal(err)
	}
	if got := vendor.last("GET /agents").Header.Get("X-Goog-Api-Key"); got != "AIza-omp" {
		t.Fatalf("omp key: %q", got)
	}
	if !containsString(b.Inventories(), "accounts") {
		t.Fatalf("inventories = %v", b.Inventories())
	}
}
