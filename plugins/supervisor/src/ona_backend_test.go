package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

const onaPath = "/gitpod.v1.AgentService/"

func testOnaBackend(t *testing.T, options map[string]any) (*cloudFake, *onaBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("ONA_API_KEY", "ona_secret_token")
	t.Setenv("ONA_AGENT_ID", "")
	t.Setenv("ONA_PROJECT_ID", "")
	opts := map[string]any{"base_url": srv.URL}
	for k, v := range options {
		opts[k] = v
	}
	b, err := newOnaBackend(onaKind, opts)
	if err != nil {
		t.Fatal(err)
	}
	ob := b.(*onaBackend)
	ob.client.sleep = noSleep
	return f, ob
}

func onaExecutionJSON(phase, activity, judgement, version string) map[string]any {
	return map[string]any{"agentExecution": map[string]any{"id": "ae1", "metadata": map[string]any{"name": "Fix"}, "status": map[string]any{
		"phase": phase, "currentActivity": activity, "judgement": judgement, "statusVersion": version,
		"conversationUrl": "https://ona.example/ae1", "inputTokensUsed": "1000", "outputTokensUsed": "250", "supportedModel": "SUPPORTED_MODEL_SONNET",
		"outputs": map[string]any{"pr": "https://github.com/o/r/pull/1"},
	}}}
}

func onaSpawned(t *testing.T, f *cloudFake, b *onaBackend) json.RawMessage {
	t.Helper()
	f.reply("POST "+onaPath+"StartAgent", http.StatusOK, map[string]any{"agentExecutionId": "ae1"})
	f.reply("POST "+onaPath+"SendToAgentExecution", http.StatusOK, map[string]any{})
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it", Options: map[string]any{"project_id": "p1"}})
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func TestOnaFactoryKeys(t *testing.T) {
	t.Setenv("ONA_API_KEY", "")
	t.Setenv("ONA_API_KEY_FILE", "")
	if b, err := backendFactories[onaKind](onaKind, nil); b != nil || err != nil {
		t.Fatalf("ona without a key must stay hidden: %v %v", b, err)
	}
	if _, err := backendFactories[onaKind](onaKind, map[string]any{}); err == nil {
		t.Fatal("ona machine entry without a key accepted")
	}
	t.Setenv("ONA_API_KEY", "k")
	b, err := backendFactories[onaKind](onaKind, nil)
	if err != nil || b == nil || b.Kind() != onaKind {
		t.Fatalf("ona with key = %v %v", b, err)
	}
}

func TestOnaSpawnStartsAgentAndSendsPrompt(t *testing.T) {
	f, b := testOnaBackend(t, map[string]any{"agent_id": "agent-1"})
	f.reply("POST "+onaPath+"StartAgent", http.StatusOK, map[string]any{"agentExecutionId": "ae1"})
	f.reply("POST "+onaPath+"SendToAgentExecution", http.StatusOK, map[string]any{})
	title := strings.Repeat("t", 120)
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it", Title: title,
		Options: map[string]any{"options": map[string]any{"repos": []any{"github.com/o/r"}, "mode": "planning"}}})
	if err != nil {
		t.Fatal(err)
	}
	start := f.last("POST " + onaPath + "StartAgent")
	if start.Header.Get("Authorization") != "Bearer ona_secret_token" {
		t.Fatalf("auth header = %q", start.Header.Get("Authorization"))
	}
	ctxURL := start.Body["codeContext"].(map[string]any)["contextUrl"].(map[string]any)["url"]
	if start.Body["agentId"] != "agent-1" || ctxURL != "https://github.com/o/r" || start.Body["mode"] != "AGENT_MODE_PLANNING" || len([]rune(start.Body["name"].(string))) != 100 {
		t.Fatalf("StartAgent body = %v", start.Body)
	}
	send := f.last("POST " + onaPath + "SendToAgentExecution").Body
	input := send["userInput"].(map[string]any)["inputs"].([]any)[0].(map[string]any)["text"].(map[string]any)
	if send["agentExecutionId"] != "ae1" || input["content"] != "fix it" {
		t.Fatalf("SendToAgentExecution body = %v", send)
	}
	if snap.Status != "running" || snap.SessionID != "ae1" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if strings.Contains(string(state), "ona_secret_token") {
		t.Fatalf("state holds the key: %s", state)
	}

	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "x"}); err == nil {
		t.Fatal("spawn without a code context accepted")
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "x", Options: map[string]any{"project_id": "p", "environment_id": "e"}}); err == nil {
		t.Fatal("two code contexts accepted")
	}

	f.reply("POST "+onaPath+"SendToAgentExecution", http.StatusBadRequest, map[string]any{"code": "invalid_argument", "message": "bad input"})
	f.reply("POST "+onaPath+"StopAgentExecution", http.StatusOK, map[string]any{})
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "x", Options: map[string]any{"environment_id": "env1"}}); err == nil {
		t.Fatal("failed send accepted")
	}
	if stop := f.last("POST " + onaPath + "StopAgentExecution").Body; stop["agentExecutionId"] != "ae1" {
		t.Fatalf("StopAgentExecution after a failed send = %v", stop)
	}
}

func TestOnaRefreshMapsPhasesAndEmitsEventsOnce(t *testing.T) {
	f, b := testOnaBackend(t, nil)
	state := onaSpawned(t, f, b)

	f.reply("POST "+onaPath+"GetAgentExecution", http.StatusOK, onaExecutionJSON("PHASE_WAITING_FOR_INPUT", "", "", "1"))
	state, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || snap.Detail != "queued" || len(events) != 0 {
		t.Fatalf("waiting before the run started = %+v %v %v", snap, events, err)
	}
	if body := f.last("POST " + onaPath + "GetAgentExecution").Body; body["agentExecutionId"] != "ae1" {
		t.Fatalf("GetAgentExecution body = %v", body)
	}

	f.reply("POST "+onaPath+"GetAgentExecution", http.StatusOK, onaExecutionJSON("PHASE_RUNNING", "Reading code", "", "2"))
	state, snap, events, err = b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || snap.Detail != "running" || len(events) != 1 || events[0].Text != "Reading code" || events[0].Role != "assistant" {
		t.Fatalf("running = %+v %v %v", snap, events, err)
	}
	if snap.Usage == nil || snap.Usage.Unit != "tokens" || snap.Usage.Used != 1250 || snap.Model != "supported_model_sonnet" || snap.Fields["url"] != "https://ona.example/ae1" {
		t.Fatalf("usage/model/url = %+v", snap)
	}

	f.reply("POST "+onaPath+"GetAgentExecution", http.StatusOK, onaExecutionJSON("PHASE_RUNNING", "Reading code", "", "3"))
	state, _, events, err = b.Refresh(context.Background(), state)
	if err != nil || len(events) != 0 {
		t.Fatalf("same activity re-emitted: %+v %v", events, err)
	}

	f.reply("POST "+onaPath+"GetAgentExecution", http.StatusOK, onaExecutionJSON("PHASE_WAITING_FOR_INPUT", "Reading code", "Fixed the bug.", "4"))
	state, snap, events, err = b.Refresh(context.Background(), state)
	if err != nil || len(events) != 1 || events[0].Text != "Fixed the bug." {
		t.Fatalf("judgement events = %+v %v", events, err)
	}
	if snap.Status != "done" || snap.Detail != "waiting_for_input" || snap.Report != "Fixed the bug." {
		t.Fatalf("done snapshot = %+v", snap)
	}
	state, _, events, err = b.Refresh(context.Background(), state)
	if err != nil || len(events) != 0 {
		t.Fatalf("judgement re-emitted: %+v %v", events, err)
	}

	_, _, extra, err := b.Result(context.Background(), state)
	if err != nil || extra["judgement"] != "Fixed the bug." || extra["outputs"].(map[string]any)["pr"] == nil {
		t.Fatalf("result extras = %v %v", extra, err)
	}
	if strings.Contains(string(state), "ona_secret_token") {
		t.Fatalf("state holds the key: %s", state)
	}

	failed := onaExecutionJSON("PHASE_STOPPED", "", "", "5")
	failed["agentExecution"].(map[string]any)["status"].(map[string]any)["failureMessage"] = "environment failed"
	f.reply("POST "+onaPath+"GetAgentExecution", http.StatusOK, failed)
	if _, snap, _, err := b.Refresh(context.Background(), state); err != nil || snap.Status != "error" || snap.Detail != "environment failed" {
		t.Fatalf("stopped with failure = %+v %v", snap, err)
	}
	f.reply("POST "+onaPath+"GetAgentExecution", http.StatusOK, onaExecutionJSON("PHASE_STOPPED", "", "", "6"))
	if _, snap, _, err := b.Refresh(context.Background(), state); err != nil || snap.Status != "done" {
		t.Fatalf("stopped = %+v %v", snap, err)
	}
}

func TestOnaSteerAndCancel(t *testing.T) {
	f, b := testOnaBackend(t, nil)
	state := onaSpawned(t, f, b)
	state, snap, err := b.Steer(context.Background(), state, "also add tests")
	if err != nil || snap.Status != "running" {
		t.Fatalf("steer = %+v %v", snap, err)
	}
	send := f.last("POST " + onaPath + "SendToAgentExecution").Body
	if send["userInput"].(map[string]any)["inputs"].([]any)[0].(map[string]any)["text"].(map[string]any)["content"] != "also add tests" {
		t.Fatalf("steer body = %v", send)
	}

	f.reply("POST "+onaPath+"StopAgentExecution", http.StatusOK, map[string]any{})
	state, snap, err = b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" {
		t.Fatalf("cancel = %+v %v", snap, err)
	}
	if body := f.last("POST " + onaPath + "StopAgentExecution").Body; body["agentExecutionId"] != "ae1" {
		t.Fatalf("StopAgentExecution body = %v", body)
	}
	if _, _, err := b.Steer(context.Background(), state, "more"); err == nil {
		t.Fatal("steer after cancel accepted")
	}
	if _, snap, events, err := b.Refresh(context.Background(), state); err != nil || snap.Status != "canceled" || len(events) != 0 {
		t.Fatalf("refresh after cancel = %+v %v %v", snap, events, err)
	}
}

func TestOnaListSessions(t *testing.T) {
	f, b := testOnaBackend(t, nil)
	f.reply("POST "+onaPath+"ListAgentExecutions", http.StatusOK, map[string]any{
		"agentExecutions": []any{map[string]any{"id": "ae1", "metadata": map[string]any{"name": "Fix login"}}, map[string]any{"id": "ae2", "metadata": map[string]any{"name": "Docs"}}},
		"pagination":      map[string]any{"nextToken": "t2"},
	})
	out, err := b.List(context.Background(), "sessions", map[string]any{"limit": float64(7), "query": "login"})
	if err != nil {
		t.Fatal(err)
	}
	m := out.(map[string]any)
	if items := m["sessions"].([]map[string]any); len(items) != 1 || items[0]["id"] != "ae1" || m["next_page_token"] != "t2" {
		t.Fatalf("list = %v", m)
	}
	if p := f.last("POST " + onaPath + "ListAgentExecutions").Body["pagination"].(map[string]any); p["pageSize"] != float64(7) {
		t.Fatalf("pagination = %v", p)
	}
	if _, err := b.List(context.Background(), "projects", nil); err == nil {
		t.Fatal("unknown inventory accepted")
	}
}
