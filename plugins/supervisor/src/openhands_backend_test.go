package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func testOpenHandsBackend(t *testing.T) (*cloudFake, *openhandsBackend, string) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("OPENHANDS_API_KEY", "oh_secret_key")
	b, err := newOpenHandsBackend(openhandsKind, map[string]any{"base_url": srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ob := b.(*openhandsBackend)
	ob.client.sleep = noSleep
	return f, ob, srv.URL
}

func openhandsMessageEvent(id, source, text string) map[string]any {
	return map[string]any{"id": id, "kind": "MessageEvent", "timestamp": "2026-12-07T10:00:00.123456", "source": source,
		"llm_message": map[string]any{"role": source, "content": []any{map[string]any{"type": "text", "text": text}}}}
}

func openhandsSpawned(t *testing.T, f *cloudFake, b *openhandsBackend, task map[string]any) json.RawMessage {
	t.Helper()
	f.reply("POST /api/v1/app-conversations", http.StatusOK, task)
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it"})
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func TestOpenHandsFactoryKeys(t *testing.T) {
	t.Setenv("OPENHANDS_API_KEY", "")
	t.Setenv("OPENHANDS_API_KEY_FILE", "")
	if b, err := backendFactories[openhandsKind](openhandsKind, nil); b != nil || err != nil {
		t.Fatalf("openhands without a key must stay hidden: %v %v", b, err)
	}
	if _, err := backendFactories[openhandsKind](openhandsKind, map[string]any{}); err == nil {
		t.Fatal("openhands machine entry without a key accepted")
	}
	t.Setenv("OPENHANDS_API_KEY", "k")
	b, err := backendFactories[openhandsKind](openhandsKind, nil)
	if err != nil || b == nil || b.Kind() != openhandsKind {
		t.Fatalf("openhands with key = %v %v", b, err)
	}
}

func TestOpenHandsSpawnSendsDocumentedCreateBody(t *testing.T) {
	f, b, _ := testOpenHandsBackend(t)
	f.reply("POST /api/v1/app-conversations", http.StatusOK, map[string]any{"id": "st1", "status": "WAITING_FOR_SANDBOX", "created_at": "2026-12-07T10:00:00Z"})
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it", Model: "openhands/default", Title: "Fix",
		Options: map[string]any{"options": map[string]any{"repo": "https://github.com/o/r.git", "branch": "dev"}}})
	if err != nil {
		t.Fatal(err)
	}
	req := f.last("POST /api/v1/app-conversations")
	if req.Header.Get("Authorization") != "Bearer oh_secret_key" {
		t.Fatalf("auth header = %q", req.Header.Get("Authorization"))
	}
	msg := req.Body["initial_message"].(map[string]any)
	content := msg["content"].([]any)[0].(map[string]any)
	if msg["role"] != "user" || msg["run"] != true || content["type"] != "text" || content["text"] != "fix it" {
		t.Fatalf("initial_message = %v", msg)
	}
	if req.Body["selected_repository"] != "o/r" || req.Body["selected_branch"] != "dev" || req.Body["title"] != "Fix" {
		t.Fatalf("create body = %v", req.Body)
	}
	if snap.Status != "running" || snap.Detail != "waiting_for_sandbox" || snap.SessionID != "st1" || snap.Fields["start_task_id"] != "st1" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if strings.Contains(string(state), "oh_secret_key") {
		t.Fatalf("state holds the key: %s", state)
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "x", Model: "openhands/gpt-x"}); err == nil {
		t.Fatal("unselectable model accepted")
	}
}

func TestOpenHandsRefreshMapsStatesAndEmitsEventsOnce(t *testing.T) {
	f, b, base := testOpenHandsBackend(t)
	state := openhandsSpawned(t, f, b, map[string]any{"id": "st1", "status": "WORKING"})

	f.reply("GET /api/v1/app-conversations/start-tasks", http.StatusOK, []any{map[string]any{"id": "st1", "status": "PREPARING_REPOSITORY"}})
	state, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || snap.Detail != "preparing_repository" || len(events) != 0 {
		t.Fatalf("start task refresh = %+v %v %v", snap, events, err)
	}
	if q := f.last("GET /api/v1/app-conversations/start-tasks").Query; q != "ids=st1" {
		t.Fatalf("start task query = %q", q)
	}

	f.reply("GET /api/v1/app-conversations/start-tasks", http.StatusOK, []any{map[string]any{"id": "st1", "status": "READY", "app_conversation_id": "c1", "sandbox_id": "sb1"}})
	finish := map[string]any{"id": "e4", "kind": "ActionEvent", "timestamp": "2026-12-07T10:02:00Z", "source": "agent", "action": map[string]any{"kind": "FinishAction", "message": "All fixed."}}
	f.on("GET /api/v1/conversation/c1/events/search", func(r *http.Request, _ map[string]any) (int, any) {
		if r.URL.Query().Get("page_id") == "p2" {
			return http.StatusOK, map[string]any{"items": []any{finish}}
		}
		return http.StatusOK, map[string]any{"items": []any{
			openhandsMessageEvent("e1", "user", "fix it"),
			openhandsMessageEvent("e2", "agent", "Looking."),
			map[string]any{"id": "e3", "kind": "ObservationEvent", "source": "environment"},
			finish,
		}, "next_page_id": "p2"}
	})
	f.reply("GET /api/v1/app-conversations", http.StatusOK, []any{map[string]any{"id": "c1", "execution_status": "running", "sandbox_status": "RUNNING", "sandbox_id": "sb1", "metrics": map[string]any{"accumulated_cost": 0.42}}})
	state, snap, events, err = b.Refresh(context.Background(), state)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 || events[0].Role != "user" || events[1].Text != "Looking." || events[2].ID != "e4" || events[2].Role != "assistant" || events[1].Time.IsZero() {
		t.Fatalf("events = %+v", events)
	}
	if snap.Status != "running" || snap.SessionID != "c1" || snap.Fields["url"] != base+"/conversations/c1" || snap.Fields["sandbox_id"] != "sb1" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if snap.Usage == nil || snap.Usage.Unit != "usd" || snap.Usage.Used != 0.42 || snap.Usage.CostUSD == nil {
		t.Fatalf("usage = %+v", snap.Usage)
	}
	if q := f.last("GET /api/v1/app-conversations").Query; q != "ids=c1" {
		t.Fatalf("conversation query = %q", q)
	}

	f.reply("GET /api/v1/app-conversations", http.StatusOK, []any{map[string]any{"id": "c1", "execution_status": "finished", "sandbox_status": "RUNNING", "conversation_ui_url": "https://oh.example/c1"}})
	state, snap, events, err = b.Refresh(context.Background(), state)
	if err != nil || len(events) != 0 {
		t.Fatalf("second refresh re-emitted: %+v %v", events, err)
	}
	if q := f.last("GET /api/v1/conversation/c1/events/search").Query; !strings.Contains(q, "page_id=p2") {
		t.Fatalf("cursor not advanced: %q", q)
	}
	if snap.Status != "done" || snap.Report != "Looking.\n\nAll fixed." || snap.Fields["url"] != "https://oh.example/c1" {
		t.Fatalf("done snapshot = %+v", snap)
	}

	f.reply("GET /api/v1/app-conversations/c1/git/changes", http.StatusOK, []any{map[string]any{"path": "a.go", "status": "MODIFIED"}})
	_, _, extra, err := b.Result(context.Background(), state)
	if err != nil || extra["git_changes"] == nil {
		t.Fatalf("result extras = %v %v", extra, err)
	}
	if strings.Contains(string(state), "oh_secret_key") {
		t.Fatalf("state holds the key: %s", state)
	}

	for _, c := range []struct{ exec, sandbox, want string }{{"stuck", "RUNNING", "error"}, {"waiting_for_confirmation", "RUNNING", "done"}, {"running", "MISSING", "error"}} {
		if got, _ := openhandsJobState(&openhandsConversation{ExecutionStatus: c.exec, SandboxStatus: c.sandbox}); got != c.want {
			t.Fatalf("%s/%s = %s, want %s", c.exec, c.sandbox, got, c.want)
		}
	}
}

func TestOpenHandsSteerSendsMessageAndWaitsForTurn(t *testing.T) {
	f, b, _ := testOpenHandsBackend(t)
	state := openhandsSpawned(t, f, b, map[string]any{"id": "st1", "status": "READY", "app_conversation_id": "c1", "sandbox_id": "sb1"})
	f.reply("POST /api/v1/app-conversations/c1/send-message", http.StatusOK, map[string]any{"success": true, "sandbox_status": "RUNNING"})
	state, snap, err := b.Steer(context.Background(), state, "also add tests")
	if err != nil || snap.Status != "running" {
		t.Fatalf("steer = %+v %v", snap, err)
	}
	body := f.last("POST /api/v1/app-conversations/c1/send-message").Body
	if body["role"] != "user" || body["run"] != true || body["content"].([]any)[0].(map[string]any)["text"] != "also add tests" {
		t.Fatalf("send-message body = %v", body)
	}

	f.reply("GET /api/v1/conversation/c1/events/search", http.StatusOK, map[string]any{"items": []any{}})
	f.reply("GET /api/v1/app-conversations", http.StatusOK, []any{map[string]any{"id": "c1", "execution_status": "finished", "sandbox_status": "RUNNING"}})
	if _, snap, _, err := b.Refresh(context.Background(), state); err != nil || snap.Status != "running" || snap.Detail != "queued" {
		t.Fatalf("finished state from the previous turn ended the steer: %+v %v", snap, err)
	}

	f.reply("POST /api/v1/app-conversations/c1/send-message", http.StatusOK, map[string]any{"success": false, "sandbox_status": "PAUSED"})
	if _, _, err := b.Steer(context.Background(), state, "again"); err == nil || !strings.Contains(err.Error(), "paused") {
		t.Fatalf("rejected message = %v", err)
	}
}

func TestOpenHandsCancelPausesSandbox(t *testing.T) {
	f, b, _ := testOpenHandsBackend(t)
	state := openhandsSpawned(t, f, b, map[string]any{"id": "st1", "status": "READY", "app_conversation_id": "c1", "sandbox_id": "sb1"})
	f.reply("POST /api/v1/sandboxes/sb1/pause", http.StatusOK, map[string]any{"success": true})
	state, snap, err := b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" || snap.Detail != "paused" {
		t.Fatalf("cancel = %+v %v", snap, err)
	}
	f.last("POST /api/v1/sandboxes/sb1/pause")
	if _, snap, events, err := b.Refresh(context.Background(), state); err != nil || snap.Status != "canceled" || len(events) != 0 {
		t.Fatalf("refresh after cancel = %+v %v %v", snap, events, err)
	}

	state = openhandsSpawned(t, f, b, map[string]any{"id": "st2", "status": "WORKING"})
	if _, snap, err := b.Cancel(context.Background(), state); err != nil || snap.Status != "canceled" || snap.Detail != "untracked" {
		t.Fatalf("cancel before sandbox = %+v %v", snap, err)
	}
	if n := len(f.calls("POST /api/v1/sandboxes/sb1/pause")); n != 1 {
		t.Fatalf("pause calls = %d", n)
	}
}

func TestOpenHandsListSessions(t *testing.T) {
	f, b, _ := testOpenHandsBackend(t)
	f.reply("GET /api/v1/app-conversations/search", http.StatusOK, map[string]any{"items": []any{
		map[string]any{"id": "c1", "title": "Fix login"},
		map[string]any{"id": "c2", "title": "Docs"},
	}, "next_page_id": "n2"})
	out, err := b.List(context.Background(), "sessions", map[string]any{"limit": float64(5), "query": "login"})
	if err != nil {
		t.Fatal(err)
	}
	m := out.(map[string]any)
	items := m["sessions"].([]map[string]any)
	if len(items) != 1 || items[0]["id"] != "c1" || m["next_page_id"] != "n2" {
		t.Fatalf("list = %v", m)
	}
	if q := f.last("GET /api/v1/app-conversations/search").Query; q != "limit=5" {
		t.Fatalf("list query = %q", q)
	}
	f.reply("GET /api/v1/sandboxes/search", http.StatusOK, map[string]any{"items": []any{map[string]any{"id": "sb1"}}})
	if out, err := b.List(context.Background(), "sandboxes", nil); err != nil || len(out.(map[string]any)["sandboxes"].([]map[string]any)) != 1 {
		t.Fatalf("sandboxes = %v %v", out, err)
	}
	if _, err := b.List(context.Background(), "nope", nil); err == nil {
		t.Fatal("unknown inventory accepted")
	}
}
