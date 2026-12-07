package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func testAmpBackend(t *testing.T, options map[string]any) (*cloudFake, *ampBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("AMP_API_KEY", "key_amp")
	t.Setenv("AMP_PROJECT", "")
	opts := map[string]any{"base_url": srv.URL}
	for k, v := range options {
		opts[k] = v
	}
	b, err := newAmpBackend("amp", opts)
	if err != nil {
		t.Fatal(err)
	}
	ab := b.(*ampBackend)
	ab.client.sleep = noSleep
	return f, ab
}

func ampThreadJSON(id, state string) map[string]any {
	return map[string]any{"id": id, "title": "t", "url": "https://amp.example/threads/" + id, "archived": false, "agentState": map[string]any{"state": state}}
}

func TestAmpFactoryKeysAndCapabilities(t *testing.T) {
	t.Setenv("AMP_API_KEY", "")
	t.Setenv("AMP_API_KEY_FILE", "")
	if b, err := backendFactories["amp"]("amp", nil); b != nil || err != nil {
		t.Fatalf("amp without a key must stay hidden: %v %v", b, err)
	}
	if _, err := backendFactories["amp"]("amp", map[string]any{}); err == nil {
		t.Fatal("amp machine entry without a key accepted")
	}
	t.Setenv("AMP_API_KEY", "k")
	b, err := backendFactories["amp"]("amp", nil)
	if err != nil || b == nil || b.Kind() != "amp" {
		t.Fatalf("amp with key = %v %v", b, err)
	}
	if caps := capabilitiesOf(b); caps.Cancel || !caps.Steer || !caps.Resume || !caps.Events {
		t.Fatalf("capabilities = %+v", caps)
	}
}

func TestAmpSpawnSendsDocumentedCreateBody(t *testing.T) {
	f, b := testAmpBackend(t, map[string]any{"project": "ns/machine", "orb_size": "small", "orb_provider": "p1", "orb_sandbox": true})
	f.reply("POST /threads", http.StatusOK, map[string]any{"thread": map[string]any{"id": "T-1", "url": "https://amp.example/threads/T-1", "agentMode": "smart"}})
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it", Model: "amp/smart", Title: "Fix",
		Options: map[string]any{"options": map[string]any{"project": "ns/repo", "orb_size": "large", "space_id": "sp-1"}}})
	if err != nil {
		t.Fatal(err)
	}
	req := f.last("POST /threads")
	if req.Header.Get("Authorization") != "Bearer key_amp" {
		t.Fatalf("auth header = %q", req.Header.Get("Authorization"))
	}
	body := req.Body
	labels, _ := body["labels"].([]any)
	if body["message"] != "fix it" || body["project"] != "ns/repo" || body["agentMode"] != "smart" || body["title"] != "Fix" || body["orbSize"] != "large" ||
		body["orbProvider"] != "p1" || body["orbSandbox"] != true || body["spaceID"] != "sp-1" || len(labels) != 1 || labels[0] != "supervisor" {
		t.Fatalf("create body = %v", body)
	}
	if snap.Status != "running" || snap.SessionID != "T-1" || snap.Model != "smart" || snap.Fields["url"] != "https://amp.example/threads/T-1" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if strings.Contains(string(state), "key_amp") {
		t.Fatalf("state holds the key: %s", state)
	}
}

func TestAmpRefreshMapsStatesAndEmitsMessagesOnce(t *testing.T) {
	f, b := testAmpBackend(t, nil)
	state, _ := json.Marshal(agentRun{ID: "T-1", Status: "running", AwaitTurn: true})

	f.reply("GET /threads/T-1/metadata", http.StatusOK, ampThreadJSON("T-1", "idle"))
	f.reply("GET /threads/T-1/messages", http.StatusOK, map[string]any{"messages": []any{
		map[string]any{"messageID": "m1", "role": "user", "content": "fix it", "createdAt": "2026-12-07T10:00:00Z"},
	}})
	next, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || snap.Detail != "queued" || len(events) != 1 || events[0].ID != "m1" || events[0].Role != "user" {
		t.Fatalf("queued: %v %+v %v", err, snap, events)
	}
	f.on("GET /threads/T-1/messages", func(r *http.Request, _ map[string]any) (int, any) {
		if r.URL.Query().Get("cursor") == "c2" {
			return http.StatusOK, map[string]any{"messages": []any{
				map[string]any{"id": "m3", "type": "assistant", "content": []any{map[string]any{"type": "text", "text": "Done."}}},
			}}
		}
		return http.StatusOK, map[string]any{"messages": []any{
			map[string]any{"messageID": "m1", "role": "user", "content": "fix it"},
			map[string]any{"messageID": "m2", "role": "assistant", "content": []any{map[string]any{"type": "text", "text": "Working on it."}}},
			map[string]any{"messageID": "m2b", "role": "tool", "content": "ls"},
		}, "nextCursor": "c2"}
	})
	f.reply("GET /threads/T-1/metadata", http.StatusOK, ampThreadJSON("T-1", "idle"))
	next, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "done" || len(events) != 2 || events[0].ID != "m2" || events[1].ID != "m3" || snap.Report != "Working on it.\n\nDone." {
		t.Fatalf("done: %v %+v %v", err, snap, events)
	}
	if q := f.last("GET /threads/T-1/messages").Query; !strings.Contains(q, "cursor=c2") || !strings.Contains(q, "limit=50") {
		t.Fatalf("cursor not advanced: %q", q)
	}
	_, _, events, err = b.Refresh(context.Background(), next)
	if err != nil || len(events) != 0 {
		t.Fatalf("messages re-emitted: %v %v", err, events)
	}
	for vendor, want := range map[string]string{"awaiting_approval": "done", "error": "error", "working": "running"} {
		st, _ := json.Marshal(agentRun{ID: "T-2"})
		f.reply("GET /threads/T-2/metadata", http.StatusOK, ampThreadJSON("T-2", vendor))
		f.reply("GET /threads/T-2/messages", http.StatusOK, map[string]any{"messages": []any{}})
		_, snap, _, err := b.Refresh(context.Background(), st)
		if err != nil || snap.Status != want || (vendor == "awaiting_approval" && snap.Detail != "awaiting_approval") {
			t.Fatalf("%s -> %v %+v", vendor, err, snap)
		}
	}
}

func TestAmpSteerCancelAndList(t *testing.T) {
	f, b := testAmpBackend(t, nil)
	f.reply("POST /threads/T-1/messages", http.StatusAccepted, map[string]any{"thread": "T-1", "messageID": "m9"})
	working, _ := json.Marshal(agentRun{ID: "T-1", State: "working", Status: "running"})
	_, snap, err := b.Steer(context.Background(), working, "also lint")
	if body := f.last("POST /threads/T-1/messages").Body; err != nil || body["message"] != "also lint" || body["steer"] != true || snap.Status != "running" {
		t.Fatalf("steer: %v %v %+v", err, body, snap)
	}
	idle, _ := json.Marshal(agentRun{ID: "T-1", State: "idle", Status: "done", Report: "old"})
	_, snap, err = b.Steer(context.Background(), idle, "next")
	if body := f.last("POST /threads/T-1/messages").Body; err != nil || body["steer"] != nil || snap.Status != "running" || snap.Report != "" {
		t.Fatalf("follow-up: %v %v %+v", err, body, snap)
	}

	before := len(f.calls("POST /threads/T-1/messages"))
	_, snap, err = b.Cancel(context.Background(), working)
	if err != nil || snap.Status != "canceled" || !strings.Contains(snap.Detail, "stopped tracking") || len(f.calls("POST /threads/T-1/messages")) != before {
		t.Fatalf("cancel: %v %+v", err, snap)
	}
	f.reply("GET /threads", http.StatusOK, map[string]any{"threads": []any{map[string]any{"id": "T-1", "title": "alpha"}, map[string]any{"id": "T-2", "title": "beta"}}})
	out, err := b.List(context.Background(), "sessions", map[string]any{"query": "alpha", "limit": float64(7)})
	if err != nil {
		t.Fatal(err)
	}
	items := out.(map[string]any)["items"].([]map[string]any)
	if len(items) != 1 || items[0]["id"] != "T-1" || f.last("GET /threads").Query != "limit=7" {
		t.Fatalf("sessions = %v", out)
	}
	f.reply("GET /workspace/projects", http.StatusOK, map[string]any{"projects": []any{map[string]any{"id": "p1"}}})
	out, err = b.List(context.Background(), "projects", nil)
	if err != nil || len(out.(map[string]any)["items"].([]map[string]any)) != 1 {
		t.Fatalf("projects = %v %v", out, err)
	}
}
