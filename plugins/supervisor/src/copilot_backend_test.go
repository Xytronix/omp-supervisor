package main

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

func testCopilotBackend(t *testing.T) (*cloudFake, *copilotBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("COPILOT_AGENT_TOKEN", "gh-token")
	b, err := newCopilotBackend(copilotKind, map[string]any{"base_url": srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	cb := b.(*copilotBackend)
	cb.client.sleep = noSleep
	return f, cb
}

func copilotTaskJSON(state string) map[string]any {
	return map[string]any{"id": "task-1", "html_url": "https://github.com/o/r/copilot/tasks/task-1", "state": state, "repository": map[string]any{"id": 42},
		"sessions": []any{map[string]any{"id": "s1", "state": state, "head_ref": "copilot/fix-1", "base_ref": "main", "model": "claude-sonnet-4.6"}}}
}

func TestCopilotFactoryNeedsToken(t *testing.T) {
	t.Setenv("COPILOT_AGENT_TOKEN", "")
	t.Setenv("COPILOT_AGENT_TOKEN_FILE", "")
	if b, err := backendFactories[copilotKind](copilotKind, nil); b != nil || err != nil {
		t.Fatalf("implicit machine without token = %v %v", b, err)
	}
	if _, err := backendFactories[copilotKind]("gh", map[string]any{}); err == nil {
		t.Fatal("configured machine without token succeeded")
	}
	t.Setenv("COPILOT_AGENT_TOKEN", "x")
	b, err := backendFactories[copilotKind](copilotKind, nil)
	if err != nil || b == nil {
		t.Fatalf("factory = %v %v", b, err)
	}
	if caps := capabilitiesOf(b); !caps.Steer || !caps.Resume || caps.Cancel {
		t.Fatalf("caps = %+v", caps)
	}
}

func TestCopilotSpawnSendsDocumentedTaskBody(t *testing.T) {
	f, b := testCopilotBackend(t)
	f.reply("POST /agents/repos/o/r/tasks", http.StatusCreated, copilotTaskJSON("queued"))
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "fix login", Model: "copilot/gpt-5.6",
		Options: map[string]any{"options": map[string]any{"repos": []any{"github.com/o/r"}, "base_ref": "main", "custom_agent": "perf"}}})
	if err != nil {
		t.Fatal(err)
	}
	req := f.last("POST /agents/repos/o/r/tasks")
	if req.Header.Get("Authorization") != "Bearer gh-token" || req.Header.Get("X-GitHub-Api-Version") != "2022-11-28" || req.Header.Get("Accept") != "application/vnd.github+json" {
		t.Fatalf("headers = %v", req.Header)
	}
	if req.Body["prompt"] != "fix login" || req.Body["model"] != "gpt-5.6" || req.Body["base_ref"] != "main" || req.Body["custom_agent"] != "perf" || req.Body["create_pull_request"] != true {
		t.Fatalf("body = %v", req.Body)
	}
	if snap.Status != "running" || snap.SessionID != "task-1" || snap.Fields["repo"] != "o/r" || strings.Contains(string(state), "gh-token") {
		t.Fatalf("snap = %+v state = %s", snap, state)
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p"}); err == nil {
		t.Fatal("spawn without repo succeeded")
	}
}

func TestCopilotRefreshFindsPullRequestAndSteersByComment(t *testing.T) {
	f, b := testCopilotBackend(t)
	f.reply("POST /agents/repos/o/r/tasks", http.StatusCreated, copilotTaskJSON("queued"))
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"repo": "o/r"}})
	if err != nil {
		t.Fatal(err)
	}
	f.reply("GET /agents/repos/o/r/tasks/task-1", http.StatusOK, copilotTaskJSON("completed"))
	f.reply("GET /repos/o/r/pulls", http.StatusOK, []any{map[string]any{"number": 7, "html_url": "https://github.com/o/r/pull/7"}})
	state, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil {
		t.Fatal(err)
	}
	if q := f.last("GET /repos/o/r/pulls").Query; !strings.Contains(q, "head=o%3Acopilot%2Ffix-1") {
		t.Fatalf("pulls query = %q", q)
	}
	if snap.Status != "done" || !strings.Contains(snap.Report, "https://github.com/o/r/pull/7") || len(events) != 1 || snap.Model != "claude-sonnet-4.6" {
		t.Fatalf("snap = %+v events = %+v", snap, events)
	}
	if _, _, again, _ := b.Refresh(context.Background(), state); len(again) != 0 {
		t.Fatalf("events repeated: %+v", again)
	}
	f.reply("POST /repos/o/r/issues/7/comments", http.StatusCreated, map[string]any{"id": 1})
	_, snap, err = b.Steer(context.Background(), state, "also add a test")
	if err != nil || snap.Status != "running" {
		t.Fatalf("steer = %+v %v", snap, err)
	}
	if body := f.last("POST /repos/o/r/issues/7/comments").Body; body["body"] != "@copilot also add a test" {
		t.Fatalf("comment = %v", body)
	}
}

func TestCopilotSteerWithoutPullRequestFails(t *testing.T) {
	f, b := testCopilotBackend(t)
	f.reply("POST /agents/repos/o/r/tasks", http.StatusCreated, map[string]any{"id": "task-2", "state": "queued"})
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"repo": "o/r"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Steer(context.Background(), state, "more"); err == nil || !strings.Contains(err.Error(), "no pull request") {
		t.Fatalf("steer err = %v", err)
	}
	f.reply("GET /agents/tasks", http.StatusOK, map[string]any{"tasks": []any{map[string]any{"id": "a", "name": "fix"}, map[string]any{"id": "b", "name": "docs"}}})
	out, err := b.List(context.Background(), "sessions", map[string]any{"query": "docs"})
	if err != nil {
		t.Fatal(err)
	}
	if items := out.(map[string]any)["sessions"].([]map[string]any); len(items) != 1 || items[0]["id"] != "b" {
		t.Fatalf("list = %v", out)
	}
}
