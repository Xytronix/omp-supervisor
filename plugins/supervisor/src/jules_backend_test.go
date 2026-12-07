package main

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

func testJulesBackend(t *testing.T) (*cloudFake, *julesBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("JULES_API_KEY", "jules-key")
	b, err := newJulesBackend(julesKind, map[string]any{"base_url": srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	jb := b.(*julesBackend)
	jb.client.sleep = noSleep
	return f, jb
}

func TestJulesFactoryNeedsKey(t *testing.T) {
	t.Setenv("JULES_API_KEY", "")
	t.Setenv("JULES_API_KEY_FILE", "")
	if b, err := backendFactories[julesKind](julesKind, nil); b != nil || err != nil {
		t.Fatalf("implicit machine without key = %v %v", b, err)
	}
	if _, err := backendFactories[julesKind]("jules", map[string]any{}); err == nil || !strings.Contains(err.Error(), "JULES_API_KEY") {
		t.Fatalf("configured machine without key err = %v", err)
	}
}

func TestJulesSpawnResolvesSourceAndSendsDocumentedBody(t *testing.T) {
	f, b := testJulesBackend(t)
	f.reply("GET /sources", http.StatusOK, map[string]any{"sources": []any{
		map[string]any{"name": "sources/github/other/x", "githubRepo": map[string]any{"owner": "other", "repo": "x"}},
		map[string]any{"name": "sources/github/o/r", "githubRepo": map[string]any{"owner": "o", "repo": "r"}},
	}})
	f.reply("POST /sessions", http.StatusOK, map[string]any{"name": "sessions/123", "id": "123", "state": "QUEUED", "url": "https://jules.example.test/session/123"})
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "add tests", Title: "Tests",
		Options: map[string]any{"options": map[string]any{"repo": "https://github.com/O/R", "branch": "dev", "auto_create_pr": true, "require_plan_approval": false}}})
	if err != nil {
		t.Fatal(err)
	}
	req := f.last("POST /sessions")
	if req.Header.Get("X-Goog-Api-Key") != "jules-key" || req.Header.Get("Authorization") != "" {
		t.Fatalf("auth headers = %v", req.Header)
	}
	sc, _ := req.Body["sourceContext"].(map[string]any)
	gh, _ := sc["githubRepoContext"].(map[string]any)
	if req.Body["prompt"] != "add tests" || req.Body["title"] != "Tests" || sc["source"] != "sources/github/o/r" || gh["startingBranch"] != "dev" ||
		req.Body["automationMode"] != "AUTO_CREATE_PR" || req.Body["requirePlanApproval"] != false {
		t.Fatalf("body = %v", req.Body)
	}
	if snap.Status != "running" || snap.SessionID != "123" || snap.Fields["url"] != "https://jules.example.test/session/123" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if strings.Contains(string(state), "jules-key") {
		t.Fatalf("state holds the key: %s", state)
	}
}

func TestJulesSpawnUnknownRepoFailsBeforeCreate(t *testing.T) {
	f, b := testJulesBackend(t)
	f.reply("GET /sources", http.StatusOK, map[string]any{"sources": []any{}})
	_, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"repo": "o/missing"}})
	if err == nil || !strings.Contains(err.Error(), "not a connected source") || len(f.calls("POST /sessions")) != 0 {
		t.Fatalf("err = %v", err)
	}
}

func TestJulesRefreshEmitsActivitiesOnceAndReportsPR(t *testing.T) {
	f, b := testJulesBackend(t)
	f.reply("POST /sessions", http.StatusOK, map[string]any{"id": "9", "state": "QUEUED"})
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p"})
	if err != nil {
		t.Fatal(err)
	}
	acts := []any{
		map[string]any{"id": "a1", "createTime": "2026-12-07T10:00:00Z", "progressUpdated": map[string]any{"title": "Cloning"}},
		map[string]any{"id": "a2", "createTime": "2026-12-07T10:01:00Z", "agentMessaged": map[string]any{"agentMessage": "Done, see the PR."}},
	}
	f.reply("GET /sessions/9/activities", http.StatusOK, map[string]any{"activities": acts})
	f.reply("GET /sessions/9", http.StatusOK, map[string]any{"id": "9", "state": "IN_PROGRESS"})
	state, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[1].Role != "assistant" || events[1].Text != "Done, see the PR." || snap.Status != "running" {
		t.Fatalf("events = %+v snap = %+v", events, snap)
	}
	f.reply("GET /sessions/9", http.StatusOK, map[string]any{"id": "9", "state": "COMPLETED",
		"outputs": []any{map[string]any{"pullRequest": map[string]any{"url": "https://github.com/o/r/pull/4"}}}})
	state, snap, events, err = b.Refresh(context.Background(), state)
	if err != nil {
		t.Fatal(err)
	}
	prs, _ := snap.Fields["pull_requests"].([]string)
	if len(events) != 0 || snap.Status != "done" || snap.Report != "Done, see the PR." || len(prs) != 1 || prs[0] != "https://github.com/o/r/pull/4" {
		t.Fatalf("second refresh events = %+v snap = %+v", events, snap)
	}
	f.reply("GET /sessions/9/activities", http.StatusOK, map[string]any{"activities": append(acts, map[string]any{"id": "a3",
		"artifacts": []any{map[string]any{"changeSet": map[string]any{"gitPatch": map[string]any{"unidiffPatch": "diff --git a/x b/x"}}}}})})
	_, _, extra, err := b.Result(context.Background(), state)
	if err != nil {
		t.Fatal(err)
	}
	if p, _ := extra["patch"].(map[string]any); p["unidiff"] != "diff --git a/x b/x" {
		t.Fatalf("result extra = %v", extra)
	}
}

func TestJulesSteerSendsMessageOrApprovesPlan(t *testing.T) {
	f, b := testJulesBackend(t)
	f.reply("POST /sessions", http.StatusOK, map[string]any{"id": "5", "state": "AWAITING_PLAN_APPROVAL"})
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p"})
	if err != nil || snap.Status != "done" || snap.Detail != "awaiting_plan_approval" {
		t.Fatalf("spawn = %+v %v", snap, err)
	}
	f.reply("POST /sessions/5:approvePlan", http.StatusOK, map[string]any{})
	state, snap, err = b.Steer(context.Background(), state, "Approve")
	if err != nil || snap.Status != "running" || len(f.calls("POST /sessions/5:approvePlan")) != 1 {
		t.Fatalf("approve = %+v %v", snap, err)
	}
	f.reply("POST /sessions/5:sendMessage", http.StatusOK, map[string]any{})
	if _, _, err := b.Steer(context.Background(), state, "also docs"); err != nil {
		t.Fatal(err)
	}
	if body := f.last("POST /sessions/5:sendMessage").Body; body["prompt"] != "also docs" {
		t.Fatalf("message body = %v", body)
	}
}

func TestJulesCancelDeletesSessionAndList(t *testing.T) {
	f, b := testJulesBackend(t)
	f.reply("POST /sessions", http.StatusOK, map[string]any{"id": "7", "state": "IN_PROGRESS"})
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p"})
	if err != nil {
		t.Fatal(err)
	}
	f.reply("DELETE /sessions/7", http.StatusOK, map[string]any{})
	state, snap, err := b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" || len(f.calls("DELETE /sessions/7")) != 1 {
		t.Fatalf("cancel = %+v %v", snap, err)
	}
	if _, _, err := b.Steer(context.Background(), state, "more"); err == nil {
		t.Fatal("steer after cancel succeeded")
	}
	f.reply("GET /sessions", http.StatusOK, map[string]any{"sessions": []any{map[string]any{"id": "1", "title": "alpha"}, map[string]any{"id": "2", "title": "beta"}}, "nextPageToken": "n"})
	out, err := b.List(context.Background(), "sessions", map[string]any{"query": "beta", "limit": float64(5)})
	if err != nil {
		t.Fatal(err)
	}
	m := out.(map[string]any)
	if items := m["sessions"].([]map[string]any); len(items) != 1 || items[0]["id"] != "2" || m["next_page_token"] != "n" {
		t.Fatalf("list = %v", m)
	}
	if q := f.last("GET /sessions").Query; q != "pageSize=5" {
		t.Fatalf("list query = %q", q)
	}
}
