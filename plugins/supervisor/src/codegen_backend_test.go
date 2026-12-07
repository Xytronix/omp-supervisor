package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

func testCodegenBackend(t *testing.T) (*cloudFake, *codegenBackend) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("CODEGEN_API_KEY", "key_codegen")
	t.Setenv("CODEGEN_ORG_ID", "")
	b, err := newCodegenBackend("codegen", map[string]any{"base_url": srv.URL, "org_id": "42"})
	if err != nil {
		t.Fatal(err)
	}
	cb := b.(*codegenBackend)
	cb.client.sleep = noSleep
	return f, cb
}

func codegenRunJSON(status, result string, prs ...string) map[string]any {
	out := map[string]any{"id": 7, "organization_id": 42, "status": status, "created_at": "2026-12-07T10:00:00Z", "web_url": "https://codegen.example/run/7", "result": result}
	var list []any
	for _, u := range prs {
		list = append(list, map[string]any{"id": 1, "title": "t", "url": u, "created_at": "x", "head_branch_name": "b"})
	}
	if list != nil {
		out["github_pull_requests"] = list
	}
	return out
}

func codegenLogs(f *cloudFake, logs *[]any) {
	f.on("GET /v1/alpha/organizations/42/agent/run/7/logs", func(r *http.Request, _ map[string]any) (int, any) {
		skip, _ := strconv.Atoi(r.URL.Query().Get("skip"))
		page := []any{}
		if skip < len(*logs) {
			page = (*logs)[skip:]
		}
		return http.StatusOK, map[string]any{"logs": page, "total_logs": len(*logs), "page": 1, "size": 100, "pages": 1}
	})
}

func TestCodegenFactoryNeedsKeyAndOrg(t *testing.T) {
	for _, v := range []string{"CODEGEN_API_KEY", "CODEGEN_API_KEY_FILE", "CODEGEN_ORG_ID"} {
		t.Setenv(v, "")
	}
	if b, err := backendFactories["codegen"]("codegen", nil); b != nil || err != nil {
		t.Fatalf("no key must stay hidden: %v %v", b, err)
	}
	if _, err := backendFactories["codegen"]("codegen", map[string]any{"org_id": "1"}); err == nil {
		t.Fatal("machine entry without a key accepted")
	}
	t.Setenv("CODEGEN_API_KEY", "k")
	if b, err := backendFactories["codegen"]("codegen", nil); b != nil || err != nil {
		t.Fatalf("no org must stay hidden: %v %v", b, err)
	}
	if _, err := backendFactories["codegen"]("codegen", map[string]any{}); err == nil {
		t.Fatal("machine entry without an org accepted")
	}
	t.Setenv("CODEGEN_ORG_ID", "5")
	b, err := backendFactories["codegen"]("codegen", nil)
	if err != nil || b == nil || b.Kind() != "codegen" || b.PollInterval().Seconds() != 15 {
		t.Fatalf("env backend = %v %v", b, err)
	}
	if caps := capabilitiesOf(b); caps.Cancel || !caps.Steer || !caps.Resume || !caps.Events {
		t.Fatalf("caps = %+v", caps)
	}
}

func TestCodegenSpawnSendsDocumentedCreateBody(t *testing.T) {
	f, b := testCodegenBackend(t)
	f.reply("POST /v1/organizations/42/agent/run", http.StatusOK, codegenRunJSON("PENDING", ""))
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_1", Prompt: "fix it", Model: "codegen/claude-x",
		Options: map[string]any{"options": map[string]any{"repo_id": 12, "agent_type": "claude_code"}}})
	if err != nil {
		t.Fatal(err)
	}
	req := f.last("POST /v1/organizations/42/agent/run")
	if req.Header.Get("Authorization") != "Bearer key_codegen" {
		t.Fatalf("auth header = %q", req.Header.Get("Authorization"))
	}
	body := req.Body
	if body["prompt"] != "fix it" || body["model"] != "claude-x" || body["repo_id"] != float64(12) || body["agent_type"] != "claude_code" || body["metadata"].(map[string]any)["supervisor_job"] != "sub_1" {
		t.Fatalf("create body = %v", body)
	}
	if snap.Status != "running" || snap.SessionID != "7" || snap.Model != "claude-x" || snap.Fields["url"] != "https://codegen.example/run/7" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if strings.Contains(string(state), "key_codegen") {
		t.Fatalf("state holds the key: %s", state)
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"agent_type": "other"}}); err == nil {
		t.Fatal("unknown agent_type accepted")
	}
}

func TestCodegenRefreshEmitsLogsOnceAndReportsFinalAnswer(t *testing.T) {
	f, b := testCodegenBackend(t)
	state, _ := json.Marshal(agentRun{ID: "7", Status: "running", AwaitTurn: true, Refs: map[string]string{"org_id": "42"}})
	logs := []any{
		map[string]any{"agent_run_id": 7, "created_at": "2026-12-07T10:00:01Z", "message_type": "ACTION", "thought": "Reading the repo", "tool_name": "read"},
		map[string]any{"agent_run_id": 7, "created_at": "2026-12-07T10:00:02Z", "message_type": "ACTION", "thought": "", "tool_name": "bash"},
	}
	codegenLogs(f, &logs)
	f.reply("GET /v1/organizations/42/agent/run/7", http.StatusOK, codegenRunJSON("RUNNING", ""))
	next, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "running" || len(events) != 1 || events[0].Text != "Reading the repo" || events[0].Role != "assistant" {
		t.Fatalf("running refresh: %v %+v %v", err, snap, events)
	}
	logs = append(logs,
		map[string]any{"agent_run_id": 7, "created_at": "2026-12-07T10:00:03Z", "message_type": "ERROR", "observation": "tool failed"},
		map[string]any{"agent_run_id": 7, "created_at": "2026-12-07T10:00:04Z", "message_type": "FINAL_ANSWER", "observation": "Done, opened a PR."},
	)
	f.reply("GET /v1/organizations/42/agent/run/7", http.StatusOK, codegenRunJSON("COMPLETE", "Done, opened a PR.", "https://github.com/o/r/pull/3"))
	next, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "done" || snap.Report != "Done, opened a PR." || len(events) != 2 || events[0].Text != "error: tool failed" || events[1].Text != "Done, opened a PR." {
		t.Fatalf("complete refresh: %v %+v %v", err, snap, events)
	}
	if prs, _ := snap.Fields["pull_requests"].([]string); len(prs) != 1 || prs[0] != "https://github.com/o/r/pull/3" {
		t.Fatalf("prs = %v", snap.Fields)
	}
	if q := f.last("GET /v1/alpha/organizations/42/agent/run/7/logs").Query; !strings.Contains(q, "skip=2") || !strings.Contains(q, "limit=100") {
		t.Fatalf("log query = %q", q)
	}
	_, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || len(events) != 0 || snap.Report != "Done, opened a PR." {
		t.Fatalf("re-emitted: %v %+v %v", err, snap, events)
	}
}

func TestCodegenResultFallbackAndSteer(t *testing.T) {
	f, b := testCodegenBackend(t)
	logs := []any{}
	codegenLogs(f, &logs)
	state, _ := json.Marshal(agentRun{ID: "7", Status: "running", AwaitTurn: true, Refs: map[string]string{"org_id": "42"}})
	f.reply("GET /v1/organizations/42/agent/run/7", http.StatusOK, codegenRunJSON("COMPLETE", "first answer"))
	next, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil || snap.Status != "done" || snap.Report != "first answer" || len(events) != 1 {
		t.Fatalf("result fallback: %v %+v %v", err, snap, events)
	}
	f.reply("POST /v1/organizations/42/agent/run/resume", http.StatusOK, codegenRunJSON("COMPLETE", "first answer"))
	next, snap, err = b.Steer(context.Background(), next, "also add tests")
	if err != nil || snap.Status != "running" || snap.Report != "" {
		t.Fatalf("steer: %v %+v", err, snap)
	}
	if body := f.last("POST /v1/organizations/42/agent/run/resume").Body; body["agent_run_id"] != float64(7) || body["prompt"] != "also add tests" {
		t.Fatalf("resume body = %v", body)
	}

	next, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "running" || snap.Detail != "queued" || len(events) != 0 {
		t.Fatalf("stale result taken as answer: %v %+v %v", err, snap, events)
	}
	f.reply("GET /v1/organizations/42/agent/run/7", http.StatusOK, codegenRunJSON("COMPLETE", "tests added"))
	_, snap, events, err = b.Refresh(context.Background(), next)
	if err != nil || snap.Status != "done" || snap.Report != "tests added" || len(events) != 1 {
		t.Fatalf("second answer: %v %+v %v", err, snap, events)
	}
}

func TestCodegenStatesCancelAndList(t *testing.T) {
	f, b := testCodegenBackend(t)
	logs := []any{}
	codegenLogs(f, &logs)
	for status, want := range map[string]string{"ACTIVE": "running", "FAILED": "error", "STOPPED": "canceled", "PAUSED": "done"} {
		state, _ := json.Marshal(agentRun{ID: "7", Status: "running", Refs: map[string]string{"org_id": "42"}})
		f.reply("GET /v1/organizations/42/agent/run/7", http.StatusOK, codegenRunJSON(status, ""))
		if _, snap, _, err := b.Refresh(context.Background(), state); err != nil || snap.Status != want {
			t.Fatalf("%s -> %v %+v", status, err, snap)
		}
	}
	state, _ := json.Marshal(agentRun{ID: "7", Status: "running", Refs: map[string]string{"org_id": "42"}})
	_, snap, err := b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" {
		t.Fatalf("cancel: %v %+v", err, snap)
	}
	f.reply("GET /v1/organizations/42/agent/runs", http.StatusOK, map[string]any{"items": []any{map[string]any{"id": 1, "summary": "alpha"}, map[string]any{"id": 2, "summary": "beta"}}, "total": 2, "page": 1, "size": 5, "pages": 1})
	out, err := b.List(context.Background(), "sessions", map[string]any{"limit": float64(5), "query": "beta"})
	if err != nil {
		t.Fatal(err)
	}
	items := out.(map[string]any)["items"].([]map[string]any)
	if len(items) != 1 || items[0]["summary"] != "beta" || !strings.Contains(f.last("GET /v1/organizations/42/agent/runs").Query, "limit=5") {
		t.Fatalf("list = %v", out)
	}
}
