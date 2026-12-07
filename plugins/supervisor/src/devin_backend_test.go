package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func testDevinBackend(t *testing.T) (*devinFake, *devinBackend) {
	f, srv := newDevinFake(t)
	c := testDevinClient(srv, devinAuth{apiKey: "cog_k"})
	c.orgID = "org-x"
	return f, &devinBackend{client: c, pollInterval: devinDefaultPollInterval}
}

func sessionJSON(status, detail string, acus float64, extra string) string {
	raw, _ := json.Marshal(acus)
	return `{"session_id":"devin-a","url":"https://devin.example.test/sessions/a","status":"` + status + `","status_detail":"` + detail + `","tags":["supervisor"],"org_id":"org-x","created_at":1800000000,"updated_at":1800000010,"acus_consumed":` + string(raw) + `,"pull_requests":[],"devin_mode":"lite"` + extra + `}`
}

func TestDevinBackendFactoryCredentials(t *testing.T) {
	t.Setenv("DEVIN_API_KEY", "")
	t.Setenv("DEVIN_SESSION_TOKEN", "")
	t.Setenv("DEVIN_SESSION_TOKEN_FILE", "")
	if b, err := newDevinAgentBackend("devin", nil); b != nil || err != nil {
		t.Fatalf("unconfigured implicit backend = %v, %v", b, err)
	}
	if _, err := newDevinAgentBackend("devin", map[string]any{}); err == nil || !strings.Contains(err.Error(), "DEVIN_API_KEY") {
		t.Fatalf("configured machine without credential: %v", err)
	}
	t.Setenv("DEVIN_ORG2_KEY", "cog_two")
	b, err := newDevinAgentBackend("devin2", map[string]any{"api_key_env": "DEVIN_ORG2_KEY", "default_mode": "lite", "max_acu_limit": float64(3)})
	if err != nil {
		t.Fatal(err)
	}
	d := b.(*devinBackend)
	if h, _ := d.client.auth.header(context.Background()); h != "Bearer cog_two" || d.defaultMode != "lite" || d.defaultACU != 3 {
		t.Fatalf("backend = %+v header=%q", d, h)
	}
	if _, err := newDevinAgentBackend("devin", map[string]any{"api_key_env": "DEVIN_ORG2_KEY", "default_mode": "gpt"}); err == nil {
		t.Fatal("unknown default mode accepted")
	}
}

func TestDevinSpawnRequestFromRemoteArgs(t *testing.T) {
	_, b := testDevinBackend(t)
	t.Setenv("DEVIN_TEST_SECRET", "s3cr3t")
	args := map[string]any{
		"repos":   []any{"org/repo"},
		"options": map[string]any{"playbook_id": "playbook-1", "secret_env": "DEVIN_TEST_SECRET", "max_acu_limit": float64(2), "secret_ids": []any{"secret-9"}, "knowledge_ids": "k1,k2"},
	}
	req, err := b.devinSpawnRequest(args, "do it", "devin/lite", "title", "sub_1")
	if err != nil {
		t.Fatal(err)
	}
	if req.DevinMode != "lite" || req.PlaybookID != "playbook-1" || *req.MaxACULimit != 2 || req.Resumable || len(req.KnowledgeIDs) != 2 {
		t.Fatalf("req = %+v", req)
	}
	if len(req.Repos) != 1 || req.SecretIDs[0] != "secret-9" || req.SessionSecrets[0].Value != "s3cr3t" || !req.SessionSecrets[0].Sensitive {
		t.Fatalf("req = %+v", req)
	}
	if strings.Join(req.Tags, ",") != "supervisor,supervisor-job:sub_1" {
		t.Fatalf("tags = %v", req.Tags)
	}
	if _, err := b.devinSpawnRequest(map[string]any{"secret_env": "DEVIN_MISSING_SECRET_X"}, "p", "", "", ""); err == nil {
		t.Fatal("missing secret env must fail before any session is created")
	}
	if _, err := b.devinSpawnRequest(map[string]any{}, "p", "gpt-5", "", ""); err == nil {
		t.Fatal("unknown mode accepted")
	}
}

func TestDevinBackendLifecycle(t *testing.T) {
	f, b := testDevinBackend(t)
	state := sessionJSON("new", "", 0, "")
	var sent []string
	var created map[string]any
	f.on("POST /v3/organizations/org-x/sessions", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&created)
		jsonReply(state)(w, r)
	})
	f.on("GET /v3/organizations/org-x/sessions/devin-a", func(w http.ResponseWriter, r *http.Request) { jsonReply(state)(w, r) })
	var msgs []string
	f.on("GET /v3/organizations/org-x/sessions/devin-a/messages", func(w http.ResponseWriter, r *http.Request) {
		start := len(r.URL.Query().Get("after"))
		cursor := strings.Repeat("c", len(msgs))
		jsonReply(`{"items":[`+strings.Join(msgs[start:], ",")+`],"end_cursor":"`+cursor+`","has_next_page":false}`)(w, r)
	})
	f.on("POST /v3/organizations/org-x/sessions/devin-a/messages", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sent = append(sent, string(body))
		jsonReply(state)(w, r)
	})
	f.on("GET /v3/organizations/org-x/sessions/devin-a/attachments", jsonReply(`[{"attachment_id":"att-1","name":"out.txt","url":"https://files.example.test/x","source":"devin"}]`))
	f.on("DELETE /v3/organizations/org-x/sessions/devin-a", func(w http.ResponseWriter, r *http.Request) {
		state = sessionJSON("exit", "", 0.4, `,"is_archived":true`)
		jsonReply(state)(w, r)
	})

	ctx := context.Background()
	st, snap, err := b.Spawn(ctx, backendSpawnSpec{JobID: "sub_1", Prompt: "ping", Model: "lite", Options: map[string]any{"options": map[string]any{"max_acu_limit": float64(1)}}})
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != "running" || snap.SessionID != "devin-a" || snap.Model != "devin/lite" || snap.Usage.Limit != 1 {
		t.Fatalf("spawn snapshot = %+v", snap)
	}
	if created["devin_mode"] != "lite" || created["resumable"] != false {
		t.Fatalf("create body = %v", created)
	}

	state = sessionJSON("running", "waiting_for_user", 0.25, `,"pull_requests":[{"pr_url":"https://github.com/o/r/pull/1","pr_state":"open"}]`)
	msgs = append(msgs, `{"event_id":"e1","source":"user","message":"ping","created_at":1800000000}`, `{"event_id":"e2","source":"devin","message":"PONG","created_at":1800000005}`)
	st, snap, events, err := b.Refresh(ctx, st)
	if err != nil || len(events) != 2 || events[1].Role != "assistant" {
		t.Fatalf("events=%v err=%v", events, err)
	}
	if snap.Status != "done" || snap.Detail != "waiting_for_user" || snap.Report != "PONG" || snap.Usage.Used != 0.25 || snap.Fields["pull_requests"] == nil {
		t.Fatalf("refresh snapshot = %+v", snap)
	}
	if _, _, again, _ := b.Refresh(ctx, st); len(again) != 0 {
		t.Fatalf("cursor not advanced: %v", again)
	}

	st, snap, err = b.Steer(ctx, st, "again")
	if err != nil || snap.Status != "running" || len(sent) != 1 || !strings.Contains(sent[0], `"again"`) {
		t.Fatalf("steer snap=%+v sent=%v err=%v", snap, sent, err)
	}
	msgs = append(msgs, `{"event_id":"e3","source":"user","message":"again","created_at":1800000020}`, `{"event_id":"e4","source":"devin","message":"PONG 2","created_at":1800000025}`)
	st, snap, extra, err := b.Result(ctx, st)
	if err != nil || snap.Report != "PONG 2" || snap.Status != "done" || extra["attachments"] == nil {
		t.Fatalf("result snap=%+v extra=%v err=%v", snap, extra, err)
	}

	st, snap, err = b.Cancel(ctx, st)
	if err != nil || snap.Fields["archived"] != true {
		t.Fatalf("cancel snap=%+v err=%v", snap, err)
	}
	if !strings.Contains(strings.Join(f.calls, " "), "DELETE /v3/organizations/org-x/sessions/devin-a?archive=true") {
		t.Fatalf("calls = %v", f.calls)
	}
	if _, _, err := b.Steer(ctx, st, "x"); err != nil {
		t.Fatalf("steer after releasing a finished session: %v", err)
	}
}

func TestDevinCancelOfRunningSessionRefusesSteer(t *testing.T) {
	f, b := testDevinBackend(t)
	f.on("DELETE /v3/organizations/org-x/sessions/devin-a", jsonReply(sessionJSON("exit", "", 0.1, `,"is_archived":true`)))
	run := &devinRun{SessionID: "devin-a", Status: "running", StatusDetail: "working"}
	st, _ := json.Marshal(run)
	st2, snap, err := b.Cancel(context.Background(), st)
	if err != nil || snap.Status != "canceled" {
		t.Fatalf("snap=%+v err=%v", snap, err)
	}
	if _, _, err := b.Steer(context.Background(), st2, "x"); err == nil {
		t.Fatal("steer after cancel must refuse")
	}
}

func TestDevinResumeSkipsHistory(t *testing.T) {
	f, b := testDevinBackend(t)
	f.on("GET /v3/organizations/org-x/sessions/devin-a/messages", jsonReply(`{"items":[{"event_id":"e1","source":"devin","message":"old","created_at":1}],"end_cursor":"c1","has_next_page":false}`))
	f.on("POST /v3/organizations/org-x/sessions/devin-a/messages", jsonReply(sessionJSON("running", "waiting_for_user", 1, "")))
	st, snap, err := b.Resume(context.Background(), "devin-a", backendSpawnSpec{Prompt: "next"})
	if err != nil || snap.Status != "running" || snap.Report != "" {
		t.Fatalf("snap=%+v err=%v", snap, err)
	}
	_, run, _ := decodeDevinRun(context.Background(), st)
	if run.Cursor != "c1" {
		t.Fatalf("cursor = %q", run.Cursor)
	}
}

func TestDevinInventoryHidesSecretValuesAndFilters(t *testing.T) {
	f, b := testDevinBackend(t)
	f.on("GET /v3/organizations/org-x/secrets", jsonReply(`{"items":[{"secret_id":"s1","key":"GH_TOKEN","value":"leak","is_sensitive":true},{"secret_id":"s2","key":"OTHER"}],"end_cursor":null,"has_next_page":false}`))
	f.on("GET /v3/organizations/org-x/playbooks", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("after") == "" {
			jsonReply(`{"items":[{"playbook_id":"p1","title":"Deploy","body":"`+strings.Repeat("x", 3000)+`"}],"end_cursor":"c","has_next_page":true}`)(w, r)
			return
		}
		jsonReply(`{"items":[{"playbook_id":"p2","title":"Review","body":"short"}],"end_cursor":null,"has_next_page":false}`)(w, r)
	})
	items, err := b.List(context.Background(), "secrets", map[string]any{"query": "gh_"})
	if err != nil {
		t.Fatal(err)
	}
	rows := items.([]map[string]any)
	if len(rows) != 1 || rows[0]["value"] != nil || rows[0]["secret_id"] != "s1" {
		t.Fatalf("secrets = %v", rows)
	}
	items, err = b.List(context.Background(), "playbooks", map[string]any{})
	rows = items.([]map[string]any)
	if err != nil || len(rows) != 2 || len(rows[0]["body"].(string)) > 1100 {
		t.Fatalf("playbooks = %v err=%v", rows, err)
	}
	if _, err := b.List(context.Background(), "nope", nil); err == nil {
		t.Fatal("unknown inventory accepted")
	}
}
