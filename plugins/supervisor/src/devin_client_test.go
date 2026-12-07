package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type devinFake struct {
	t        *testing.T
	mu       sync.Mutex
	calls    []string
	auths    []string
	handlers map[string]func(w http.ResponseWriter, r *http.Request)
}

func newDevinFake(t *testing.T) (*devinFake, *httptest.Server) {
	f := &devinFake{t: t, handlers: map[string]func(http.ResponseWriter, *http.Request){}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Method + " " + r.URL.Path
		f.mu.Lock()
		f.calls = append(f.calls, key+"?"+r.URL.RawQuery)
		f.auths = append(f.auths, r.Header.Get("Authorization"))
		h := f.handlers[key]
		f.mu.Unlock()
		if h == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"title":"Not Found","status":404}`))
			return
		}
		h(w, r)
	}))
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *devinFake) on(key string, h func(http.ResponseWriter, *http.Request)) {
	f.mu.Lock()
	f.handlers[key] = h
	f.mu.Unlock()
}

func jsonReply(body string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
}

func testDevinClient(srv *httptest.Server, auth devinAuth) *devinClient {
	c := newDevinClient(srv.URL, auth)
	c.minSpacing = 0
	c.sleep = func(context.Context, time.Duration) error { return nil }
	return c
}

const devinSelfSessionToken = `{"principal_type":"windsurf_session","user_id":"user-1","user_name":"x","org_id":"org-billing","devin_sessions_org_id":"org-sessions","primary_billing_org_id":"org-billing"}`

func TestDevinSessionTokenAuthAndOrgDiscovery(t *testing.T) {
	f, srv := newDevinFake(t)
	f.on("GET /v3/self", jsonReply(devinSelfSessionToken))
	f.on("GET /v3/organizations/org-sessions/sessions/devin-abc", jsonReply(`{"session_id":"devin-abc","url":"https://devin.example.test/sessions/abc","status":"running","status_detail":"working","tags":[],"org_id":"org-sessions","created_at":1,"updated_at":2,"acus_consumed":0.5,"pull_requests":[]}`))
	c := testDevinClient(srv, devinAuth{sessionToken: "jwt.value"})
	s, err := c.getSession(context.Background(), "devin-abc")
	if err != nil {
		t.Fatal(err)
	}
	if s.ACUsConsumed != 0.5 || s.Status != "running" {
		t.Fatalf("session = %+v", s)
	}
	if got := f.auths[0]; got != "Bearer devin-session-token$jwt.value" {
		t.Fatalf("auth header = %q", got)
	}
	if _, err := c.getSession(context.Background(), "devin-abc"); err != nil {
		t.Fatal(err)
	}
	selfCalls := 0
	for _, call := range f.calls {
		if strings.HasPrefix(call, "GET /v3/self") {
			selfCalls++
		}
	}
	if selfCalls != 1 {
		t.Fatalf("org lookup not cached: %v", f.calls)
	}
}

func TestDevinAPIKeyWinsOverSessionToken(t *testing.T) {
	auth := devinAuth{apiKey: "cog_key", sessionToken: "jwt"}
	h, err := auth.header(context.Background())
	if err != nil || h != "Bearer cog_key" || auth.mode() != "api_key" {
		t.Fatalf("header=%q mode=%q err=%v", h, auth.mode(), err)
	}
}

func TestDevinRetryAfterIsHonouredOn429(t *testing.T) {
	f, srv := newDevinFake(t)
	var n int
	f.on("POST /v3/organizations/org-x/sessions", func(w http.ResponseWriter, r *http.Request) {
		n++
		if n == 1 {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"title":"Too Many Requests","status":429}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["resumable"] != false || body["devin_mode"] != "lite" {
			t.Errorf("body = %v", body)
		}
		jsonReply(`{"session_id":"devin-new","url":"u","status":"new","tags":[],"org_id":"org-x","created_at":1,"updated_at":1,"acus_consumed":0,"pull_requests":[]}`)(w, r)
	})
	c := testDevinClient(srv, devinAuth{apiKey: "cog_k"})
	c.orgID = "org-x"
	var waits []time.Duration
	c.sleep = func(_ context.Context, d time.Duration) error {
		if d > 0 {
			waits = append(waits, d)
		}
		return nil
	}
	s, err := c.createSession(context.Background(), devinCreateRequest{Prompt: "p", DevinMode: "lite"})
	if err != nil {
		t.Fatal(err)
	}
	if s.SessionID != "devin-new" || n != 2 {
		t.Fatalf("session=%+v attempts=%d", s, n)
	}
	if len(waits) == 0 || waits[0] != 7*time.Second {
		t.Fatalf("waits = %v", waits)
	}
}

func TestDevinCreateIsNotRetriedOnServerError(t *testing.T) {
	f, srv := newDevinFake(t)
	var n int
	f.on("POST /v3/organizations/org-x/sessions", func(w http.ResponseWriter, _ *http.Request) {
		n++
		w.WriteHeader(http.StatusBadGateway)
	})
	c := testDevinClient(srv, devinAuth{apiKey: "cog_k"})
	c.orgID = "org-x"
	if _, err := c.createSession(context.Background(), devinCreateRequest{Prompt: "p"}); err == nil {
		t.Fatal("expected error")
	}
	if n != 1 {
		t.Fatalf("create retried %d times; a duplicate session would bill twice", n)
	}
}

func TestDevinMessagesFollowCursor(t *testing.T) {
	f, srv := newDevinFake(t)
	f.on("GET /v3/organizations/org-x/sessions/devin-a/messages", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("after") {
		case "":
			jsonReply(`{"items":[{"event_id":"e1","source":"user","message":"hi","created_at":1}],"end_cursor":"c1","has_next_page":true}`)(w, r)
		case "c1":
			jsonReply(`{"items":[{"event_id":"e2","source":"devin","message":"PONG","created_at":2}],"end_cursor":"c2","has_next_page":false}`)(w, r)
		case "c2":
			jsonReply(`{"items":[],"end_cursor":null,"has_next_page":false}`)(w, r)
		}
	})
	c := testDevinClient(srv, devinAuth{apiKey: "k"})
	c.orgID = "org-x"
	msgs, cur, err := c.listMessages(context.Background(), "devin-a", "")
	if err != nil || len(msgs) != 2 || cur != "c2" || msgs[1].Message != "PONG" {
		t.Fatalf("msgs=%v cur=%q err=%v", msgs, cur, err)
	}
	msgs, cur, err = c.listMessages(context.Background(), "devin-a", cur)
	if err != nil || len(msgs) != 0 || cur != "c2" {
		t.Fatalf("resume msgs=%v cur=%q err=%v", msgs, cur, err)
	}
}

func TestDevinTerminateArchivesAndFallsBackOnConflict(t *testing.T) {
	f, srv := newDevinFake(t)
	f.on("DELETE /v3/organizations/org-x/sessions/devin-a", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("archive") != "true" {
			t.Errorf("archive flag missing: %s", r.URL.RawQuery)
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"title":"Conflict","status":409,"detail":"session already terminated"}`))
	})
	f.on("POST /v3/organizations/org-x/sessions/devin-a/archive", jsonReply(`{"session_id":"devin-a","url":"u","status":"exit","tags":[],"org_id":"org-x","created_at":1,"updated_at":3,"is_archived":true,"acus_consumed":0,"pull_requests":[]}`))
	c := testDevinClient(srv, devinAuth{apiKey: "k"})
	c.orgID = "org-x"
	s, err := c.terminate(context.Background(), "devin-a")
	if err != nil || !s.IsArchived {
		t.Fatalf("s=%+v err=%v", s, err)
	}
}

func TestDevinUnauthorizedNamesTheFix(t *testing.T) {
	f, srv := newDevinFake(t)
	f.on("GET /v3/self", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"title":"Forbidden","status":403,"detail":"Invalid token"}`))
	})
	c := testDevinClient(srv, devinAuth{sessionToken: "bad"})
	_, err := c.getSession(context.Background(), "devin-a")
	if err == nil || !strings.Contains(err.Error(), "DEVIN_API_KEY") {
		t.Fatalf("err = %v", err)
	}
}

func TestDevinJobStateMapping(t *testing.T) {
	cases := []struct {
		status, detail string
		canceled       bool
		want           string
	}{
		{"new", "", false, "running"},
		{"claimed", "", false, "running"},
		{"running", "working", false, "running"},
		{"running", "waiting_for_approval", false, "running"},
		{"running", "waiting_for_user", false, "done"},
		{"running", "finished", false, "done"},
		{"exit", "", false, "done"},
		{"exit", "", true, "canceled"},
		{"error", "error", false, "error"},
		{"suspended", "inactivity", false, "done"},
		{"suspended", "user_request", true, "canceled"},
		{"suspended", "out_of_credits", false, "error"},
		{"suspended", "usage_limit_exceeded", false, "error"},
		{"resuming", "", false, "running"},
	}
	for _, tc := range cases {
		got, _ := devinJobState(&devinSession{Status: tc.status, StatusDetail: tc.detail}, tc.canceled)
		if got != tc.want {
			t.Errorf("%s/%s canceled=%v: got %s want %s", tc.status, tc.detail, tc.canceled, got, tc.want)
		}
	}
}
