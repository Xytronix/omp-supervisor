package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type cloudFake struct {
	t        *testing.T
	mu       sync.Mutex
	handlers map[string]func(r *http.Request, body map[string]any) (int, any)
	requests []cloudFakeRequest
}

type cloudFakeRequest struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   map[string]any
	Raw    []byte
}

func newCloudFake(t *testing.T) (*cloudFake, *httptest.Server) {
	f := &cloudFake{t: t, handlers: map[string]func(*http.Request, map[string]any) (int, any){}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &body)
		}
		f.mu.Lock()
		f.requests = append(f.requests, cloudFakeRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Header: r.Header.Clone(), Body: body, Raw: raw})
		h := f.handlers[r.Method+" "+r.URL.Path]
		f.mu.Unlock()
		if h == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"no route ` + r.Method + ` ` + r.URL.Path + `"}}`))
			return
		}
		status, out := h(r, body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		switch v := out.(type) {
		case nil:
		case string:
			_, _ = w.Write([]byte(v))
		default:
			_ = json.NewEncoder(w).Encode(v)
		}
	}))
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *cloudFake) on(route string, h func(r *http.Request, body map[string]any) (int, any)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handlers[route] = h
}

func (f *cloudFake) reply(route string, status int, out any) {
	f.on(route, func(*http.Request, map[string]any) (int, any) { return status, out })
}

func (f *cloudFake) calls(route string) []cloudFakeRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []cloudFakeRequest
	for _, r := range f.requests {
		if r.Method+" "+r.Path == route {
			out = append(out, r)
		}
	}
	return out
}

func (f *cloudFake) last(route string) cloudFakeRequest {
	f.t.Helper()
	calls := f.calls(route)
	if len(calls) == 0 {
		f.t.Fatalf("no request %s", route)
	}
	return calls[len(calls)-1]
}

func noSleep(context.Context, time.Duration) error { return nil }

func testCloudHTTP(srv *httptest.Server, token string) *cloudHTTP {
	c := newCloudHTTP("vendor", srv.URL, func(context.Context) (http.Header, error) {
		h := http.Header{}
		h.Set("Authorization", "Bearer "+token)
		return h, nil
	})
	c.sleep = noSleep
	return c
}

func TestCloudHTTPRetriesRateLimitButNotFailedCreate(t *testing.T) {
	f, srv := newCloudFake(t)
	n := 0
	f.on("GET /items", func(*http.Request, map[string]any) (int, any) {
		n++
		if n == 1 {
			return http.StatusTooManyRequests, `{"error":"slow down"}`
		}
		if n == 2 {
			return http.StatusBadGateway, ""
		}
		return http.StatusOK, map[string]any{"ok": true}
	})
	posts := 0
	f.on("POST /items", func(*http.Request, map[string]any) (int, any) {
		posts++
		return http.StatusInternalServerError, `{"error":{"code":"internal","message":"boom"}}`
	})
	c := testCloudHTTP(srv, "k")
	var out map[string]any
	if err := c.do(context.Background(), http.MethodGet, "/items", nil, nil, &out); err != nil || out["ok"] != true || n != 3 {
		t.Fatalf("GET retries: err=%v out=%v calls=%d", err, out, n)
	}
	err := c.do(context.Background(), http.MethodPost, "/items", nil, map[string]any{"a": 1}, nil)
	if err == nil || posts != 1 || !cloudStatusIs(err, 500) || cloudErrorCode(err) != "internal" || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("POST 500 must fail once without retry: err=%v posts=%d", err, posts)
	}
}

func TestCloudHTTPReauthOnceAfterUnauthorized(t *testing.T) {
	f, srv := newCloudFake(t)
	f.on("GET /me", func(r *http.Request, _ map[string]any) (int, any) {
		if r.Header.Get("Authorization") != "Bearer fresh" {
			return http.StatusUnauthorized, `{"error":{"type":"authentication_error","message":"expired"}}`
		}
		return http.StatusOK, map[string]any{"id": "u"}
	})
	token := "stale"
	c := newCloudHTTP("vendor", srv.URL, func(context.Context) (http.Header, error) {
		return http.Header{"Authorization": {"Bearer " + token}}, nil
	})
	reauths := 0
	c.reauth = func(context.Context) error { reauths++; token = "fresh"; return nil }
	if err := c.do(context.Background(), http.MethodGet, "/me", nil, nil, nil); err != nil || reauths != 1 {
		t.Fatalf("reauth: err=%v reauths=%d", err, reauths)
	}
	token = "stale-again"
	c.reauth = func(context.Context) error { reauths++; return nil }
	err := c.do(context.Background(), http.MethodGet, "/me", nil, nil, nil)
	if !cloudStatusIs(err, http.StatusUnauthorized) || reauths != 2 || strings.Contains(err.Error(), "stale-again") {
		t.Fatalf("second 401 must surface once without the token: err=%v reauths=%d", err, reauths)
	}
}
