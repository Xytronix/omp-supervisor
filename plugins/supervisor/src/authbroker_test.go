package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func fakeBroker(t *testing.T, entries []map[string]any, refreshed map[string]string) (*cloudFake, map[string]any) {
	t.Helper()
	f, srv := newCloudFake(t)
	t.Setenv("SUPERVISOR_AUTH_BROKER_TOKEN", "broker-bearer")
	f.on("GET /v1/snapshot", func(r *http.Request, _ map[string]any) (int, any) {
		if r.Header.Get("Authorization") != "Bearer broker-bearer" {
			return http.StatusUnauthorized, `{"error":"bad bearer"}`
		}
		return http.StatusOK, map[string]any{"generation": 3, "generatedAt": 1, "serverNowMs": 1, "credentials": entries}
	})
	for id, access := range refreshed {
		f.on("POST /v1/credential/"+id+"/refresh", func(*http.Request, map[string]any) (int, any) {
			for _, e := range entries {
				if fmt.Sprint(e["id"]) == id {
					cred := e["credential"].(map[string]any)
					return http.StatusOK, map[string]any{"entry": map[string]any{"id": e["id"], "provider": e["provider"], "identityKey": e["identityKey"],
						"credential": map[string]any{"type": "oauth", "access": access, "refresh": "remote", "expires": time.Now().Add(time.Hour).UnixMilli(), "accountId": cred["accountId"], "email": cred["email"]}}}
				}
			}
			return http.StatusNotFound, `{"error":"No credential with id"}`
		})
	}
	return f, map[string]any{"auth_broker_url": srv.URL}
}

func brokerEntry(id int, provider, access, email string, expires int64, blockedUntil int64) map[string]any {
	e := map[string]any{"id": id, "provider": provider, "identityKey": email,
		"credential": map[string]any{"type": "oauth", "access": access, "refresh": "remote", "expires": expires, "email": email, "accountId": "acct-" + email}}
	if blockedUntil > 0 {
		e["blocks"] = []any{map[string]any{"blockScope": "", "blockedUntilMs": blockedUntil}}
	}
	return e
}

func TestBrokerSourcePicksAndRefreshes(t *testing.T) {
	future := time.Now().Add(time.Hour).UnixMilli()
	entries := []map[string]any{
		brokerEntry(11, "openai-codex", "codex-tok", "c@x", future, 0),
		brokerEntry(47, "anthropic", "blocked-tok", "a@x", future, time.Now().Add(time.Hour).UnixMilli()),
		brokerEntry(48, "anthropic", "ok-tok", "b@x", future, 0),
		brokerEntry(49, "anthropic", "old-tok", "d@x", time.Now().Add(30*time.Second).UnixMilli(), 0),
		{"id": 50, "provider": "anthropic", "identityKey": nil, "credential": map[string]any{"type": "api_key", "key": "sk-x"}},
	}
	f, opts := fakeBroker(t, entries, map[string]string{"49": "new-tok"})
	s := newBrokerSource("anthropic", opts)
	ctx := context.Background()
	c, err := s.access(ctx, 0, "")
	if err != nil || c.ID != 48 || c.Access != "ok-tok" {
		t.Fatalf("default pick skips blocked logins: %+v %v", c, err)
	}
	if c, err = s.access(ctx, 0, "a@x"); err != nil || c.ID != 47 {
		t.Fatalf("account pick: %+v %v", c, err)
	}
	if c, err = s.access(ctx, 49, ""); err != nil || c.Access != "new-tok" || len(f.calls("POST /v1/credential/49/refresh")) != 1 {
		t.Fatalf("near-expiry token must be refreshed: %+v %v", c, err)
	}
	if strings.Contains(f.last("POST /v1/credential/49/refresh").Query, "auth-recovery") {
		t.Fatal("expiry refresh marked as auth recovery")
	}
	if _, err = s.access(ctx, 50, ""); err == nil {
		t.Fatal("api_key row accepted as an OAuth login")
	}
	if _, err = s.access(ctx, 0, "nobody@x"); err == nil || strings.Contains(err.Error(), "tok") {
		t.Fatalf("unknown account: %v", err)
	}
	t.Setenv("SUPERVISOR_AUTH_BROKER_TOKEN", "wrong")
	if _, err = s.access(ctx, 0, ""); err == nil || strings.Contains(err.Error(), "wrong") {
		t.Fatalf("bad broker bearer must fail without echoing it: %v", err)
	}
}
