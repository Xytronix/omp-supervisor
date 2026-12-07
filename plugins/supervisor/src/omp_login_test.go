package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func useOmpHome(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	original := ompConfigRoot
	ompConfigRoot = func() string { return root }
	t.Cleanup(func() { ompConfigRoot = original })
	return root
}

func brokerKeyEntry(id int, provider, key string) map[string]any {
	return map[string]any{"id": id, "provider": provider, "identityKey": nil, "credential": map[string]any{"type": "api_key", "key": key}}
}

func resetBackendCaches(t *testing.T) {
	t.Helper()
	reset := func() {
		backendCacheMu.Lock()
		backendCache = map[string]agentBackend{}
		backendCacheMu.Unlock()
		brokerProbeMu.Lock()
		brokerProbeCache = map[string]brokerProbe{}
		brokerProbeMu.Unlock()
	}
	reset()
	t.Cleanup(reset)
}

func TestBrokerSourceFollowsOmpDefaults(t *testing.T) {
	root := useOmpHome(t)
	if s := newBrokerSource("devin", nil); s.configured() {
		t.Fatalf("no broker url and no bearer: configured at %q", s.baseURL)
	}
	if err := os.WriteFile(filepath.Join(root, "auth-broker.token"), []byte("file-bearer\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := newBrokerSource("devin", nil)
	if s.baseURL != ompDefaultBrokerURL {
		t.Fatalf("omp token file present: url = %q, want omp's default %q", s.baseURL, ompDefaultBrokerURL)
	}
	if tok, err := s.bearer(); err != nil || tok != "file-bearer" {
		t.Fatalf("bearer from omp token file = %q, %v", tok, err)
	}
	agent := filepath.Join(root, "agent")
	if err := os.MkdirAll(agent, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BROKER_BEARER_FOR_TEST", "config-bearer")
	config := "auth:\n  broker:\n    url: http://broker.test:9000/\n    token: BROKER_BEARER_FOR_TEST\n"
	if err := os.WriteFile(filepath.Join(agent, "config.yml"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	s = newBrokerSource("devin", nil)
	if s.baseURL != "http://broker.test:9000" {
		t.Fatalf("auth.broker.url from config.yml: %q", s.baseURL)
	}
	if tok, err := s.bearer(); err != nil || tok != "config-bearer" {
		t.Fatalf("auth.broker.token resolves its env var: %q, %v", tok, err)
	}
	if err := os.WriteFile(filepath.Join(agent, "config.yml"), []byte(`"auth.broker.url": http://dotted.test`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if s = newBrokerSource("devin", nil); s.baseURL != "http://dotted.test" {
		t.Fatalf("literal dotted key: %q", s.baseURL)
	}
	t.Setenv("OMP_AUTH_BROKER_URL", "http://env.test")
	if s = newBrokerSource("devin", nil); s.baseURL != "http://env.test" {
		t.Fatalf("env wins over config: %q", s.baseURL)
	}
	if s = newBrokerSource("devin", map[string]any{"auth_broker_url": "http://machine.test"}); s.baseURL != "http://machine.test" {
		t.Fatalf("machine option wins: %q", s.baseURL)
	}
}

func TestDevinRunsOnOmpLoginWhenNoKey(t *testing.T) {
	for _, env := range []string{"DEVIN_API_KEY", "DEVIN_SESSION_TOKEN", "DEVIN_SESSION_TOKEN_FILE", "DEVIN_ORG_ID", "DEVIN_API_URL"} {
		t.Setenv(env, "")
	}
	future := time.Now().Add(time.Hour).UnixMilli()
	broker, opts := fakeBroker(t, []map[string]any{
		brokerEntry(61, "devin", "tok61", "one@x", future, 0),
		brokerEntry(62, "devin", "tok62", "two@x", future, 0),
		brokerEntry(63, "anthropic", "not-devin", "three@x", future, 0),
	}, nil)
	vendor, srv := newCloudFake(t)
	orgs := map[string]string{"Bearer devin-session-token$tok61": "org-a", "Bearer devin-session-token$tok62": "org-b", "Bearer cog_explicit": "org-a"}
	vendor.on("GET /v3/self", func(r *http.Request, _ map[string]any) (int, any) {
		org := orgs[r.Header.Get("Authorization")]
		if org == "" {
			return http.StatusForbidden, `{"title":"Forbidden","status":403}`
		}
		return http.StatusOK, map[string]any{"principal_type": "windsurf_session", "devin_sessions_org_id": org}
	})
	for _, org := range []string{"org-a", "org-b"} {
		vendor.reply("GET /v3/organizations/"+org+"/sessions/devin-1/messages", http.StatusOK, map[string]any{"items": []any{}, "end_cursor": "c0", "has_next_page": false})
		vendor.reply("POST /v3/organizations/"+org+"/sessions/devin-1/messages", http.StatusOK, json.RawMessage(sessionJSON("running", "working", 0, "")))
		vendor.reply("GET /v3/organizations/"+org+"/sessions/devin-1", http.StatusOK, json.RawMessage(sessionJSON("running", "working", 0, "")))
	}
	opts["api_url"] = srv.URL
	b, err := newDevinAgentBackend("devin", opts)
	if err != nil || b == nil {
		t.Fatalf("machine entry without a key must run on the omp devin login: %v, %v", b, err)
	}
	d := b.(*devinBackend)
	d.client.minSpacing = 0
	if !containsString(d.Inventories(), "accounts") {
		t.Fatalf("inventories %v lack accounts", d.Inventories())
	}
	if _, err := spawnOptions(map[string]any{"options": map[string]any{"credential_id": float64(62)}}, d, "devin"); err != nil {
		t.Fatalf("credential_id spawn option refused: %v", err)
	}
	ctx := context.Background()
	state, snap, err := d.Resume(ctx, "devin-1", backendSpawnSpec{Prompt: "go", Options: map[string]any{"options": map[string]any{"credential_id": float64(62)}}})
	if err != nil {
		t.Fatalf("resume on pinned login: %v", err)
	}
	if got := vendor.last("POST /v3/organizations/org-b/sessions/devin-1/messages").Header.Get("Authorization"); got != "Bearer devin-session-token$tok62" {
		t.Fatalf("pinned login not used: %q", got)
	}
	if snap.Fields["credential_id"] != int64(62) {
		t.Fatalf("job does not record its login: %v", snap.Fields)
	}
	if _, _, _, err := d.Refresh(ctx, state); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if got := vendor.last("GET /v3/organizations/org-b/sessions/devin-1").Header.Get("Authorization"); got != "Bearer devin-session-token$tok62" {
		t.Fatalf("refresh left the job's login: %q", got)
	}
	if len(vendor.calls("GET /v3/organizations/org-a/sessions/devin-1")) != 0 {
		t.Fatal("refresh used the machine default login instead of the job's")
	}
	accounts, err := d.List(ctx, "accounts", nil)
	if err != nil || len(accounts.([]map[string]any)) != 2 || strings.Contains(asJSON(accounts), "tok6") {
		t.Fatalf("accounts = %v, %v", asJSON(accounts), err)
	}

	if b, err := newDevinAgentBackend("devin", map[string]any{"auth_broker_url": opts["auth_broker_url"], "api_url": srv.URL, "account": "one@x"}); err != nil {
		t.Fatal(err)
	} else {
		b.(*devinBackend).client.minSpacing = 0
		if _, _, err := b.Resume(ctx, "devin-1", backendSpawnSpec{Prompt: "go"}); err != nil {
			t.Fatal(err)
		}
		if got := vendor.last("POST /v3/organizations/org-a/sessions/devin-1/messages").Header.Get("Authorization"); got != "Bearer devin-session-token$tok61" {
			t.Fatalf("machine account pin: %q", got)
		}
	}

	t.Setenv("DEVIN_API_KEY", "cog_explicit")
	before := len(broker.calls("GET /v1/snapshot"))
	b, err = newDevinAgentBackend("devin", opts)
	if err != nil {
		t.Fatal(err)
	}
	b.(*devinBackend).client.minSpacing = 0
	if _, _, err := b.Resume(ctx, "devin-1", backendSpawnSpec{Prompt: "go"}); err != nil {
		t.Fatal(err)
	}
	if got := vendor.last("POST /v3/organizations/org-a/sessions/devin-1/messages").Header.Get("Authorization"); got != "Bearer cog_explicit" {
		t.Fatalf("explicit key must win over the omp login: %q", got)
	}
	if len(broker.calls("GET /v1/snapshot")) != before {
		t.Fatal("explicit key still read the broker")
	}
}

func TestFactoryRunsOnOmpLoginWithItsOrg(t *testing.T) {
	for _, env := range []string{"FACTORY_API_KEY", "FACTORY_API_KEY_FILE", "FACTORY_ORG_ID", "FACTORY_API_URL"} {
		t.Setenv(env, "")
	}
	future := time.Now().Add(time.Hour).UnixMilli()
	first := brokerEntry(54, "factory-droid", "ftok54", "f@x", future, 0)
	first["credential"].(map[string]any)["orgId"] = "org_ext_54"
	second := brokerEntry(55, "factory-droid", "ftok55", "g@x", future, 0)
	second["credential"].(map[string]any)["orgId"] = "org_ext_55"
	broker, opts := fakeBroker(t, []map[string]any{first, second}, nil)
	vendor, srv := newCloudFake(t)
	vendor.reply("POST /api/v0/droid/execute", http.StatusOK, map[string]any{"sessionId": "sess-1", "computerId": "comp-1", "messageId": "m1"})
	vendor.reply("GET /api/v0/sessions", http.StatusOK, map[string]any{"sessions": []any{}})
	opts["api_url"] = srv.URL
	b, err := newFactoryAgentBackend("factory", opts)
	if err != nil || b == nil {
		t.Fatalf("machine entry without a key must run on the omp factory-droid login: %v, %v", b, err)
	}
	ctx := context.Background()
	if _, err := b.List(ctx, "sessions", nil); err != nil {
		t.Fatal(err)
	}
	req := vendor.last("GET /api/v0/sessions")
	if req.Header.Get("Authorization") != "Bearer ftok54" || req.Header.Get("X-Factory-Org-Id") != "org_ext_54" {
		t.Fatalf("default login and its org: %q %q", req.Header.Get("Authorization"), req.Header.Get("X-Factory-Org-Id"))
	}
	state, snap, err := b.Resume(ctx, "sess-1", backendSpawnSpec{Prompt: "next", Options: map[string]any{"options": map[string]any{"account": "g@x"}}})
	if err != nil {
		t.Fatal(err)
	}
	req = vendor.last("POST /api/v0/droid/execute")
	if req.Header.Get("Authorization") != "Bearer ftok55" || req.Header.Get("X-Factory-Org-Id") != "org_ext_55" || snap.Fields["credential_id"] != int64(55) {
		t.Fatalf("pinned login: %q %q %v", req.Header.Get("Authorization"), req.Header.Get("X-Factory-Org-Id"), snap.Fields)
	}
	_, _, _, _ = b.Refresh(ctx, state)
	if got := vendor.last("GET /api/v0/sessions/sess-1").Header.Get("Authorization"); got != "Bearer ftok55" {
		t.Fatalf("refresh left the job's login: %q", got)
	}

	t.Setenv("FACTORY_API_KEY", "fk-explicit")
	before := len(broker.calls("GET /v1/snapshot"))
	b, err = newFactoryAgentBackend("factory", opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.List(ctx, "sessions", nil); err != nil {
		t.Fatal(err)
	}
	if got := vendor.last("GET /api/v0/sessions").Header.Get("Authorization"); got != "Bearer fk-explicit" || len(broker.calls("GET /v1/snapshot")) != before {
		t.Fatalf("explicit key must win without reading the broker: %q", got)
	}
}

func TestKimiAgentsUsesOmpMoonshotKey(t *testing.T) {
	resetBackendCaches(t)
	t.Setenv("KIMI_API_KEY", "")
	t.Setenv("KIMI_API_KEY_FILE", "")
	broker, opts := fakeBroker(t, []map[string]any{
		brokerKeyEntry(70, "moonshot", "sk-a"),
		brokerKeyEntry(71, "moonshot", "sk-b"),
		brokerEntry(72, "kimi-code", "kimi-oauth", "k@x", time.Now().Add(time.Hour).UnixMilli(), 0),
	}, nil)
	vendor, srv := newCloudFake(t)
	vendor.reply("GET /sessions", http.StatusOK, map[string]any{"items": []any{}})
	t.Setenv("SUPERVISOR_AUTH_BROKER_URL", opts["auth_broker_url"].(string))
	t.Setenv("KIMI_API_URL", srv.URL)
	b, err := backendFactories["kimi-agents"]("kimi-agents", nil)
	if err != nil || b == nil {
		t.Fatalf("an omp moonshot API key must enable the implicit machine: %v, %v", b, err)
	}
	ctx := context.Background()
	if _, err := b.List(ctx, "sessions", nil); err != nil {
		t.Fatal(err)
	}
	if got := vendor.last("GET /sessions").Header.Get("Authorization"); got != "Bearer sk-a" {
		t.Fatalf("default key: %q", got)
	}
	if _, err := b.List(ctx, "sessions", map[string]any{"credential_id": "71"}); err != nil {
		t.Fatal(err)
	}
	if got := vendor.last("GET /sessions").Header.Get("Authorization"); got != "Bearer sk-b" {
		t.Fatalf("pinned key: %q", got)
	}
	if _, err := b.List(ctx, "sessions", map[string]any{"credential_id": "72"}); err == nil {
		t.Fatal("kimi-code OAuth login accepted as a moonshot API key")
	}

	t.Setenv("KIMI_API_KEY", "sk-explicit")
	before := len(broker.calls("GET /v1/snapshot"))
	b, err = backendFactories["kimi-agents"]("kimi-agents", nil)
	if err != nil || b == nil {
		t.Fatal(err)
	}
	if _, err := b.List(ctx, "sessions", nil); err != nil {
		t.Fatal(err)
	}
	if got := vendor.last("GET /sessions").Header.Get("Authorization"); got != "Bearer sk-explicit" || len(broker.calls("GET /v1/snapshot")) != before {
		t.Fatalf("explicit key must win without reading the broker: %q", got)
	}
}

func TestOmpLoginMachinesNeedOptInForSubscriptions(t *testing.T) {
	resetBackendCaches(t)
	for _, env := range []string{"KIMI_API_KEY", "KIMI_API_KEY_FILE", "DEVIN_API_KEY", "DEVIN_SESSION_TOKEN", "DEVIN_SESSION_TOKEN_FILE", "FACTORY_API_KEY", "FACTORY_API_KEY_FILE"} {
		t.Setenv(env, "")
	}
	future := time.Now().Add(time.Hour).UnixMilli()
	var mu sync.Mutex
	served := []map[string]any{
		brokerKeyEntry(70, "moonshot", "sk-a"),
		brokerEntry(61, "devin", "tok61", "d@x", future, 0),
		brokerEntry(54, "factory-droid", "ftok", "f@x", future, 0),
	}
	broker, opts := fakeBroker(t, nil, nil)
	broker.on("GET /v1/snapshot", func(*http.Request, map[string]any) (int, any) {
		mu.Lock()
		defer mu.Unlock()
		return http.StatusOK, map[string]any{"generation": 1, "credentials": served}
	})
	t.Setenv("SUPERVISOR_AUTH_BROKER_URL", opts["auth_broker_url"].(string))
	listed := func() []string {
		var ids []string
		for _, v := range implicitBackendViews(map[string]remoteMachine{}) {
			ids = append(ids, v.ID)
		}
		return ids
	}
	ids := listed()
	if !containsString(ids, "kimi-agents") {
		t.Fatalf("API key login must list its machine like an env key: %v", ids)
	}
	if containsString(ids, "devin") || containsString(ids, "factory") {
		t.Fatalf("subscription logins must not list machines without a machines.json entry: %v", ids)
	}
	for _, kind := range []string{"devin", "factory"} {
		if b, err := backendFactories[kind](kind, nil); b != nil || err != nil {
			t.Fatalf("%s implicit machine on a subscription login: %v, %v", kind, b, err)
		}
		if b, err := backendFactories[kind](kind, map[string]any{}); b == nil || err != nil {
			t.Fatalf("%s machines.json entry must run on the omp login: %v, %v", kind, b, err)
		}
	}

	mu.Lock()
	served = served[1:]
	mu.Unlock()
	brokerProbeMu.Lock()
	brokerProbeCache = map[string]brokerProbe{}
	brokerProbeMu.Unlock()
	if ids := listed(); containsString(ids, "kimi-agents") {
		t.Fatalf("machine stays listed after the broker dropped its key: %v", ids)
	}
}

func asJSON(v any) string {
	raw, _ := json.Marshal(v)
	return string(raw)
}
