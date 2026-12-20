package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// The fixture holds agy 1.6.1 --remote-agent traffic captured through a proxy, with the
// account data redacted: request bodies as sent, response bodies as received, and
// conversation states folded from the recorded state stream.
const antigravityFixtureFile = "testdata/antigravity-remote-agents.json"

const (
	agyPath         = "/v1alpha/remote:"
	agyConversation = "v1/default/jetski_remote_agents_3p_devbox/f6390cde-c735-4cde-8814-3834072b0c7d"
	agyProject      = "58921d17-b854-4f97-85b0-6695ff21cbbe"
	agyTurn1        = "2ad666b3-bc85-4a55-a311-a5c0ab1bde21"
	agyTurn2        = "f3bf58c5-0114-497c-b733-ee68f0f06994"
	agyPoemTurn     = "3542fe54-c279-43ca-957f-2ff1a6c37858"
	agyPlanTurn     = "04f1590a-880b-4b37-87c0-609f0e3e7fa4"
	agyAccess       = "ya29.test-access"
	agyFresh        = "ya29.fresh-access"
)

type agyFixture map[string]json.RawMessage

func loadAgyFixture(t *testing.T) agyFixture {
	t.Helper()
	raw, err := os.ReadFile(antigravityFixtureFile)
	if err != nil {
		t.Fatal(err)
	}
	var fx agyFixture
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	return fx
}

// response returns a recorded response body: the entry itself, or its "response" member.
func (fx agyFixture) response(t *testing.T, name string) any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal(fx[name], &v); err != nil {
		t.Fatalf("fixture %s: %v", name, err)
	}
	if r, ok := v["response"]; ok {
		return r
	}
	return v
}

func (fx agyFixture) request(t *testing.T, name string) string {
	t.Helper()
	var v struct {
		Request string `json:"request"`
	}
	if err := json.Unmarshal(fx[name], &v); err != nil || v.Request == "" {
		t.Fatalf("fixture %s has no request: %v", name, err)
	}
	return v.Request
}

func clearAntigravityEnv(t *testing.T) {
	t.Helper()
	for _, v := range []string{"ANTIGRAVITY_ACCESS_TOKEN", "ANTIGRAVITY_ACCESS_TOKEN_FILE", "ANTIGRAVITY_API_URL", "ANTIGRAVITY_POLL_INTERVAL"} {
		t.Setenv(v, "")
	}
}

// agyIDs makes the backend hand out the recorded client IDs in order.
func agyIDs(t *testing.T, ids ...string) {
	t.Helper()
	var mu sync.Mutex
	original := antigravityNewID
	antigravityNewID = func() string {
		mu.Lock()
		defer mu.Unlock()
		if len(ids) == 0 {
			t.Fatal("backend asked for an unexpected client ID")
		}
		id := ids[0]
		ids = ids[1:]
		return id
	}
	t.Cleanup(func() { antigravityNewID = original })
}

// testAntigravity runs the backend on a fake omp google-antigravity login against a fake aicode API.
func testAntigravity(t *testing.T) (broker, vendor *cloudFake, b *antigravityBackend) {
	t.Helper()
	clearAntigravityEnv(t)
	future := time.Now().Add(time.Hour).UnixMilli()
	broker, opts := fakeBroker(t, []map[string]any{brokerEntry(3, "google-antigravity", agyAccess, "u@x", future, 0)}, map[string]string{"3": agyFresh})
	vendor, srv := newCloudFake(t)
	opts["base_url"] = srv.URL + "/v1alpha"
	ab, err := newAntigravityBackend(antigravityKind, opts)
	if err != nil || ab == nil {
		t.Fatalf("backend on the omp login: %v %v", ab, err)
	}
	b = ab.(*antigravityBackend)
	b.client.sleep = noSleep
	return broker, vendor, b
}

// sequence answers a route with the given bodies in turn, repeating the last.
func sequence(f *cloudFake, route string, bodies ...any) {
	var mu sync.Mutex
	n := 0
	f.on(route, func(*http.Request, map[string]any) (int, any) {
		mu.Lock()
		defer mu.Unlock()
		body := bodies[min(n, len(bodies)-1)]
		n++
		return http.StatusOK, body
	})
}

func assertAgyWire(t *testing.T, req cloudFakeRequest, token string) {
	t.Helper()
	ua := req.Header.Get("User-Agent")
	if !strings.HasPrefix(ua, "antigravity/cli/1.6.1 (aidev_client; os_type=") || !strings.HasSuffix(ua, "; cl=1048171266; auth_method=consumer)") {
		t.Fatalf("user agent %q", ua)
	}
	if runtime.GOOS == "linux" && runtime.GOARCH == "arm64" && ua != "antigravity/cli/1.6.1 (aidev_client; os_type=linux; arch=arm64; cl=1048171266; auth_method=consumer)" {
		t.Fatalf("user agent differs from the capture: %q", ua)
	}
	want := []string{"Accept-Encoding", "Authorization", "User-Agent"}
	if req.Method == http.MethodPost {
		want = append(want, "Content-Length", "Content-Type")
	}
	var got []string
	for k := range req.Header {
		got = append(got, k)
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("%s %s headers %v, want agy's %v", req.Method, req.Path, got, want)
	}
	if req.Header.Get("Authorization") != "Bearer "+token || req.Header.Get("Accept-Encoding") != "gzip" ||
		(req.Method == http.MethodPost && req.Header.Get("Content-Type") != "application/json") {
		t.Fatalf("header values %v", req.Header)
	}
}

func assertNoToken(t *testing.T, what string, v any) {
	t.Helper()
	raw, _ := json.Marshal(v)
	for _, secret := range []string{agyAccess, agyFresh, "broker-bearer"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("%s leaks a token: %s", what, raw)
		}
	}
}

// spawnCapturedTurn replays the captured first turn: new project, environment start,
// startCascade, and the conversation running then idle.
func spawnCapturedTurn(t *testing.T, fx agyFixture) (*cloudFake, *antigravityBackend, json.RawMessage) {
	t.Helper()
	_, vendor, b := testAntigravity(t)
	agyIDs(t, agyProject, agyTurn1)
	vendor.reply("POST "+agyPath+"createProject", http.StatusOK, fx.response(t, "createProject"))
	vendor.reply("GET "+agyPath+"listAvailableModels", http.StatusOK, fx.response(t, "listAvailableModels"))
	vendor.reply("GET "+agyPath+"getPermissionSettings", http.StatusOK, fx.response(t, "getPermissionSettings"))
	sequence(vendor, "POST "+agyPath+"ensureEnvironment", fx.response(t, "ensureEnvironmentStarting"), fx.response(t, "ensureEnvironmentConnected"))
	vendor.reply("POST "+agyPath+"startCascade", http.StatusOK, fx.response(t, "startCascade"))
	sequence(vendor, "GET "+agyPath+"getConversation", fx.response(t, "conversationTurn1Running"), fx.response(t, "conversationTurn1Idle"))

	ctx := context.Background()
	state, snap, err := b.Spawn(ctx, backendSpawnSpec{JobID: "sub_1", Prompt: "Reply with exactly OK. Do not run any tools.", Options: map[string]any{"new_project": "CLI Project (mlsales5)"}})
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != "running" || !strings.Contains(snap.Detail, "starting environment") || snap.SessionID != "" {
		t.Fatalf("spawn while the environment starts: %+v", snap)
	}
	if got := string(vendor.last("POST " + agyPath + "createProject").Raw); got != fx.request(t, "createProject") {
		t.Fatalf("createProject body\n got %s\nwant %s", got, fx.request(t, "createProject"))
	}
	if got := string(vendor.calls("POST " + agyPath + "ensureEnvironment")[0].Raw); got != fx.request(t, "ensureEnvironmentStarting") {
		t.Fatalf("first ensureEnvironment body %s", got)
	}
	if len(vendor.calls("POST "+agyPath+"startCascade")) != 0 {
		t.Fatal("startCascade before the environment connected")
	}

	state, snap, events, err := b.Refresh(ctx, state)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(vendor.calls("POST " + agyPath + "ensureEnvironment")[1].Raw); got != fx.request(t, "ensureEnvironmentConnected") {
		t.Fatalf("second ensureEnvironment body %s", got)
	}
	start := vendor.last("POST " + agyPath + "startCascade")
	if got := string(start.Raw); got != fx.request(t, "startCascade") {
		t.Fatalf("startCascade body\n got %s\nwant %s", got, fx.request(t, "startCascade"))
	}
	assertAgyWire(t, start, agyAccess)
	get := vendor.last("GET " + agyPath + "getConversation")
	assertAgyWire(t, get, agyAccess)
	if get.Query != "conversationId=v1%2Fdefault%2Fjetski_remote_agents_3p_devbox%2Ff6390cde-c735-4cde-8814-3834072b0c7d&pageSize=200&trajectoryVerbosity=CLIENT_TRAJECTORY_VERBOSITY_FULL" {
		t.Fatalf("getConversation query %s", get.Query)
	}
	if snap.Status != "running" || snap.SessionID != agyConversation || snap.Model != "gemini-helium-high" || snap.Fields["project_id"] != agyProject {
		t.Fatalf("running snapshot %+v", snap)
	}
	if len(events) != 1 || events[0].Role != "user" || events[0].Text != "Reply with exactly OK. Do not run any tools." {
		t.Fatalf("running events %+v", events)
	}

	state, snap, events, err = b.Refresh(ctx, state)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != "done" || snap.Report != "OK" || snap.Usage == nil || snap.Usage.Unit != "tokens" || snap.Usage.Used <= 0 {
		t.Fatalf("idle snapshot %+v usage %+v", snap, snap.Usage)
	}
	if len(events) != 1 || events[0].Role != "assistant" || events[0].Text != "OK" {
		t.Fatalf("idle events %+v", events)
	}
	assertNoToken(t, "state", string(state))
	assertNoToken(t, "snapshot", snap)
	return vendor, b, state
}

func TestAntigravitySpawnReplaysCapturedTurn(t *testing.T) {
	fx := loadAgyFixture(t)
	vendor, b, state := spawnCapturedTurn(t, fx)
	_, snap, events, err := b.Refresh(context.Background(), state)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 0 || snap.Status != "done" || snap.Report != "OK" {
		t.Fatalf("a repeated poll must not repeat events: %+v %+v", events, snap)
	}
	if n := len(vendor.calls("POST " + agyPath + "startCascade")); n != 1 {
		t.Fatalf("startCascade sent %d times", n)
	}
}

func TestAntigravityDefaultProjectAndModel(t *testing.T) {
	fx := loadAgyFixture(t)
	_, vendor, b := testAntigravity(t)
	agyIDs(t, "11111111-2222-4333-8444-555555555555")
	vendor.reply("GET "+agyPath+"listProjects", http.StatusOK, map[string]any{"projects": []any{
		map[string]any{"projectId": "p-old", "title": "Other"},
		map[string]any{"projectId": "p-hub", "title": "Supervisor (hub-host)", "permissionSettings": map[string]any{"permissionPreset": "AGENT_PERMISSION_PRESET_DEFAULT"}},
	}})
	vendor.reply("GET "+agyPath+"listAvailableModels", http.StatusOK, fx.response(t, "listAvailableModels"))
	vendor.reply("GET "+agyPath+"getPermissionSettings", http.StatusOK, fx.response(t, "getPermissionSettings"))
	vendor.reply("POST "+agyPath+"ensureEnvironment", http.StatusOK, fx.response(t, "ensureEnvironmentStarting"))
	b.project = "Supervisor (hub-host)"

	_, snap, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Model: "antigravity/gemini-helium", Thinking: "low"})
	if err != nil {
		t.Fatal(err)
	}
	if snap.Fields["project_id"] != "p-hub" || snap.Model != "gemini-helium-low" || snap.Fields["permission_preset"] != "proceed-in-sandbox" || snap.Fields["mode"] != "default" {
		t.Fatalf("machine default project, thinking variant and project preset: %+v", snap)
	}
	if len(vendor.calls("POST "+agyPath+"createProject")) != 0 {
		t.Fatal("an existing project was created again")
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Model: "gpt-9"}); err == nil || !strings.Contains(err.Error(), "gemini-helium-high") {
		t.Fatalf("unknown model must list the account's models: %v", err)
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"project": "nope"}}); err == nil || !strings.Contains(err.Error(), `no project "nope"`) {
		t.Fatalf("unknown project: %v", err)
	}
	if _, _, err := b.Spawn(context.Background(), backendSpawnSpec{Prompt: "p", Options: map[string]any{"mode": "yolo"}}); err == nil {
		t.Fatal("unknown mode accepted")
	}
}

func TestAntigravitySteerReplaysCapturedFollowUp(t *testing.T) {
	fx := loadAgyFixture(t)
	vendor, b, state := spawnCapturedTurn(t, fx)
	agyIDs(t, agyTurn2)
	vendor.reply("POST "+agyPath+"sendUserCascadeMessage", http.StatusOK, fx.response(t, "sendUserCascadeMessage"))
	sequence(vendor, "GET "+agyPath+"getConversation", fx.response(t, "conversationTurn2Idle"))

	ctx := context.Background()
	state, snap, err := b.Steer(ctx, state, "Now reply with exactly OK2. Do not run any tools.")
	if err != nil {
		t.Fatal(err)
	}
	send := vendor.last("POST " + agyPath + "sendUserCascadeMessage")
	if got := string(send.Raw); got != fx.request(t, "sendUserCascadeMessage") {
		t.Fatalf("sendUserCascadeMessage body\n got %s\nwant %s", got, fx.request(t, "sendUserCascadeMessage"))
	}
	assertAgyWire(t, send, agyAccess)
	if snap.Status != "running" || snap.Report != "" {
		t.Fatalf("steered snapshot %+v", snap)
	}
	_, snap, events, err := b.Refresh(ctx, state)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != "done" || snap.Report != "OK2" {
		t.Fatalf("follow-up snapshot %+v", snap)
	}
	if len(events) != 2 || events[0].Text != "Now reply with exactly OK2. Do not run any tools." || events[1].Text != "OK2" {
		t.Fatalf("follow-up events must hold only the new turn: %+v", events)
	}
	if caps := capabilitiesOf(b); !caps.Steer || !caps.Resume || !caps.Cancel || !caps.Events || caps.SteerMode != steerModeTurn {
		t.Fatalf("capabilities %+v", caps)
	}
}

func TestAntigravityCancelReplaysCapturedCancel(t *testing.T) {
	fx := loadAgyFixture(t)
	vendor, b, state := spawnCapturedTurn(t, fx)
	agyIDs(t, agyPoemTurn)
	vendor.reply("POST "+agyPath+"sendUserCascadeMessage", http.StatusOK, fx.response(t, "sendUserCascadeMessage"))
	vendor.reply("POST "+agyPath+"cancelCascade", http.StatusOK, fx.response(t, "cancelCascade"))
	sequence(vendor, "GET "+agyPath+"getConversation", fx.response(t, "conversationCanceled"))

	ctx := context.Background()
	state, _, err := b.Steer(ctx, state, "Write a 400-line poem about the sea directly in your reply, one short line per line. Do not run any tools.")
	if err != nil {
		t.Fatal(err)
	}
	state, snap, err := b.Cancel(ctx, state)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(vendor.last("POST " + agyPath + "cancelCascade").Raw); got != fx.request(t, "cancelCascade") {
		t.Fatalf("cancelCascade body\n got %s\nwant %s", got, fx.request(t, "cancelCascade"))
	}
	if snap.Status != "canceled" {
		t.Fatalf("cancel snapshot %+v", snap)
	}
	_, snap, _, err = b.Refresh(ctx, state)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != "canceled" || snap.Report != "" {
		t.Fatalf("canceled turn after the poll: %+v", snap)
	}
	if _, _, err := b.Cancel(ctx, state); err != nil || len(vendor.calls("POST "+agyPath+"cancelCascade")) != 1 {
		t.Fatalf("a second cancel must not call the API again: %v", err)
	}
}

func TestAntigravityResumePlanModeReplaysCapturedMessage(t *testing.T) {
	fx := loadAgyFixture(t)
	_, vendor, b := testAntigravity(t)
	agyIDs(t, agyPlanTurn)
	vendor.reply("GET "+agyPath+"listConversations", http.StatusOK, fx.response(t, "listConversations"))
	vendor.reply("GET "+agyPath+"getConversation", http.StatusOK, fx.response(t, "conversationTurn2Idle"))
	vendor.reply("GET "+agyPath+"listAvailableModels", http.StatusOK, fx.response(t, "listAvailableModels"))
	vendor.reply("GET "+agyPath+"getPermissionSettings", http.StatusOK, fx.response(t, "getPermissionSettings"))
	vendor.reply("POST "+agyPath+"upsertConversationConfig", http.StatusOK, map[string]any{"config": map[string]any{"interactionId": agyConversation}})
	vendor.reply("POST "+agyPath+"ensureEnvironment", http.StatusOK, fx.response(t, "ensureEnvironmentResume"))
	vendor.reply("GET "+agyPath+"listSlashCommands", http.StatusOK, fx.response(t, "listSlashCommandsPlan"))
	vendor.reply("POST "+agyPath+"sendUserCascadeMessage", http.StatusOK, fx.response(t, "sendUserCascadeMessage"))

	_, snap, err := b.Resume(context.Background(), "f6390cde-c735-4cde-8814-3834072b0c7d", backendSpawnSpec{Prompt: "Reply with exactly OK4. Do not run any tools.", Options: map[string]any{"mode": "plan"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := string(vendor.last("POST " + agyPath + "upsertConversationConfig").Raw); got != fx.request(t, "upsertConversationConfigMode") {
		t.Fatalf("upsertConversationConfig body\n got %s\nwant %s", got, fx.request(t, "upsertConversationConfigMode"))
	}
	if got := string(vendor.last("POST " + agyPath + "ensureEnvironment").Raw); got != fx.request(t, "ensureEnvironmentResume") {
		t.Fatalf("resume ensureEnvironment body %s", got)
	}
	if q := vendor.last("GET " + agyPath + "listSlashCommands").Query; q != "conversationId=v1%2Fdefault%2Fjetski_remote_agents_3p_devbox%2Ff6390cde-c735-4cde-8814-3834072b0c7d" {
		t.Fatalf("listSlashCommands query %s", q)
	}
	if got := string(vendor.last("POST " + agyPath + "sendUserCascadeMessage").Raw); got != fx.request(t, "sendUserCascadeMessagePlan") {
		t.Fatalf("plan-mode message\n got %s\nwant %s", got, fx.request(t, "sendUserCascadeMessagePlan"))
	}
	if snap.SessionID != agyConversation || snap.Status != "running" || snap.Fields["mode"] != "plan" {
		t.Fatalf("resumed snapshot %+v", snap)
	}
	if _, _, err := b.Resume(context.Background(), agyConversation, backendSpawnSpec{Prompt: "x", Options: map[string]any{"project": "p"}}); err == nil {
		t.Fatal("project accepted on a resumed conversation")
	}
}

func TestAntigravityStatusMapping(t *testing.T) {
	fx := loadAgyFixture(t)
	idle := func() *antigravityConversation {
		var c antigravityConversation
		if err := json.Unmarshal(fx["conversationTurn1Idle"], &c); err != nil {
			t.Fatal(err)
		}
		c.steps = c.Update.Main.StepsUpdate.Steps
		return &c
	}
	run := func(turn string) *agentRun {
		r := &agentRun{ID: agyConversation}
		r.setRef("_turn", turn)
		r.sent()
		return r
	}

	r := run("not-yet-ingested")
	antigravityObserve(r, idle())
	if r.Status != "running" || r.Detail != "queued" {
		t.Fatalf("message not in the trajectory yet: %s %s", r.Status, r.Detail)
	}

	c := idle()
	c.Update.Status = "CASCADE_RUN_STATUS_RUNNING"
	r = run(agyTurn1)
	antigravityObserve(r, c)
	if r.Status != "running" || r.Detail != "running" {
		t.Fatalf("running: %s %s", r.Status, r.Detail)
	}

	c.steps = append(c.steps, map[string]any{"type": "CORTEX_STEP_TYPE_RUN_COMMAND", "status": "CORTEX_STEP_STATUS_WAITING",
		"requestedInteraction": map[string]any{"permission": map[string]any{}}, "runCommand": map[string]any{"commandLine": "rm -rf build"}})
	antigravityObserve(r, c)
	snap := r.snapshot(antigravityKind)
	if snap.Status != "done" || !strings.Contains(snap.Detail, "waiting for user: permission (run_command)") || snap.Fields["pending_interaction"] != "permission (run_command)" || snap.Report != "OK" {
		t.Fatalf("waiting for approval: %+v", snap)
	}
	if events := antigravityEvents(&agentRun{ID: agyConversation}, c.steps); len(events) != 2 {
		t.Fatalf("a waiting step is not settled and must not be logged yet: %+v", events)
	}

	c = idle()
	c.Update.Main.LastStepError = map[string]any{"shortError": "model quota exhausted"}
	r = run(agyTurn1)
	antigravityObserve(r, c)
	if r.Status != "error" || r.Detail != "model quota exhausted" {
		t.Fatalf("last step error: %s %s", r.Status, r.Detail)
	}

	r = run(agyTurn1)
	antigravityObserve(r, idle())
	if r.Status != "done" || r.Report != "OK" || r.ref("pending_interaction") != "" {
		t.Fatalf("idle turn: %+v", r)
	}
}

func TestAntigravityLoginRecoveryKeepsTokensOut(t *testing.T) {
	fx := loadAgyFixture(t)
	broker, vendor, b := testAntigravity(t)
	vendor.on("GET "+agyPath+"listAvailableModels", func(r *http.Request, _ map[string]any) (int, any) {
		if r.Header.Get("Authorization") != "Bearer "+agyFresh {
			return http.StatusUnauthorized, `{"error":{"code":401,"message":"Request had invalid authentication credentials.","status":"UNAUTHENTICATED"}}`
		}
		return http.StatusOK, fx.response(t, "listAvailableModels")
	})
	ctx, _, err := b.pin(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	out, err := b.List(ctx, "models", nil)
	if err != nil {
		t.Fatalf("a rejected token must be refreshed through the broker once: %v", err)
	}
	if refresh := broker.last("POST /v1/credential/3/refresh"); refresh.Query != "reason=auth-recovery" {
		t.Fatalf("broker refresh %+v", refresh)
	}
	models := out.(map[string]any)["models"].([]map[string]any)
	if len(models) == 0 || models[0]["id"] != "gemini-helium-high" || models[0]["default"] != true {
		t.Fatalf("models inventory %v", models)
	}
	assertNoToken(t, "models inventory", out)

	vendor.reply("GET "+agyPath+"listProjects", http.StatusUnauthorized, `{"error":{"code":401,"message":"Request had invalid authentication credentials.","status":"UNAUTHENTICATED"}}`)
	_, err = b.List(ctx, "projects", nil)
	if err == nil || !strings.Contains(err.Error(), "UNAUTHENTICATED") {
		t.Fatalf("permanent 401: %v", err)
	}
	assertNoToken(t, "error", err.Error())
	accounts, err := b.List(ctx, "accounts", nil)
	if err != nil {
		t.Fatal(err)
	}
	assertNoToken(t, "accounts inventory", accounts)
}

func TestAntigravityMachineNeedsEntryAndLogin(t *testing.T) {
	resetBackendCaches(t)
	clearAntigravityEnv(t)
	t.Setenv("ANTIGRAVITY_ACCESS_TOKEN", "ya29.env")
	if b, err := backendFactories[antigravityKind](antigravityKind, nil); b != nil || err != nil {
		t.Fatalf("a subscription login must never list a machine without a machines.json entry: %v %v", b, err)
	}
	t.Setenv("ANTIGRAVITY_ACCESS_TOKEN", "")
	if _, err := backendFactories[antigravityKind](antigravityKind, map[string]any{}); err == nil ||
		!strings.Contains(err.Error(), "ANTIGRAVITY_ACCESS_TOKEN") || !strings.Contains(err.Error(), "google-antigravity") {
		t.Fatalf("machines.json entry without a login: %v", err)
	}

	future := time.Now().Add(time.Hour).UnixMilli()
	_, opts := fakeBroker(t, []map[string]any{brokerEntry(3, "google-antigravity", agyAccess, "u@x", future, 0)}, nil)
	t.Setenv("SUPERVISOR_AUTH_BROKER_URL", opts["auth_broker_url"].(string))
	for _, v := range implicitBackendViews(map[string]remoteMachine{}) {
		if v.ID == antigravityKind {
			t.Fatal("the google-antigravity login listed a machine without a machines.json entry")
		}
	}
	b, err := backendFactories[antigravityKind](antigravityKind, map[string]any{})
	if err != nil || b == nil || !b.(*antigravityBackend).usesOmpLogin() || !containsString(b.Inventories(), "accounts") {
		t.Fatalf("machines.json entry on the omp login: %v %v", b, err)
	}

	vendor, srv := newCloudFake(t)
	vendor.reply("GET "+agyPath+"listProjects", http.StatusOK, map[string]any{})
	file := filepath.Join(t.TempDir(), "antigravity-oauth-token")
	if err := os.WriteFile(file, []byte(`{"token":{"access_token":"ya29.from-file","token_type":"Bearer"},"auth_method":"consumer"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	b, err = backendFactories[antigravityKind](antigravityKind, map[string]any{"base_url": srv.URL + "/v1alpha", "access_token_file": file})
	if err != nil || b.(*antigravityBackend).usesOmpLogin() {
		t.Fatalf("an explicit token file wins over the broker: %v %v", b, err)
	}
	if _, err := b.List(context.Background(), "projects", nil); err != nil {
		t.Fatal(err)
	}
	if got := vendor.last("GET " + agyPath + "listProjects").Header.Get("Authorization"); got != "Bearer ya29.from-file" {
		t.Fatalf("token from agy's token file format: %q", got)
	}
}
