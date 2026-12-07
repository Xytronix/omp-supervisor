package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type factoryFake struct {
	t        *testing.T
	mu       sync.Mutex
	calls    []string
	bodies   map[string][]json.RawMessage
	sessionN int
	elicits  []string
	answers  map[string]factoryElicitationResponse
	deleted  []string
	retry429 int
	turn     int
}

func newFactoryFake(t *testing.T) (*factoryFake, *factoryClient) {
	f := &factoryFake{t: t, bodies: map[string][]json.RawMessage{}, answers: map[string]factoryElicitationResponse{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	c := newFactoryClient(srv.URL)
	c.apiKey = "fk-test"
	c.sleep = func(context.Context, time.Duration) error { return nil }
	return f, c
}

func (f *factoryFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer fk-test" || r.Header.Get("X-Factory-Org-Id") != "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	key := r.Method + " " + r.URL.Path
	f.calls = append(f.calls, key)
	body, _ := io.ReadAll(r.Body)
	if len(body) > 0 {
		f.bodies[key] = append(f.bodies[key], body)
	}
	write := func(status int, payload string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		io.WriteString(w, payload)
	}
	switch {
	case key == "GET /api/v0/environments":
		write(200, `{"environments":[{"id":"env-1","name":"droid-environment","scope":"organization","status":"ready","isDefault":true,"computerSizes":[{"preset":"medium","label":"Medium","cpuMillis":4000,"memoryMiB":8192,"isDefault":true}]}]}`)
	case key == "POST /api/v0/computers":
		write(201, `{"id":"comp-new","hostId":"h-1","name":"omp-factory","isListed":true,"providerType":"e2b","status":"provisioning","providerStatus":null,"createdAt":1,"relayClientUrl":"wss://relay.example.test/v0/computer/comp-new/client"}`)
	case key == "POST /api/v0/computers/comp-box/restart":
		write(200, `{"wasRestarted":true}`)
	case key == "GET /api/v0/computers/name/box":
		write(200, `{"id":"comp-box","name":"box","isListed":true,"providerType":"e2b","status":"active","providerStatus":"running","relayClientUrl":"wss://relay.example.test/v0/computer/comp-box/client"}`)
	case key == "POST /api/v0/droid/execute":
		if f.retry429 > 0 {
			f.retry429--
			w.Header().Set("Retry-After", "1")
			write(429, `{"detail":"Too many requests","status":429,"title":"Too Many Requests"}`)
			return
		}
		f.turn++
		write(202, `{"sessionId":"sess-1","computerId":"comp-1","messageId":"msg-u`+strconv.Itoa(f.turn)+`"}`)
	case key == "GET /api/v0/sessions/sess-1":
		f.sessionN++
		switch {
		case f.sessionN == 1:
			write(404, `{"detail":"Session not found","status":404,"title":"Not Found"}`)
		case len(f.elicits) > 0:
			write(200, `{"sessionId":"sess-1","status":"running","messageCount":2,"createdAt":1,"updatedAt":2,"computerId":"comp-1"}`)
		case f.sessionN < 3:
			write(200, `{"sessionId":"sess-1","status":"running","messageCount":2,"createdAt":1,"updatedAt":2,"computerId":"comp-1"}`)
		default:
			write(200, `{"sessionId":"sess-1","status":"idle","messageCount":3,"createdAt":1,"updatedAt":3,"completedAt":3,"computerId":"comp-1","sessionSettings":{"model":"glm-5.3-flash","reasoningEffort":"low","autonomyLevel":"low"}}`)
		}
	case key == "GET /api/v0/sessions/sess-1/elicitations":
		write(200, `{"elicitations":[`+strings.Join(f.elicits, ",")+`]}`)
	case strings.HasPrefix(key, "POST /api/v0/sessions/sess-1/elicitations/"):
		var ans factoryElicitationResponse
		_ = json.Unmarshal(body, &ans)
		id := strings.TrimPrefix(r.URL.Path, "/api/v0/sessions/sess-1/elicitations/")
		f.answers[id] = ans
		var rest []string
		for _, e := range f.elicits {
			if !strings.Contains(e, `"requestId":"`+id+`"`) {
				rest = append(rest, e)
			}
		}
		f.elicits = rest
		write(200, `{"requestId":"`+id+`","selectedOption":"`+ans.SelectedOption+`"}`)
	case key == "GET /api/v0/sessions/sess-1/messages":
		if r.URL.Query().Get("computerId") != "comp-1" {
			write(400, `{"detail":"computerId mismatch","status":400,"title":"Bad Request"}`)
			return
		}
		if r.URL.Query().Get("cursor") == "" {
			write(200, `{"messages":[{"id":"msg-old","role":"assistant","content":[{"type":"text","text":"previous turn"}],"createdAt":1},{"id":"msg-u`+strconv.Itoa(f.turn)+`","role":"user","content":[{"type":"text","text":"prompt"}],"createdAt":2}],"pagination":{"hasMore":true,"nextCursor":"c2"}}`)
			return
		}
		if f.sessionN < 3 || len(f.elicits) > 0 {
			write(200, `{"messages":[{"id":"msg-a0","role":"assistant","content":[{"type":"thinking","thinking":"..."},{"type":"tool_use","id":"tu1","name":"Execute","input":{"command":"ls"}}],"createdAt":3}],"pagination":{"hasMore":false,"nextCursor":""}}`)
			return
		}
		write(200, `{"messages":[{"id":"msg-a0","role":"assistant","content":[{"type":"tool_use","id":"tu1","name":"Execute","input":{"command":"ls"}}],"createdAt":3},{"id":"msg-t1","role":"tool","content":[{"type":"tool_result","toolUseId":"tu1","content":"a.txt"}],"createdAt":4},{"id":"msg-a1","role":"assistant","content":[{"type":"text","text":"PONG"}],"createdAt":5}],"pagination":{"hasMore":false,"nextCursor":""}}`)
	case key == "PATCH /api/v0/sessions/sess-1":
		write(200, `{"sessionId":"sess-1","status":"running"}`)
	case key == "POST /api/v0/sessions/sess-1/interrupt":
		write(200, `{"status":"idle"}`)
	case strings.HasPrefix(key, "DELETE /api/v0/computers/"):
		f.deleted = append(f.deleted, strings.TrimPrefix(r.URL.Path, "/api/v0/computers/"))
		w.WriteHeader(204)
	default:
		f.t.Errorf("unexpected request %s", key)
		write(404, `{"detail":"no route","status":404,"title":"Not Found"}`)
	}
}

const (
	factoryLowExec = `{"type":"permission","requestId":"req-ls","toolUses":[{"toolUse":{"type":"tool_use","id":"tu1","name":"Execute","input":{"command":"ls"}},"confirmationType":"exec","details":{"type":"exec","fullCommand":"ls -la","command":"ls","impactLevel":"low"}}],"options":[{"label":"Yes, allow","value":"proceed_once"},{"label":"Always","value":"proceed_always"},{"label":"No","value":"cancel"}]}`
	factoryEdit    = `{"type":"permission","requestId":"req-edit","toolUses":[{"toolUse":{"type":"tool_use","id":"tu2","name":"Edit","input":{}},"confirmationType":"edit","details":{"type":"edit","filePath":"/w/a.go","fileName":"a.go"}}],"options":[{"label":"Yes, allow","value":"proceed_once"},{"label":"No","value":"cancel"}]}`
	factoryAsk     = `{"type":"ask-user","requestId":"req-q","toolCallId":"tc","questions":[{"index":0,"topic":"t","question":"Which branch?","options":["main","dev"]}],"blocking":true}`
)

func pollFactoryUntilDone(t *testing.T, c *factoryClient, s *factoryJobState) []factoryEvent {
	t.Helper()
	var all []factoryEvent
	for range 20 {
		events, done, err := factoryPoll(context.Background(), c, s)
		all = append(all, events...)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			return all
		}
	}
	t.Fatalf("turn never finished: %+v", s)
	return nil
}

func TestFactoryFreshComputerTurnAnswersPolicyAndDeletesComputer(t *testing.T) {
	f, c := newFactoryFake(t)
	f.elicits = []string{factoryLowExec, factoryEdit, factoryAsk}
	f.retry429 = 1
	s, _, err := factoryStart(context.Background(), c, factorySpec{Prompt: "say PONG", Model: "glm-5.3-flash", ReasoningEffort: "low", Autonomy: "low"})
	if err != nil {
		t.Fatal(err)
	}
	events := pollFactoryUntilDone(t, c, s)
	if s.Status != factoryStatusDone || s.Result != "PONG" || !s.FreshComputer || s.Policy != factoryPolicyReadOnly {
		t.Fatalf("state = %+v", s)
	}
	assistant := 0
	for _, e := range events {
		if e.Kind == "assistant" {
			assistant++
		}
		if e.Text == "previous turn" {
			t.Fatal("reported a message from before the prompt")
		}
	}
	if assistant != 1 {
		t.Fatalf("assistant events = %d in %+v", assistant, events)
	}
	if f.answers["req-ls"].SelectedOption != "proceed_once" || f.answers["req-edit"].SelectedOption != "cancel" || !f.answers["req-q"].Cancelled {
		t.Fatalf("answers = %+v", f.answers)
	}
	var exec factoryExecuteRequest
	_ = json.Unmarshal(f.bodies["POST /api/v0/droid/execute"][0], &exec)
	if exec.Target.Kind != "environment" || exec.Target.EnvironmentID != "env-1" || exec.Model != "glm-5.3-flash" {
		t.Fatalf("execute body = %+v", exec)
	}
	if !bytes.Contains(f.bodies["PATCH /api/v0/sessions/sess-1"][0], []byte(`"autonomyLevel":"low"`)) {
		t.Fatalf("autonomy patch = %s", f.bodies["PATCH /api/v0/sessions/sess-1"])
	}
	if _, err := factoryCleanup(context.Background(), c, s); err != nil {
		t.Fatal(err)
	}
	if len(f.deleted) != 1 || f.deleted[0] != "comp-1" {
		t.Fatalf("deleted = %v", f.deleted)
	}
	if _, _, err := factorySteer(context.Background(), c, s, "more"); err == nil {
		t.Fatal("follow-up accepted after the fresh computer was deleted")
	}
}

func TestFactoryKeepAndExistingComputerAreNotDeleted(t *testing.T) {
	for _, spec := range []factorySpec{{Prompt: "p", Keep: true}, {Prompt: "p", Computer: "box"}} {
		f, c := newFactoryFake(t)
		s, _, err := factoryStart(context.Background(), c, spec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := factoryCancel(context.Background(), c, s); err != nil {
			t.Fatal(err)
		}
		if len(f.deleted) != 0 || s.Status != factoryStatusCanceled || !slices.Contains(f.calls, "POST /api/v0/sessions/sess-1/interrupt") {
			t.Fatalf("spec %+v deleted %v calls %v", spec, f.deleted, f.calls)
		}
		if spec.Computer != "" && !bytes.Contains(f.bodies["POST /api/v0/droid/execute"][0], []byte(`"computerId":"comp-box"`)) {
			t.Fatalf("computer target body = %s", f.bodies["POST /api/v0/droid/execute"][0])
		}
	}
}

func TestFactoryEscalateWaitsForOwnerThenFollowUpUsesSessionTarget(t *testing.T) {
	f, c := newFactoryFake(t)
	f.elicits = []string{factoryEdit}
	ctx := context.Background()
	s, _, err := factoryStart(ctx, c, factorySpec{Prompt: "edit", Policy: "escalate", Keep: true})
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, _, err := factoryPoll(ctx, c, s); err != nil {
			t.Fatal(err)
		}
	}
	if s.Status != factoryStatusWaiting || len(s.Pending) != 1 {
		t.Fatalf("state = %+v", s)
	}
	if _, ok := f.answers["req-edit"]; ok {
		t.Fatal("escalate policy answered a write prompt")
	}

	raw, _ := json.Marshal(s)
	var restored factoryJobState
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	s = &restored
	if out, _, err := factorySteer(ctx, c, s, "approve"); err != nil || out != "answered 1 prompt(s)" {
		t.Fatalf("steer approve = %q, %v", out, err)
	}
	if f.answers["req-edit"].SelectedOption != "proceed_once" {
		t.Fatalf("answers = %+v", f.answers)
	}
	pollFactoryUntilDone(t, c, s)
	if _, _, err := factorySteer(ctx, c, s, "now add a test"); err != nil {
		t.Fatal(err)
	}
	bodies := f.bodies["POST /api/v0/droid/execute"]
	var follow factoryExecuteRequest
	_ = json.Unmarshal(bodies[len(bodies)-1], &follow)
	if follow.Target.Kind != "session" || follow.Target.SessionID != "sess-1" || follow.Model != "" || follow.ReasoningEffort != "" {
		t.Fatalf("follow-up body = %s", bodies[len(bodies)-1])
	}
	if s.Status != factoryStatusRunning || s.Result != "" || s.MessageID != "msg-u2" || s.SeenReplies != 0 {
		t.Fatalf("after follow-up = %+v", s)
	}
}

func TestFactoryPolicyClassification(t *testing.T) {
	var low, edit, ask factoryElicitation
	_ = json.Unmarshal([]byte(factoryLowExec), &low)
	_ = json.Unmarshal([]byte(factoryEdit), &edit)
	_ = json.Unmarshal([]byte(factoryAsk), &ask)
	highExec := low
	highExec.ToolUses = []factoryToolUse{low.ToolUses[0]}
	highExec.ToolUses[0].Details = json.RawMessage(`{"type":"exec","fullCommand":"rm -rf /w","impactLevel":"high"}`)
	cases := []struct {
		policy string
		item   factoryElicitation
		want   string
	}{
		{factoryPolicyReadOnly, low, "proceed_once"},
		{factoryPolicyReadOnly, highExec, "cancel"},
		{factoryPolicyReadOnly, edit, "cancel"},
		{factoryPolicyDeny, low, "cancel"},
		{factoryPolicyApprove, edit, "proceed_once"},
		{factoryPolicyEscalate, highExec, ""},
		{factoryPolicyEscalate, ask, ""},
		{factoryPolicyEscalate, low, "proceed_once"},
	}
	for _, tc := range cases {
		d := decideFactoryElicitation(tc.policy, tc.item)
		got := ""
		if d.Response != nil {
			got = d.Response.SelectedOption
		}
		if got != tc.want {
			t.Errorf("%s %s: got %q want %q", tc.policy, factoryDescribe(tc.item), got, tc.want)
		}
	}
	if _, err := normalizeFactoryPolicy("yolo"); err == nil {
		t.Fatal("unknown policy accepted")
	}
}

func TestFactoryExecuteRejectsModelOnSessionTarget(t *testing.T) {
	_, c := newFactoryFake(t)
	_, err := c.execute(context.Background(), factoryExecuteRequest{Prompt: "p", Target: factoryTarget{Kind: "session", SessionID: "s"}, Model: "m"})
	if err == nil {
		t.Fatal("model on session target accepted")
	}
}

func TestFactoryTunnelURL(t *testing.T) {
	got, err := factoryTunnelURL("wss://relay.example.test/v0/computer/comp-7/client", "comp-7", 22)
	if err != nil || got != "wss://relay.example.test/v0/computer/comp-7/tunnel?port=22" {
		t.Fatalf("got %q, %v", got, err)
	}
	got, _ = factoryTunnelURL("https://relay-eu.example.test/base/v0/computer/x/client/", "id 1", 2222)
	if got != "wss://relay-eu.example.test/base/v0/computer/id%201/tunnel?port=2222" {
		t.Fatalf("got %q", got)
	}
	frame, _ := factoryRelayAuthFrame("fk-abc", "org")
	if string(frame) != `{"apiKey":"fk-abc","method":"relay.authenticate"}` {
		t.Fatalf("api key frame %s", frame)
	}
	frame, _ = factoryRelayAuthFrame("jwt", "")
	if string(frame) != `{"method":"relay.authenticate","token":"jwt"}` {
		t.Fatalf("token frame %s", frame)
	}
}

func serverWSFrame(op byte, payload []byte) []byte {
	out := []byte{0x80 | op}
	switch n := len(payload); {
	case n < 126:
		out = append(out, byte(n))
	case n <= 0xFFFF:
		out = append(out, 126, byte(n>>8), byte(n))
	default:
		out = append(out, 127)
		out = binary.BigEndian.AppendUint64(out, uint64(n))
	}
	return append(out, payload...)
}

func readClientWSFrame(r *bufio.Reader) (byte, []byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	n := uint64(h[1] & 0x7F)
	if n == 126 {
		var e [2]byte
		io.ReadFull(r, e[:])
		n = uint64(binary.BigEndian.Uint16(e[:]))
	} else if n == 127 {
		var e [8]byte
		io.ReadFull(r, e[:])
		n = binary.BigEndian.Uint64(e[:])
	}
	if h[1]&0x80 == 0 {
		return 0, nil, io.ErrUnexpectedEOF
	}
	var mask [4]byte
	io.ReadFull(r, mask[:])
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil {
		return 0, nil, err
	}
	for i := range data {
		data[i] ^= mask[i%4]
	}
	return h[0] & 0x0F, data, nil
}

func TestFactoryTunnelAuthenticatesAndPumpsBinaryFrames(t *testing.T) {
	var gotAuth map[string]string
	var gotPath string
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.RequestURI()
		sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + factoryWSGUID))
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + base64.StdEncoding.EncodeToString(sum[:]) + "\r\n\r\n")
		rw.Flush()
		op, data, err := readClientWSFrame(rw.Reader)
		if err != nil || op != factoryOpText {
			t.Errorf("auth frame op=%d err=%v", op, err)
			return
		}
		_ = json.Unmarshal(data, &gotAuth)
		conn.Write(serverWSFrame(factoryOpText, []byte(`{"type":"relay.auth_ok","clientId":"c1"}`)))
		conn.Write(serverWSFrame(factoryOpPing, []byte("hb")))
		conn.Write(serverWSFrame(factoryOpBinary, []byte("SSH-2.0-OpenSSH_9.6\r\n")))
		for {
			op, data, err := readClientWSFrame(rw.Reader)
			if err != nil {
				return
			}
			switch op {
			case factoryOpBinary:
				conn.Write(serverWSFrame(factoryOpBinary, bytes.ToUpper(data)))
			case factoryOpClose:
				conn.Write(serverWSFrame(factoryOpClose, data))
				return
			}
		}
	}))
	defer relay.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v0/computers/name/omp-factory":
			io.WriteString(w, `{"id":"comp-9","name":"omp-factory","providerType":"e2b","status":"active","providerStatus":"paused","relayClientUrl":"`+strings.Replace(relay.URL, "http", "ws", 1)+`/v0/computer/comp-9/client"}`)
		case "POST /api/v0/computers/comp-9/restart":
			io.WriteString(w, `{"wasRestarted":true}`)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer api.Close()
	c := newFactoryClient(api.URL)
	c.apiKey = "fk-key"
	ws, err := openFactoryTunnel(context.Background(), c, "omp-factory", 22)
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v0/computer/comp-9/tunnel?port=22" || gotAuth["method"] != "relay.authenticate" || gotAuth["apiKey"] != "fk-key" {
		t.Fatalf("path %q auth %v", gotPath, gotAuth)
	}
	var out bytes.Buffer
	if err := pumpFactoryTunnel(ws, strings.NewReader("hello"), &out); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(out.String(), "SSH-2.0-OpenSSH_9.6\r\n") {
		t.Fatalf("stdout = %q", out.String())
	}
}

func TestRemoteSSHArgsForProxiedMachines(t *testing.T) {
	m := &remoteMachine{SSHHost: "factory-user@omp-factory", Command: "node host.mjs", FactoryComputer: "omp-factory", SSHOptions: []string{"IdentityFile=~/.ssh/factory", "HostKeyAlias=factory-omp-factory"}}
	if err := validateRemoteCommand(m); err != nil {
		t.Fatal(err)
	}
	args, err := remoteSSHArgs(m)
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(args, "\n")
	if !strings.Contains(joined, "ProxyCommand='") || !strings.Contains(joined, "' factory-tunnel 'omp-factory'") || !strings.Contains(joined, "ConnectTimeout=90") || !strings.Contains(joined, "IdentityFile=~/.ssh/factory") {
		t.Fatalf("args = %q", args)
	}
	if args[len(args)-3] != "--" || args[len(args)-1] != "node host.mjs" {
		t.Fatalf("tail = %q", args[len(args)-3:])
	}
	for _, bad := range []*remoteMachine{
		{SSHHost: "h", Command: "c", SSHOptions: []string{"LocalCommand=touch /x"}},
		{SSHHost: "h", Command: "c", SSHOptions: []string{"ProxyCommand=nc %h %p"}},
		{SSHHost: "h", Command: "c", ProxyCommand: "a", FactoryComputer: "b"},
		{SSHHost: "h", Command: "c", FactoryComputer: "x'; rm -rf ~"},
		{SSHHost: "h", Command: "c", ProxyCommand: "nc\n%h"},
	} {
		if validateRemoteCommand(bad) == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
	plain, _ := remoteSSHArgs(&remoteMachine{SSHHost: "h", Command: "c", ProxyCommand: "nc %h %p"})
	if !strings.Contains(strings.Join(plain, " "), "ProxyCommand=nc %h %p") {
		t.Fatalf("plain = %q", plain)
	}
}

func TestFactoryComputerCommandCreatesListedPausingComputerAndDeletesByName(t *testing.T) {
	f, c := newFactoryFake(t)
	ctx := context.Background()
	out, err := factoryComputerOp(ctx, c, "create", []string{"omp-factory", "--environment", "droid-environment"})
	if err != nil || out.(*factoryComputer).ID != "comp-new" {
		t.Fatalf("create = %+v, %v", out, err)
	}
	body := string(f.bodies["POST /api/v0/computers"][0])
	if body != `{"name":"omp-factory","source":{"kind":"environment","environmentId":"env-1","isListed":true,"keepWhenIdle":false}}` {
		t.Fatalf("create body = %s", body)
	}
	if out, err := factoryComputerOp(ctx, c, "resume", []string{"box"}); err != nil || out.(map[string]any)["wasRestarted"] != true {
		t.Fatalf("resume = %+v, %v", out, err)
	}
	if _, err := factoryComputerOp(ctx, c, "delete", []string{"box"}); err != nil || len(f.deleted) != 1 || f.deleted[0] != "comp-box" {
		t.Fatalf("delete = %v deleted %v", err, f.deleted)
	}
	if _, err := factoryComputerOp(ctx, c, "pause", []string{"box"}); err == nil {
		t.Fatal("unknown operation accepted")
	}
}
