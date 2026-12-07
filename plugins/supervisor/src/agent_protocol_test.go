package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type protoSchema struct {
	defs    map[string]any
	methods map[string]map[string]string
}

func loadProtoSchema(t *testing.T, file string) *protoSchema {
	t.Helper()
	data, err := os.ReadFile("testdata/" + file)
	if err != nil {
		t.Fatal(err)
	}
	var raw struct {
		Defs        map[string]any               `json:"$defs"`
		Definitions map[string]any               `json:"definitions"`
		Methods     map[string]map[string]string `json:"methods"`
		Params      map[string]string            `json:"params"`
		Results     map[string]string            `json:"results"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	s := &protoSchema{defs: raw.Defs, methods: raw.Methods}
	if s.defs == nil {
		s.defs = raw.Definitions
		s.methods = map[string]map[string]string{}
		for m, typ := range raw.Params {
			s.methods[m] = map[string]string{"Request": typ}
		}
		for m, typ := range raw.Results {
			if s.methods[m] == nil {
				s.methods[m] = map[string]string{}
			}
			s.methods[m]["Response"] = typ
		}
	}
	return s
}

func (s *protoSchema) check(method, part string, value json.RawMessage) error {
	typ := s.methods[method][part]
	if typ == "" {
		return fmt.Errorf("%s has no %s type in the schema", method, part)
	}
	var v any
	if len(value) == 0 {
		v = nil
	} else if err := json.Unmarshal(value, &v); err != nil {
		return err
	}
	if err := s.validate(map[string]any{"$ref": "#/defs/" + typ}, v, method+" "+part); err != nil {
		return err
	}
	return nil
}

func jsonType(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case float64:
		if x == math.Trunc(x) {
			return "integer"
		}
		return "number"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return "unknown"
}

func (s *protoSchema) validate(schema any, v any, path string) error {
	sch, ok := schema.(map[string]any)
	if !ok {
		if b, isBool := schema.(bool); isBool && !b {
			return fmt.Errorf("%s: no value allowed", path)
		}
		return nil
	}
	if ref, ok := sch["$ref"].(string); ok {
		name := ref[strings.LastIndex(ref, "/")+1:]
		def, ok := s.defs[name]
		if !ok {
			return fmt.Errorf("%s: unknown type %s", path, name)
		}
		if err := s.validate(def, v, path); err != nil {
			return err
		}
	}
	if all, ok := sch["allOf"].([]any); ok {
		for _, sub := range all {
			if err := s.validate(sub, v, path); err != nil {
				return err
			}
		}
	}
	for _, key := range []string{"anyOf", "oneOf"} {
		if alts, ok := sch[key].([]any); ok {
			var errs []string
			matched := false
			for _, sub := range alts {
				if err := s.validate(sub, v, path); err == nil {
					matched = true
					break
				} else {
					errs = append(errs, err.Error())
				}
			}
			if !matched {
				return fmt.Errorf("%s: matches no %s alternative (%s)", path, key, strings.Join(errs, "; "))
			}
		}
	}
	if not, ok := sch["not"]; ok {
		if s.validate(not, v, path) == nil {
			return fmt.Errorf("%s: matches a forbidden shape", path)
		}
	}
	if c, ok := sch["const"]; ok && fmt.Sprint(c) != fmt.Sprint(v) {
		return fmt.Errorf("%s: %v is not %v", path, v, c)
	}
	if enum, ok := sch["enum"].([]any); ok {
		found := false
		for _, e := range enum {
			if fmt.Sprint(e) == fmt.Sprint(v) && jsonType(e) == jsonType(v) {
				found = true
			}
		}
		if !found {
			return fmt.Errorf("%s: %v not in %v", path, v, enum)
		}
	}
	if typ, ok := sch["type"]; ok {
		got := jsonType(v)
		okType := false
		var types []any
		switch tt := typ.(type) {
		case string:
			types = []any{tt}
		case []any:
			types = tt
		}
		for _, want := range types {
			if want == got || want == "number" && got == "integer" {
				okType = true
			}
		}
		if !okType {
			return fmt.Errorf("%s: type %s, want %v", path, got, typ)
		}
	}
	if obj, ok := v.(map[string]any); ok {
		props, _ := sch["properties"].(map[string]any)
		if req, ok := sch["required"].([]any); ok {
			for _, r := range req {
				if _, ok := obj[r.(string)]; !ok {
					return fmt.Errorf("%s: missing required %q", path, r)
				}
			}
		}
		for k, val := range obj {
			if p, ok := props[k]; ok {
				if err := s.validate(p, val, path+"."+k); err != nil {
					return err
				}
				continue
			}
			switch ap := sch["additionalProperties"].(type) {
			case bool:
				if !ap {
					return fmt.Errorf("%s: unexpected property %q", path, k)
				}
			case map[string]any:
				if err := s.validate(ap, val, path+"."+k); err != nil {
					return err
				}
			}
		}
	}
	if arr, ok := v.([]any); ok {
		if items, ok := sch["items"]; ok {
			for i, it := range arr {
				if err := s.validate(items, it, fmt.Sprintf("%s[%d]", path, i)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

type fakeAgent struct {
	t      *testing.T
	schema *protoSchema
	tagged bool
	handle func(c *fakeConn, method string, params json.RawMessage) (any, *rpcWireError)
	notify func(c *fakeConn, method string, params json.RawMessage)

	mu       sync.Mutex
	calls    []string
	params   map[string][]json.RawMessage
	pending  map[string]chan json.RawMessage
	asked    map[string]string
	nextID   int
	errs     []string
	launches int
	stopped  chan struct{}
}

func newFakeAgent(t *testing.T, schemaFile string, tagged bool) *fakeAgent {
	return &fakeAgent{t: t, schema: loadProtoSchema(t, schemaFile), tagged: tagged, params: map[string][]json.RawMessage{}, pending: map[string]chan json.RawMessage{}, asked: map[string]string{}}
}

func (f *fakeAgent) fail(format string, args ...any) {
	f.mu.Lock()
	f.errs = append(f.errs, fmt.Sprintf(format, args...))
	f.mu.Unlock()
}

func (f *fakeAgent) assertClean() {
	f.t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range f.errs {
		f.t.Error(e)
	}
}

func (f *fakeAgent) called(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c == method {
			n++
		}
	}
	return n
}

func (f *fakeAgent) lastParams(method string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	ps := f.params[method]
	if len(ps) == 0 {
		return nil
	}
	var m map[string]any
	_ = json.Unmarshal(ps[len(ps)-1], &m)
	return m
}

type fakeConn struct {
	f   *fakeAgent
	out io.WriteCloser
	wmu sync.Mutex
}

func (c *fakeConn) send(msg map[string]any) {
	if c.f.tagged {
		msg["jsonrpc"] = "2.0"
	}
	data, _ := json.Marshal(msg)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, _ = c.out.Write(append(data, '\n'))
}

func (c *fakeConn) sendNotification(method string, params any) {
	f := c.f
	raw, _ := json.Marshal(params)
	part := "Notification"
	if f.schema.methods[method]["Notification"] == "" {
		part = "Request"
	}
	if err := f.schema.check(method, part, raw); err != nil {
		f.fail("fake agent notification is off-schema: %v", err)
	}
	c.send(map[string]any{"method": method, "params": params})
}

func (c *fakeConn) ask(method string, params any) json.RawMessage {
	f := c.f
	raw, _ := json.Marshal(params)
	if err := f.schema.check(method, "Request", raw); err != nil {
		f.fail("fake agent request is off-schema: %v", err)
	}
	f.mu.Lock()
	f.nextID++
	id := fmt.Sprintf("agent-%d", f.nextID)
	ch := make(chan json.RawMessage, 1)
	f.pending[id] = ch
	f.asked[id] = method
	f.mu.Unlock()
	c.send(map[string]any{"id": id, "method": method, "params": params})
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		f.fail("no answer to %s", method)
		return nil
	}
}

func (f *fakeAgent) launcher() agentLauncher {
	return func(cmd agentCommand) (*agentLink, error) {
		clientR, clientW := io.Pipe()
		agentR, agentW := io.Pipe()
		link := &agentLink{stdin: clientW, stdout: agentR, stderr: &tailBuffer{max: 4096}, done: make(chan struct{})}
		f.mu.Lock()
		f.launches++
		f.stopped = make(chan struct{})
		stopped := f.stopped
		f.mu.Unlock()
		link.stopFn = func() { clientR.Close() }
		go func() {
			defer close(link.done)
			defer close(stopped)
			defer agentW.Close()
			f.serve(&fakeConn{f: f, out: agentW}, clientR)
		}()
		return link, nil
	}
}

func (f *fakeAgent) serve(c *fakeConn, r io.Reader) {
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadBytes('\n')
		if len(strings.TrimSpace(string(line))) > 0 {
			f.receive(c, line)
		}
		if err != nil {
			return
		}
	}
}

func (f *fakeAgent) receive(c *fakeConn, line []byte) {
	var env struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
		Result  json.RawMessage `json:"result"`
		Error   *rpcWireError   `json:"error"`
	}
	if err := json.Unmarshal(line, &env); err != nil {
		f.fail("client sent non-JSON: %s", line)
		return
	}
	if f.tagged && env.JSONRPC != "2.0" {
		f.fail("client message lacks jsonrpc 2.0: %s", line)
	}
	if !f.tagged && env.JSONRPC != "" {
		f.fail("client message carries a jsonrpc tag the protocol omits: %s", line)
	}
	if env.Method == "" {
		var id string
		_ = json.Unmarshal(env.ID, &id)
		f.mu.Lock()
		ch, method := f.pending[id], f.asked[id]
		delete(f.pending, id)
		f.mu.Unlock()
		if env.Error == nil {
			if err := f.schema.check(method, "Response", env.Result); err != nil {
				f.fail("client answer is off-schema: %v", err)
			}
		}
		if ch != nil {
			ch <- env.Result
		}
		return
	}
	f.mu.Lock()
	f.calls = append(f.calls, env.Method)
	f.params[env.Method] = append(f.params[env.Method], env.Params)
	f.mu.Unlock()
	isRequest := len(env.ID) > 0 && string(env.ID) != "null"
	part := "Request"
	if !isRequest && f.schema.methods[env.Method]["Notification"] != "" {
		part = "Notification"
	}
	if f.schema.methods[env.Method][part] != "" {
		if err := f.schema.check(env.Method, part, env.Params); err != nil {
			f.fail("client %s is off-schema: %v", env.Method, err)
		}
	} else if env.Method != "session/set_model" && env.Method != "initialized" {
		f.fail("client used %s, which the schema does not define", env.Method)
	}
	if !isRequest {
		if f.notify != nil {
			f.notify(c, env.Method, env.Params)
		}
		return
	}
	go func() {
		result, rerr := f.handle(c, env.Method, env.Params)
		if rerr != nil {
			c.send(map[string]any{"id": env.ID, "error": rerr})
			return
		}
		raw, _ := json.Marshal(result)
		if typ := f.schema.methods[env.Method]["Response"]; typ != "" {
			if err := f.schema.check(env.Method, "Response", raw); err != nil {
				f.fail("fake agent result is off-schema: %v", err)
			}
		}
		c.send(map[string]any{"id": env.ID, "result": result})
	}()
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func refreshUntilDone(t *testing.T, b agentBackend, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent) {
	t.Helper()
	var all []backendEvent
	deadline := time.Now().Add(5 * time.Second)
	for {
		next, snap, events, err := b.Refresh(context.Background(), state)
		if err != nil {
			t.Fatal(err)
		}
		state = next
		all = append(all, events...)
		if snap.Status != "running" {
			return state, snap, all
		}
		if time.Now().After(deadline) {
			t.Fatalf("job still running: %+v", snap)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func eventTexts(events []backendEvent) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.Role + ": " + e.Text
	}
	return out
}

func TestProtocolSchemasRejectOffSchemaMessages(t *testing.T) {
	acp := loadProtoSchema(t, "acp-v1-schema.json")
	codex := loadProtoSchema(t, "codex-app-server-v2-schema.json")
	cases := []struct {
		s      *protoSchema
		method string
		part   string
		msg    string
		ok     bool
	}{
		{acp, "session/prompt", "Request", `{"sessionId":"s","prompt":[{"type":"text","text":"hi"}]}`, true},
		{acp, "session/prompt", "Request", `{"sessionId":"s"}`, false},
		{acp, "session/prompt", "Response", `{"stopReason":"finished"}`, false},
		{acp, "session/request_permission", "Response", `{"outcome":{"outcome":"selected","optionId":"a"}}`, true},
		{acp, "session/request_permission", "Response", `{"outcome":{"outcome":"approved"}}`, false},
		{codex, "turn/start", "Request", `{"threadId":"t","input":[{"type":"text","text":"x","text_elements":[]}]}`, true},
		{codex, "turn/start", "Request", `{"input":[]}`, false},
		{codex, "item/commandExecution/requestApproval", "Response", `{"decision":"decline"}`, true},
		{codex, "item/commandExecution/requestApproval", "Response", `{"decision":"denied"}`, false},
		{codex, "execCommandApproval", "Response", `{"decision":"denied"}`, false},
		{codex, "execCommandApproval", "Response", `{"decision":{"denied":{"rejection":"no"}}}`, true},
	}
	for _, c := range cases {
		err := c.s.check(c.method, c.part, json.RawMessage(c.msg))
		if (err == nil) != c.ok {
			t.Errorf("%s %s %s: err = %v, want ok=%v", c.method, c.part, c.msg, err, c.ok)
		}
	}
}
