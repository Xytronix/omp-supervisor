package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/server"
)

func modernTestHandler(t *testing.T) http.Handler {
	t.Helper()
	s := newSupervisorMCPServer()
	return newCompatibleMCPHandler(s, server.NewStreamableHTTPServer(s, server.WithStateLess(true), server.WithHTTPContextFunc(callerHTTPContext)))
}

func modernTestRequest(h http.Handler, method, name, version, headerMethod, headerName, token, origin string) *httptest.ResponseRecorder {
	params := map[string]any{"_meta": map[string]any{"io.modelcontextprotocol/protocolVersion": version, "io.modelcontextprotocol/clientCapabilities": map[string]any{}}}
	if name != "" {
		params["name"] = name
		params["arguments"] = map[string]any{}
	}
	data, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	req := httptest.NewRequest(http.MethodPost, "http://localhost/mcp", bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", version)
	if headerMethod != "" {
		req.Header.Set("Mcp-Method", headerMethod)
	}
	if headerName != "" {
		req.Header.Set("Mcp-Name", headerName)
	}
	if token != "" {
		req.Header.Set("X-Supervisor-Caller-Token", token)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestModernMCPDiscoveryAndTools(t *testing.T) {
	newTestStack(t)
	h := modernTestHandler(t)
	for _, method := range []string{"server/discover", "tools/list"} {
		w := modernTestRequest(h, method, "", "2026-07-28", method, "", "", "")
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"resultType":"complete"`) {
			t.Fatalf("%s: %d %s", method, w.Code, w.Body.String())
		}
		if !strings.Contains(w.Body.String(), `"cacheScope":"private"`) {
			t.Fatalf("missing private cache scope: %s", w.Body.String())
		}
	}
}

func TestModernMCPRejectsMismatchedHeadersAndOrigin(t *testing.T) {
	h := modernTestHandler(t)
	for _, tc := range []struct {
		method, name, version, hm, hn, origin string
		status                                int
		code                                  string
	}{
		{"tools/call", "agents", "2026-07-28", "tools/list", "agents", "", 400, "-32020"},
		{"tools/call", "agents", "2026-07-28", "tools/call", "jobs", "", 400, "-32020"},
		{"tools/call", "agents", "2026-07-28", "tools/call", "", "", 400, "-32020"},
		{"tools/list", "", "2026-07-28", "", "", "", 400, "-32020"},
		{"tools/list", "", "2099-01-01", "tools/list", "", "", 400, "-32022"},
		{"tools/list", "", "2026-07-28", "tools/list", "", "https://evil.example", 403, ""},
		{"resources/list", "", "2026-07-28", "resources/list", "", "", 404, "-32601"},
	} {
		w := modernTestRequest(h, tc.method, tc.name, tc.version, tc.hm, tc.hn, "", tc.origin)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.code) {
			t.Errorf("%+v => %d %s", tc, w.Code, w.Body.String())
		}
	}
}

func TestModernMCPReusesCallerPolicy(t *testing.T) {
	newTestStack(t)
	writePolicy(t, `{"callers":{"ro":{"token_sha256":["{{ro}}"],"ops":["agents"]}}}`)
	h := modernTestHandler(t)
	w := modernTestRequest(h, "tools/list", "", "2026-07-28", "tools/list", "", "tok-ro", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"name":"agents"`) || strings.Contains(w.Body.String(), `"name":"run"`) {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	w = modernTestRequest(h, "tools/call", "jobs", "2026-07-28", "tools/call", "jobs", "tok-ro", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "may not use jobs") {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

func TestModernMCPLegacyAndBearerGate(t *testing.T) {
	newTestStack(t)
	h, _, err := gateMCPHandler(modernTestHandler(t), "required", "0.0.0.0", globalAgents.auth)
	if err != nil {
		t.Fatal(err)
	}
	w := modernTestRequest(h, "server/discover", "", "2026-07-28", "server/discover", "", "", "")
	if w.Code != 401 {
		t.Fatalf("unauthorized modern request got %d", w.Code)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()
	req, _ := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`))
	req.Header.Set("Authorization", "Bearer "+testEnrollToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	res, e := http.DefaultClient.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	defer res.Body.Close()
	var reply map[string]any
	if res.StatusCode != 200 || json.NewDecoder(res.Body).Decode(&reply) != nil || reply["result"] == nil {
		t.Fatalf("legacy result: %d %v", res.StatusCode, reply)
	}
}

func TestModernMCPSubscriptionAcknowledgesAndCancels(t *testing.T) {
	h := modernTestHandler(t)
	ts := httptest.NewServer(h)
	defer ts.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL, strings.NewReader(`{"jsonrpc":"2.0","id":"sub","method":"subscriptions/listen","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}},"notifications":{"toolsListChanged":true}}}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", modernMCPVersion)
	req.Header.Set("Mcp-Method", "subscriptions/listen")
	res, e := http.DefaultClient.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("unexpected stream: %s", res.Status)
	}
	line, e := bufio.NewReader(res.Body).ReadString('\n')
	if e != nil || !strings.Contains(line, "notifications/subscriptions/acknowledged") || !strings.Contains(line, `"io.modelcontextprotocol/subscriptionId":"sub"`) || !strings.Contains(line, `"notifications":{}`) {
		t.Fatalf("unexpected ack %q %v", line, e)
	}
	cancel()
}

func TestModernMCPBodyVersionCannotDowngradeToLegacy(t *testing.T) {
	h := modernTestHandler(t)
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://localhost/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}`))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(w, req)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "-32020") {
		t.Fatalf("downgrade: %d %s", w.Code, w.Body.String())
	}
}

func TestModernMCPExplicitlyEncodedName(t *testing.T) {
	newTestStack(t)
	h := modernTestHandler(t)
	w := modernTestRequest(h, "tools/call", "agents", modernMCPVersion, "tools/call", "=?base64?YWdlbnRz?=", "", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"resultType":"complete"`) {
		t.Fatalf("encoded name: %d %s", w.Code, w.Body.String())
	}
}
