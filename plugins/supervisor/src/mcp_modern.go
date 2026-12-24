package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mark3labs/mcp-go/server"
)

const modernMCPVersion = "2026-07-28"
const modernVersionKey = "io.modelcontextprotocol/protocolVersion"
const modernCapabilitiesKey = "io.modelcontextprotocol/clientCapabilities"
const modernServerKey = "io.modelcontextprotocol/serverInfo"
const modernSubscriptionKey = "io.modelcontextprotocol/subscriptionId"
const maxMCPRequest = 8 << 20

var supervisorMCPVersions = []string{modernMCPVersion, "2025-06-18", "2025-03-26"}

type modernEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  struct {
		Name          string                     `json:"name"`
		URI           string                     `json:"uri"`
		Meta          map[string]json.RawMessage `json:"_meta"`
		Notifications json.RawMessage            `json:"notifications"`
	} `json:"params"`
}

func modernJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func modernError(w http.ResponseWriter, id json.RawMessage, status, code int, message string, data any) {
	e := map[string]any{"code": code, "message": message}
	if data != nil {
		e["data"] = data
	}
	modernJSON(w, status, map[string]any{"jsonrpc": "2.0", "id": id, "error": e})
}

func modernResult(id json.RawMessage, result map[string]any) map[string]any {
	meta, _ := result["_meta"].(map[string]any)
	if meta == nil {
		meta = map[string]any{}
	}
	meta[modernServerKey] = map[string]any{"name": "Supervisor", "version": "1.0.0"}
	result["_meta"] = meta
	result["resultType"] = "complete"
	return map[string]any{"jsonrpc": "2.0", "id": id, "result": result}
}

func modernHeader(r *http.Request, name string) (string, bool) {
	values := r.Header.Values(name)
	if len(values) != 1 || values[0] == "" {
		return "", false
	}
	return values[0], true
}

func decodeMCPName(value string) (string, bool) {
	if strings.HasPrefix(value, "=?base64?") && strings.HasSuffix(value, "?=") {
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSuffix(strings.TrimPrefix(value, "=?base64?"), "?="))
		return string(decoded), err == nil && utf8.Valid(decoded)
	}
	for _, c := range value {
		if c < 0x20 || c > 0x7e {
			return "", false
		}
	}
	return value, true
}

// Browser origins are not a substitute for bearer auth. Native clients omit
// Origin. Local browser requests must be same-origin loopback; explicit remote
// deployments can allow an exact origin, never an arbitrary Host header.
func allowedMCPOrigin(r *http.Request) bool {
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return true
	}
	if len(origins) != 1 {
		return false
	}
	origin := origins[0]
	parsed, err := url.Parse(origin)
	if err != nil || parsed == nil || parsed.Host == "" || parsed.User != nil || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return false
	}
	if isLoopbackHost(parsed.Hostname()) && strings.EqualFold(parsed.Host, r.Host) {
		return true
	}
	for _, allowed := range strings.Split(os.Getenv("SUPERVISOR_MCP_ALLOWED_ORIGINS"), ",") {
		if origin == strings.TrimSpace(allowed) && allowed != "" {
			return true
		}
	}
	return false
}

// Both protocol eras use the same registered tools, caller resolution and
// policy middleware. The outer bearer gate wraps this entire handler.
func newCompatibleMCPHandler(s *server.MCPServer, legacy http.Handler) http.Handler {
	listenSlots := make(chan struct{}, 64)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headerVersion := r.Header.Get("MCP-Protocol-Version")
		if r.Method != http.MethodPost {
			if headerVersion == modernMCPVersion {
				w.Header().Set("Allow", "POST")
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			legacy.ServeHTTP(w, r)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxMCPRequest))
		if err != nil {
			modernError(w, nil, http.StatusRequestEntityTooLarge, -32600, "MCP request exceeds the supported body limit", nil)
			return
		}
		var body modernEnvelope
		parseErr := json.Unmarshal(raw, &body)
		var bodyVersion string
		_ = json.Unmarshal(body.Params.Meta[modernVersionKey], &bodyVersion)
		_, hasVersion := body.Params.Meta[modernVersionKey]
		unknownHeader := headerVersion != "" && headerVersion != "2025-06-18" && headerVersion != "2025-03-26" && headerVersion != "2024-11-05" && headerVersion != "2025-11-25"
		modern := unknownHeader || hasVersion || body.Method == "server/discover" || body.Method == "subscriptions/listen" || (headerVersion == "" && r.Header.Get("Mcp-Method") != "")
		if !modern {
			r.Body = io.NopCloser(bytes.NewReader(raw))
			legacy.ServeHTTP(w, r)
			return
		}
		if !allowedMCPOrigin(r) {
			http.Error(w, "Invalid Origin", http.StatusForbidden)
			return
		}
		media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if media != "application/json" || !utf8.Valid(raw) {
			modernError(w, nil, 400, -32600, "Expected UTF-8 application/json", nil)
			return
		}
		if parseErr != nil {
			modernError(w, nil, 400, -32700, "Invalid JSON-RPC message", nil)
			return
		}
		if body.JSONRPC != "2.0" || body.Method == "" || len(body.ID) == 0 || string(body.ID) == "null" {
			modernError(w, body.ID, 400, -32600, "Expected one JSON-RPC request with id", nil)
			return
		}
		var ident any
		if json.Unmarshal(body.ID, &ident) != nil {
			modernError(w, nil, 400, -32600, "Invalid request id", nil)
			return
		}
		switch ident.(type) {
		case string, float64:
		default:
			modernError(w, nil, 400, -32600, "Invalid request id", nil)
			return
		}
		hv, hok := modernHeader(r, "MCP-Protocol-Version")
		hm, mok := modernHeader(r, "Mcp-Method")
		if !hok || !mok || hv != bodyVersion || hm != body.Method {
			modernError(w, body.ID, 400, -32020, "Missing or mismatched MCP protocol/method header", nil)
			return
		}
		if bodyVersion != modernMCPVersion {
			modernError(w, body.ID, 400, -32022, "Unsupported protocol version", map[string]any{"supported": supervisorMCPVersions, "requested": bodyVersion})
			return
		}
		var clientCapabilities map[string]any
		if json.Unmarshal(body.Params.Meta[modernCapabilitiesKey], &clientCapabilities) != nil || clientCapabilities == nil {
			modernError(w, body.ID, 400, -32602, "Request _meta requires clientCapabilities", nil)
			return
		}
		expectedName := ""
		named := false
		switch body.Method {
		case "tools/call", "prompts/get":
			expectedName = body.Params.Name
			named = true
		case "resources/read":
			expectedName = body.Params.URI
			named = true
		}
		if named {
			rawName, ok := modernHeader(r, "Mcp-Name")
			decoded, valid := decodeMCPName(rawName)
			if !ok || !valid || expectedName == "" || decoded != expectedName {
				modernError(w, body.ID, 400, -32020, "Missing or mismatched Mcp-Name", nil)
				return
			}
		} else if len(r.Header.Values("Mcp-Name")) > 0 {
			modernError(w, body.ID, 400, -32020, "Unexpected Mcp-Name", nil)
			return
		}
		switch body.Method {
		case "server/discover":
			result := map[string]any{"supportedVersions": supervisorMCPVersions, "capabilities": map[string]any{"tools": map[string]any{}}, "ttlMs": 0, "cacheScope": "private"}
			modernJSON(w, 200, modernResult(body.ID, result))
		case "tools/list", "tools/call":
			// Use the server's own dispatch rather than duplicating tool policy.
			response := s.HandleMessage(callerHTTPContext(r.Context(), r), raw)
			encoded, err := json.Marshal(response)
			var msg map[string]json.RawMessage
			if err != nil || json.Unmarshal(encoded, &msg) != nil {
				modernError(w, body.ID, 500, -32603, "Server response could not be encoded", nil)
				return
			}
			if resultRaw, ok := msg["result"]; ok {
				var result map[string]any
				if json.Unmarshal(resultRaw, &result) != nil || result == nil {
					modernError(w, body.ID, 500, -32603, "Invalid server result", nil)
					return
				}
				if body.Method == "tools/list" {
					result["ttlMs"] = 0
					result["cacheScope"] = "private"
				}
				if body.Method == "tools/call" && result["content"] == nil {
					result["content"] = []any{}
				}
				modernJSON(w, 200, modernResult(body.ID, result))
				return
			}
			if errorRaw, ok := msg["error"]; ok {
				var rpcErr struct {
					Code int `json:"code"`
				}
				_ = json.Unmarshal(errorRaw, &rpcErr)
				status := 400
				if rpcErr.Code == -32601 {
					status = 404
				}
				modernJSON(w, status, map[string]any{"jsonrpc": "2.0", "id": body.ID, "error": errorRaw})
				return
			}
			modernError(w, body.ID, 500, -32603, "Missing server response", nil)
		case "subscriptions/listen":
			var filter map[string]any
			if json.Unmarshal(body.Params.Notifications, &filter) != nil || filter == nil {
				modernError(w, body.ID, 400, -32602, "notifications filter must be an object", nil)
				return
			}
			// Tool definitions are static and lists are never cacheable. Honor no
			// notification types, but provide the required acknowledgment/cancellation.
			flusher, ok := w.(http.Flusher)
			if !ok {
				modernError(w, body.ID, 500, -32603, "Streaming not supported", nil)
				return
			}
			select {
			case listenSlots <- struct{}{}:
				defer func() { <-listenSlots }()
			default:
				modernError(w, body.ID, 503, -32603, "Subscription capacity exhausted", nil)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "private, no-store")
			w.Header().Set("X-Accel-Buffering", "no")
			ack, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "notifications/subscriptions/acknowledged", "params": map[string]any{"_meta": map[string]any{modernSubscriptionKey: body.ID}, "notifications": map[string]any{}}})
			if _, err := fmt.Fprintf(w, "data: %s\n\n", ack); err != nil {
				return
			}
			flusher.Flush()
			ticker := time.NewTicker(20 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-r.Context().Done():
					return
				case <-ticker.C:
					if _, err := fmt.Fprint(w, ": keep-alive\n\n"); err != nil {
						return
					}
					flusher.Flush()
				}
			}
		default:
			modernError(w, body.ID, 404, -32601, "Method not found", nil)
		}
	})
}
