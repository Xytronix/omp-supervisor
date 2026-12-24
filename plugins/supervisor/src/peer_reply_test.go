package main

import (
	"net/http"
	"testing"
)

func TestPeerReplyRequestsRequireCapabilityAndPreserveDeliveryID(t *testing.T) {
	srv := newTestStack(t)
	oldID, _ := registerTestAgent(t, srv, map[string]any{"name": "old"})
	newID, token := registerTestAgent(t, srv, map[string]any{"name": "new", "capabilities": []string{"peer_reply_v1"}})
	args := map[string]any{"agent_id": oldID, "mode": "follow_up", "text": "please answer", "source": map[string]any{"kind": "agent", "from": "peer"}, "wait_for": "reply", "wait_seconds": 0}
	r, _ := callTool(t, handlePrompt, args)
	if !r.IsError {
		t.Fatal("old bridge accepted reply request")
	}
	args["agent_id"] = newID
	r, p := callTool(t, handlePrompt, args)
	if r.IsError || p["reply_status"] != "pending" || p["request_id"] == "" {
		t.Fatalf("missing pending reply: %v", p)
	}
	requestID := p["request_id"].(string)
	code, inbox := doJSON(t, http.MethodGet, srv.URL+"/api/agents/"+newID+"/inbox?wait=0", token, nil)
	if code != 200 || inbox["deliveries"].([]any)[0].(map[string]any)["reply_requested"] != true {
		t.Fatalf("missing reply request in inbox: %v", inbox)
	}
	if code, ack := doJSON(t, http.MethodPost, srv.URL+"/api/agents/"+newID+"/ack", token, map[string]any{"delivery_id": requestID, "status": "ok", "result": "actual answer"}); code != 200 {
		t.Fatalf("ack: %v", ack)
	}
	r, p = callTool(t, handleAgent, map[string]any{"agent_id": newID, "request_id": requestID})
	if r.IsError || p["request"] == nil || p["request"].(map[string]any)["reply_status"] != "completed" || p["request"].(map[string]any)["result"] != "actual answer" {
		t.Fatalf("request lookup failed: %v", p)
	}
}
