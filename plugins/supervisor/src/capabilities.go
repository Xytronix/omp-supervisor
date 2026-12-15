package main

import (
	"context"

	"github.com/mark3labs/mcp-go/mcp"
)

func handleCapabilities(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	policy, err := loadAccessPolicy()
	if err != nil {
		return mcp.NewToolResultError("cannot read hub access policy"), nil
	}
	var rule *callerRule
	if policy != nil {
		rule = policy.ruleFor(policy.resolve(callerFrom(ctx)))
	}
	ready := map[string]bool{
		"run":      globalStore != nil,
		"schedule": globalStore != nil && globalSchedules != nil,
	}
	operations := map[string]any{}
	for _, op := range []string{"run", "schedule"} {
		operations[op] = map[string]bool{
			"allowed":         rule.allowsOp(op, nil),
			"ready":           ready[op],
			"idempotency_key": ready[op] && globalIdempotency != nil,
		}
	}
	callbacks, err := loadCallbackWebhookTargets()
	return jsonToolResult(map[string]any{
		"protocolVersion": 1,
		"operations":      operations,
		"completion": map[string]bool{
			"notify_on_completion":         ready["run"],
			"completion_target":            ready["run"],
			"agent_targets":                ready["run"] && globalAgents != nil && rule.allowsOp("prompt", nil),
			"callback_webhooks_configured": err == nil && len(callbacks) > 0,
		},
	})
}
