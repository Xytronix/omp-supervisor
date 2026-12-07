package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

const (
	factoryPolicyReadOnly = "read-only"
	factoryPolicyEscalate = "escalate"
	factoryPolicyDeny     = "deny"
	factoryPolicyApprove  = "approve"
)

func normalizeFactoryPolicy(value string) (string, error) {
	switch v := strings.ToLower(strings.TrimSpace(value)); v {
	case "":
		return factoryDefaultPolicy(), nil
	case factoryPolicyReadOnly, "readonly", "read_only":
		return factoryPolicyReadOnly, nil
	case factoryPolicyEscalate, factoryPolicyDeny, factoryPolicyApprove:
		return v, nil
	default:
		return "", fmt.Errorf("unknown Factory approval policy %q (read-only, escalate, deny, approve)", value)
	}
}

func factoryDefaultPolicy() string {
	if v, err := normalizeFactoryPolicyValue(os.Getenv("FACTORY_APPROVAL_POLICY")); err == nil && v != "" {
		return v
	}
	return factoryPolicyReadOnly
}

func normalizeFactoryPolicyValue(value string) (string, error) {
	if strings.TrimSpace(value) == "" {
		return "", nil
	}
	return normalizeFactoryPolicy(value)
}

type factoryDecision struct {
	Response *factoryElicitationResponse
	Reason   string
}

type factoryToolDetails struct {
	Type          string `json:"type"`
	ImpactLevel   string `json:"impactLevel"`
	OperationType string `json:"operationType"`
	FullCommand   string `json:"fullCommand"`
	ToolName      string `json:"toolName"`
	FilePath      string `json:"filePath"`
}

func factoryReadOnly(use factoryToolUse) bool {
	var d factoryToolDetails
	_ = json.Unmarshal(use.Details, &d)
	kind := firstNonEmpty(d.Type, use.ConfirmationType)
	switch kind {
	case "exec", "mcp_tool", "script":
		return strings.EqualFold(strings.TrimSpace(d.ImpactLevel), "low")
	case "sandbox_violation":
		return d.OperationType == "read"
	default:
		return false
	}
}

func factoryHasOption(e factoryElicitation, value string) bool {
	if len(e.Options) == 0 {
		return true
	}
	for _, o := range e.Options {
		if o.Value == value {
			return true
		}
	}
	return false
}

func factoryDescribe(e factoryElicitation) string {
	if e.Type == "ask-user" {
		var qs []string
		for _, q := range e.Questions {
			qs = append(qs, q.Question)
		}
		return "question: " + strings.Join(qs, " | ")
	}
	var parts []string
	for _, use := range e.ToolUses {
		var d factoryToolDetails
		_ = json.Unmarshal(use.Details, &d)
		what := firstNonEmpty(d.FullCommand, d.ToolName, d.FilePath, use.ToolUse.Name)
		level := ""
		if d.ImpactLevel != "" {
			level = " [" + d.ImpactLevel + "]"
		}
		parts = append(parts, use.ConfirmationType+level+": "+what)
	}
	return strings.Join(parts, "; ")
}

func factoryApprove(e factoryElicitation) *factoryElicitationResponse {
	if factoryHasOption(e, "proceed_once") {
		return &factoryElicitationResponse{SelectedOption: "proceed_once"}
	}
	return nil
}

func factoryReject(e factoryElicitation) *factoryElicitationResponse {
	if e.Type == "ask-user" {
		return &factoryElicitationResponse{Cancelled: true}
	}
	return &factoryElicitationResponse{SelectedOption: "cancel"}
}

func decideFactoryElicitation(policy string, e factoryElicitation) factoryDecision {
	if e.Type == "ask-user" {
		if policy == factoryPolicyEscalate {
			return factoryDecision{Reason: "question needs the job owner"}
		}
		return factoryDecision{Response: factoryReject(e), Reason: "headless job cannot answer questions"}
	}
	readOnly := len(e.ToolUses) > 0
	for _, use := range e.ToolUses {
		if !factoryReadOnly(use) {
			readOnly = false
			break
		}
	}
	switch {
	case policy == factoryPolicyApprove || (readOnly && policy != factoryPolicyDeny):
		if resp := factoryApprove(e); resp != nil {
			return factoryDecision{Response: resp, Reason: "approved once"}
		}
		return factoryDecision{Response: factoryReject(e), Reason: "no one-time approval offered"}
	case policy == factoryPolicyEscalate:
		return factoryDecision{Reason: "needs the job owner"}
	default:
		return factoryDecision{Response: factoryReject(e), Reason: "denied by policy " + policy}
	}
}
