package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

type factorySpec struct {
	Prompt          string
	Model           string
	ReasoningEffort string
	Environment     string
	Computer        string
	Session         string

	Keep     bool
	Policy   string
	Autonomy string
}

type factoryEvent struct {
	Time time.Time `json:"time"`
	Kind string    `json:"kind"`
	Text string    `json:"text"`
	ID   string    `json:"id,omitempty"`
}

const (
	factoryStatusRunning  = "running"
	factoryStatusWaiting  = "waiting_approval"
	factoryStatusDone     = "done"
	factoryStatusError    = "error"
	factoryStatusCanceled = "canceled"
)

type factoryJobState struct {
	Status        string               `json:"status"`
	SessionID     string               `json:"session_id"`
	ComputerID    string               `json:"computer_id,omitempty"`
	MessageID     string               `json:"message_id"`
	TargetKind    string               `json:"target_kind"`
	FreshComputer bool                 `json:"fresh_computer,omitempty"`
	Keep          bool                 `json:"keep,omitempty"`
	Policy        string               `json:"policy"`
	Model         string               `json:"model,omitempty"`
	Answered      []string             `json:"answered,omitempty"`
	Pending       []factoryElicitation `json:"pending_approvals,omitempty"`
	SeenReplies   int                  `json:"seen_replies,omitempty"`
	Result        string               `json:"result,omitempty"`
	Error         string               `json:"error,omitempty"`
	NotFoundSince time.Time            `json:"not_found_since,omitempty"`
	NoElicitation bool                 `json:"no_elicitation_api,omitempty"`

	Credits float64 `json:"factory_credits,omitempty"`
	Cleaned bool    `json:"cleaned,omitempty"`

	CredentialID int64 `json:"credential_id,omitempty"`
}

func factoryTerminal(status string) bool {
	return status == factoryStatusDone || status == factoryStatusError || status == factoryStatusCanceled
}

func (s *factoryJobState) event(c *factoryClient, kind, text string) factoryEvent {
	return factoryEvent{Time: c.now(), Kind: kind, Text: text}
}

func validateFactorySpec(spec *factorySpec) error {
	policy, err := normalizeFactoryPolicy(spec.Policy)
	if err != nil {
		return err
	}
	spec.Policy = policy
	targets := 0
	for _, v := range []string{spec.Session, spec.Computer, spec.Environment} {
		if v != "" {
			targets++
		}
	}
	if targets > 1 {
		return errors.New("Factory job takes one of session, computer or environment")
	}
	switch spec.Autonomy {
	case "", "off", "low", "medium", "high":
	default:
		return fmt.Errorf("unknown Factory autonomy %q (off, low, medium, high)", spec.Autonomy)
	}
	if strings.TrimSpace(spec.Prompt) == "" {
		return errors.New("Factory job needs a prompt")
	}
	return nil
}

func factoryResolveTarget(ctx context.Context, c *factoryClient, spec factorySpec) (factoryTarget, bool, error) {
	switch {
	case spec.Session != "":
		return factoryTarget{Kind: "session", SessionID: spec.Session}, false, nil
	case spec.Computer != "":
		comp, err := c.lookupComputer(ctx, spec.Computer)
		if err != nil {
			return factoryTarget{}, false, fmt.Errorf("Factory computer %q: %w", spec.Computer, err)
		}
		return factoryTarget{Kind: "computer", ComputerID: comp.ID}, false, nil
	default:
		envID, err := c.resolveEnvironment(ctx, spec.Environment)
		if err != nil {
			return factoryTarget{}, false, err
		}
		return factoryTarget{Kind: "environment", EnvironmentID: envID}, true, nil
	}
}

func factoryStart(ctx context.Context, c *factoryClient, spec factorySpec) (*factoryJobState, []factoryEvent, error) {
	if c == nil || !c.configured() {
		return nil, nil, errors.New("Factory backend is not configured: set FACTORY_API_KEY or FACTORY_API_KEY_FILE on the Supervisor host")
	}
	if err := validateFactorySpec(&spec); err != nil {
		return nil, nil, err
	}
	target, fresh, err := factoryResolveTarget(ctx, c, spec)
	if err != nil {
		return nil, nil, err
	}
	req := factoryExecuteRequest{Prompt: spec.Prompt, Target: target}
	if target.Kind != "session" {
		req.Model, req.ReasoningEffort = spec.Model, spec.ReasoningEffort
	}
	resp, err := c.execute(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	s := &factoryJobState{
		Status: factoryStatusRunning, SessionID: resp.SessionID, ComputerID: resp.ComputerID, MessageID: resp.MessageID,
		TargetKind: target.Kind, FreshComputer: fresh, Keep: spec.Keep, Policy: spec.Policy, Model: req.Model,
	}
	events := []factoryEvent{s.event(c, "status", fmt.Sprintf("started session %s on computer %s (%s target)", resp.SessionID, resp.ComputerID, target.Kind))}
	if spec.Autonomy != "" {
		if err := c.updateSessionSettings(ctx, resp.SessionID, factorySessionSettings{AutonomyLevel: spec.Autonomy}); err != nil {
			events = append(events, s.event(c, "error", "autonomy not applied: "+err.Error()))
		}
	}
	return s, events, nil
}

const factorySessionReadGrace = 2 * time.Minute

func factoryPoll(ctx context.Context, c *factoryClient, s *factoryJobState) ([]factoryEvent, bool, error) {
	if factoryTerminal(s.Status) {
		return nil, true, nil
	}
	var events []factoryEvent
	sess, err := c.getSession(ctx, s.SessionID, s.ComputerID)
	if factoryStatus(err) == http.StatusNotFound {
		if s.NotFoundSince.IsZero() {
			s.NotFoundSince = c.now()
		}
		if c.now().Sub(s.NotFoundSince) > factorySessionReadGrace {
			s.Status, s.Error = factoryStatusError, "Factory session never became readable"
			return []factoryEvent{s.event(c, "error", s.Error)}, true, errors.New(s.Error)
		}
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	s.NotFoundSince = time.Time{}
	if sess.FactoryCredits > 0 {
		s.Credits = sess.FactoryCredits
	}
	if sess.Status != "idle" {
		more, err := factoryHandleElicitations(ctx, c, s)
		events = append(events, more...)
		if err != nil {
			return events, false, err
		}
	}
	messages, err := c.listMessages(ctx, s.SessionID, s.ComputerID)
	if err != nil {
		return events, false, err
	}
	replies, found := factoryRepliesAfter(messages, s.MessageID)
	hasAssistant := false
	for i, m := range replies {
		if m.Role == "assistant" {
			hasAssistant = true
		}
		if i < s.SeenReplies {
			continue
		}
		switch m.Role {
		case "assistant":
			if text := m.text(); text != "" {
				events = append(events, factoryEvent{Time: c.now(), Kind: "assistant", Text: text, ID: m.ID})
				s.Result = text
			}
			for _, block := range m.Content {
				if block.Type == "tool_use" {
					events = append(events, factoryEvent{Time: c.now(), Kind: "tool", Text: block.Name, ID: m.ID})
				}
			}
		case "tool":
			for _, block := range m.Content {
				if block.Type == "tool_result" && block.IsError {
					events = append(events, factoryEvent{Time: c.now(), Kind: "tool", Text: "tool error", ID: m.ID})
				}
			}
		}
	}
	s.SeenReplies = max(s.SeenReplies, len(replies))
	switch {
	case sess.Status == "idle" && found && hasAssistant:
		s.Status = factoryStatusDone
		s.Pending = nil
		events = append(events, s.event(c, "status", "turn finished"))
		return events, true, nil
	case len(s.Pending) > 0:
		s.Status = factoryStatusWaiting
	default:
		s.Status = factoryStatusRunning
	}
	return events, false, nil
}

func factoryHandleElicitations(ctx context.Context, c *factoryClient, s *factoryJobState) ([]factoryEvent, error) {
	if s.NoElicitation {
		return nil, nil
	}
	items, err := c.listElicitations(ctx, s.SessionID)
	if status := factoryStatus(err); status == http.StatusForbidden || status == http.StatusNotFound {
		s.NoElicitation = true
		return []factoryEvent{s.event(c, "approval", "elicitation API unavailable for this organization; approvals must happen in the Factory app")}, nil
	}
	if err != nil {
		return nil, err
	}
	var events []factoryEvent
	var pending []factoryElicitation
	for _, item := range items {
		if slices.Contains(s.Answered, item.RequestID) {
			continue
		}
		decision := decideFactoryElicitation(s.Policy, item)
		if decision.Response == nil {
			pending = append(pending, item)
			if !slices.ContainsFunc(s.Pending, func(p factoryElicitation) bool { return p.RequestID == item.RequestID }) {
				events = append(events, s.event(c, "approval", "waiting for the job owner (steer approve|deny): "+factoryDescribe(item)))
			}
			continue
		}
		if err := c.answerElicitation(ctx, s.SessionID, item.RequestID, *decision.Response); err != nil && factoryStatus(err) != http.StatusNotFound && factoryStatus(err) != http.StatusConflict {
			return events, err
		}
		s.Answered = append(s.Answered, item.RequestID)
		events = append(events, s.event(c, "approval", decision.Reason+": "+factoryDescribe(item)))
	}
	s.Pending = pending
	return events, nil
}

func parseFactoryApprovalSteer(msg string) (approve bool, requestID string, ok bool) {
	fields := strings.Fields(strings.TrimSpace(msg))
	if len(fields) == 0 || len(fields) > 2 {
		return false, "", false
	}
	switch strings.ToLower(fields[0]) {
	case "approve", "approved", "yes":
		approve = true
	case "deny", "denied", "no", "reject":
	default:
		return false, "", false
	}
	if len(fields) == 2 {
		requestID = fields[1]
	}
	return approve, requestID, true
}

func factorySteer(ctx context.Context, c *factoryClient, s *factoryJobState, msg string) (string, []factoryEvent, error) {
	if approve, requestID, ok := parseFactoryApprovalSteer(msg); ok && len(s.Pending) > 0 {
		var events []factoryEvent
		var rest []factoryElicitation
		for _, item := range s.Pending {
			if requestID != "" && item.RequestID != requestID {
				rest = append(rest, item)
				continue
			}
			resp := factoryReject(item)
			verb := "denied"
			if approve {
				if resp = factoryApprove(item); resp == nil {
					return "", events, fmt.Errorf("prompt %s offers no one-time approval", item.RequestID)
				}
				verb = "approved"
			}
			if err := c.answerElicitation(ctx, s.SessionID, item.RequestID, *resp); err != nil {
				return "", events, err
			}
			s.Answered = append(s.Answered, item.RequestID)
			events = append(events, s.event(c, "approval", verb+" by the job owner: "+factoryDescribe(item)))
		}
		if len(events) == 0 {
			return "", nil, fmt.Errorf("no pending prompt %s", requestID)
		}
		s.Pending = rest
		s.Status = factoryStatusRunning
		return fmt.Sprintf("answered %d prompt(s)", len(events)), events, nil
	}
	if s.Status == factoryStatusCanceled {
		return "", nil, errors.New("Factory job was canceled")
	}
	if s.Cleaned && s.FreshComputer {
		return "", nil, errors.New("Factory job's fresh computer was deleted; start a new job")
	}
	resp, err := c.execute(ctx, factoryExecuteRequest{Prompt: msg, Target: factoryTarget{Kind: "session", SessionID: s.SessionID}})
	if err != nil {
		return "", nil, err
	}
	s.MessageID = resp.MessageID
	if resp.ComputerID != "" {
		s.ComputerID = resp.ComputerID
	}
	s.SeenReplies, s.Result, s.Error = 0, "", ""
	s.Status = factoryStatusRunning
	return "follow-up sent", []factoryEvent{s.event(c, "status", "follow-up sent")}, nil
}

func factoryCancel(ctx context.Context, c *factoryClient, s *factoryJobState) ([]factoryEvent, error) {
	var errs []error
	if !factoryTerminal(s.Status) {
		if err := c.interruptSession(ctx, s.SessionID); err != nil && factoryStatus(err) != http.StatusNotFound {
			errs = append(errs, err)
		}
	}
	s.Status = factoryStatusCanceled
	events := []factoryEvent{s.event(c, "status", "canceled")}
	more, err := factoryCleanup(ctx, c, s)
	events = append(events, more...)
	if err != nil {
		errs = append(errs, err)
	}
	return events, errors.Join(errs...)
}

func factoryCleanup(ctx context.Context, c *factoryClient, s *factoryJobState) ([]factoryEvent, error) {
	if s.Cleaned || !s.FreshComputer || s.Keep || s.ComputerID == "" {
		s.Cleaned = true
		return nil, nil
	}
	if err := c.deleteComputer(ctx, s.ComputerID); err != nil {
		return []factoryEvent{s.event(c, "error", "delete fresh computer: "+err.Error())}, err
	}
	s.Cleaned = true
	return []factoryEvent{s.event(c, "status", "deleted fresh computer "+s.ComputerID)}, nil
}
