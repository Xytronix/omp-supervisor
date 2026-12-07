package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const factoryDefaultBaseURL = "https://api.factory.ai"

type factoryClient struct {
	baseURL string
	apiKey  string
	keyFile string
	orgID   string
	omp     *ompLogin
	http    *http.Client
	now     func() time.Time
	sleep   func(context.Context, time.Duration) error
}

func newFactoryClientFromEnv() *factoryClient {
	c := newFactoryClient(strings.TrimRight(strings.TrimSpace(os.Getenv("FACTORY_API_URL")), "/"))
	c.apiKey = strings.TrimSpace(os.Getenv("FACTORY_API_KEY"))
	c.keyFile = strings.TrimSpace(os.Getenv("FACTORY_API_KEY_FILE"))
	c.orgID = strings.TrimSpace(os.Getenv("FACTORY_ORG_ID"))
	return c
}

func newFactoryClient(baseURL string) *factoryClient {
	if baseURL == "" {
		baseURL = factoryDefaultBaseURL
	}
	return &factoryClient{
		baseURL: baseURL,
		http:    &http.Client{Timeout: 120 * time.Second},
		now:     time.Now,
		sleep:   factorySleep,
	}
}

func factorySleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (c *factoryClient) configured() bool {
	return c.apiKey != "" || c.keyFile != "" || c.omp != nil
}

func (c *factoryClient) credential(ctx context.Context) (token, org string, err error) {
	if c.apiKey != "" {
		return c.apiKey, c.orgID, nil
	}
	if c.keyFile == "" {
		if c.omp != nil {
			cred, err := c.omp.credential(ctx)
			if err != nil {
				return "", "", fmt.Errorf("factory: %w", err)
			}
			return cred.secret(), firstNonEmpty(c.orgID, cred.OrgID), nil
		}
		return "", "", errors.New("Factory credential is not configured: set FACTORY_API_KEY or FACTORY_API_KEY_FILE")
	}
	data, err := os.ReadFile(c.keyFile)
	if err != nil {
		return "", "", fmt.Errorf("read FACTORY_API_KEY_FILE: %w", err)
	}
	tok := strings.TrimSpace(string(data))
	if tok == "" || strings.ContainsAny(tok, " \t\r\n") {
		return "", "", errors.New("FACTORY_API_KEY_FILE does not hold a single token")
	}
	return tok, c.orgID, nil
}

type factoryAPIError struct {
	Status     int
	Title      string
	Detail     string
	Code       string
	RetryAfter time.Duration
}

func (e *factoryAPIError) Error() string {
	msg := firstNonEmpty(e.Detail, e.Title, http.StatusText(e.Status))
	if e.Code != "" {
		return fmt.Sprintf("Factory API %d (%s): %s", e.Status, e.Code, msg)
	}
	return fmt.Sprintf("Factory API %d: %s", e.Status, msg)
}

func factoryStatus(err error) int {
	var apiErr *factoryAPIError
	if errors.As(err, &apiErr) {
		return apiErr.Status
	}
	return 0
}

func factoryRetryAfter(h string, now time.Time) time.Duration {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0
	}
	if secs, err := strconv.Atoi(h); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	if at, err := http.ParseTime(h); err == nil && at.After(now) {
		return at.Sub(now)
	}
	return 0
}

func parseFactoryError(status int, body []byte, header http.Header, now time.Time) *factoryAPIError {
	e := &factoryAPIError{Status: status, RetryAfter: factoryRetryAfter(header.Get("Retry-After"), now)}
	var problem struct {
		Title   string `json:"title"`
		Detail  string `json:"detail"`
		Code    string `json:"code"`
		Message string `json:"message"`
		Error   *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Detail  string `json:"detail"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &problem) == nil {
		e.Title = problem.Title
		e.Detail = firstNonEmpty(problem.Detail, problem.Message)
		e.Code = problem.Code
		if problem.Error != nil {
			e.Code = firstNonEmpty(e.Code, problem.Error.Code)
			e.Detail = firstNonEmpty(e.Detail, problem.Error.Detail, problem.Error.Message)
		}
	} else if text := strings.TrimSpace(string(body)); text != "" {
		if len(text) > 300 {
			text = text[:300]
		}
		e.Detail = text
	}
	return e
}

const factoryMaxAttempts = 4

func (c *factoryClient) do(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	tok, org, err := c.credential(ctx)
	if err != nil {
		return err
	}
	var payload []byte
	if body != nil {
		if payload, err = json.Marshal(body); err != nil {
			return err
		}
	}
	target := c.baseURL + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	for attempt := 1; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Accept", "application/json")
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if org != "" {
			req.Header.Set("X-Factory-Org-Id", org)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil || attempt >= factoryMaxAttempts || method == http.MethodPost {
				return err
			}
			if err := c.sleep(ctx, time.Duration(attempt)*time.Second); err != nil {
				return err
			}
			continue
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if out == nil || len(bytes.TrimSpace(data)) == 0 {
				return nil
			}
			if err := json.Unmarshal(data, out); err != nil {
				return fmt.Errorf("decode Factory %s %s: %w", method, path, err)
			}
			return nil
		}
		apiErr := parseFactoryError(resp.StatusCode, data, resp.Header, c.now())
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable ||
			(method != http.MethodPost && resp.StatusCode >= 500 && resp.StatusCode != http.StatusNotImplemented)
		if !retryable || attempt >= factoryMaxAttempts {
			return apiErr
		}
		wait := apiErr.RetryAfter
		if wait <= 0 {
			wait = time.Duration(attempt) * 2 * time.Second
		}
		if wait > time.Minute {
			return apiErr
		}
		if err := c.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

type factoryTarget struct {
	Kind          string `json:"kind"`
	EnvironmentID string `json:"environmentId,omitempty"`
	ComputerID    string `json:"computerId,omitempty"`
	SessionID     string `json:"sessionId,omitempty"`
}

func (t factoryTarget) validate() error {
	ids := 0
	for _, id := range []string{t.EnvironmentID, t.ComputerID, t.SessionID} {
		if id != "" {
			ids++
		}
	}
	want := map[string]string{"environment": t.EnvironmentID, "computer": t.ComputerID, "session": t.SessionID}
	id, ok := want[t.Kind]
	if !ok {
		return fmt.Errorf("unknown Factory target kind %q (environment, computer or session)", t.Kind)
	}
	if id == "" || ids != 1 {
		return fmt.Errorf("Factory %s target needs exactly its own id", t.Kind)
	}
	return nil
}

type factoryExecuteRequest struct {
	Prompt          string        `json:"prompt"`
	Target          factoryTarget `json:"target"`
	Model           string        `json:"model,omitempty"`
	ReasoningEffort string        `json:"reasoningEffort,omitempty"`
}

type factoryExecuteResponse struct {
	SessionID  string `json:"sessionId"`
	ComputerID string `json:"computerId"`
	MessageID  string `json:"messageId"`
}

func (c *factoryClient) execute(ctx context.Context, req factoryExecuteRequest) (*factoryExecuteResponse, error) {
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, errors.New("Factory execute needs a prompt")
	}
	if err := req.Target.validate(); err != nil {
		return nil, err
	}
	if req.Target.Kind == "session" && (req.Model != "" || req.ReasoningEffort != "") {
		return nil, errors.New("Factory rejects model and reasoningEffort on a session target; they apply only to a new session")
	}
	var out factoryExecuteResponse
	if err := c.do(ctx, http.MethodPost, "/api/v0/droid/execute", nil, req, &out); err != nil {
		return nil, err
	}
	if out.SessionID == "" || out.MessageID == "" {
		return nil, errors.New("Factory execute response is missing sessionId or messageId")
	}
	return &out, nil
}

type factorySessionSettings struct {
	Model           string `json:"model,omitempty"`
	ReasoningEffort string `json:"reasoningEffort,omitempty"`
	AutonomyLevel   string `json:"autonomyLevel,omitempty"`
}

type factorySession struct {
	SessionID       string                  `json:"sessionId"`
	Title           string                  `json:"title,omitempty"`
	Status          string                  `json:"status"`
	MessageCount    int                     `json:"messageCount"`
	CreatedAt       int64                   `json:"createdAt"`
	UpdatedAt       int64                   `json:"updatedAt"`
	CompletedAt     int64                   `json:"completedAt,omitempty"`
	ComputerID      string                  `json:"computerId,omitempty"`
	FactoryCredits  float64                 `json:"factoryCredits,omitempty"`
	SessionSettings *factorySessionSettings `json:"sessionSettings,omitempty"`
}

func factoryComputerQuery(computerID string) url.Values {
	if computerID == "" {
		return nil
	}
	return url.Values{"computerId": {computerID}}
}

func (c *factoryClient) getSession(ctx context.Context, sessionID, computerID string) (*factorySession, error) {
	var out factorySession
	if err := c.do(ctx, http.MethodGet, "/api/v0/sessions/"+url.PathEscape(sessionID), factoryComputerQuery(computerID), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *factoryClient) updateSessionSettings(ctx context.Context, sessionID string, settings factorySessionSettings) error {
	return c.do(ctx, http.MethodPatch, "/api/v0/sessions/"+url.PathEscape(sessionID), nil, map[string]any{"sessionSettings": settings}, nil)
}

func (c *factoryClient) interruptSession(ctx context.Context, sessionID string) error {
	return c.do(ctx, http.MethodPost, "/api/v0/sessions/"+url.PathEscape(sessionID)+"/interrupt", nil, nil, nil)
}

func (c *factoryClient) deleteSession(ctx context.Context, sessionID string) error {
	err := c.do(ctx, http.MethodDelete, "/api/v0/sessions/"+url.PathEscape(sessionID), nil, nil, nil)
	if factoryStatus(err) == http.StatusNotFound {
		return nil
	}
	return err
}

type factoryContent struct {
	ID        string          `json:"id,omitempty"`
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"toolUseId,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
	IsError   bool            `json:"isError,omitempty"`
}

type factoryMessage struct {
	ID        string           `json:"id"`
	Role      string           `json:"role"`
	Content   []factoryContent `json:"content"`
	CreatedAt float64          `json:"createdAt"`
	ParentID  string           `json:"parentId,omitempty"`
	Seq       int64            `json:"seq,omitempty"`
}

func (m factoryMessage) text() string {
	var parts []string
	for _, block := range m.Content {
		if block.Type == "text" && strings.TrimSpace(block.Text) != "" {
			parts = append(parts, block.Text)
		}
	}
	return strings.Join(parts, "\n")
}

type factoryMessagePage struct {
	Messages   []factoryMessage `json:"messages"`
	Pagination struct {
		HasMore    bool   `json:"hasMore"`
		NextCursor string `json:"nextCursor"`
	} `json:"pagination"`
}

const factoryMaxMessagePages = 50

func (c *factoryClient) listMessages(ctx context.Context, sessionID, computerID string) ([]factoryMessage, error) {
	var all []factoryMessage
	cursor := ""
	for range factoryMaxMessagePages {
		q := factoryComputerQuery(computerID)
		if q == nil {
			q = url.Values{}
		}
		q.Set("limit", "100")
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		var out factoryMessagePage
		if err := c.do(ctx, http.MethodGet, "/api/v0/sessions/"+url.PathEscape(sessionID)+"/messages", q, nil, &out); err != nil {
			return nil, err
		}
		all = append(all, out.Messages...)
		if !out.Pagination.HasMore || out.Pagination.NextCursor == "" || out.Pagination.NextCursor == cursor {
			return all, nil
		}
		cursor = out.Pagination.NextCursor
	}
	return all, nil
}

func factoryRepliesAfter(messages []factoryMessage, messageID string) (replies []factoryMessage, found bool) {
	for i, m := range messages {
		if m.ID == messageID {
			return messages[i+1:], true
		}
	}
	return nil, false
}

type factoryOption struct {
	Label string `json:"label"`
	Value string `json:"value"`
}

type factoryToolUse struct {
	ToolUse struct {
		ID    string          `json:"id"`
		Name  string          `json:"name"`
		Input json.RawMessage `json:"input,omitempty"`
	} `json:"toolUse"`
	ConfirmationType string          `json:"confirmationType"`
	Details          json.RawMessage `json:"details,omitempty"`
}

type factoryQuestion struct {
	Index    int      `json:"index"`
	Topic    string   `json:"topic,omitempty"`
	Question string   `json:"question"`
	Options  []string `json:"options,omitempty"`
}

type factoryElicitation struct {
	Type      string            `json:"type"`
	RequestID string            `json:"requestId"`
	ToolUses  []factoryToolUse  `json:"toolUses,omitempty"`
	Options   []factoryOption   `json:"options,omitempty"`
	Questions []factoryQuestion `json:"questions,omitempty"`
	Blocking  *bool             `json:"blocking,omitempty"`
}

type factoryAnswer struct {
	Index    int    `json:"index"`
	Question string `json:"question"`
	Answer   string `json:"answer"`
}

type factoryElicitationResponse struct {
	SelectedOption string          `json:"selectedOption,omitempty"`
	Comment        string          `json:"comment,omitempty"`
	Answers        []factoryAnswer `json:"answers,omitempty"`
	Cancelled      bool            `json:"cancelled,omitempty"`
}

func (c *factoryClient) listElicitations(ctx context.Context, sessionID string) ([]factoryElicitation, error) {
	var out struct {
		Elicitations []factoryElicitation `json:"elicitations"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/v0/sessions/"+url.PathEscape(sessionID)+"/elicitations", nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Elicitations, nil
}

func (c *factoryClient) answerElicitation(ctx context.Context, sessionID, requestID string, answer factoryElicitationResponse) error {
	return c.do(ctx, http.MethodPost, "/api/v0/sessions/"+url.PathEscape(sessionID)+"/elicitations/"+url.PathEscape(requestID), nil, answer, nil)
}

type factoryEnvironment struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Status    string `json:"status"`
	IsDefault bool   `json:"isDefault"`
}

func (c *factoryClient) listEnvironments(ctx context.Context) ([]factoryEnvironment, error) {
	var out struct {
		Environments []factoryEnvironment `json:"environments"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/v0/environments", nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Environments, nil
}

func (c *factoryClient) resolveEnvironment(ctx context.Context, idOrName string) (string, error) {
	envs, err := c.listEnvironments(ctx)
	if err != nil {
		return "", err
	}
	for _, e := range envs {
		if idOrName == "" && e.IsDefault {
			return e.ID, nil
		}
		if idOrName != "" && (e.ID == idOrName || e.Name == idOrName) {
			return e.ID, nil
		}
	}
	if idOrName == "" {
		return "", errors.New("no default Factory environment; name one")
	}
	return "", fmt.Errorf("Factory environment %q not found", idOrName)
}

type factoryComputer struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	IsListed       bool   `json:"isListed"`
	ProviderType   string `json:"providerType"`
	Status         string `json:"status"`
	ProviderStatus string `json:"providerStatus,omitempty"`
	RelayClientURL string `json:"relayClientUrl,omitempty"`
	RemoteUser     string `json:"remoteUser,omitempty"`
	CreatedAt      int64  `json:"createdAt,omitempty"`
}

type factoryComputerSource struct {
	Kind          string `json:"kind"`
	EnvironmentID string `json:"environmentId"`
	IsListed      bool   `json:"isListed"`
	KeepWhenIdle  bool   `json:"keepWhenIdle"`
}

type factoryCreateComputerRequest struct {
	Name   string                `json:"name"`
	Source factoryComputerSource `json:"source"`
}

func (c *factoryClient) createComputer(ctx context.Context, req factoryCreateComputerRequest) (*factoryComputer, error) {
	var out factoryComputer
	if err := c.do(ctx, http.MethodPost, "/api/v0/computers", nil, req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *factoryClient) getComputer(ctx context.Context, id string) (*factoryComputer, error) {
	var out factoryComputer
	if err := c.do(ctx, http.MethodGet, "/api/v0/computers/"+url.PathEscape(id), nil, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *factoryClient) getComputerByName(ctx context.Context, name string) (*factoryComputer, error) {
	var out factoryComputer
	if err := c.do(ctx, http.MethodGet, "/api/v0/computers/name/"+url.PathEscape(name), nil, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *factoryClient) lookupComputer(ctx context.Context, idOrName string) (*factoryComputer, error) {
	comp, err := c.getComputerByName(ctx, idOrName)
	if err == nil {
		return comp, nil
	}
	if status := factoryStatus(err); status != http.StatusNotFound && status != http.StatusBadRequest {
		return nil, err
	}
	return c.getComputer(ctx, idOrName)
}

func (c *factoryClient) listComputers(ctx context.Context) ([]factoryComputer, error) {
	var out struct {
		Computers []factoryComputer `json:"computers"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/v0/computers", nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Computers, nil
}

func (c *factoryClient) deleteComputer(ctx context.Context, id string) error {
	err := c.do(ctx, http.MethodDelete, "/api/v0/computers/"+url.PathEscape(id), nil, nil, nil)
	if factoryStatus(err) == http.StatusNotFound {
		return nil
	}
	return err
}

func (c *factoryClient) restartComputer(ctx context.Context, id, mode string) (wasRestarted bool, err error) {
	var body any
	if mode != "" {
		body = map[string]string{"mode": mode}
	}
	var out struct {
		WasRestarted bool `json:"wasRestarted"`
	}
	if err := c.do(ctx, http.MethodPost, "/api/v0/computers/"+url.PathEscape(id)+"/restart", nil, body, &out); err != nil {
		return false, err
	}
	return out.WasRestarted, nil
}
