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
	"sync"
	"time"
)

const (
	devinDefaultAPIURL     = "https://api.devin.ai"
	devinSessionTokenTag   = "devin-session-token$"
	devinMaxRetryWait      = 60 * time.Second
	devinMaxAttempts       = 4
	devinDefaultMinSpacing = 250 * time.Millisecond
)

type devinAuth struct {
	apiKey           string
	sessionToken     string
	sessionTokenFile string
	omp              *ompLogin
}

func (a devinAuth) configured() bool {
	return a.apiKey != "" || a.sessionToken != "" || a.sessionTokenFile != "" || a.omp != nil
}

func (a devinAuth) mode() string {
	switch {
	case a.apiKey != "":
		return "api_key"
	case a.sessionToken != "" || a.sessionTokenFile != "":
		return "session_token"
	case a.omp != nil:
		return "omp_login"
	}
	return ""
}

func (a devinAuth) header(ctx context.Context) (string, error) {
	if a.apiKey != "" {
		return "Bearer " + a.apiKey, nil
	}
	tok := a.sessionToken
	switch {
	case a.sessionTokenFile != "":
		data, err := os.ReadFile(a.sessionTokenFile)
		if err != nil {
			return "", fmt.Errorf("devin: read DEVIN_SESSION_TOKEN_FILE: %w", err)
		}
		tok = strings.TrimSpace(string(data))
	case tok == "" && a.omp != nil:
		c, err := a.omp.credential(ctx)
		if err != nil {
			return "", fmt.Errorf("devin: %w", err)
		}
		tok = c.secret()
	}
	if tok == "" {
		return "", errors.New("devin: no credential configured (set DEVIN_API_KEY)")
	}
	if !strings.HasPrefix(tok, devinSessionTokenTag) {
		tok = devinSessionTokenTag + tok
	}
	return "Bearer " + tok, nil
}

type devinClient struct {
	baseURL    string
	auth       devinAuth
	http       *http.Client
	minSpacing time.Duration
	sleep      func(context.Context, time.Duration) error

	mu sync.Mutex

	orgID       string
	selfOrgs    map[int64]string
	lastCall    time.Time
	blockedTill time.Time
}

func newDevinClient(baseURL string, auth devinAuth) *devinClient {
	return &devinClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		auth:       auth,
		http:       &http.Client{Timeout: 60 * time.Second},
		minSpacing: devinDefaultMinSpacing,
		sleep:      sleepCtx,
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

type devinAPIError struct {
	Status     int    `json:"status"`
	Title      string `json:"title"`
	Detail     string `json:"detail,omitempty"`
	ErrorCode  string `json:"error_code,omitempty"`
	RetryAfter time.Duration
}

func (e *devinAPIError) Error() string {
	msg := fmt.Sprintf("devin api %d", e.Status)
	if e.Title != "" {
		msg += ": " + e.Title
	}
	if e.Detail != "" {
		msg += ": " + e.Detail
	}
	if e.ErrorCode != "" {
		msg += " (" + e.ErrorCode + ")"
	}
	if e.Status == http.StatusUnauthorized || e.Status == http.StatusForbidden {
		msg += "; check DEVIN_API_KEY (service user cog_ key) or DEVIN_ORG_ID"
	}
	return msg
}

func devinIsNotFound(err error) bool {
	var apiErr *devinAPIError
	return errors.As(err, &apiErr) && (apiErr.Status == http.StatusNotFound || apiErr.Status == http.StatusGone)
}

func parseRetryAfter(h string, now time.Time) time.Duration {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0
	}
	if secs, err := strconv.Atoi(h); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(h); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

func (c *devinClient) do(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return err
		}
	}
	idempotent := method == http.MethodGet || method == http.MethodDelete
	backoff := time.Second
	for attempt := 1; ; attempt++ {
		if err := c.pace(ctx); err != nil {
			return err
		}
		authz, err := c.auth.header(ctx)
		if err != nil {
			return err
		}
		u := c.baseURL + path
		if len(query) > 0 {
			u += "?" + query.Encode()
		}
		var rdr io.Reader
		if payload != nil {
			rdr = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, u, rdr)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", authz)
		req.Header.Set("Accept", "application/json")
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := c.http.Do(req)
		if err != nil {
			if idempotent && attempt < devinMaxAttempts && ctx.Err() == nil {
				if serr := c.sleep(ctx, backoff); serr != nil {
					return serr
				}
				backoff *= 2
				continue
			}
			return fmt.Errorf("devin %s %s: %w", method, path, err)
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		resp.Body.Close()
		if readErr != nil {
			return fmt.Errorf("devin %s %s: %w", method, path, readErr)
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if out == nil || len(bytes.TrimSpace(data)) == 0 {
				return nil
			}
			if err := json.Unmarshal(data, out); err != nil {
				return fmt.Errorf("devin %s %s: decode: %w", method, path, err)
			}
			return nil
		}
		apiErr := &devinAPIError{Status: resp.StatusCode}
		_ = json.Unmarshal(data, apiErr)
		apiErr.Status = resp.StatusCode
		if apiErr.Title == "" {
			apiErr.Title = http.StatusText(resp.StatusCode)
		}
		apiErr.RetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		retryable := resp.StatusCode == http.StatusTooManyRequests || (idempotent && resp.StatusCode >= 500)
		if !retryable || attempt >= devinMaxAttempts {
			return apiErr
		}
		wait := apiErr.RetryAfter
		if wait <= 0 {
			wait = backoff
			backoff *= 2
		}
		if wait > devinMaxRetryWait {
			return apiErr
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			c.mu.Lock()
			c.blockedTill = time.Now().Add(wait)
			c.mu.Unlock()
		}
		if err := c.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func (c *devinClient) pace(ctx context.Context) error {
	c.mu.Lock()
	now := time.Now()
	next := c.lastCall.Add(c.minSpacing)
	if c.blockedTill.After(next) {
		next = c.blockedTill
	}
	wait := next.Sub(now)
	if wait < 0 {
		wait = 0
	}
	c.lastCall = now.Add(wait)
	c.mu.Unlock()
	return c.sleep(ctx, wait)
}

type devinSelf struct {
	PrincipalType       string `json:"principal_type"`
	OrgID               string `json:"org_id"`
	DevinSessionsOrgID  string `json:"devin_sessions_org_id"`
	PrimaryBillingOrgID string `json:"primary_billing_org_id"`
}

func (c *devinClient) org(ctx context.Context) (string, error) {
	login := pinnedOmpLogin(ctx)
	c.mu.Lock()
	org := c.orgID
	if org == "" {
		org = c.selfOrgs[login]
	}
	c.mu.Unlock()
	if org != "" {
		return org, nil
	}
	var self devinSelf
	if err := c.do(ctx, http.MethodGet, "/v3/self", nil, nil, &self); err != nil {
		return "", err
	}
	org = self.DevinSessionsOrgID
	if org == "" {
		org = self.OrgID
	}
	if org == "" {
		return "", errors.New("devin: /v3/self returned no organization; set DEVIN_ORG_ID")
	}
	c.mu.Lock()
	if c.selfOrgs == nil {
		c.selfOrgs = map[int64]string{}
	}
	c.selfOrgs[login] = org
	c.mu.Unlock()
	return org, nil
}

func (c *devinClient) sessionsPath(ctx context.Context, rest string) (string, error) {
	org, err := c.org(ctx)
	if err != nil {
		return "", err
	}
	return "/v3/organizations/" + url.PathEscape(org) + "/sessions" + rest, nil
}

type devinSecretInput struct {
	Key       string `json:"key"`
	Value     string `json:"value"`
	Sensitive bool   `json:"sensitive"`
}

type devinCreateRequest struct {
	Prompt                 string             `json:"prompt"`
	Title                  string             `json:"title,omitempty"`
	Tags                   []string           `json:"tags,omitempty"`
	MaxACULimit            *int               `json:"max_acu_limit,omitempty"`
	PlaybookID             string             `json:"playbook_id,omitempty"`
	KnowledgeIDs           []string           `json:"knowledge_ids,omitempty"`
	SecretIDs              []string           `json:"secret_ids,omitempty"`
	SessionSecrets         []devinSecretInput `json:"session_secrets,omitempty"`
	Repos                  []string           `json:"repos,omitempty"`
	AttachmentURLs         []string           `json:"attachment_urls,omitempty"`
	SessionLinks           []string           `json:"session_links,omitempty"`
	ChildPlaybookID        string             `json:"child_playbook_id,omitempty"`
	StructuredOutputSchema json.RawMessage    `json:"structured_output_schema,omitempty"`
	Resumable              bool               `json:"resumable"`
	MemoryEnabled          *bool              `json:"memory_enabled,omitempty"`
	Platform               string             `json:"platform,omitempty"`
	DevinMode              string             `json:"devin_mode,omitempty"`
}

type devinPullRequest struct {
	PRURL   string `json:"pr_url"`
	PRState string `json:"pr_state,omitempty"`
}

type devinSession struct {
	SessionID        string             `json:"session_id"`
	URL              string             `json:"url"`
	Status           string             `json:"status"`
	StatusDetail     string             `json:"status_detail,omitempty"`
	Title            string             `json:"title,omitempty"`
	Tags             []string           `json:"tags,omitempty"`
	OrgID            string             `json:"org_id,omitempty"`
	CreatedAt        int64              `json:"created_at"`
	UpdatedAt        int64              `json:"updated_at"`
	IsArchived       bool               `json:"is_archived"`
	ACUsConsumed     float64            `json:"acus_consumed"`
	PullRequests     []devinPullRequest `json:"pull_requests"`
	DevinMode        string             `json:"devin_mode,omitempty"`
	StructuredOutput json.RawMessage    `json:"structured_output,omitempty"`
	ChildSessionIDs  []string           `json:"child_session_ids,omitempty"`
	OnDemandUsage    *float64           `json:"on_demand_usage,omitempty"`
}

type devinMessage struct {
	EventID   string `json:"event_id"`
	Source    string `json:"source"`
	Message   string `json:"message"`
	CreatedAt int64  `json:"created_at"`
	Username  string `json:"username,omitempty"`
	Origin    string `json:"origin,omitempty"`
}

type devinMessagePage struct {
	Items       []devinMessage `json:"items"`
	EndCursor   *string        `json:"end_cursor"`
	HasNextPage bool           `json:"has_next_page"`
}

type devinAttachment struct {
	AttachmentID string `json:"attachment_id"`
	Name         string `json:"name"`
	URL          string `json:"url"`
	ContentType  string `json:"content_type,omitempty"`
	Source       string `json:"source"`
}

func (c *devinClient) createSession(ctx context.Context, req devinCreateRequest) (*devinSession, error) {
	p, err := c.sessionsPath(ctx, "")
	if err != nil {
		return nil, err
	}
	var s devinSession
	if err := c.do(ctx, http.MethodPost, p, nil, req, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func (c *devinClient) getSession(ctx context.Context, id string) (*devinSession, error) {
	p, err := c.sessionsPath(ctx, "/"+url.PathEscape(id))
	if err != nil {
		return nil, err
	}
	var s devinSession
	if err := c.do(ctx, http.MethodGet, p, nil, nil, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func (c *devinClient) listMessages(ctx context.Context, id, after string) ([]devinMessage, string, error) {
	p, err := c.sessionsPath(ctx, "/"+url.PathEscape(id)+"/messages")
	if err != nil {
		return nil, after, err
	}
	var all []devinMessage
	cursor := after
	for {
		q := url.Values{"first": {"200"}}
		if cursor != "" {
			q.Set("after", cursor)
		}
		var page devinMessagePage
		if err := c.do(ctx, http.MethodGet, p, q, nil, &page); err != nil {
			return all, cursor, err
		}
		all = append(all, page.Items...)
		if page.EndCursor != nil && *page.EndCursor != "" {
			cursor = *page.EndCursor
		}
		if !page.HasNextPage || page.EndCursor == nil || *page.EndCursor == "" {
			return all, cursor, nil
		}
	}
}

func (c *devinClient) listOrgItems(ctx context.Context, path string, query url.Values, limit int) ([]map[string]any, error) {
	org, err := c.org(ctx)
	if err != nil {
		return nil, err
	}
	full := "/v3/organizations/" + url.PathEscape(org) + path
	var out []map[string]any
	cursor := ""
	for len(out) < limit {
		q := url.Values{}
		for k, v := range query {
			q[k] = v
		}
		q.Set("first", strconv.Itoa(min(limit-len(out), 200)))
		if cursor != "" {
			q.Set("after", cursor)
		}
		var page struct {
			Items       []map[string]any `json:"items"`
			EndCursor   *string          `json:"end_cursor"`
			HasNextPage bool             `json:"has_next_page"`
		}
		if err := c.do(ctx, http.MethodGet, full, q, nil, &page); err != nil {
			return out, err
		}
		out = append(out, page.Items...)
		if !page.HasNextPage || page.EndCursor == nil || *page.EndCursor == "" {
			break
		}
		cursor = *page.EndCursor
	}
	return out, nil
}

func (c *devinClient) sendMessage(ctx context.Context, id, message string) (*devinSession, error) {
	p, err := c.sessionsPath(ctx, "/"+url.PathEscape(id)+"/messages")
	if err != nil {
		return nil, err
	}
	var s devinSession
	if err := c.do(ctx, http.MethodPost, p, nil, map[string]string{"message": message}, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func (c *devinClient) attachments(ctx context.Context, id string) ([]devinAttachment, error) {
	p, err := c.sessionsPath(ctx, "/"+url.PathEscape(id)+"/attachments")
	if err != nil {
		return nil, err
	}
	var out []devinAttachment
	if err := c.do(ctx, http.MethodGet, p, nil, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *devinClient) terminate(ctx context.Context, id string) (*devinSession, error) {
	p, err := c.sessionsPath(ctx, "/"+url.PathEscape(id))
	if err != nil {
		return nil, err
	}
	var s devinSession
	err = c.do(ctx, http.MethodDelete, p, url.Values{"archive": {"true"}}, nil, &s)
	if err == nil {
		return &s, nil
	}
	var apiErr *devinAPIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusConflict {
		return nil, err
	}
	var archived devinSession
	if aerr := c.do(ctx, http.MethodPost, p+"/archive", nil, nil, &archived); aerr != nil {
		return nil, aerr
	}
	return &archived, nil
}

func devinJobState(s *devinSession, canceled bool) (status string, detail string) {
	detail = s.StatusDetail
	switch s.Status {
	case "new", "claimed", "resuming":
		return "running", firstNonEmpty(detail, "starting")
	case "running":
		switch s.StatusDetail {
		case "waiting_for_user", "finished":
			return "done", detail
		case "error":
			return "error", detail
		}
		return "running", firstNonEmpty(detail, "working")
	case "exit":
		if canceled {
			return "canceled", firstNonEmpty(detail, "exit")
		}
		return "done", firstNonEmpty(detail, "exit")
	case "error":
		return "error", firstNonEmpty(detail, "error")
	case "suspended":
		switch s.StatusDetail {
		case "", "inactivity", "finished", "waiting_for_user":
			return "done", firstNonEmpty(detail, "suspended")
		case "user_request":
			if canceled {
				return "canceled", detail
			}
			return "done", detail
		}
		return "error", detail
	}
	return "running", firstNonEmpty(detail, s.Status)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
