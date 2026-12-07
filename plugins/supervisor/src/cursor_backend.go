package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

type cursorFlavor struct {
	kind        string
	label       string
	keyEnv      string
	urlEnv      string
	intervalEnv string
}

var (
	cursorFlavorCursor = cursorFlavor{kind: "cursor", label: "Cursor", keyEnv: "CURSOR_API_KEY", urlEnv: "CURSOR_API_URL", intervalEnv: "CURSOR_POLL_INTERVAL"}
	cursorFlavorGrok   = cursorFlavor{kind: "grok-cloud", label: "Grok Build", keyEnv: "GROK_CLOUD_API_KEY", urlEnv: "GROK_CLOUD_API_URL", intervalEnv: "GROK_CLOUD_POLL_INTERVAL"}
)

const cursorDefaultAPIURL = "https://api.cursor.com"

var cursorInventories = []string{"sessions", "session", "runs", "models", "repositories", "environments", "usage", "artifacts", "me"}

func init() {
	backendFactories[cursorFlavorCursor.kind] = func(alias string, options map[string]any) (agentBackend, error) {
		return newCursorBackend(cursorFlavorCursor, alias, options)
	}
	backendFactories[cursorFlavorGrok.kind] = func(alias string, options map[string]any) (agentBackend, error) {
		return newCursorBackend(cursorFlavorGrok, alias, options)
	}
}

type cursorBackend struct {
	flavor       cursorFlavor
	alias        string
	client       *cloudHTTP
	pollInterval time.Duration
	defaultModel string
	envType      string
	envName      string
}

func newCursorBackend(flavor cursorFlavor, alias string, options map[string]any) (agentBackend, error) {
	keyEnv := cloudSetting(options, "api_key_env", "")
	if keyEnv == "" {
		keyEnv = flavor.keyEnv
	}
	keys := cloudKeySource{envName: keyEnv, fileName: cloudSetting(options, "api_key_file", keyEnv+"_FILE")}
	if !keys.configured() {
		if options == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("no %s Cloud Agents key: set %s (a dashboard API key) or %s_FILE", flavor.label, keyEnv, keyEnv)
	}
	interval, err := cloudPollInterval(options, flavor.intervalEnv, 10*time.Second)
	if err != nil {
		return nil, err
	}
	b := &cursorBackend{
		flavor:       flavor,
		alias:        alias,
		pollInterval: interval,
		defaultModel: cloudSetting(options, "default_model", ""),
		envType:      cloudSetting(options, "env_type", ""),
		envName:      cloudSetting(options, "env_name", ""),
	}
	base := cloudSetting(options, "base_url", flavor.urlEnv)
	if base == "" {
		base = cursorDefaultAPIURL
	}
	b.client = newCloudHTTP(flavor.kind, base, func(context.Context) (http.Header, error) {
		key, err := keys.key()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", flavor.kind, err)
		}
		h := http.Header{}
		h.Set("Authorization", "Bearer "+key)
		return h, nil
	})
	return b, nil
}

func (b *cursorBackend) Kind() string                { return b.flavor.kind }
func (b *cursorBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *cursorBackend) Inventories() []string       { return append([]string(nil), cursorInventories...) }

func (b *cursorBackend) Models() []string {
	out := []string{"default"}
	if b.defaultModel != "" {
		out = append(out, b.defaultModel)
	}
	return out
}

type cursorPrompt struct {
	Text string `json:"text"`
}

type cursorModelRef struct {
	ID     string `json:"id"`
	Params []any  `json:"params,omitempty"`
}

type cursorRepo struct {
	URL         string `json:"url"`
	StartingRef string `json:"startingRef,omitempty"`
	PRURL       string `json:"prUrl,omitempty"`
}

type cursorEnv struct {
	Type string `json:"type"`
	Name string `json:"name,omitempty"`
}

type cursorCreateRequest struct {
	Prompt              cursorPrompt      `json:"prompt"`
	Model               *cursorModelRef   `json:"model,omitempty"`
	Name                string            `json:"name,omitempty"`
	AgentID             string            `json:"agentId,omitempty"`
	Env                 *cursorEnv        `json:"env,omitempty"`
	Repos               []cursorRepo      `json:"repos,omitempty"`
	WorkOnCurrentBranch *bool             `json:"workOnCurrentBranch,omitempty"`
	AutoCreatePR        *bool             `json:"autoCreatePR,omitempty"`
	SkipReviewerRequest *bool             `json:"skipReviewerRequest,omitempty"`
	EnvVars             map[string]string `json:"envVars,omitempty"`
	MCPServers          []any             `json:"mcpServers,omitempty"`
	Mode                string            `json:"mode,omitempty"`
}

type cursorRunRequest struct {
	Prompt   cursorPrompt `json:"prompt"`
	Delivery string       `json:"delivery,omitempty"`
}

type cursorGitBranch struct {
	RepoURL string `json:"repoUrl"`
	Branch  string `json:"branch,omitempty"`
	PRURL   string `json:"prUrl,omitempty"`
}

type cursorGit struct {
	Branches []cursorGitBranch `json:"branches"`
}

type cursorRunWire struct {
	ID         string     `json:"id"`
	AgentID    string     `json:"agentId"`
	Status     string     `json:"status"`
	CreatedAt  string     `json:"createdAt"`
	UpdatedAt  string     `json:"updatedAt"`
	DurationMs int64      `json:"durationMs,omitempty"`
	Result     string     `json:"result,omitempty"`
	Git        *cursorGit `json:"git,omitempty"`
}

type cursorAgentWire struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Status      string    `json:"status"`
	Env         cursorEnv `json:"env"`
	URL         string    `json:"url"`
	LatestRunID string    `json:"latestRunId"`
}

type cursorTokens struct {
	InputTokens      float64 `json:"inputTokens"`
	OutputTokens     float64 `json:"outputTokens"`
	CacheWriteTokens float64 `json:"cacheWriteTokens"`
	CacheReadTokens  float64 `json:"cacheReadTokens"`
	TotalTokens      float64 `json:"totalTokens"`
}

type cursorRun struct {
	AgentID     string        `json:"agent_id"`
	RunID       string        `json:"run_id"`
	URL         string        `json:"url,omitempty"`
	Name        string        `json:"name,omitempty"`
	Model       string        `json:"model,omitempty"`
	RunStatus   string        `json:"run_status"`
	Result      string        `json:"result,omitempty"`
	Git         *cursorGit    `json:"git,omitempty"`
	Queued      bool          `json:"queued,omitempty"`
	Canceled    bool          `json:"canceled,omitempty"`
	Archived    bool          `json:"archived,omitempty"`
	Reported    string        `json:"reported_run,omitempty"`
	Tokens      *cursorTokens `json:"tokens,omitempty"`
	RunsStarted int           `json:"runs_started"`
}

func cursorRunActive(status string) bool {
	switch status {
	case "CREATING", "RUNNING", "WAITING_FOR_BACKGROUND_WORK", "":
		return true
	}
	return false
}

func cursorJobState(r *cursorRun) (string, string) {
	if r.Canceled {
		return "canceled", "canceled"
	}
	detail := strings.ToLower(r.RunStatus)
	if r.Queued {
		return "running", "queued"
	}
	switch r.RunStatus {
	case "FINISHED":
		return "done", detail
	case "ERROR", "EXPIRED":
		return "error", detail
	case "CANCELLED":
		return "canceled", detail
	}
	if detail == "" {
		detail = "creating"
	}
	return "running", detail
}

func (r *cursorRun) snapshot(kind string) backendSnapshot {
	status, detail := cursorJobState(r)
	fields := map[string]any{"url": r.URL, "agent_id": r.AgentID, "run_id": r.RunID, kind + "_status": r.RunStatus}
	if r.Git != nil && len(r.Git.Branches) > 0 {
		fields["git"] = r.Git.Branches
	}
	if r.Archived {
		fields["archived"] = true
	}
	var usage *backendUsage
	if r.Tokens != nil {
		usage = &backendUsage{Unit: "tokens", Used: r.Tokens.TotalTokens}
		fields["tokens"] = r.Tokens
	}
	report := ""
	if status != "running" {
		report = r.Result
	}
	return backendSnapshot{Status: status, Detail: detail, SessionID: r.AgentID, Model: r.Model, Report: report, Fields: fields, Usage: usage}
}

func (r *cursorRun) encode(kind string) (json.RawMessage, backendSnapshot, error) {
	raw, err := json.Marshal(r)
	return raw, r.snapshot(kind), err
}

func decodeCursorRun(kind string, state json.RawMessage) (*cursorRun, error) {
	var r cursorRun
	if err := json.Unmarshal(state, &r); err != nil || r.AgentID == "" {
		return nil, fmt.Errorf("%s: job state is unreadable", kind)
	}
	return &r, nil
}

func cursorAgentID(jobID string) string {
	if jobID == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("supervisor-cursor-agent:" + jobID))
	h := hex.EncodeToString(sum[:16])
	return "bc-" + h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

func (b *cursorBackend) modelFor(model string) (string, error) {
	m := strings.TrimSpace(model)
	for _, prefix := range []string{b.flavor.kind + "/", "cursor/"} {
		m = strings.TrimPrefix(m, prefix)
	}
	if m == "" || m == "default" {
		m = b.defaultModel
	}
	if strings.ContainsAny(m, " \t\n") {
		return "", fmt.Errorf("%s: invalid model id %q", b.flavor.kind, model)
	}
	return m, nil
}

func cursorRepos(args map[string]any) ([]cursorRepo, error) {
	var out []cursorRepo
	if v, ok := cloudOption(args, "repos"); ok {
		list, ok := v.([]any)
		if !ok {
			return nil, errors.New("option repos must be a list")
		}
		for _, item := range list {
			switch t := item.(type) {
			case string:
				repo := cursorRepo{URL: strings.TrimSpace(t)}
				if i := strings.LastIndex(repo.URL, "@"); i > 0 && !strings.Contains(repo.URL[i:], "/") {
					repo.URL, repo.StartingRef = repo.URL[:i], repo.URL[i+1:]
				}
				out = append(out, repo)
			case map[string]any:
				raw, _ := json.Marshal(t)
				var repo cursorRepo
				if err := json.Unmarshal(raw, &repo); err != nil {
					return nil, fmt.Errorf("option repos: %w", err)
				}
				if s, _ := t["starting_ref"].(string); repo.StartingRef == "" {
					repo.StartingRef = s
				}
				if s, _ := t["pr_url"].(string); repo.PRURL == "" {
					repo.PRURL = s
				}
				out = append(out, repo)
			default:
				return nil, errors.New("option repos entries must be URLs or objects")
			}
		}
	}
	if repo := cloudString(args, "repo"); repo != "" {
		out = append(out, cursorRepo{URL: repo, StartingRef: firstNonEmpty(cloudString(args, "ref"), cloudString(args, "branch"))})
	}
	for i := range out {
		if out[i].URL == "" {
			return nil, errors.New("option repos: every entry needs a url")
		}
		if !strings.Contains(out[i].URL, "://") {
			out[i].URL = "https://" + strings.TrimPrefix(out[i].URL, "/")
		}
	}
	return out, nil
}

func (b *cursorBackend) createRequest(spec backendSpawnSpec) (cursorCreateRequest, error) {
	args := spec.Options
	req := cursorCreateRequest{Prompt: cursorPrompt{Text: spec.Prompt}, AgentID: cursorAgentID(spec.JobID)}
	if strings.TrimSpace(spec.Prompt) == "" {
		return req, errors.New("prompt is required")
	}
	if spec.Title != "" {
		req.Name = boundedMetadata(spec.Title, 100)
	}
	model, err := b.modelFor(spec.Model)
	if err != nil {
		return req, err
	}
	if model != "" {
		req.Model = &cursorModelRef{ID: model}
		if v, ok := cloudOption(args, "model_params"); ok {
			params, ok := v.([]any)
			if !ok {
				return req, errors.New("option model_params must be a list of {id, value}")
			}
			req.Model.Params = params
		}
	}
	if req.Repos, err = cursorRepos(args); err != nil {
		return req, err
	}
	for key, dst := range map[string]**bool{"auto_create_pr": &req.AutoCreatePR, "work_on_current_branch": &req.WorkOnCurrentBranch, "skip_reviewer_request": &req.SkipReviewerRequest} {
		v, set, err := cloudBool(args, key)
		if err != nil {
			return req, err
		}
		if set {
			val := v
			*dst = &val
		}
	}
	envType := firstNonEmpty(cloudString(args, "env_type"), b.envType)
	envName := firstNonEmpty(cloudString(args, "env_name"), b.envName)
	if envType != "" || envName != "" {
		if envType == "" {
			envType = "machine"
		}
		switch envType {
		case "cloud", "pool", "machine":
		default:
			return req, fmt.Errorf("env_type %q must be cloud, pool or machine", envType)
		}
		req.Env = &cursorEnv{Type: envType, Name: envName}
	}
	if mode := cloudString(args, "mode"); mode != "" {
		if mode != "agent" && mode != "plan" {
			return req, fmt.Errorf("mode %q must be agent or plan", mode)
		}
		req.Mode = mode
	}
	names, err := devinListOption(args, "secret_env")
	if err != nil {
		return req, err
	}
	for _, name := range names {
		val, ok := os.LookupEnv(name)
		if !ok {
			return req, fmt.Errorf("secret_env %s is not set on the Supervisor host", name)
		}
		if req.EnvVars == nil {
			req.EnvVars = map[string]string{}
		}
		req.EnvVars[name] = val
	}
	if v, ok := cloudOption(args, "mcp_servers"); ok {
		list, ok := v.([]any)
		if !ok {
			return req, errors.New("option mcp_servers must be a list of server objects")
		}
		req.MCPServers = list
	}
	return req, nil
}

func (b *cursorBackend) agentPath(id string, rest ...string) string {
	p := "/v1/agents/" + url.PathEscape(id)
	for _, r := range rest {
		p += "/" + url.PathEscape(r)
	}
	return p
}

func (b *cursorBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	req, err := b.createRequest(spec)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	var resp struct {
		Agent cursorAgentWire `json:"agent"`
		Run   cursorRunWire   `json:"run"`
	}
	if err := b.client.do(ctx, http.MethodPost, "/v1/agents", nil, req, &resp); err != nil {
		if !cloudStatusIs(err, http.StatusConflict) || req.AgentID == "" {
			return nil, backendSnapshot{}, err
		}
		if err := b.client.do(ctx, http.MethodGet, b.agentPath(req.AgentID), nil, nil, &resp.Agent); err != nil {
			return nil, backendSnapshot{}, err
		}
		resp.Run = cursorRunWire{ID: resp.Agent.LatestRunID}
	}
	r := &cursorRun{AgentID: resp.Agent.ID, RunID: resp.Run.ID, URL: resp.Agent.URL, Name: resp.Agent.Name, RunStatus: resp.Run.Status, RunsStarted: 1}
	if req.Model != nil {
		r.Model = req.Model.ID
	}
	if r.AgentID == "" || r.RunID == "" {
		return nil, backendSnapshot{}, fmt.Errorf("%s: create agent returned no agent or run id", b.flavor.kind)
	}
	return r.encode(b.flavor.kind)
}

func (b *cursorBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	var agent cursorAgentWire
	if err := b.client.do(ctx, http.MethodGet, b.agentPath(sessionID), nil, nil, &agent); err != nil {
		return nil, backendSnapshot{}, err
	}
	r := &cursorRun{AgentID: agent.ID, RunID: agent.LatestRunID, URL: agent.URL, Name: agent.Name, Archived: agent.Status == "ARCHIVED", Reported: agent.LatestRunID}
	if r.AgentID == "" {
		r.AgentID = sessionID
	}
	if err := b.sendPrompt(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(b.flavor.kind)
}

func (b *cursorBackend) sendPrompt(ctx context.Context, r *cursorRun, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("message is empty")
	}
	if r.RunID != "" && cursorRunActive(r.RunStatus) && !r.Queued {
		return b.steer(ctx, r, text)
	}
	var resp struct {
		Run cursorRunWire `json:"run"`
	}
	err := b.client.do(ctx, http.MethodPost, b.agentPath(r.AgentID, "runs"), nil, cursorRunRequest{Prompt: cursorPrompt{Text: text}}, &resp)
	if err != nil {
		if cloudStatusIs(err, http.StatusConflict) && cloudErrorCode(err) != "agent_archived" {
			return b.steer(ctx, r, text)
		}
		return err
	}
	r.RunID, r.RunStatus, r.Result, r.Queued, r.Canceled = resp.Run.ID, resp.Run.Status, "", false, false
	if r.RunStatus == "" {
		r.RunStatus = "CREATING"
	}
	r.RunsStarted++
	return nil
}

func (b *cursorBackend) steer(ctx context.Context, r *cursorRun, text string) error {
	var resp struct {
		Delivery string `json:"delivery"`
		RunID    string `json:"runId"`
	}
	if err := b.client.do(ctx, http.MethodPost, b.agentPath(r.AgentID, "runs"), nil, cursorRunRequest{Prompt: cursorPrompt{Text: text}, Delivery: "steer"}, &resp); err != nil {
		return err
	}
	r.Canceled = false
	switch resp.Delivery {
	case "steered":
		if resp.RunID != "" && resp.RunID != r.RunID {
			r.RunID = resp.RunID
			r.RunsStarted++
		}
		r.RunStatus, r.Result = "RUNNING", ""
	default:
		r.Queued, r.Result = true, ""
	}
	return nil
}

func (b *cursorBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeCursorRun(b.flavor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	events, err := b.refresh(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	raw, snap, err := r.encode(b.flavor.kind)
	return raw, snap, events, err
}

func (b *cursorBackend) refresh(ctx context.Context, r *cursorRun) ([]backendEvent, error) {
	var run cursorRunWire
	if err := b.client.do(ctx, http.MethodGet, b.agentPath(r.AgentID, "runs", r.RunID), nil, nil, &run); err != nil {
		return nil, err
	}
	b.observe(r, run)
	events := b.finishedRunEvent(ctx, r, run)
	if !cursorRunActive(r.RunStatus) || r.Queued {
		var agent cursorAgentWire
		if err := b.client.do(ctx, http.MethodGet, b.agentPath(r.AgentID), nil, nil, &agent); err != nil {
			return nil, err
		}
		r.Archived = agent.Status == "ARCHIVED"
		if agent.URL != "" {
			r.URL = agent.URL
		}
		if agent.LatestRunID != "" && agent.LatestRunID != r.RunID {
			r.RunID, r.Queued, r.Result = agent.LatestRunID, false, ""
			r.RunsStarted++
			if err := b.client.do(ctx, http.MethodGet, b.agentPath(r.AgentID, "runs", r.RunID), nil, nil, &run); err != nil {
				return nil, err
			}
			b.observe(r, run)
			events = append(events, b.finishedRunEvent(ctx, r, run)...)
		}
	}
	return events, nil
}

func (b *cursorBackend) finishedRunEvent(ctx context.Context, r *cursorRun, run cursorRunWire) []backendEvent {
	if cursorRunActive(r.RunStatus) || r.Reported == r.RunID {
		return nil
	}
	r.Reported = r.RunID
	var usage struct {
		TotalUsage cursorTokens `json:"totalUsage"`
	}
	if err := b.client.do(ctx, http.MethodGet, b.agentPath(r.AgentID, "usage"), nil, nil, &usage); err == nil {
		r.Tokens = &usage.TotalUsage
	}
	if text := strings.TrimSpace(r.Result); text != "" {
		return []backendEvent{{ID: r.RunID, Role: "assistant", Text: text, Time: cloudTime(run.UpdatedAt)}}
	}
	return nil
}

func (b *cursorBackend) observe(r *cursorRun, run cursorRunWire) {
	if run.ID == "" {
		return
	}
	r.RunStatus = run.Status
	if run.Result != "" || !cursorRunActive(run.Status) {
		r.Result = run.Result
	}
	if run.Git != nil {
		r.Git = run.Git
	}
}

func (b *cursorBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeCursorRun(b.flavor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Archived {
		return nil, backendSnapshot{}, fmt.Errorf("%s agent %s is archived", b.flavor.label, r.AgentID)
	}
	if err := b.sendPrompt(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(b.flavor.kind)
}

func (b *cursorBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeCursorRun(b.flavor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	if _, err := b.refresh(ctx, r); err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	extras := map[string]any{"url": r.URL}
	if r.Git != nil && len(r.Git.Branches) > 0 {
		extras["git"] = r.Git.Branches
	}
	var arts struct {
		Items []map[string]any `json:"items"`
	}
	if err := b.client.do(ctx, http.MethodGet, b.agentPath(r.AgentID, "artifacts"), nil, nil, &arts); err == nil && len(arts.Items) > 0 {
		extras["artifacts"] = arts.Items
	}
	raw, snap, err := r.encode(b.flavor.kind)
	return raw, snap, extras, err
}

func (b *cursorBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeCursorRun(b.flavor.kind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if cursorRunActive(r.RunStatus) || r.Queued {
		err := b.client.do(ctx, http.MethodPost, b.agentPath(r.AgentID, "runs", r.RunID, "cancel"), nil, map[string]any{}, nil)
		if err != nil && !cloudStatusIs(err, http.StatusNotFound, http.StatusConflict) {
			return nil, backendSnapshot{}, err
		}
		r.Canceled = true
	}
	r.Queued = false
	return r.encode(b.flavor.kind)
}

func (b *cursorBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	limit := cloudLimit(args, 20, 100)
	query := getStringArg(args, "query", "")
	sessionID := firstNonEmpty(getStringArg(args, "session_id", ""), getStringArg(args, "agent_id", ""))
	q := url.Values{}
	switch what {
	case "sessions":
		q.Set("limit", fmt.Sprint(limit))
		if c := getStringArg(args, "cursor", ""); c != "" {
			q.Set("cursor", c)
		}
		var resp struct {
			Items      []map[string]any `json:"items"`
			NextCursor string           `json:"nextCursor"`
		}
		if err := b.client.do(ctx, http.MethodGet, "/v1/agents", q, nil, &resp); err != nil {
			return nil, err
		}
		return map[string]any{"items": cloudFilter(resp.Items, query, limit), "next_cursor": resp.NextCursor}, nil
	case "session", "runs", "usage", "artifacts":
		if sessionID == "" {
			return nil, errors.New("session_id (the agent id) is required")
		}
		switch what {
		case "usage":
			var out map[string]any
			return out, b.client.do(ctx, http.MethodGet, b.agentPath(sessionID, "usage"), nil, nil, &out)
		case "artifacts":
			var out map[string]any
			return out, b.client.do(ctx, http.MethodGet, b.agentPath(sessionID, "artifacts"), nil, nil, &out)
		}
		var agent map[string]any
		if what == "session" {
			if err := b.client.do(ctx, http.MethodGet, b.agentPath(sessionID), nil, nil, &agent); err != nil {
				return nil, err
			}
		}
		q.Set("limit", fmt.Sprint(limit))
		var runs struct {
			Items      []map[string]any `json:"items"`
			NextCursor string           `json:"nextCursor"`
		}
		if err := b.client.do(ctx, http.MethodGet, b.agentPath(sessionID, "runs"), q, nil, &runs); err != nil {
			return nil, err
		}
		if what == "runs" {
			return map[string]any{"items": runs.Items, "next_cursor": runs.NextCursor}, nil
		}
		return map[string]any{"agent": agent, "runs": runs.Items}, nil
	case "models", "repositories", "environments", "me":
		path := map[string]string{"models": "/v1/models", "repositories": "/v1/repositories", "environments": "/v1/environments", "me": "/v1/me"}[what]
		var out map[string]any
		if err := b.client.do(ctx, http.MethodGet, path, nil, nil, &out); err != nil {
			return nil, err
		}
		if items, ok := out["items"].([]any); ok {
			list := make([]map[string]any, 0, len(items))
			for _, it := range items {
				if m, ok := it.(map[string]any); ok {
					list = append(list, m)
				}
			}
			return cloudFilter(list, query, limit), nil
		}
		return out, nil
	}
	return nil, fmt.Errorf("unknown %s inventory %q; use one of %s", b.flavor.kind, what, strings.Join(cursorInventories, ", "))
}
