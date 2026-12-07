package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const julesKind = "jules"

var julesVendor = keyedVendor{
	kind:        julesKind,
	label:       "Jules API",
	keyEnv:      "JULES_API_KEY",
	urlEnv:      "JULES_API_URL",
	intervalEnv: "JULES_POLL_INTERVAL",
	defaultURL:  "https://jules.googleapis.com/v1alpha",
	interval:    15 * time.Second,
	header:      func(h http.Header, key string) { h.Set("X-Goog-Api-Key", key) },
}

var julesInventories = []string{"sessions", "sources", "activities"}

func init() {
	backendFactories[julesKind] = newJulesBackend
}

type julesBackend struct {
	client       *cloudHTTP
	pollInterval time.Duration
}

func newJulesBackend(_ string, options map[string]any) (agentBackend, error) {
	client, interval, err := julesVendor.build(options)
	if client == nil || err != nil {
		return nil, err
	}
	return &julesBackend{client: client, pollInterval: interval}, nil
}

func (b *julesBackend) Kind() string                { return julesKind }
func (b *julesBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *julesBackend) Models() []string            { return []string{"default"} }
func (b *julesBackend) Inventories() []string       { return append([]string(nil), julesInventories...) }

type julesSession struct {
	Name    string `json:"name"`
	ID      string `json:"id"`
	Title   string `json:"title"`
	State   string `json:"state"`
	URL     string `json:"url"`
	Outputs []struct {
		PullRequest *struct {
			URL   string `json:"url"`
			Title string `json:"title"`
		} `json:"pullRequest"`
	} `json:"outputs"`
}

type julesActivity struct {
	ID            string `json:"id"`
	Description   string `json:"description"`
	CreateTime    string `json:"createTime"`
	Originator    string `json:"originator"`
	AgentMessaged *struct {
		AgentMessage string `json:"agentMessage"`
	} `json:"agentMessaged"`
	UserMessaged *struct {
		UserMessage string `json:"userMessage"`
	} `json:"userMessaged"`
	ProgressUpdated *struct {
		Title       string `json:"title"`
		Description string `json:"description"`
	} `json:"progressUpdated"`
	PlanGenerated *struct {
		Plan struct {
			Steps []struct {
				Title string `json:"title"`
			} `json:"steps"`
		} `json:"plan"`
	} `json:"planGenerated"`
	SessionFailed *struct {
		Reason string `json:"reason"`
	} `json:"sessionFailed"`
	Artifacts []struct {
		ChangeSet *struct {
			GitPatch *struct {
				UnidiffPatch           string `json:"unidiffPatch"`
				BaseCommitID           string `json:"baseCommitId"`
				SuggestedCommitMessage string `json:"suggestedCommitMessage"`
			} `json:"gitPatch"`
		} `json:"changeSet"`
	} `json:"artifacts"`
}

func julesSessionID(id string) string {
	return strings.TrimPrefix(strings.TrimSpace(id), "sessions/")
}

func julesJobState(state string) (string, string) {
	detail := strings.ToLower(state)
	switch state {
	case "COMPLETED", "AWAITING_USER_FEEDBACK", "AWAITING_PLAN_APPROVAL", "PAUSED":
		return "done", detail
	case "FAILED":
		return "error", detail
	case "":
		return "running", "queued"
	}
	return "running", detail
}

func (b *julesBackend) observe(r *agentRun, s *julesSession) {
	if s.URL != "" {
		r.URL = s.URL
	}
	r.State = s.State
	for _, o := range s.Outputs {
		if o.PullRequest != nil {
			r.addPR(o.PullRequest.URL)
		}
	}
	status, detail := julesJobState(s.State)
	if status != "running" {
		r.AwaitTurn = false
	}
	r.observe(status, detail)
}

func (b *julesBackend) resolveSource(ctx context.Context, source string) (string, error) {
	if source == "" || strings.HasPrefix(source, "sources/") {
		return source, nil
	}
	repo := strings.ToLower(normalizeGitHubRepo(source))
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" {
		return "", fmt.Errorf("jules: source %q must be a sources/ name or owner/repo", source)
	}
	q := url.Values{"pageSize": {"100"}}
	for range 20 {
		var out struct {
			Sources []struct {
				Name       string `json:"name"`
				GithubRepo *struct {
					Owner string `json:"owner"`
					Repo  string `json:"repo"`
				} `json:"githubRepo"`
			} `json:"sources"`
			NextPageToken string `json:"nextPageToken"`
		}
		if err := b.client.do(ctx, http.MethodGet, "/sources", q, nil, &out); err != nil {
			return "", err
		}
		for _, s := range out.Sources {
			if s.GithubRepo != nil && strings.EqualFold(s.GithubRepo.Owner, owner) && strings.EqualFold(s.GithubRepo.Repo, name) {
				return s.Name, nil
			}
		}
		if out.NextPageToken == "" {
			break
		}
		q.Set("pageToken", out.NextPageToken)
	}
	return "", fmt.Errorf("jules: %s is not a connected source; connect the repository in Jules first", repo)
}

func (b *julesBackend) createRequest(ctx context.Context, spec backendSpawnSpec) (map[string]any, error) {
	args := spec.Options
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, errors.New("jules: prompt is required")
	}
	if m := strings.TrimPrefix(strings.TrimSpace(spec.Model), julesKind+"/"); m != "" && m != "default" {
		return nil, fmt.Errorf("jules: model %q is not selectable; Jules picks its model", spec.Model)
	}
	req := map[string]any{"prompt": spec.Prompt}
	if spec.Title != "" {
		req["title"] = boundedMetadata(spec.Title, 200)
	}
	source := cloudString(args, "source")
	if source == "" {
		repo, err := repoOption(args)
		if err != nil {
			return nil, err
		}
		source = repo
	}
	source, err := b.resolveSource(ctx, source)
	if err != nil {
		return nil, err
	}
	if source != "" {
		sc := map[string]any{"source": source}
		if branch := cloudString(args, "branch"); branch != "" {
			sc["githubRepoContext"] = map[string]any{"startingBranch": branch}
		}
		req["sourceContext"] = sc
	} else if cloudString(args, "branch") != "" {
		return nil, errors.New("jules: branch needs a source or repo")
	}
	approval, err := optionalBool(args, "require_plan_approval")
	if err != nil {
		return nil, err
	}
	if approval != nil {
		req["requirePlanApproval"] = *approval
	}
	autoPR, err := optionalBool(args, "auto_create_pr")
	if err != nil {
		return nil, err
	}
	if autoPR != nil && *autoPR {
		req["automationMode"] = "AUTO_CREATE_PR"
	}
	return req, nil
}

func (b *julesBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	req, err := b.createRequest(ctx, spec)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	var s julesSession
	if err := b.client.do(ctx, http.MethodPost, "/sessions", nil, req, &s); err != nil {
		return nil, backendSnapshot{}, err
	}
	r := &agentRun{ID: julesSessionID(firstNonEmpty(s.ID, s.Name))}
	if r.ID == "" {
		return nil, backendSnapshot{}, errors.New("jules: create session returned no id")
	}
	r.sent()
	b.observe(r, &s)
	return r.encode(julesKind)
}

func (b *julesBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	r := &agentRun{ID: julesSessionID(sessionID)}
	if err := b.refresh(ctx, r); err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.send(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(julesKind)
}

func (b *julesBackend) send(ctx context.Context, r *agentRun, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("jules: message is empty")
	}
	path := "/sessions/" + url.PathEscape(r.ID)
	if r.State == "AWAITING_PLAN_APPROVAL" && strings.EqualFold(strings.TrimSpace(text), "approve") {
		if err := b.client.do(ctx, http.MethodPost, path+":approvePlan", nil, map[string]any{}, nil); err != nil {
			return err
		}
		r.observe("running", "plan_approved")
		r.AwaitTurn = true
		return nil
	}
	if err := b.client.do(ctx, http.MethodPost, path+":sendMessage", nil, map[string]any{"prompt": text}, nil); err != nil {
		return err
	}
	r.sent()
	return nil
}

func (b *julesBackend) refresh(ctx context.Context, r *agentRun) error {
	var s julesSession
	if err := b.client.do(ctx, http.MethodGet, "/sessions/"+url.PathEscape(r.ID), nil, nil, &s); err != nil {
		return err
	}
	b.observe(r, &s)
	return nil
}

func (b *julesBackend) activities(ctx context.Context, r *agentRun) ([]julesActivity, error) {
	var out []julesActivity
	for range 10 {
		q := url.Values{"pageSize": {"100"}}
		if r.Cursor != "" {
			q.Set("pageToken", r.Cursor)
		}
		var resp struct {
			Activities    []julesActivity `json:"activities"`
			NextPageToken string          `json:"nextPageToken"`
		}
		if err := b.client.do(ctx, http.MethodGet, "/sessions/"+url.PathEscape(r.ID)+"/activities", q, nil, &resp); err != nil {
			return out, err
		}
		for _, a := range resp.Activities {
			if r.fresh(a.ID) {
				out = append(out, a)
			}
		}
		if resp.NextPageToken == "" {
			break
		}
		r.Cursor = resp.NextPageToken
	}
	return out, nil
}

func julesActivityEvent(a julesActivity) (backendEvent, bool) {
	at := eventTimeOrNow(a.CreateTime)
	switch {
	case a.AgentMessaged != nil && strings.TrimSpace(a.AgentMessaged.AgentMessage) != "":
		return backendEvent{ID: a.ID, Role: "assistant", Text: a.AgentMessaged.AgentMessage, Time: at}, true
	case a.UserMessaged != nil && strings.TrimSpace(a.UserMessaged.UserMessage) != "":
		return backendEvent{ID: a.ID, Role: "user", Text: a.UserMessaged.UserMessage, Time: at}, true
	case a.PlanGenerated != nil:
		var steps []string
		for i, s := range a.PlanGenerated.Plan.Steps {
			steps = append(steps, fmt.Sprintf("%d. %s", i+1, s.Title))
		}
		return backendEvent{ID: a.ID, Role: "assistant", Text: "Plan:\n" + strings.Join(steps, "\n"), Time: at}, true
	case a.ProgressUpdated != nil:
		text := strings.TrimSpace(strings.Join([]string{a.ProgressUpdated.Title, a.ProgressUpdated.Description}, "\n"))
		if text != "" {
			return backendEvent{ID: a.ID, Role: "assistant", Text: text, Time: at}, true
		}
	case a.SessionFailed != nil:
		return backendEvent{ID: a.ID, Role: "assistant", Text: "Session failed: " + a.SessionFailed.Reason, Time: at}, true
	}
	return backendEvent{}, false
}

func (b *julesBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(julesKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	acts, err := b.activities(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	events := make([]backendEvent, 0, len(acts))
	for _, a := range acts {
		if a.AgentMessaged != nil {
			r.assistant(a.AgentMessaged.AgentMessage)
		}
		if ev, ok := julesActivityEvent(a); ok {
			events = append(events, ev)
		}
	}
	if err := b.refresh(ctx, r); err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	raw, snap, err := r.encode(julesKind)
	return raw, snap, events, err
}

func (b *julesBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(julesKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Canceled {
		return nil, backendSnapshot{}, errors.New("jules session was deleted; spawn a new job")
	}
	if err := b.send(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(julesKind)
}

func (b *julesBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(julesKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	if err := b.refresh(ctx, r); err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	extra := map[string]any{}
	q := url.Values{"pageSize": {"100"}}
	for range 20 {
		var resp struct {
			Activities    []julesActivity `json:"activities"`
			NextPageToken string          `json:"nextPageToken"`
		}
		if err := b.client.do(ctx, http.MethodGet, "/sessions/"+url.PathEscape(r.ID)+"/activities", q, nil, &resp); err != nil {
			return nil, backendSnapshot{}, nil, err
		}
		for _, a := range resp.Activities {
			for _, art := range a.Artifacts {
				if art.ChangeSet != nil && art.ChangeSet.GitPatch != nil && art.ChangeSet.GitPatch.UnidiffPatch != "" {
					p := art.ChangeSet.GitPatch
					extra["patch"] = map[string]any{"unidiff": p.UnidiffPatch, "base_commit": p.BaseCommitID, "commit_message": p.SuggestedCommitMessage}
				}
			}
		}
		if resp.NextPageToken == "" {
			break
		}
		q.Set("pageToken", resp.NextPageToken)
	}
	raw, snap, err := r.encode(julesKind)
	return raw, snap, extra, err
}

func (b *julesBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(julesKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.client.do(ctx, http.MethodDelete, "/sessions/"+url.PathEscape(r.ID), nil, nil, nil); err != nil && !cloudStatusIs(err, http.StatusNotFound) {
		return nil, backendSnapshot{}, err
	}
	r.Canceled = true
	r.observe("canceled", "deleted")
	return r.encode(julesKind)
}

func (b *julesBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	limit := cloudLimit(args, 20, 100)
	query := getStringArg(args, "query", "")
	q := url.Values{"pageSize": {fmt.Sprint(limit)}}
	if tok := getStringArg(args, "page_token", ""); tok != "" {
		q.Set("pageToken", tok)
	}
	var path, key string
	switch what {
	case "sessions":
		path, key = "/sessions", "sessions"
	case "sources":
		path, key = "/sources", "sources"
	case "activities":
		id := julesSessionID(getStringArg(args, "session_id", ""))
		if id == "" {
			return nil, errors.New("session_id is required")
		}
		path, key = "/sessions/"+url.PathEscape(id)+"/activities", "activities"
	default:
		return nil, fmt.Errorf("unknown jules inventory %q; use one of %s", what, strings.Join(julesInventories, ", "))
	}
	var out map[string]any
	if err := b.client.do(ctx, http.MethodGet, path, q, nil, &out); err != nil {
		return nil, err
	}
	var items []map[string]any
	if list, ok := out[key].([]any); ok {
		for _, it := range list {
			if m, ok := it.(map[string]any); ok {
				items = append(items, m)
			}
		}
	}
	result := map[string]any{key: cloudFilter(items, query, limit)}
	if tok := stringField(out, "nextPageToken"); tok != "" {
		result["next_page_token"] = tok
	}
	return result, nil
}
