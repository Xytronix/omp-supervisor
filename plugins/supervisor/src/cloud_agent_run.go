package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type keyedVendor struct {
	kind   string
	label  string
	keyEnv string

	fallbackKeyEnv string
	urlEnv         string
	intervalEnv    string
	defaultURL     string
	interval       time.Duration

	header func(h http.Header, key string)

	extra http.Header
}

func (v keyedVendor) build(options map[string]any) (*cloudHTTP, time.Duration, error) {
	keyEnv := cloudSetting(options, "api_key_env", "")
	explicit := keyEnv != ""
	if !explicit {
		keyEnv = v.keyEnv
	}
	keys := cloudKeySource{envName: keyEnv, fileName: cloudSetting(options, "api_key_file", keyEnv+"_FILE")}
	if !keys.configured() && !explicit && v.fallbackKeyEnv != "" {
		if fb := (cloudKeySource{envName: v.fallbackKeyEnv, fileName: cloudSetting(nil, "", v.fallbackKeyEnv+"_FILE")}); fb.configured() {
			keys = fb
		}
	}
	var login *ompLogin
	if !keys.configured() {
		var err error
		if login, err = newOmpLogin(v.kind, options); err != nil {
			return nil, 0, err
		}
		if login == nil {
			if options == nil {
				return nil, 0, nil
			}
			hint := ompLoginHint(v.kind)
			if v.fallbackKeyEnv != "" && !explicit {
				hint = fmt.Sprintf(", %s or %s_FILE%s", v.fallbackKeyEnv, v.fallbackKeyEnv, hint)
			}
			return nil, 0, fmt.Errorf("no %s key: set %s or %s_FILE%s", v.label, keyEnv, keyEnv, hint)
		}
	}
	interval, err := cloudPollInterval(options, v.intervalEnv, v.interval)
	if err != nil {
		return nil, 0, err
	}
	base := cloudSetting(options, "base_url", v.urlEnv)
	if base == "" {
		base = v.defaultURL
	}
	client := newCloudHTTP(v.kind, base, func(ctx context.Context) (http.Header, error) {
		var key string
		var err error
		if login != nil {
			var cred brokerCredential
			if cred, err = login.credential(ctx); err == nil {
				key = cred.secret()
			}
		} else {
			key, err = keys.key()
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", v.kind, err)
		}
		h := http.Header{}
		for k, vs := range v.extra {
			h[k] = append([]string(nil), vs...)
		}
		if v.header != nil {
			v.header(h, key)
		} else {
			h.Set("Authorization", "Bearer "+key)
		}
		return h, nil
	})
	client.login = login
	return client, interval, nil
}

const agentRunSeenKeep = 400

type agentRun struct {
	ID       string            `json:"id"`
	URL      string            `json:"url,omitempty"`
	Model    string            `json:"model,omitempty"`
	State    string            `json:"state,omitempty"`
	Status   string            `json:"status"`
	Detail   string            `json:"detail,omitempty"`
	Report   string            `json:"report,omitempty"`
	Canceled bool              `json:"canceled,omitempty"`
	Cursor   string            `json:"cursor,omitempty"`
	Offset   int               `json:"offset,omitempty"`
	Seen     []string          `json:"seen,omitempty"`
	PRs      []string          `json:"pull_requests,omitempty"`
	Refs     map[string]string `json:"refs,omitempty"`
	Usage    *backendUsage     `json:"usage,omitempty"`

	AwaitTurn bool `json:"await_turn,omitempty"`

	CredentialID int64 `json:"credential_id,omitempty"`
}

func decodeAgentRun(kind string, state json.RawMessage) (*agentRun, error) {
	var r agentRun
	if err := json.Unmarshal(state, &r); err != nil || r.ID == "" {
		return nil, fmt.Errorf("%s: job state is unreadable", kind)
	}
	return &r, nil
}

func (r *agentRun) ref(key string) string { return r.Refs[key] }

func (r *agentRun) setRef(key, value string) {
	if value == "" {
		return
	}
	if r.Refs == nil {
		r.Refs = map[string]string{}
	}
	r.Refs[key] = value
}

func (r *agentRun) fresh(id string) bool {
	if id == "" {
		return true
	}
	for _, s := range r.Seen {
		if s == id {
			return false
		}
	}
	r.Seen = append(r.Seen, id)
	if extra := len(r.Seen) - agentRunSeenKeep; extra > 0 {
		r.Seen = append([]string(nil), r.Seen[extra:]...)
	}
	return true
}

func (r *agentRun) addPR(url string) {
	url = strings.TrimSpace(url)
	if url == "" {
		return
	}
	for _, u := range r.PRs {
		if u == url {
			return
		}
	}
	r.PRs = append(r.PRs, url)
}

func (r *agentRun) observe(status, detail string) {
	if r.Canceled {
		r.Status, r.Detail = "canceled", firstNonEmpty(detail, "canceled")
		return
	}
	r.Status, r.Detail = status, detail
}

func (r *agentRun) sent() {
	r.Report = ""
	r.AwaitTurn = true
	r.observe("running", "working")
}

func (r *agentRun) snapshot(kind string) backendSnapshot {
	status := r.Status
	if status == "" {
		status = "running"
	}
	if r.Canceled {
		status = "canceled"
	}
	fields := map[string]any{kind + "_state": r.State}
	if r.URL != "" {
		fields["url"] = r.URL
	}
	if r.CredentialID != 0 {
		fields["credential_id"] = r.CredentialID
	}
	if len(r.PRs) > 0 {
		fields["pull_requests"] = append([]string(nil), r.PRs...)
	}

	for k, v := range r.Refs {
		if !strings.HasPrefix(k, "_") {
			fields[k] = v
		}
	}
	report := r.Report
	if report == "" && status == "done" && len(r.PRs) > 0 {
		report = "Pull request: " + strings.Join(r.PRs, "\n")
	}
	return backendSnapshot{Status: status, Detail: firstNonEmpty(r.Detail, strings.ToLower(r.State)), SessionID: r.ID, Model: r.Model, Report: report, Fields: fields, Usage: r.Usage}
}

func (r *agentRun) encode(kind string) (json.RawMessage, backendSnapshot, error) {
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	return raw, r.snapshot(kind), nil
}

func (r *agentRun) assistant(text string) {
	text = strings.TrimSpace(text)
	if text == "" {
		return
	}
	if r.AwaitTurn || r.Report == "" {
		r.Report = text
	} else {
		r.Report += "\n\n" + text
	}
	r.AwaitTurn = false
}

func repoOption(args map[string]any) (string, error) {
	repo := cloudString(args, "repo")
	if repo == "" {
		list, err := devinListOption(args, "repos")
		if err != nil {
			return "", err
		}
		if len(list) > 1 {
			return "", errors.New("this backend takes one repository: set repo or a single repos entry")
		}
		if len(list) == 1 {
			repo = list[0]
		}
	}
	return normalizeGitHubRepo(repo), nil
}

func normalizeGitHubRepo(repo string) string {
	repo = strings.TrimSpace(repo)
	for _, p := range []string{"https://", "http://", "www."} {
		repo = strings.TrimPrefix(repo, p)
	}
	repo = strings.TrimPrefix(repo, "github.com/")
	repo = strings.TrimSuffix(strings.TrimSuffix(repo, "/"), ".git")
	return repo
}

func optionalBool(args map[string]any, key string) (*bool, error) {
	v, set, err := cloudBool(args, key)
	if err != nil || !set {
		return nil, err
	}
	return &v, nil
}

func stringField(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func numberField(m map[string]any, key string) (float64, bool) {
	switch v := m[key].(type) {
	case float64:
		return v, true
	case string:
		var f float64
		if _, err := fmt.Sscanf(v, "%g", &f); err == nil {
			return f, true
		}
	}
	return 0, false
}

func textBlocks(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []any:
		var parts []string
		for _, item := range t {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if typ := stringField(m, "type"); typ != "" && typ != "text" && typ != "output_text" {
				continue
			}
			if s := stringField(m, "text"); strings.TrimSpace(s) != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func eventTimeOrNow(v any) time.Time {
	if t := cloudTime(v); !t.IsZero() {
		return t
	}
	return time.Now().UTC()
}
