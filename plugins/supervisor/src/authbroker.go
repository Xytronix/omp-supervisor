package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

type brokerSource struct {
	provider string

	credType         string
	baseURL          string
	tokenFile        string
	configToken      string
	defaultTokenFile string
	http             *http.Client
	now              func() time.Time

	skew time.Duration
}

const (
	brokerCredOAuth  = "oauth"
	brokerCredAPIKey = "api_key"

	ompDefaultBrokerURL = "http://127.0.0.1:8765"
)

type brokerCredential struct {
	ID          int64
	Provider    string
	Type        string
	Access      string
	Key         string
	Expires     int64
	AccountID   string
	Email       string
	OrgID       string
	IdentityKey string
	BlockedTill int64
}

func (c brokerCredential) secret() string {
	if c.Type == brokerCredAPIKey {
		return c.Key
	}
	return c.Access
}

type brokerSnapshotEntry struct {
	ID          int64   `json:"id"`
	Provider    string  `json:"provider"`
	IdentityKey *string `json:"identityKey"`
	Credential  struct {
		Type      string `json:"type"`
		Access    string `json:"access"`
		Key       string `json:"key"`
		Expires   int64  `json:"expires"`
		AccountID string `json:"accountId"`
		Email     string `json:"email"`
		OrgID     string `json:"orgId"`
	} `json:"credential"`
	Blocks []struct {
		BlockScope     string `json:"blockScope"`
		BlockedUntilMs int64  `json:"blockedUntilMs"`
	} `json:"blocks"`
}

func (e brokerSnapshotEntry) credential() brokerCredential {
	c := brokerCredential{ID: e.ID, Provider: e.Provider, Type: e.Credential.Type, Access: e.Credential.Access, Key: e.Credential.Key, Expires: e.Credential.Expires,
		AccountID: e.Credential.AccountID, Email: e.Credential.Email, OrgID: e.Credential.OrgID}
	if e.IdentityKey != nil {
		c.IdentityKey = *e.IdentityKey
	}
	for _, b := range e.Blocks {
		if b.BlockScope == "" && b.BlockedUntilMs > c.BlockedTill {
			c.BlockedTill = b.BlockedUntilMs
		}
	}
	return c
}

var ompConfigRoot = func() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	name := strings.TrimSpace(os.Getenv("PI_CONFIG_DIR"))
	if name == "" {
		name = ".omp"
	}
	return filepath.Join(home, name)
}

func ompAgentDir() string {
	if dir := strings.TrimSpace(os.Getenv("PI_CODING_AGENT_DIR")); dir != "" {
		return dir
	}
	if root := ompConfigRoot(); root != "" {
		return filepath.Join(root, "agent")
	}
	return ""
}

func ompBrokerSettings() (url, token string) {
	dir := ompAgentDir()
	if dir == "" {
		return "", ""
	}
	for _, name := range []string{"config.yml", "config.yaml"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return "", ""
		}
		var record map[string]any
		if yaml.Unmarshal(data, &record) != nil {
			return "", ""
		}
		return ompConfigValue(dottedString(record, "auth.broker.url")), dottedString(record, "auth.broker.token")
	}
	return "", ""
}

func dottedString(record map[string]any, key string) string {
	var current any = record
	for _, segment := range strings.Split(key, ".") {
		m, ok := current.(map[string]any)
		if !ok {
			current = nil
			break
		}
		if current, ok = m[segment]; !ok {
			break
		}
	}
	if s, ok := current.(string); ok {
		return strings.TrimSpace(s)
	}
	if s, ok := record[key].(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func ompConfigValue(v string) string {
	if v == "" {
		return ""
	}
	if env := strings.TrimSpace(os.Getenv(v)); env != "" {
		return env
	}
	return v
}

func newBrokerSource(provider string, options map[string]any) *brokerSource {
	s := &brokerSource{
		provider: provider,
		credType: brokerCredOAuth,
		http:     &http.Client{Timeout: 30 * time.Second},
		now:      time.Now,
		skew:     2 * time.Minute,
	}
	s.tokenFile = cloudSetting(options, "auth_broker_token_file", "SUPERVISOR_AUTH_BROKER_TOKEN_FILE")
	if root := ompConfigRoot(); root != "" {
		s.defaultTokenFile = filepath.Join(root, "auth-broker.token")
	}
	base := cloudSetting(options, "auth_broker_url", "SUPERVISOR_AUTH_BROKER_URL")
	if base == "" {
		base = strings.TrimSpace(os.Getenv("OMP_AUTH_BROKER_URL"))
	}
	configURL, configToken := ompBrokerSettings()
	s.configToken = configToken
	if base == "" {
		base = configURL
	}
	if base == "" && s.hasBearer() {
		base = ompDefaultBrokerURL
	}
	s.baseURL = strings.TrimRight(base, "/")
	return s
}

func (s *brokerSource) configured() bool { return s != nil && s.baseURL != "" }

func (s *brokerSource) hasBearer() bool {
	for _, env := range []string{"SUPERVISOR_AUTH_BROKER_TOKEN", "OMP_AUTH_BROKER_TOKEN"} {
		if strings.TrimSpace(os.Getenv(env)) != "" {
			return true
		}
	}
	if s.tokenFile != "" || s.configToken != "" {
		return true
	}
	if s.defaultTokenFile == "" {
		return false
	}
	_, err := os.Stat(s.defaultTokenFile)
	return err == nil
}

func (s *brokerSource) bearer() (string, error) {
	for _, env := range []string{"SUPERVISOR_AUTH_BROKER_TOKEN", "OMP_AUTH_BROKER_TOKEN"} {
		if v := strings.TrimSpace(os.Getenv(env)); v != "" {
			return v, nil
		}
	}
	file := s.tokenFile
	if file == "" {
		if tok := ompConfigValue(s.configToken); tok != "" {
			return tok, nil
		}
		file = s.defaultTokenFile
	}
	if file == "" {
		return "", errors.New("auth broker token is not configured")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("auth broker token: %w", err)
	}
	tok := strings.TrimSpace(string(data))
	if tok == "" {
		return "", fmt.Errorf("auth broker token file %s is empty", file)
	}
	return tok, nil
}

func (s *brokerSource) call(ctx context.Context, method, path string, out any) error {
	if !s.configured() {
		return errors.New("auth broker is not configured: set SUPERVISOR_AUTH_BROKER_URL or OMP_AUTH_BROKER_URL")
	}
	tok, err := s.bearer()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, s.baseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return fmt.Errorf("auth broker %s: %w", path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, cloudMaxBody))
	if err != nil {
		return fmt.Errorf("auth broker %s: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		_, msg := parseCloudError(data)
		return fmt.Errorf("auth broker %s returned %d: %s", path, resp.StatusCode, msg)
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("auth broker %s: decode: %w", path, err)
	}
	return nil
}

func (s *brokerSource) loginNoun() string {
	if s.credType == brokerCredAPIKey {
		return "API key"
	}
	return "OAuth login"
}

func (s *brokerSource) credentials(ctx context.Context) ([]brokerCredential, error) {
	var snap struct {
		Credentials []brokerSnapshotEntry `json:"credentials"`
	}
	if err := s.call(ctx, http.MethodGet, "/v1/snapshot", &snap); err != nil {
		return nil, err
	}
	var out []brokerCredential
	for _, e := range snap.Credentials {
		if e.Provider == s.provider && e.Credential.Type == s.credType {
			out = append(out, e.credential())
		}
	}
	return out, nil
}

const (
	brokerProbeTTL     = 30 * time.Second
	brokerProbeTimeout = 2 * time.Second
)

type brokerProbe struct {
	at time.Time
	ok bool
}

var (
	brokerProbeMu    sync.Mutex
	brokerProbeCache = map[string]brokerProbe{}
)

func (s *brokerSource) hasLogin() bool {
	if !s.configured() {
		return false
	}
	key := s.baseURL + "\x00" + s.provider + "\x00" + s.credType
	now := s.now()
	brokerProbeMu.Lock()
	if p, ok := brokerProbeCache[key]; ok && now.Sub(p.at) < brokerProbeTTL {
		brokerProbeMu.Unlock()
		return p.ok
	}
	brokerProbeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), brokerProbeTimeout)
	defer cancel()
	creds, err := s.credentials(ctx)
	ok := err == nil && len(creds) > 0
	brokerProbeMu.Lock()
	brokerProbeCache[key] = brokerProbe{at: now, ok: ok}
	brokerProbeMu.Unlock()
	return ok
}

func (s *brokerSource) pick(creds []brokerCredential, id int64, account string) (brokerCredential, error) {
	if len(creds) == 0 {
		return brokerCredential{}, fmt.Errorf("auth broker has no %s %s", s.provider, s.loginNoun())
	}
	if id != 0 {
		for _, c := range creds {
			if c.ID == id {
				return c, nil
			}
		}
		return brokerCredential{}, fmt.Errorf("auth broker has no %s %s with id %d", s.provider, s.loginNoun(), id)
	}
	if account = strings.TrimSpace(account); account != "" {
		for _, c := range creds {
			if strings.EqualFold(c.Email, account) || c.IdentityKey == account || c.AccountID == account {
				return c, nil
			}
		}
		return brokerCredential{}, fmt.Errorf("auth broker has no %s %s for %q", s.provider, s.loginNoun(), account)
	}
	nowMs := s.now().UnixMilli()
	for _, c := range creds {
		if c.BlockedTill <= nowMs {
			return c, nil
		}
	}
	return creds[0], nil
}

func (s *brokerSource) access(ctx context.Context, id int64, account string) (brokerCredential, error) {
	creds, err := s.credentials(ctx)
	if err != nil {
		return brokerCredential{}, err
	}
	c, err := s.pick(creds, id, account)
	if err != nil {
		return brokerCredential{}, err
	}
	if c.Type == brokerCredAPIKey {
		if c.Key == "" {
			return brokerCredential{}, fmt.Errorf("auth broker %s API key %d is empty", s.provider, c.ID)
		}
		return c, nil
	}
	if c.Access != "" && (c.Expires == 0 || c.Expires > s.now().Add(s.skew).UnixMilli()) {
		return c, nil
	}
	return s.refresh(ctx, c.ID, false)
}

func (s *brokerSource) refresh(ctx context.Context, id int64, recovery bool) (brokerCredential, error) {
	var resp struct {
		Entry brokerSnapshotEntry `json:"entry"`
	}
	path := "/v1/credential/" + strconv.FormatInt(id, 10) + "/refresh"
	if recovery {
		path += "?reason=auth-recovery"
	}
	if err := s.call(ctx, http.MethodPost, path, &resp); err != nil {
		return brokerCredential{}, err
	}
	c := resp.Entry.credential()
	if c.Access == "" {
		return brokerCredential{}, fmt.Errorf("auth broker refresh of %s login %d returned no token", s.provider, id)
	}
	return c, nil
}

func brokerCredentialOption(args, options map[string]any) (int64, string, error) {
	idText := firstNonEmpty(cloudString(args, "credential_id"), cloudSetting(options, "credential_id", ""))
	var id int64
	if idText != "" {
		n, err := strconv.ParseInt(idText, 10, 64)
		if err != nil || n <= 0 {
			return 0, "", fmt.Errorf("credential_id %q must be a positive integer", idText)
		}
		id = n
	}
	return id, firstNonEmpty(cloudString(args, "account"), cloudSetting(options, "account", "")), nil
}
