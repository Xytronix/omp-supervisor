package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The antigravity backend runs Google Antigravity Remote Agents, the cloud conversations
// behind `agy --remote-agent`, on the Antigravity plan of a Google account. It talks to
// Google's private aicode API with the omp google-antigravity OAuth login and sends every
// request the way agy does, as captured from agy 1.6.1: same User-Agent, header set,
// HTTP/1.1, JSON bodies in agy's field order, and client-generated message IDs.

const (
	antigravityKind = "antigravity"

	// agy's identity on the wire. Bump both together from one shipped agy build:
	// cl is its changelist (`strings agy | grep -o 'changelist [0-9]* with baseline'`).
	antigravityClientVersion = "1.6.1"
	antigravityClientCL      = "1048171266"

	antigravityDefaultURL       = "https://aicode.googleapis.com/v1alpha"
	antigravityVerbosity        = "CLIENT_TRAJECTORY_VERBOSITY_FULL"
	antigravityCancelReason     = "language server: CancelCascadeInvocation"
	antigravityConversationPage = "200"
	antigravityListPage         = 20
	antigravityPoolIdle         = 15 * time.Minute

	antigravityPresetTurbo   = "AGENT_PERMISSION_PRESET_TURBO"
	antigravityPresetSandbox = "AGENT_PERMISSION_PRESET_DEFAULT"
	antigravityModeDefault   = "CLI_AGENT_MODE_DEFAULT"
	antigravityModeAccept    = "CLI_AGENT_MODE_ACCEPT_EDITS"
	antigravityModePlan      = "CLI_AGENT_MODE_PLAN"
)

func antigravityUserAgent() string {
	return fmt.Sprintf("antigravity/cli/%s (aidev_client; os_type=%s; arch=%s; cl=%s; auth_method=consumer)",
		antigravityClientVersion, runtime.GOOS, runtime.GOARCH, antigravityClientCL)
}

// The account's live list is the models inventory; these are the IDs a Google AI Pro plan offered.
var antigravityModels = []string{"default", "gemini-helium-high", "gemini-helium-xhigh", "gemini-helium-medium", "gemini-helium-low",
	"gemini-4-hydrogen-high", "gemini-4-hydrogen-xhigh", "gemini-4-hydrogen-medium", "gemini-4-hydrogen-low"}

var antigravityInventories = []string{"projects", "sessions", "session", "models"}

var antigravityModeNames = map[string]string{antigravityModeDefault: "default", antigravityModeAccept: "accept-edits", antigravityModePlan: "plan"}

var antigravityPresetNames = map[string]string{antigravityPresetSandbox: "proceed-in-sandbox", antigravityPresetTurbo: "always-proceed"}

// antigravityNewID makes the client-side IDs agy sends (message and project IDs): random UUIDs.
var antigravityNewID = func() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func init() {
	backendFactories[antigravityKind] = newAntigravityBackend
	backendKindDescriptions[antigravityKind] = "Google Antigravity Remote Agents (Google account login, experimental)"
}

type antigravityBackend struct {
	client       *antigravityClient
	login        *ompLogin
	pollInterval time.Duration

	project string
	mode    string
	preset  string
}

// newAntigravityBackend serves only machines with a machines.json entry: the login spends
// the account's plan quota, like the other subscription logins.
func newAntigravityBackend(_ string, options map[string]any) (agentBackend, error) {
	if options == nil {
		return nil, nil
	}
	b := &antigravityBackend{project: cloudSetting(options, "project", "")}
	var err error
	if b.mode, err = antigravityModeOption(cloudSetting(options, "mode", "")); err != nil {
		return nil, err
	}
	if b.preset, err = antigravityPresetOption(cloudSetting(options, "permission_preset", "")); err != nil {
		return nil, err
	}
	tokens := cloudKeySource{envName: "ANTIGRAVITY_ACCESS_TOKEN", fileName: cloudSetting(options, "access_token_file", "ANTIGRAVITY_ACCESS_TOKEN_FILE")}
	if !tokens.configured() {
		if b.login, err = newOmpLogin(antigravityKind, options); err != nil {
			return nil, err
		}
		if b.login == nil {
			return nil, fmt.Errorf("no Antigravity login: set ANTIGRAVITY_ACCESS_TOKEN or ANTIGRAVITY_ACCESS_TOKEN_FILE%s", ompLoginHint(antigravityKind))
		}
	}
	if b.pollInterval, err = cloudPollInterval(options, "ANTIGRAVITY_POLL_INTERVAL", 10*time.Second); err != nil {
		return nil, err
	}
	c := &antigravityClient{
		baseURL:     strings.TrimRight(firstNonEmpty(cloudSetting(options, "base_url", "ANTIGRAVITY_API_URL"), antigravityDefaultURL), "/"),
		transport:   newAntigravityTransport(),
		timeout:     60 * time.Second,
		sleep:       sleepCtx,
		maxAttempts: 4,
		maxWait:     60 * time.Second,
	}
	if login := b.login; login != nil {
		c.token = func(ctx context.Context) (string, error) {
			cred, err := login.credential(ctx)
			return cred.secret(), err
		}
		c.recover = login.recover
	} else {
		c.token = func(context.Context) (string, error) { return antigravityAccessToken(tokens) }
	}
	b.client = c
	return b, nil
}

// antigravityAccessToken reads a raw access token, or agy's token file
// ({"token":{"access_token":...}}), from ANTIGRAVITY_ACCESS_TOKEN(_FILE).
func antigravityAccessToken(src cloudKeySource) (string, error) {
	raw, err := src.key()
	if err != nil || !strings.HasPrefix(raw, "{") {
		return raw, err
	}
	var v struct {
		AccessToken string `json:"access_token"`
		Token       struct {
			AccessToken string `json:"access_token"`
		} `json:"token"`
	}
	if json.Unmarshal([]byte(raw), &v) != nil || firstNonEmpty(v.Token.AccessToken, v.AccessToken) == "" {
		return "", errors.New("access token file holds JSON without an access_token")
	}
	return firstNonEmpty(v.Token.AccessToken, v.AccessToken), nil
}

func antigravityModeOption(v string) (string, error) {
	v = strings.ToLower(strings.TrimSpace(v))
	if v == "" {
		return "", nil
	}
	for enum, name := range antigravityModeNames {
		if v == name {
			return enum, nil
		}
	}
	return "", fmt.Errorf("mode %q: use default, accept-edits or plan", v)
}

func antigravityPresetOption(v string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "":
		return "", nil
	case "proceed-in-sandbox":
		return antigravityPresetSandbox, nil
	case "always-proceed", "turbo":
		return antigravityPresetTurbo, nil
	}
	return "", fmt.Errorf("permission_preset %q: use proceed-in-sandbox or always-proceed", v)
}

func (b *antigravityBackend) Kind() string                { return antigravityKind }
func (b *antigravityBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *antigravityBackend) Models() []string            { return append([]string(nil), antigravityModels...) }
func (b *antigravityBackend) usesOmpLogin() bool          { return b.login != nil }

func (b *antigravityBackend) Inventories() []string {
	out := append([]string(nil), antigravityInventories...)
	if b.usesOmpLogin() {
		out = append(out, "accounts")
	}
	return out
}

// A running conversation takes new messages mid-turn, the way agy sends them.
func (b *antigravityBackend) Capabilities() backendCaps {
	return backendCaps{Steer: true, Resume: true, Cancel: true, Events: true, SteerMode: steerModeTurn}
}

// Wire types, with fields in agy's order (the proto declaration order protojson writes).

type antigravityOverrides struct {
	Model string `json:"model,omitempty"`
}

type antigravityPermissions struct {
	Ask []string `json:"ask,omitempty"`
}

type antigravitySlashInfo struct {
	Name            string `json:"name"`
	ModelFacingText string `json:"modelFacingText"`
	Type            string `json:"type"`
}

type antigravityItem struct {
	Item *antigravityItemBody `json:"item,omitempty"`
	Text string               `json:"text,omitempty"`
}

type antigravityItemBody struct {
	SlashCommand *struct {
		Info antigravitySlashInfo `json:"info"`
	} `json:"slashCommand,omitempty"`
}

type antigravityStartRequest struct {
	InitialPrompt     string                  `json:"initialPrompt,omitempty"`
	Items             []antigravityItem       `json:"items,omitempty"`
	ConfigOverrides   *antigravityOverrides   `json:"configOverrides,omitempty"`
	ProjectID         string                  `json:"projectId,omitempty"`
	AceVMID           string                  `json:"aceVmId,omitempty"`
	ClientMessageID   string                  `json:"clientMessageId,omitempty"`
	PermissionsConfig *antigravityPermissions `json:"permissionsConfig,omitempty"`
}

type antigravitySendRequest struct {
	CascadeID         string                  `json:"cascadeId"`
	MessageText       string                  `json:"messageText,omitempty"`
	Items             []antigravityItem       `json:"items,omitempty"`
	ConfigOverrides   *antigravityOverrides   `json:"configOverrides,omitempty"`
	ClientMessageID   string                  `json:"clientMessageId,omitempty"`
	PermissionsConfig *antigravityPermissions `json:"permissionsConfig,omitempty"`
}

type antigravityCancelRequest struct {
	CascadeID string `json:"cascadeId"`
	Reason    string `json:"reason,omitempty"`
}

type antigravityAce struct {
	ProjectID string `json:"projectId,omitempty"`
	VMID      string `json:"vmId,omitempty"`
	CascadeID string `json:"cascadeId,omitempty"`
}

type antigravityEnvironment struct {
	Environment struct {
		ConnectionState string `json:"connectionState"`
		Ace             struct {
			VMID      string `json:"vmId"`
			SetupStep string `json:"setupStep"`
		} `json:"ace"`
	} `json:"environment"`
}

type antigravityConversationConfig struct {
	InteractionID    string `json:"interactionId"`
	PermissionPreset string `json:"permissionPreset,omitempty"`
	CliSettings      *struct {
		AgentMode string `json:"agentMode,omitempty"`
	} `json:"cliSettings,omitempty"`
}

type antigravityProject struct {
	ProjectID          string           `json:"projectId"`
	Title              string           `json:"title"`
	UpdateTimeMicros   string           `json:"updateTimeMicros"`
	Archived           bool             `json:"archived"`
	Resources          []map[string]any `json:"resources"`
	PermissionSettings struct {
		PermissionPreset string `json:"permissionPreset"`
	} `json:"permissionSettings"`
}

type antigravityModel struct {
	Model       string `json:"model"`
	DisplayName string `json:"displayName"`
	IsDefault   bool   `json:"isDefault"`
	ModelID     string `json:"modelId"`
	QuotaInfo   *struct {
		RemainingFraction float64 `json:"remainingFraction"`
		ResetTime         string  `json:"resetTime"`
	} `json:"quotaInfo"`
}

type antigravityConversation struct {
	ConversationID string `json:"conversationId"`
	Update         struct {
		Status    string `json:"status"`
		FullyIdle bool   `json:"fullyIdle"`
		Main      struct {
			StepsUpdate struct {
				Indices []int            `json:"indices"`
				Steps   []map[string]any `json:"steps"`
			} `json:"stepsUpdate"`
			Metadata struct {
				ProjectID string `json:"projectId"`
			} `json:"metadata"`
			LastStepError map[string]any `json:"lastStepError"`
		} `json:"mainTrajectoryUpdate"`
	} `json:"update"`
	NextPageToken    string `json:"nextPageToken"`
	PinnedModel      string `json:"pinnedModel"`
	ModelDisplayName string `json:"modelDisplayName"`

	steps []map[string]any
}

type antigravityConversationList struct {
	Conversations []struct {
		TrajectoryID      string `json:"trajectoryId"`
		Status            string `json:"status"`
		CreatedTime       string `json:"createdTime"`
		LastModifiedTime  string `json:"lastModifiedTime"`
		LastUserInputTime string `json:"lastUserInputTime"`
		Annotations       struct {
			Title string `json:"title"`
		} `json:"annotations"`
		TrajectoryMetadata struct {
			ProjectID string `json:"projectId"`
		} `json:"trajectoryMetadata"`
	} `json:"conversations"`
	NextPageToken string `json:"nextPageToken"`
}

func (b *antigravityBackend) pin(ctx context.Context, args map[string]any) (context.Context, int64, error) {
	ctx, id, err := b.login.pin(ctx, args)
	if err != nil {
		return ctx, 0, fmt.Errorf("%s: %w", antigravityKind, err)
	}
	return ctx, id, nil
}

// turnOptions reads mode and permission_preset from spawn options over the machine defaults.
func (b *antigravityBackend) turnOptions(args map[string]any) (mode, preset string, err error) {
	if mode, err = antigravityModeOption(cloudString(args, "mode")); err != nil {
		return "", "", err
	}
	if preset, err = antigravityPresetOption(cloudString(args, "permission_preset")); err != nil {
		return "", "", err
	}
	return firstNonEmpty(mode, b.mode), firstNonEmpty(preset, b.preset), nil
}

func (b *antigravityBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("prompt is required")
	}
	args := spec.Options
	mode, preset, err := b.turnOptions(args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx, credID, err := b.pin(ctx, args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	project, err := b.resolveProject(ctx, args, spec.Title)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	model, err := b.resolveModel(ctx, spec.Model, spec.Thinking)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	r := &agentRun{Model: model.ModelID, CredentialID: credID}
	r.setRef("project_id", project.ProjectID)
	r.setRef("project", project.Title)
	r.setRef("_model", model.Model)
	if err := b.settle(ctx, r, mode, preset, project.PermissionSettings.PermissionPreset); err != nil {
		return nil, backendSnapshot{}, err
	}
	r.setRef("_configure", antigravityConfigMask(mode, preset))
	r.setRef("_pending", spec.Prompt)
	r.setRef("_pending_kind", "start")
	r.sent()
	if err := b.advance(ctx, r); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(antigravityKind)
}

func (b *antigravityBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("prompt is required")
	}
	args := spec.Options
	for _, key := range []string{"project", "new_project"} {
		if _, ok := cloudOption(args, key); ok {
			return nil, backendSnapshot{}, fmt.Errorf("%s: option %s does not apply when continuing a conversation", antigravityKind, key)
		}
	}
	mode, preset, err := b.turnOptions(args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx, credID, err := b.pin(ctx, args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	id, err := b.conversationID(ctx, sessionID)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	conv, err := b.conversation(ctx, id)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	model, err := b.resolveModel(ctx, firstNonEmpty(spec.Model, conv.PinnedModel), spec.Thinking)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	r := &agentRun{ID: id, Model: model.ModelID, CredentialID: credID, Offset: antigravitySettledPrefix(conv.steps)}
	r.setRef("project_id", conv.Update.Main.Metadata.ProjectID)
	r.setRef("_model", model.Model)
	if err := b.settle(ctx, r, mode, preset, ""); err != nil {
		return nil, backendSnapshot{}, err
	}
	if mask := antigravityConfigMask(mode, preset); mask != "" {
		r.setRef("_configure", mask)
		b.configure(ctx, r)
	}
	r.setRef("_pending", spec.Prompt)
	r.setRef("_pending_kind", "send")
	r.sent()
	if err := b.advance(ctx, r); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(antigravityKind)
}

func antigravityConfigMask(mode, preset string) string {
	var mask []string
	if preset != "" {
		mask = append(mask, "permissionPreset")
	}
	if mode != "" {
		mask = append(mask, "cliSettings")
	}
	return strings.Join(mask, ",")
}

// settle fixes the job's agent mode and permission preset: the job's own, else the
// project's preset, else the account's remote settings, as agy resolves them.
func (b *antigravityBackend) settle(ctx context.Context, r *agentRun, mode, preset, projectPreset string) error {
	if mode == "" || preset == "" {
		var s struct {
			Global struct {
				PermissionPreset string `json:"permissionPreset"`
				CliSettings      struct {
					AgentMode string `json:"agentMode"`
				} `json:"cliSettings"`
			} `json:"global"`
		}
		if err := b.client.do(ctx, http.MethodGet, "/remote:getPermissionSettings", nil, nil, &s); err != nil {
			return err
		}
		mode = firstNonEmpty(mode, s.Global.CliSettings.AgentMode)
		preset = firstNonEmpty(preset, projectPreset, s.Global.PermissionPreset)
	}
	if antigravityModeNames[mode] == "" {
		mode = antigravityModeDefault
	}
	if preset == "" || strings.HasSuffix(preset, "_UNSPECIFIED") {
		preset = antigravityPresetTurbo
	}
	r.setRef("_mode", mode)
	r.setRef("mode", antigravityModeNames[mode])
	r.setRef("_preset", preset)
	r.setRef("permission_preset", firstNonEmpty(antigravityPresetNames[preset], strings.ToLower(strings.TrimPrefix(preset, "AGENT_PERMISSION_PRESET_"))))
	return nil
}

// resolveProject picks the job's project: new_project creates one, project names one by ID
// or title, and without either the machine's default project (or "Supervisor (<host>)",
// created on first use like agy's "CLI Project (<host>)") is used.
func (b *antigravityBackend) resolveProject(ctx context.Context, args map[string]any, title string) (antigravityProject, error) {
	name := cloudString(args, "project")
	if v, ok := cloudOption(args, "new_project"); ok {
		if name != "" {
			return antigravityProject{}, errors.New("set project or new_project, not both")
		}
		switch t := v.(type) {
		case bool:
			if t {
				return b.createProject(ctx, firstNonEmpty(title, "Supervisor job"))
			}
		case string:
			if s := strings.TrimSpace(t); s != "" {
				return b.createProject(ctx, s)
			}
		default:
			return antigravityProject{}, errors.New("new_project must be true or a project title")
		}
	}
	explicit := firstNonEmpty(name, b.project)
	want := explicit
	if want == "" {
		host, _ := os.Hostname()
		want = "Supervisor (" + firstNonEmpty(host, "hub") + ")"
	}
	projects, err := b.projects(ctx)
	if err != nil {
		return antigravityProject{}, err
	}
	var hits []antigravityProject
	for _, p := range projects {
		if p.ProjectID == want {
			return p, nil
		}
		if strings.EqualFold(p.Title, want) && !p.Archived {
			hits = append(hits, p)
		}
	}
	switch {
	case len(hits) == 1:
		return hits[0], nil
	case len(hits) > 1:
		ids := make([]string, len(hits))
		for i, p := range hits {
			ids[i] = p.ProjectID
		}
		return antigravityProject{}, fmt.Errorf("%s: %d projects are titled %q; set project to one ID (%s)", antigravityKind, len(hits), want, strings.Join(ids, ", "))
	case explicit != "":
		return antigravityProject{}, fmt.Errorf("%s: no project %q; the projects inventory lists them, or set new_project", antigravityKind, explicit)
	}
	return b.createProject(ctx, want)
}

func (b *antigravityBackend) projects(ctx context.Context) ([]antigravityProject, error) {
	var out struct {
		Projects []antigravityProject `json:"projects"`
	}
	err := b.client.do(ctx, http.MethodGet, "/remote:listProjects", nil, nil, &out)
	return out.Projects, err
}

func (b *antigravityBackend) createProject(ctx context.Context, title string) (antigravityProject, error) {
	req := struct {
		Project struct {
			Title string `json:"title"`
		} `json:"project"`
		ProjectID string `json:"projectId"`
	}{ProjectID: antigravityNewID()}
	req.Project.Title = title
	var out struct {
		Project antigravityProject `json:"project"`
	}
	if err := b.client.do(ctx, http.MethodPost, "/remote:createProject", nil, req, &out); err != nil {
		return antigravityProject{}, err
	}
	if out.Project.ProjectID == "" {
		out.Project.ProjectID, out.Project.Title = req.ProjectID, title
	}
	return out.Project, nil
}

func (b *antigravityBackend) models(ctx context.Context) ([]antigravityModel, error) {
	var out struct {
		Models []antigravityModel `json:"models"`
	}
	err := b.client.do(ctx, http.MethodGet, "/remote:listAvailableModels", nil, nil, &out)
	return out.Models, err
}

// resolveModel maps the job model (model ID, model enum, or display name; "" or "default"
// for the account default) to the account's model list. A thinking level picks the
// matching variant, so model "gemini-helium" with thinking "low" runs gemini-helium-low.
func (b *antigravityBackend) resolveModel(ctx context.Context, want, thinking string) (antigravityModel, error) {
	models, err := b.models(ctx)
	if err != nil {
		return antigravityModel{}, err
	}
	if len(models) == 0 {
		return antigravityModel{}, fmt.Errorf("%s: the account offers no remote agent models", antigravityKind)
	}
	want = strings.TrimPrefix(strings.TrimSpace(want), antigravityKind+"/")
	if want == "" || want == "default" {
		for _, m := range models {
			if m.IsDefault {
				return m, nil
			}
		}
		return models[0], nil
	}
	candidates := []string{want}
	if t := strings.ToLower(strings.TrimSpace(thinking)); t != "" {
		candidates = append([]string{want + "-" + t}, candidates...)
	}
	for _, c := range candidates {
		for _, m := range models {
			if strings.EqualFold(m.ModelID, c) || m.Model == c || strings.EqualFold(m.DisplayName, c) {
				return m, nil
			}
		}
	}
	ids := make([]string, len(models))
	for i, m := range models {
		ids[i] = m.ModelID
	}
	return antigravityModel{}, fmt.Errorf("%s: unknown model %q (available: %s)", antigravityKind, want, strings.Join(ids, ", "))
}

// advance sends the job's pending message once its environment is connected, the state
// agy waits for before startCascade; until then the job reports the environment start.
func (b *antigravityBackend) advance(ctx context.Context, r *agentRun) error {
	text := r.ref("_pending")
	if text == "" {
		return nil
	}
	send := r.ref("_pending_kind") == "send"
	ace := antigravityAce{ProjectID: r.ref("project_id"), VMID: r.ref("_vm")}
	if send {
		ace = antigravityAce{CascadeID: r.ID}
	}
	var env antigravityEnvironment
	if err := b.client.do(ctx, http.MethodPost, "/remote:ensureEnvironment", nil, struct {
		Ace antigravityAce `json:"ace"`
	}{ace}, &env); err != nil {
		return err
	}
	r.setRef("_vm", env.Environment.Ace.VMID)
	if state := env.Environment.ConnectionState; state != "CONNECTED" {
		detail := "starting environment"
		if step := env.Environment.Ace.SetupStep; step != "" {
			detail += " (" + strings.ToLower(strings.ReplaceAll(step, "_", " ")) + ")"
		}
		r.observe("running", detail)
		return nil
	}
	if send {
		return b.send(ctx, r, text)
	}
	return b.start(ctx, r, text)
}

func (b *antigravityBackend) start(ctx context.Context, r *agentRun, text string) error {
	msg, items, perms, err := b.compose(ctx, r, text)
	if err != nil {
		return err
	}
	id := antigravityNewID()
	req := antigravityStartRequest{InitialPrompt: msg, Items: items, ConfigOverrides: &antigravityOverrides{Model: r.ref("_model")},
		ProjectID: r.ref("project_id"), AceVMID: r.ref("_vm"), ClientMessageID: id, PermissionsConfig: perms}
	var out struct {
		CascadeID string `json:"cascadeId"`
	}
	if err := b.client.do(ctx, http.MethodPost, "/remote:startCascade", nil, req, &out); err != nil {
		return err
	}
	if out.CascadeID == "" {
		return fmt.Errorf("%s: startCascade returned no conversation ID", antigravityKind)
	}
	r.ID = out.CascadeID
	b.accepted(r, id)
	if r.ref("_configure") != "" {
		b.configure(ctx, r)
	}
	return nil
}

func (b *antigravityBackend) send(ctx context.Context, r *agentRun, text string) error {
	msg, items, perms, err := b.compose(ctx, r, text)
	if err != nil {
		return err
	}
	id := antigravityNewID()
	req := antigravitySendRequest{CascadeID: r.ID, MessageText: msg, Items: items, ConfigOverrides: &antigravityOverrides{Model: r.ref("_model")},
		ClientMessageID: id, PermissionsConfig: perms}
	if err := b.client.do(ctx, http.MethodPost, "/remote:sendUserCascadeMessage", nil, req, nil); err != nil {
		return err
	}
	b.accepted(r, id)
	return nil
}

func (b *antigravityBackend) accepted(r *agentRun, messageID string) {
	r.setRef("_turn", messageID)
	for _, k := range []string{"_pending", "_pending_kind", "pending_interaction"} {
		delete(r.Refs, k)
	}
	r.Canceled = false
	r.sent()
}

// compose builds a message the way agy does for the job's agent mode: plan mode prefixes
// the /plan command with its server-side text and asks before file edits; the default mode
// asks before file edits unless the preset always proceeds; accept-edits sends the text.
func (b *antigravityBackend) compose(ctx context.Context, r *agentRun, text string) (string, []antigravityItem, *antigravityPermissions, error) {
	mode := r.ref("_mode")
	var perms *antigravityPermissions
	if mode == antigravityModePlan || (mode != antigravityModeAccept && r.ref("_preset") != antigravityPresetTurbo) {
		perms = &antigravityPermissions{Ask: []string{"write_file(.)"}}
	}
	if mode != antigravityModePlan {
		return text, nil, perms, nil
	}
	var q url.Values
	if r.ID != "" {
		q = url.Values{"conversationId": {r.ID}}
	}
	var out struct {
		Commands []struct {
			Info antigravitySlashInfo `json:"info"`
		} `json:"commands"`
	}
	if err := b.client.do(ctx, http.MethodGet, "/remote:listSlashCommands", q, nil, &out); err != nil {
		return "", nil, nil, err
	}
	for _, c := range out.Commands {
		if c.Info.Name == "plan" {
			slash := &antigravityItemBody{SlashCommand: &struct {
				Info antigravitySlashInfo `json:"info"`
			}{c.Info}}
			return "/plan " + text, []antigravityItem{{Item: slash}, {Text: " " + text}}, perms, nil
		}
	}
	return "", nil, nil, fmt.Errorf("%s: the account offers no /plan command for plan mode", antigravityKind)
}

// configure stores the job's explicit mode and preset on its conversation, as agy's
// /config does; a failure is retried on the next poll.
func (b *antigravityBackend) configure(ctx context.Context, r *agentRun) {
	mask := r.ref("_configure")
	cfg := antigravityConversationConfig{InteractionID: r.ID}
	if strings.Contains(mask, "permissionPreset") {
		cfg.PermissionPreset = r.ref("_preset")
	}
	if strings.Contains(mask, "cliSettings") {
		cfg.CliSettings = &struct {
			AgentMode string `json:"agentMode,omitempty"`
		}{r.ref("_mode")}
	}
	req := struct {
		Config     antigravityConversationConfig `json:"config"`
		UpdateMask string                        `json:"updateMask"`
	}{cfg, mask}
	if b.client.do(ctx, http.MethodPost, "/remote:upsertConversationConfig", nil, req, nil) == nil {
		delete(r.Refs, "_configure")
	}
}

func decodeAntigravityRun(state json.RawMessage) (*agentRun, error) {
	var r agentRun
	if err := json.Unmarshal(state, &r); err != nil || (r.ID == "" && r.ref("_pending") == "" && !r.Canceled) {
		return nil, fmt.Errorf("%s: job state is unreadable", antigravityKind)
	}
	return &r, nil
}

func (b *antigravityBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAntigravityRun(state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	if err := b.advance(ctx, r); err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	if r.ID == "" || r.ref("_pending") != "" {
		raw, snap, err := r.encode(antigravityKind)
		return raw, snap, nil, err
	}
	if r.ref("_configure") != "" {
		b.configure(ctx, r)
	}
	conv, err := b.conversation(ctx, r.ID)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	events := antigravityEvents(r, conv.steps)
	antigravityObserve(r, conv)
	raw, snap, err := r.encode(antigravityKind)
	return raw, snap, events, err
}

func (b *antigravityBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAntigravityRun(state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if strings.TrimSpace(message) == "" {
		return nil, backendSnapshot{}, errors.New("message is empty")
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	if pending := r.ref("_pending"); pending != "" {
		r.setRef("_pending", pending+"\n\n"+message)
		return r.encode(antigravityKind)
	}
	if r.ID == "" {
		return nil, backendSnapshot{}, fmt.Errorf("%s: the job was canceled before its conversation started", antigravityKind)
	}
	if err := b.send(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(antigravityKind)
}

func (b *antigravityBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAntigravityRun(state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	if r.ID != "" && r.ref("_pending") == "" {
		conv, err := b.conversation(ctx, r.ID)
		if err != nil {
			return nil, backendSnapshot{}, nil, err
		}
		antigravityObserve(r, conv)
	}
	extras := map[string]any{"conversation_id": r.ID, "project_id": r.ref("project_id")}
	raw, snap, err := r.encode(antigravityKind)
	return raw, snap, extras, err
}

func (b *antigravityBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAntigravityRun(state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	ctx = withOmpLogin(ctx, r.CredentialID)
	if r.ref("_pending") != "" {
		delete(r.Refs, "_pending")
		delete(r.Refs, "_pending_kind")
	} else if r.ID != "" && (r.Status == "running" || r.Status == "") {
		err := b.client.do(ctx, http.MethodPost, "/remote:cancelCascade", nil, antigravityCancelRequest{CascadeID: r.ID, Reason: antigravityCancelReason}, nil)
		if err != nil && !cloudStatusIs(err, http.StatusNotFound) {
			return nil, backendSnapshot{}, err
		}
	}
	r.Canceled = true
	r.AwaitTurn = false
	r.observe("canceled", "canceled")
	return r.encode(antigravityKind)
}

// conversationID accepts the full conversation ID or the bare UUID agy prints
// (`agy --remote-agent --conversation=<uuid>`).
func (b *antigravityBackend) conversationID(ctx context.Context, id string) (string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", errors.New("session id (a conversation ID) is required")
	}
	if strings.Contains(id, "/") {
		return id, nil
	}
	token := ""
	for range 25 {
		list, err := b.conversations(ctx, antigravityListPage, token)
		if err != nil {
			return "", err
		}
		for _, c := range list.Conversations {
			if strings.HasSuffix(c.TrajectoryID, "/"+id) {
				return c.TrajectoryID, nil
			}
		}
		if list.NextPageToken == "" || list.NextPageToken == token {
			break
		}
		token = list.NextPageToken
	}
	return "", fmt.Errorf("%s: no conversation %q", antigravityKind, id)
}

func (b *antigravityBackend) conversations(ctx context.Context, size int, token string) (antigravityConversationList, error) {
	q := url.Values{"pageSize": {strconv.Itoa(size)}}
	if token != "" {
		q.Set("pageToken", token)
	}
	var out antigravityConversationList
	err := b.client.do(ctx, http.MethodGet, "/remote:listConversations", q, nil, &out)
	return out, err
}

// conversation reads the whole trajectory with agy's full verbosity, following page tokens.
func (b *antigravityBackend) conversation(ctx context.Context, id string) (*antigravityConversation, error) {
	var first *antigravityConversation
	byIndex := map[int]map[string]any{}
	maxIndex := -1
	token := ""
	for range 50 {
		q := url.Values{"conversationId": {id}, "pageSize": {antigravityConversationPage}, "trajectoryVerbosity": {antigravityVerbosity}}
		if token != "" {
			q.Set("pageToken", token)
		}
		var cur antigravityConversation
		if err := b.client.do(ctx, http.MethodGet, "/remote:getConversation", q, nil, &cur); err != nil {
			return nil, err
		}
		su := cur.Update.Main.StepsUpdate
		for i, s := range su.Steps {
			idx := i
			if i < len(su.Indices) {
				idx = su.Indices[i]
			}
			byIndex[idx] = s
			if idx > maxIndex {
				maxIndex = idx
			}
		}
		if first == nil {
			c := cur
			first = &c
		}
		if cur.NextPageToken == "" || cur.NextPageToken == token {
			break
		}
		token = cur.NextPageToken
	}
	first.steps = make([]map[string]any, maxIndex+1)
	for i, s := range byIndex {
		first.steps[i] = s
	}
	return first, nil
}

func antigravityStepSettled(status string) bool {
	switch strings.TrimPrefix(status, "CORTEX_STEP_STATUS_") {
	case "DONE", "ERROR", "CANCELED", "INTERRUPTED", "CLEARED", "INVALID":
		return true
	}
	return false
}

func antigravitySettledPrefix(steps []map[string]any) int {
	for i, s := range steps {
		if s == nil || !antigravityStepSettled(stringField(s, "status")) {
			return i
		}
	}
	return len(steps)
}

// antigravityEvents turns settled steps into transcript entries once each: steps before
// r.Offset are all emitted, later ones are keyed by conversation and step index.
func antigravityEvents(r *agentRun, steps []map[string]any) []backendEvent {
	var out []backendEvent
	contiguous := true
	for i := r.Offset; i < len(steps); i++ {
		s := steps[i]
		if s == nil || !antigravityStepSettled(stringField(s, "status")) {
			contiguous = false
			continue
		}
		key := r.ID + "#" + strconv.Itoa(i)
		if r.fresh(key) {
			if role, text := antigravityStepText(s); text != "" {
				meta, _ := s["metadata"].(map[string]any)
				out = append(out, backendEvent{ID: key, Role: role, Text: text, Time: eventTimeOrNow(firstNonEmpty(stringField(meta, "completedAt"), stringField(meta, "createdAt")))})
			}
		}
		if contiguous {
			r.Offset = i + 1
		}
	}
	return out
}

func antigravityStepText(s map[string]any) (string, string) {
	sub := func(key string) map[string]any {
		m, _ := s[key].(map[string]any)
		return m
	}
	typ := strings.TrimPrefix(stringField(s, "type"), "CORTEX_STEP_TYPE_")
	role, text := "assistant", ""
	errText := antigravityErrorText(sub("error"))
	switch typ {
	case "USER_INPUT":
		role = "user"
		in := sub("userInput")
		text = stringField(in, "userResponse")
		if text == "" {
			text = textBlocks(in["items"])
		}
	case "PLANNER_RESPONSE":
		text = stringField(sub("plannerResponse"), "response")
	case "RUN_COMMAND":
		rc := sub("runCommand")
		text = "Ran: " + boundedMetadata(firstNonEmpty(stringField(rc, "commandLine"), stringField(rc, "proposedCommandLine"), stringField(rc, "command")), 1000)
	case "CODE_ACTION":
		text = strings.TrimSpace("Edited files: " + boundedMetadata(stringField(sub("codeAction"), "description"), 500))
	case "VIEW_FILE":
		text = "Viewed " + stringField(sub("viewFile"), "absolutePathUri")
	default:
		meta := sub("metadata")
		if stringField(meta, "source") != "CORTEX_STEP_SOURCE_MODEL" && errText == "" {
			return "", ""
		}
		text = "Step: " + strings.ToLower(typ)
	}
	if errText != "" {
		text = strings.TrimSpace(text + "\nError: " + errText)
	}
	return role, strings.TrimSpace(text)
}

func antigravityErrorText(e map[string]any) string {
	if len(e) == 0 {
		return ""
	}
	if benign, _ := e["isBenign"].(bool); benign {
		return ""
	}
	return boundedMetadata(firstNonEmpty(stringField(e, "userErrorMessage"), stringField(e, "shortError"), stringField(e, "modelErrorMessage"), stringField(e, "fullError")), 500)
}

// antigravityInteraction names a step that waits for the user: the requested interaction
// kind and the step type, e.g. "permission (run_command)".
func antigravityInteraction(s map[string]any) string {
	kind := "input"
	if req, ok := s["requestedInteraction"].(map[string]any); ok && len(req) > 0 {
		keys := make([]string, 0, len(req))
		for k := range req {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		kind = keys[0]
	}
	return kind + " (" + strings.ToLower(strings.TrimPrefix(stringField(s, "type"), "CORTEX_STEP_TYPE_")) + ")"
}

// antigravityObserve maps the conversation onto the job. A turn is the trajectory after the
// user step carrying the job's last client message ID; it ends when the conversation goes
// idle (done, error, or canceled) or a step waits for the user, which the Supervisor cannot
// answer: the job then ends as done with the prompt named, and a steer continues it.
func antigravityObserve(r *agentRun, conv *antigravityConversation) {
	up := conv.Update
	status := strings.TrimPrefix(up.Status, "CASCADE_RUN_STATUS_")
	r.State = strings.ToLower(status)
	var tokens float64
	for _, s := range conv.steps {
		meta, _ := s["metadata"].(map[string]any)
		usage, _ := meta["modelUsage"].(map[string]any)
		in, _ := numberField(usage, "inputTokens")
		out, _ := numberField(usage, "outputTokens")
		tokens += in + out
	}
	if tokens > 0 {
		r.Usage = &backendUsage{Unit: "tokens", Used: tokens}
	}
	turn := -1
	if want := r.ref("_turn"); want != "" {
		for i := len(conv.steps) - 1; i >= 0; i-- {
			if in, ok := conv.steps[i]["userInput"].(map[string]any); ok && stringField(in, "clientMessageId") == want {
				turn = i
				break
			}
		}
	}
	if turn < 0 {
		r.observe("running", "queued")
		return
	}
	var text string
	var waiting []string
	for _, s := range conv.steps[turn+1:] {
		if s == nil {
			continue
		}
		if pr, ok := s["plannerResponse"].(map[string]any); ok {
			if t := strings.TrimSpace(stringField(pr, "response")); t != "" {
				text = t
			}
		}
		if stringField(s, "status") == "CORTEX_STEP_STATUS_WAITING" {
			waiting = append(waiting, antigravityInteraction(s))
		}
	}
	switch {
	case len(waiting) > 0:
		r.setRef("pending_interaction", strings.Join(waiting, ", "))
		r.Report, r.AwaitTurn = text, false
		r.observe("done", "waiting for user: "+strings.Join(waiting, ", ")+"; steer a message to continue")
	case status == "RUNNING" || status == "BUSY" || status == "CANCELING":
		delete(r.Refs, "pending_interaction")
		r.observe("running", r.State)
	case len(conv.steps) == turn+1 && !up.FullyIdle:
		r.observe("running", "queued")
	default:
		delete(r.Refs, "pending_interaction")
		r.Report, r.AwaitTurn = text, false
		if msg := antigravityErrorText(up.Main.LastStepError); msg != "" && !r.Canceled {
			r.observe("error", msg)
			return
		}
		r.observe("done", "idle")
	}
}

func (b *antigravityBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	if what == "accounts" && b.usesOmpLogin() {
		return b.login.accounts(ctx)
	}
	ctx, _, err := b.pin(ctx, args)
	if err != nil {
		return nil, err
	}
	limit := cloudLimit(args, antigravityListPage, 100)
	query := getStringArg(args, "query", "")
	switch what {
	case "projects":
		projects, err := b.projects(ctx)
		if err != nil {
			return nil, err
		}
		items := make([]map[string]any, 0, len(projects))
		for _, p := range projects {
			item := map[string]any{"project_id": p.ProjectID, "title": p.Title, "archived": p.Archived, "resources": len(p.Resources)}
			if us, err := strconv.ParseInt(p.UpdateTimeMicros, 10, 64); err == nil && us > 0 {
				item["updated"] = time.UnixMicro(us).UTC().Format(time.RFC3339)
			}
			if p.PermissionSettings.PermissionPreset != "" {
				item["permission_preset"] = firstNonEmpty(antigravityPresetNames[p.PermissionSettings.PermissionPreset], p.PermissionSettings.PermissionPreset)
			}
			items = append(items, item)
		}
		return map[string]any{"projects": cloudFilter(items, query, limit)}, nil
	case "sessions":
		list, err := b.conversations(ctx, limit, getStringArg(args, "page_token", ""))
		if err != nil {
			return nil, err
		}
		project := cloudString(args, "project")
		items := make([]map[string]any, 0, len(list.Conversations))
		for _, c := range list.Conversations {
			if project != "" && c.TrajectoryMetadata.ProjectID != project {
				continue
			}
			items = append(items, map[string]any{"session_id": c.TrajectoryID, "title": c.Annotations.Title, "status": strings.ToLower(strings.TrimPrefix(c.Status, "CASCADE_RUN_STATUS_")),
				"project_id": c.TrajectoryMetadata.ProjectID, "created": c.CreatedTime, "updated": c.LastModifiedTime})
		}
		out := map[string]any{"sessions": cloudFilter(items, query, limit)}
		if list.NextPageToken != "" {
			out["next_page_token"] = list.NextPageToken
		}
		return out, nil
	case "session":
		id, err := b.conversationID(ctx, getStringArg(args, "session_id", ""))
		if err != nil {
			return nil, err
		}
		conv, err := b.conversation(ctx, id)
		if err != nil {
			return nil, err
		}
		var messages []map[string]any
		for i, s := range conv.steps {
			if s == nil {
				continue
			}
			if role, text := antigravityStepText(s); text != "" {
				messages = append(messages, map[string]any{"index": i, "role": role, "text": text, "status": strings.ToLower(strings.TrimPrefix(stringField(s, "status"), "CORTEX_STEP_STATUS_"))})
			}
		}
		if len(messages) > limit {
			messages = messages[len(messages)-limit:]
		}
		return map[string]any{"session_id": id, "status": strings.ToLower(strings.TrimPrefix(conv.Update.Status, "CASCADE_RUN_STATUS_")),
			"project_id": conv.Update.Main.Metadata.ProjectID, "model": conv.ModelDisplayName, "steps": len(conv.steps), "messages": messages}, nil
	case "models":
		models, err := b.models(ctx)
		if err != nil {
			return nil, err
		}
		items := make([]map[string]any, 0, len(models))
		for _, m := range models {
			item := map[string]any{"id": m.ModelID, "model": m.Model, "name": m.DisplayName, "default": m.IsDefault}
			if m.QuotaInfo != nil {
				item["remaining_fraction"] = m.QuotaInfo.RemainingFraction
				item["reset_time"] = m.QuotaInfo.ResetTime
			}
			items = append(items, item)
		}
		return map[string]any{"models": cloudFilter(items, query, limit)}, nil
	}
	return nil, fmt.Errorf("unknown %s inventory %q; use one of %s", antigravityKind, what, strings.Join(b.Inventories(), ", "))
}

// antigravityClient sends requests like agy: Go's default transport limited to HTTP/1.1
// with a larger idle pool, only User-Agent, Authorization and Content-Type set (Go adds
// Host, Content-Length and Accept-Encoding: gzip), and one connection pool per login.
type antigravityClient struct {
	baseURL     string
	token       func(ctx context.Context) (string, error)
	recover     func(ctx context.Context) error
	transport   *http.Transport
	timeout     time.Duration
	sleep       func(context.Context, time.Duration) error
	maxAttempts int
	maxWait     time.Duration

	mu    sync.Mutex
	pools map[[sha256.Size]byte]*antigravityPool
}

type antigravityPool struct {
	client   *http.Client
	lastUsed time.Time
}

func newAntigravityTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.ForceAttemptHTTP2 = false
	t.MaxIdleConnsPerHost = 100
	t.TLSClientConfig = &tls.Config{NextProtos: []string{"http/1.1"}}
	return t
}

func (c *antigravityClient) httpClient(authorization string) *http.Client {
	key := sha256.Sum256([]byte(authorization))
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pools == nil {
		c.pools = map[[sha256.Size]byte]*antigravityPool{}
	}
	for k, p := range c.pools {
		if k != key && now.Sub(p.lastUsed) > antigravityPoolIdle {
			p.client.CloseIdleConnections()
			delete(c.pools, k)
		}
	}
	p := c.pools[key]
	if p == nil {
		p = &antigravityPool{client: &http.Client{Transport: c.transport.Clone(), Timeout: c.timeout}}
		c.pools[key] = p
	}
	p.lastUsed = now
	return p.client
}

func (c *antigravityClient) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	target := c.baseURL + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	var payload []byte
	if body != nil {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(body); err != nil {
			return fmt.Errorf("%s: encode request: %w", antigravityKind, err)
		}
		payload = bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	}
	recovered := false
	for attempt := 1; ; attempt++ {
		token, err := c.token(ctx)
		if err != nil {
			return fmt.Errorf("%s: %w", antigravityKind, err)
		}
		var reader io.Reader
		if payload != nil {
			reader = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, target, reader)
		if err != nil {
			return err
		}
		authorization := "Bearer " + token
		req.Header.Set("User-Agent", antigravityUserAgent())
		req.Header.Set("Authorization", authorization)
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := c.httpClient(authorization).Do(req)
		if err != nil {
			if ctx.Err() != nil || method != http.MethodGet || attempt >= c.maxAttempts {
				return fmt.Errorf("%s: %s %s: %w", antigravityKind, method, path, err)
			}
			if werr := c.sleep(ctx, c.backoff(attempt, 0)); werr != nil {
				return werr
			}
			continue
		}
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, cloudMaxBody))
		resp.Body.Close()
		if rerr != nil {
			return fmt.Errorf("%s: %s %s: read response: %w", antigravityKind, method, path, rerr)
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if out != nil && len(bytes.TrimSpace(data)) > 0 {
				if err := json.Unmarshal(data, out); err != nil {
					return fmt.Errorf("%s: %s %s: decode response: %w", antigravityKind, method, path, err)
				}
			}
			return nil
		}
		if resp.StatusCode == http.StatusUnauthorized && c.recover != nil && !recovered {
			recovered = true
			if c.recover(ctx) == nil {
				attempt--
				continue
			}
		}
		retry := resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode >= 500 && method == http.MethodGet)
		if retry && attempt < c.maxAttempts {
			if werr := c.sleep(ctx, c.backoff(attempt, parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()))); werr != nil {
				return werr
			}
			continue
		}
		code, msg := parseCloudError(data)
		var g struct {
			Error struct {
				Status string `json:"status"`
			} `json:"error"`
		}
		if json.Unmarshal(data, &g) == nil && g.Error.Status != "" {
			code = g.Error.Status
		}
		if resp.StatusCode == http.StatusForbidden && strings.Contains(msg, "insufficient authentication scopes") {
			msg += " (the login lacks the https://www.googleapis.com/auth/aicode scope that agy requests for Remote Agents; sign in again with a client that requests it)"
		}
		return &cloudAPIError{Vendor: antigravityKind, Method: method, Path: path, Status: resp.StatusCode, Code: code, Message: msg}
	}
}

func (c *antigravityClient) backoff(attempt int, retryAfter time.Duration) time.Duration {
	wait := retryAfter
	if wait <= 0 {
		wait = time.Duration(1<<uint(attempt-1)) * time.Second
	}
	if c.maxWait > 0 && wait > c.maxWait {
		wait = c.maxWait
	}
	return wait
}
