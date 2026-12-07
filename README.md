# omp-supervisor

Durable job control plane for [omp](https://github.com/can1357/oh-my-pi) sessions. Spawn jobs on any machine, steer input into them, message finished jobs to continue their session, and let agents talk to each other. Jobs survive the session that started them.

## Install

```
omp plugin marketplace add Xytronix/omp-supervisor
omp plugin install omp-supervisor@omp-supervisor
```

## Single host

Nothing to configure. On the first interactive session the extension downloads the supervisor binary for your platform (linux, darwin or windows; amd64 or arm64), verifies it against the release `SHA256SUMS`, starts it on `127.0.0.1:18200` and writes `~/.omp/agent/supervisor-connection.json`. Later sessions reuse the running service and start it again if it is gone. `SUPERVISOR_BOOTSTRAP=0` disables bootstrap. Headless sessions (print, RPC, subagents) skip bootstrap and registration unless `SUPERVISOR_AGENT_FORCE=1`.

`/supervisor status` shows the mode (`hub-local` or `client`), URL, health, whether `/mcp` requires a token, the token source, the registered agent id, and how remote jobs are tracked.

## Multiple hosts: one hub, many clients

Run the service on one machine (the hub) and point every other omp at it.

On the hub, bind the service to a private address, ideally its Tailscale IP or another address only your machines can reach:

```
/supervisor hub 100.x.y.z
```

This saves the listen host, restarts the plugin-started service on it (a service the plugin did not start is left alone), updates the hub's own connection file, and prints the client setup. Restart omp on the hub afterwards. `/supervisor hub` with no argument goes back to loopback. `/supervisor hub` and `/supervisor target` are hub-admin commands: on a client of another hub they refuse and change nothing.

On each client, copy the hub's token file (`~/.omp/supervisor/registry-token` on the hub, printed by `/supervisor hub`) to a private file, then set two variables in your shell profile:

```sh
export SUPERVISOR_URL=http://100.x.y.z:18200
export SUPERVISOR_TOKEN="$(cat ~/.omp/supervisor/hub-token)"
```

```powershell
$env:SUPERVISOR_URL = "http://100.x.y.z:18200"
$env:SUPERVISOR_TOKEN = (Get-Content "$HOME/.omp/supervisor/hub-token" -Raw).Trim()
```

Environment variables are the supported client mechanism: they reach the plugin's MCP server entry (`${SUPERVISOR_URL}` and `${SUPERVISOR_TOKEN}` in `.mcp.json`), the `remote` tool and session registration. Putting `url` and `token` into `~/.omp/agent/supervisor-connection.json` instead also works today, because the extension exports them before omp connects MCP servers, but it relies on that load order. A client whose `SUPERVISOR_URL` is not its own local hub address never starts a local service.

Auth: with the default `SUPERVISOR_MCP_AUTH=auto`, `/mcp` requires `Authorization: Bearer <registry token>` whenever the service listens on a non-loopback address, and answers 401 otherwise. `/health` stays open. `required` and `off` force it either way. Treat the token like a password: anyone holding it can run jobs on every spawn target. Keep the hub on a private network; never bind `0.0.0.0` on a host with a public interface.

## Spawn targets

The hub runs jobs on other machines over ssh. On the hub:

```
/supervisor target add mac my-mac
/supervisor target add win my-windows-box --os windows
/supervisor target list
/supervisor target remove mac
```

`target add` checks key-based `ssh` (BatchMode), finds `node` on the target (Node 18 or newer, Windows included), copies the bundled `omp-rpc-host.mjs` to `~/.omp/agent/` (`%USERPROFILE%\.omp\agent\` on Windows), adds or replaces the entry in `~/.omp/supervisor/machines.json` (or `SUPERVISOR_REMOTE_MACHINES_FILE`), and confirms the Supervisor lists it. The target needs omp installed (`~/.local/bin/omp`, `%LOCALAPPDATA%\omp\omp.exe`, or `OMP_BIN`). Spawn there with `remote` op `spawn` and `machine` set to the name.

## Cloud agent backends (Devin)

A machine can be a vendor's cloud agent instead of an omp host. Jobs keep the usual contract: `remote spawn` returns a `sub_` id, `status`, `events`, `result`, `steer`/`message` and `cancel` work on it, completion delivery and `max_time` apply. The Supervisor polls the vendor and writes its transcript to the job's events log.

A backend states what it supports in `machines` (`capabilities.backend`: `steer`, `resume`, `cancel`, `events`). The Supervisor refuses `steer` and spawn with `sessionId` before calling a backend that lacks them; on a backend without `cancel`, `cancel` and deadlines only end tracking, the job's status says the vendor job keeps running (`vendor_cancel`), and `released` is false.

Devin (v3 API, `https://api.devin.ai`) is the first backend. Configure it with environment variables on the Supervisor host:

- `DEVIN_API_KEY`: a service user key (`cog_...`) or personal API key. This is the documented credential.
- `DEVIN_ORG_ID`: optional; looked up through `GET /v3/self` when unset.
- `DEVIN_DEFAULT_MODE` (`lite`, `normal`, `fast`, ...), `DEVIN_MAX_ACU_LIMIT` (ACU cap per session), `DEVIN_POLL_INTERVAL` (default `15s`), `DEVIN_API_URL`: optional.
- `DEVIN_SESSION_TOKEN` or `DEVIN_SESSION_TOKEN_FILE`: opt-in alternative for hosts that already hold a Devin CLI login token. It is sent as `devin-session-token$<token>`, an undocumented principal; prefer `DEVIN_API_KEY`. The file is re-read on every request so an external refresher can rotate it.

With a credential set, `devin` appears in `machines` without configuration. To rename it, set defaults, or serve several organizations, add entries to `machines.json`; `options` may name other environment variables, never the secrets themselves:

```json
{"devin-team": {"kind": "devin", "description": "Devin, team org", "options": {"api_key_env": "DEVIN_TEAM_KEY", "default_mode": "lite", "max_acu_limit": 5}}}
```

`model` selects the Devin mode. `options` on spawn carries `repos`, `playbook_id`, `child_playbook_id`, `knowledge_ids`, `secret_ids` (stored Devin secrets), `secret_env` (names of Supervisor host variables sent once as sensitive session secrets), `attachment_urls`, `session_links`, `tags`, `max_acu_limit`, `platform` (VM platform or outpost pool), `resumable`, `memory_enabled` and `structured_output_schema`. `sessionId` on spawn messages an existing Devin session instead of creating one.

Status maps Devin's state: `new`/`claimed`/`resuming` and `running` (working, waiting for approval) are `running`; waiting for the user or finished is `done`; `suspended` for inactivity is `done`, for quota or credit reasons `error`. `status` and `result` carry `status_detail`, `url`, `pull_requests` and `usage` (`{"unit":"acu","used":...,"limit":...}`); `result` adds attachments and structured output. Steering a `done` job sends a follow-up to the same session and the job runs again. `cancel` terminates the session and archives it; a job ended by its deadline is released the same way. Requests honour `Retry-After` on 429 and are spaced so polling never bursts; session creation is never retried after a server error, so a failure cannot start a second billed session.

`remote` op `machines` with `machine` set to a backend lists its modes and inventories; add `inventory` for one of `sessions`, `session` (with `sessionId` through op `session`), `playbooks`, `knowledge`, `secrets` (metadata only), `snapshots`, `blueprints` or `platform`.

### Cursor and Grok Build Cloud Agents (`cursor`, `grok-cloud`)

One backend serves both: Grok Build Cloud Agents is the Cursor Cloud Agents API (`https://api.cursor.com`, v1) with a Grok dashboard key. Set `CURSOR_API_KEY` (Cursor dashboard key) or `GROK_CLOUD_API_KEY` (key from grok.com/dashboard/api-keys); `_FILE` variants are re-read on every request, and `CURSOR_API_URL`/`GROK_CLOUD_API_URL`/`*_POLL_INTERVAL` are optional. A set key makes the machine appear without configuration. Machine options: `api_key_env`, `api_key_file`, `base_url`, `default_model`, `env_type` (`cloud`, `pool`, `machine`) with `env_name`, `poll_interval`.

Spawn creates an agent and its first run (`agentId` is derived from the job id, so a retried create cannot start a second agent). `model` is a model id from inventory `models`. Spawn options: `repos` (`url`, `url@ref` or `{url, startingRef, prUrl}`), `repo` with `ref`, `auto_create_pr`, `work_on_current_branch`, `skip_reviewer_request`, `mode` (`agent`, `plan`), `env_type`/`env_name`, `secret_env` (host variable names sent as `envVars`), `mcp_servers`, `model_params`. Steer sends `delivery: steer` into a running turn (a queued steer is adopted as the agent's next run) or a follow-up run after the run ended. Cancel stops the active run; the agent and its branch stay. Status maps run states: `CREATING`/`RUNNING`/`WAITING_FOR_BACKGROUND_WORK` are `running`, `FINISHED` is `done`, `ERROR`/`EXPIRED` are `error`, `CANCELLED` is `canceled`; `usage` is the agent's token total. Inventories: `sessions` (agents), `session`, `runs`, `models`, `repositories`, `environments`, `usage`, `artifacts`, `me`.

### More cloud agents (`jules`, `copilot`, `openhands`, `ona`, `warp`, `amp`, `codegen`, `kimi-agents`)

Each of these talks to the vendor's documented REST API with one key. A key in the environment makes the machine available under its kind without a `machines.json` entry; an entry may rename the variable (`api_key_env`), read it from a file (`api_key_file`, default `<VAR>_FILE`, re-read on every request), and set `base_url` and `poll_interval`. Keys never reach job state, status or logs.

| Kind | API | Key variable | Spawn | Steer | Cancel |
| --- | --- | --- | --- | --- | --- |
| `jules` | Google Jules API v1alpha (`jules.googleapis.com`, `X-Goog-Api-Key`) | `JULES_API_KEY` | `POST /sessions`; `source` (`sources/...`) or `repo`/`repos` resolved through the sources list, `branch`, `auto_create_pr`, `require_plan_approval` | `:sendMessage`; `approve` approves a pending plan | deletes the session |
| `copilot` | GitHub Copilot agent tasks API (`/agents/repos/{owner}/{repo}/tasks`) | `COPILOT_AGENT_TOKEN` (user token with Copilot) | `repo` (required), `base_ref`, `head_ref`, `create_pull_request` (default true), `custom_agent`; `model` | `@copilot` comment on the task's pull request | untrack (no stop route) |
| `openhands` | OpenHands Cloud V1 (`app.all-hands.dev/api/v1`) | `OPENHANDS_API_KEY` | `app-conversations` with `repo`, `branch` | `send-message` | pauses the sandbox |
| `ona` | Ona (Gitpod) Connect API `AgentService` (`app.ona.com/api`) | `ONA_API_KEY` | `StartAgent` + `SendToAgentExecution`; one of `project_id`, `environment_id`, `context_url`, `repo`; `mode` (`execution`, `planning`); machine `agent_id`, `project_id` | `SendToAgentExecution` | `StopAgentExecution` |
| `warp` | Warp Oz agent runs (`app.warp.dev/api/v1`) | `WARP_API_KEY` | `POST /agent/runs`; `environment_id`, `mode` (`normal`, `plan`, `orchestrate`), `skill`; machine `team_uid`, `environment_id` | `followups` | `cancel` |
| `amp` | Amp External API v2 threads (`ampcode.com/api/v2`) | `AMP_API_KEY` (personal token, threads write and contents read) | `POST /threads`; `project`, `agent_mode`, `orb_size`, `orb_provider`, `orb_sandbox`, `space_id`, `labels` | message with `steer` while working | untrack (personal tokens cannot stop threads) |
| `codegen` | Codegen API (`api.codegen.com`) | `CODEGEN_API_KEY` plus `CODEGEN_ORG_ID` | `agent/run`; `repo_id`, `agent_type` (`codegen`, `claude_code`); `model` | `agent/run/resume` | untrack (no stop route) |
| `kimi-agents` | Kimi Hosted Agents (`api.moonshot.ai/v1`, `kimi-api-version` header) | `KIMI_API_KEY` (Open Platform key) plus `KIMI_AGENT_ID`, `KIMI_ENVIRONMENT_ID` | `POST /sessions` + `user.message`; `repo` mounted with `branch`, `mount_path`, `github_token_env` | `user.message` | `user.interrupt` |

Each backend also reads `<PREFIX>_API_URL` and `<PREFIX>_POLL_INTERVAL` (prefix as in the key variable; `COPILOT_AGENT_` for copilot). A vendor state that waits for the user (idle thread, plan approval, waiting for input) is `done`; steer reopens it. Pull request links collected from the vendor are in `pull_requests`, and `result` adds vendor extras (Jules patch, OpenHands git changes, Ona outputs, Amp usage). Inventories: `jules` sessions, sources, activities; `copilot` sessions; `openhands` sessions, sandboxes; `ona` sessions; `warp` sessions, environments, models; `amp` sessions, projects; `codegen` sessions; `kimi-agents` sessions, agents, environments.

### Factory

Factory (`https://api.factory.ai`) runs a job as a headless Droid turn through the documented Execute API and follows it by polling the Sessions API; Factory has no public event stream. Configure it on the Supervisor host:

- `FACTORY_API_KEY`: a Factory API key from the Factory app (Settings, API keys). This is the documented credential.
- `FACTORY_API_KEY_FILE`: alternative; a file holding one token, re-read on every request so an external refresher can rotate it.
- `FACTORY_ORG_ID` (sub-organization for login tokens; API keys ignore it), `FACTORY_API_URL`, `FACTORY_POLL_INTERVAL` (default `5s`), `FACTORY_APPROVAL_POLICY`: optional.

With a credential set, `factory` appears in `machines` without configuration. Machine entries set defaults:

```json
{"factory": {"kind": "factory", "description": "Factory Droid", "options": {"environment": "droid-environment", "approval_policy": "read-only"}}}
```

Spawn `options` (spawn wins over the machine entry) choose the target, most specific first: `session` (a follow-up turn in an existing session; same as spawning with `sessionId`), `computer` (a new session on an existing Droid Computer, by id or name), or `environment` (a fresh computer from that Environment; without any of the three, the organization's default Environment). `model` is a Factory model id, optionally `model:effort`; `reasoning_effort` sets the effort explicitly; both apply only to a new session. `autonomy` (`off`, `low`, `medium`, `high`) is set on the session after it starts.

A fresh computer is deleted when its turn finishes or the job is canceled, unless spawn sets `keep: true`. Existing computers and sessions are never deleted. Cancel interrupts the running turn.

Droid asks for approval before tool uses it rates above its autonomy level. `approval_policy` decides how the Supervisor answers through the elicitation API:

- `read-only` (default): approve exec, MCP and script calls Droid rates `low` impact (its read-only tier) and sandbox reads once; deny edits, file creation, patches, missions, writes and higher-impact commands. AskUser questions are cancelled.
- `escalate`: approve read-only calls; leave the rest pending. `status` shows them under `pending_approvals` and the job's `status_detail` is `waiting_approval`; `steer` with `approve` or `deny` (optionally followed by a request id) answers them. Any other steer text is a follow-up turn.
- `deny`: deny everything. `approve`: approve every prompt once (never the persistent "always" options).

The elicitation API is enabled per Factory organization; where it is not, the job reports that once and prompts must be answered in the Factory app. `status` and `result` carry `factory_session_id`, `factory_computer_id`, `session_url`, whether a fresh computer was kept or deleted, and the session's `factoryCredits` as usage when Factory reports it. `remote` op `machines` with `machine` set to a Factory machine lists inventories `sessions`, `computers` and `environments`.

### Factory computers as ssh targets

A persistent Droid Computer can also be an ordinary spawn target that runs omp itself. Its sshd is reachable only through the Factory relay; the Supervisor binary carries a native relay client (`factory-tunnel`), so no `droid` CLI is needed at run time. The same `FACTORY_API_KEY` (or `_FILE`) must be set for the Supervisor service and for the session that runs `target add`.

1. Create the computer (Computers API; it pauses by itself when idle and resumes when ssh or a session reaches it): `supervisor-<os>-<arch> factory-computer create omp-factory [--environment <id|name>]`. The same command offers `list`, `get`, `resume`, `reboot` and `delete`.
2. Authorize a key once. The computer's daemon installs ssh keys only over its encrypted relay channel, which the Factory CLI speaks: `droid computer ssh omp-factory -- true` installs the CLI's key at `~/.factory/.ssh/id_ed25519`; use that key, or append your own public key to `~/.ssh/authorized_keys` on the computer in that session.
3. Register it: `/supervisor target add omp-factory factory-user@omp-factory --factory-computer omp-factory --ssh-option IdentityFile=~/.factory/.ssh/id_ed25519 --ssh-option HostKeyAlias=factory-omp-factory`. The machine entry stores `factoryComputer`, and every ssh call uses `ProxyCommand=<supervisor binary> factory-tunnel omp-factory`.
4. Install Node.js (present on the default Factory image) and omp on the computer, then spawn with `machine: omp-factory` as on any host.

Other relay or jump setups use `--proxy-command <command...>` (last on the line) instead of `--factory-computer`; `--ssh-option` accepts `User`, `Port`, `IdentityFile`, `IdentitiesOnly`, `HostKeyAlias`, `UserKnownHostsFile`, `StrictHostKeyChecking`, `HostName` and `ConnectTimeout`. A Factory computer bills compute while it runs; it pauses after idling.

## Self-hosted agent servers (ACP, grok agent, codex app-server)

A machine of kind `acp` runs an [Agent Client Protocol](https://agentclientprotocol.com) agent on one of your hosts and drives it over its stdio: `grok agent stdio`, `devin acp`, `droid exec --output-format acp`, `claude-agent-acp`, `codex-acp`, `gemini --acp`, or any other ACP agent. The Supervisor starts it locally, or over SSH when the entry has `sshHost`. Jobs keep the usual contract, cron runs included.

```json
{"build-grok": {"kind": "acp", "sshHost": "build-host", "home": "/home/me",
  "options": {"agent": "grok", "auth_method": "grok.com", "path": ["~/.local/bin"], "cwd": "~/work"}}}
```

Options: `agent` (`grok`, `devin`, `droid`, `claude`, `codex`, `gemini`) or `command` (argv) plus `args`; `path` (directories put in front of `PATH`); `env` (non-secret variables); `cwd` (default working directory, absolute or `~/` against `home`; a job's `cwd` wins); `model` (set through the agent's `model` config option); `mode`; `effort` (the `thought_level` option); `models` (selectors shown by `machines`); `auth_method` (called with `authenticate` before the first session); `permissions` (`allow`, the default, or `reject`); `mcp_servers`; `poll_interval` (default `2s`); `idle_timeout` (default `30m`).

Credentials: the agent uses its own login on its host. With `token_command` and `token_env` the Supervisor runs the command on its own host each time it starts the agent and passes the printed token (bare, or JSON with `access_token`) in that variable: in the environment locally, as the first stdin line over SSH, never on a command line. Nothing is stored.

The Supervisor advertises no file system or terminal capability, so the agent uses its own tools, and declines elicitations. Steering during a turn queues the message as the next prompt. The agent stays up between turns, so a steer after `done` continues the same session; `cancel`, the deadline or `idle_timeout` stops it, and a later steer (also after a Supervisor restart, which marks a running job `error`) starts it again and resumes the session with `session/resume` or `session/load`. `machines` with the machine lists `sessions` and `models` from the agent and `live` connections.

Kind `grok-agent` is `acp` with `grok agent stdio` as its command; set `auth_method: "grok.com"`, and either log grok in on the host or point `GROK_AUTH_PROVIDER_COMMAND` (in `env`) at a command that prints a token.

Kind `codex-app-server` drives `codex app-server` over its JSON-RPC v2 protocol (`codex app-server generate-json-schema`). A job is a thread: prompts are `turn/start`, steering during a turn is `turn/steer`, cancel is `turn/interrupt`, release is `thread/unsubscribe`. Options: `approval_policy` (default `never`), `sandbox` (default `workspace-write`), `effort`, `approvals` (`decline`, the default, or `accept` for approval requests the policy still raises), and `login` (`api_key` or `chatgpt_tokens` with `token_command`, so the server runs on a credential minted per launch; refresh requests run the command again). Without `login` it uses the Codex login of its host.

Spawn `thinking` (or a `model:level` suffix) sets the effort: `turn/start` effort for codex, the `thought_level` option for ACP agents that offer one (otherwise status shows `effort_note`). It overrides the machine `effort`.

## Access policy

Without a policy every caller may do everything. Two files on the hub host add rules; both are re-read on every call, and one that exists but does not parse refuses every tool until it is fixed.

**Callers.** `policy.json` (`SUPERVISOR_POLICY_FILE`, default `~/.omp/supervisor/policy.json`) names callers. A caller proves its name with a secret caller token; the file stores only its SHA-256 (`printf %s "$TOKEN" | sha256sum`). Clients send the token as `X-Supervisor-Caller-Token` (set `SUPERVISOR_CALLER_TOKEN`, or `caller_token` in `~/.omp/agent/supervisor-connection.json`; the plugin's `.mcp.json` forwards it too), or as the `Authorization` bearer, so listing the hash of a registry enrollment token makes the clients that use it that caller. Without a recognized token a call is `anonymous`. With MCP auth required, a configured caller token also passes the bearer gate. Behind an MCP gateway, forward the header from the caller (it is the token that identifies, not the hop). Identity is possession of a token: keep caller tokens as private as the enrollment token.

```json
{
  "callers": {
    "ops": {"token_sha256": ["<sha256 of the ops token>"]},
    "ci": {
      "token_sha256": ["<sha256>"],
      "machines": ["build-box", "cursor"],
      "models": {"cursor": ["composer-2"], "*": ["@task", "anthropic/*"]},
      "ops": ["spawn", "status", "result", "events", "jobs", "machines", "models"],
      "tools": ["read", "grep", "glob", "find", "lsp"],
      "options": ["repo", "repos", "branch"]
    }
  },
  "anonymous": {"ops": ["machines", "status", "result"]}
}
```

A `machines.json` entry (an omp host, an agent backend, or the hub's own id with only `policy`) adds the machine's rules:

```json
{"cursor": {"kind": "cursor", "policy": {"callers": ["ops", "ci"], "models": ["composer-2"], "options": ["repo", "branch"]}}}
```

| Rule | Where | Effect |
| --- | --- | --- |
| launch on a machine | `policy.callers` (names, `*` any named caller, `anonymous`) and the caller's `machines` (ids or `*` globs) | both must allow it. `machines` lists only the machines the caller may launch on; inventory and `models` elsewhere are refused |
| models | machine `policy.models`, caller `models[<machine>]` (else `models["*"]`) | every list that applies must match: `@role` entries allow the role as the destination configures it; `provider/model` globs match the concrete model behind any route prefix. A role the destination does not resolve runs under the model guard, which stops the job when a model outside the globs answers. Explicit `fallback` entries must match too |
| Supervisor tools | the caller's `ops` (tool names, `spawn` for `run`, `cron:<action>`) | `tools/list` hides the rest and calls to them are refused |
| job tools | machine `policy.tools`, caller `tools` | a cap: a requested `tools` list must stay inside every cap, and a job without one gets their intersection as `omp --tools` |
| backend options | machine `policy.options`, caller `options` | allowlists of spawn option keys (leave out `secret_env` so no caller ships hub host variables to a vendor) |

Omitted fields do not restrict; an empty list allows nothing. Schedules, crons and continuations record the caller and are checked again when they launch.

**The caller's own model policy.** The client sends `caller_model_policy` with every launch: the session's `modelPolicy` (mode, models with efforts, routes, chain-only models) and its `enabledModels` scope. The hub refuses a launch the session could not run itself (report mode records it in `policy_violations`); it narrows the hub's rules and never widens them. Agent backends take part through their model ids: map a vendor id, or `default` for the vendor's own pick, with `policy.model_ids` (`{"default": "openai-codex/gpt-5.6"}`); an unmapped id is matched as written, and a launch whose model cannot be named is refused while a model rule applies.

**Tools and options.** `run` and `remote` spawn take `tools` and `max_cost` for omp hosts. Agent backends have no per-job tool control in this build and refuse a tool restriction instead of ignoring it. Spawn `options` are checked per backend kind: unknown keys are refused, and an omp host takes none.

**No vendor CLI.** Every cloud backend here talks HTTPS from the hub host with keys in its environment; nothing is installed on the caller's machine. Only the self-hosted kinds (`acp`, `grok-agent`, `codex-app-server`) start a vendor binary, on the hub or over SSH on the host their entry names.

## Windows

The hub, clients and spawn targets all run on Windows. The bootstrap uses `supervisor-windows-amd64.exe` or `supervisor-windows-arm64.exe` and starts it without a console window. For a Windows spawn target, enable the OpenSSH server and install Node.js and omp on it.

## The `remote` tool

The plugin adds a `remote` tool with the ops `spawn`, `status`, `result`, `cancel`, `steer`, `message`, `schedule`, `extend`, `events`, `jobs`, `machines`, `models`, `list`, `agent`, `prompt`, `sessions`, `session` and `link`, mapped onto the Supervisor MCP tools. If omp already ships a native `remote` tool, the plugin leaves it in place and keeps its own job tracking off, because omp tracks those jobs itself; `/supervisor jobs` then lists this session's jobs read-only from the hub.

`extend` raises or lowers a running job's time limit: pass the job in `to` and exactly one of `maxTime` (new total limit from the job's start, such as `6h`) or `add` (added to the current deadline, such as `2h`).

`fallback` (on `spawn` and `schedule`) decides which models may answer when the requested one fails. A concrete `model` defaults to `none`: the job runs on that model only, the child's fallback chains are off, and a job that still switches to another model is stopped with `termination_reason` `model_guard` (exit code 125). `chain` uses the destination's configured fallback chains (the default for roles and the default model). A comma-separated list of `provider/model` selectors allows exactly those, in order, after the requested model; for a role the list becomes that role's chain and the guard stays off.

`parents` on `spawn` links more root sessions to the new job, so they also receive its result. `link` adds parents to an existing job; the Supervisor accepts it only with the job's owning parent identity. Job ops carry the caller's session id as proof: `steer`, `message`, `cancel` and `extend` from a session that claims an identity outside the job's owning and linked parents are refused, so a linked session may steer, cancel and extend the job.

`wave` on `spawn` names a wave: spawn its jobs back to back with the same `wave` name, and their results arrive together as one follow-up once the last of them settles, in spawn order. A failed member delivers its error with the rest; a cancelled member releases the rest. A job spawned after a wave was released starts a new wave under the same name. Waves are per session. With `ctx.asyncJobs` the wave is handed to omp as the job's delivery group, which omp builds without delivery groups ignore (each result then arrives on its own). With `ctx.agents` the wave is also the subagents' delivery group, and the plugin additionally holds their completions until the last member settles, so builds without delivery groups still get the wave's results together. On any other omp the plugin sends one combined follow-up message.

A spawned job is tracked by the session that started it, and its result is delivered automatically. How the job appears depends on what the running omp offers extensions; the plugin picks the first that applies:

- **omp versions with `ctx.agents`** (the external-agent API): each job is a real subagent. It appears in the agent roster and HUD, its transcript opens in the transcript viewer and follows the job live, `wait` blocks on it and receives its result once, cancelling it cancels the remote job, and messages sent to it (`agent://<id>`) reach the job as steer or follow-up input.
- **omp versions with `ctx.asyncJobs`** (the background job hook): each job is a background job. It shows up in `wait` and the job list with a live progress line (current tool or last assistant line, and the model), cancelling it cancels the remote job, and its result arrives like any background job result.
- **Any other omp**: the plugin polls its running jobs, shows them in a widget with the same live progress line, and delivers each result as a follow-up message that starts a new turn. Print mode may exit before a job finishes; read it later with `remote` op `result`.

In every case, `/supervisor jobs` lists the jobs this session started, and `/supervisor transcript <job id or name>` opens a job's transcript (assistant text, tool calls, shortened tool results, model and thinking changes) in a full-screen view that follows the job live while it runs. Progress and transcripts come from the Supervisor `events` tool. `/supervisor status` shows the mode, URL and MCP endpoint with their sources, who owns `remote`, and which job tracking is active.

The session stores only job ids, wave names and event cursors, so a resumed session keeps tracking its jobs and their waves.

## Scheduled jobs: the `cron` tool

The plugin also adds a `cron` tool and `/supervisor cron`. A cron is a prompt the Supervisor runs as an ordinary job on a schedule, so each run gets its own omp session, shows up in `jobs`, and can be read with `remote` op `result`. Crons live in the Supervisor's data directory, so they keep running after omp exits and resume after the Supervisor restarts.

- Schedules: `every 2m`, `cron 0 9 * * 1-5` (or `@hourly`, `@daily`, `@weekly`), `at 2026-12-08T09:00:00Z`, `at 14:05`, `in 2h`; `tz` for wall-clock times.
- Per run: `cwd`, `machine`, `model`, `thinking`, `fallback`, `maxTime` (default 30m), `tools` (allowlist), `maxCost` (USD).
- An occurrence missed while the Supervisor was down runs once when it comes back (`missed: catch_up`, default) or is skipped (`missed: skip`). A cron never overlaps itself. Failed runs retry with backoff (`retries`, default 1).
- Each run's final message goes to its `deliver` targets: `file` or `file:/abs/path`, `agent:self` (the session that created it), `agent:<agent id, session id or name>`, `webhook:<url>` (JSON POST, also the way to reach a chat bot), `email:<addresses>` (through an email MCP server set in `SUPERVISOR_EMAIL_MCP_URL`), or `{type: "mcp", url, tool, arguments}`. Failed deliveries retry. A run that answers exactly `[SILENT]` is kept in history but not delivered.
- `list`, `get`, `history`, `update`, `pause`, `resume`, `run` (now) and `delete` manage crons; `history` shows every run with its job id, report and delivery results.

```
/supervisor cron add every 1h --to agent:self --to file --tools web_search --max-cost 0.10 -- Check for new releases of my dependencies and list anything that needs action.
/supervisor cron list
/supervisor cron history <id or name>
```

## Running alongside a standalone client

If `~/.omp/agent/extensions/supervisor-agent.js` exists (the standalone Supervisor client used by fork builds of omp), the plugin stays inactive and shows one warning, because both would register the session and deliver messages twice. Delete that file or uninstall the plugin.

## Configuration

Environment, all optional: `OMP_BIN` (omp used for jobs; default is `~/.local/bin/omp`, then `omp` on PATH, then `/usr/local/bin` and `/usr/bin`), `SUPERVISOR_URL` and `SUPERVISOR_TOKEN` (client; they win over `url` and `token` in `~/.omp/agent/supervisor-connection.json`), `SUPERVISOR_MCP_URL` (MCP endpoint for `remote` and `/supervisor`; otherwise omp's `supervisor.mcpUrl` setting, then `<url>/mcp`; the registry token is sent only when the endpoint is on the hub's own origin), `SUPERVISOR_PORT` (local service port, default 18200), `SUPERVISOR_MCP_AUTH` (`auto`, `required`, `off`), `SUPERVISOR_DATA_DIR` (default `~/.omp/supervisor`), `SUPERVISOR_REGISTRY_TOKEN` or `SUPERVISOR_REGISTRY_TOKEN_FILE`, `SUPERVISOR_REMOTE_MACHINES_FILE`, `SUPERVISOR_PUBLIC_BASE_URL` for Grok webhook callbacks, `SUPERVISOR_CAPTURE_FORBIDDEN` to block a path subtree from the capture archive, `SUPERVISOR_CAPTURE_COALESCE_MS` (default 1000; keeps at most one tool progress snapshot per tool call per window in job captures, `0` for a byte-exact capture), `SUPERVISOR_CAPTURE_COMPRESS` (default on; finished captures become `<job_id>.log.gz`, read transparently by `events`, `0` disables).

## Build from source

```
cd plugins/supervisor/src && go build -o supervisor .
```

MIT licensed. Binaries in [releases](https://github.com/Xytronix/omp-supervisor/releases) are built from the vendored source in this repository.
