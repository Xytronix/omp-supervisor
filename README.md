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
