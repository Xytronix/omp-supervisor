import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// The cron tool and /supervisor cron forward to the Supervisor `cron` MCP tool;
// agent:self must become this session's id so results come back here.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_BOOTSTRAP"];
let oldEnv, home, homedirSpy;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-cron-"));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  for (const key of envKeys.slice(2)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify({ url: "https://hub.example.test", token: "conn-token" }));
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

function harness(reply) {
  const tools = new Map(), commands = new Map(), calls = [], printed = [];
  const ctx = { hasUI: false, cwd: "/test", sessionManager: { getSessionId: () => "sess-cron", getEntries: () => [] }, ui: { notify() {} } };
  const pi = {
    on() {}, getSessionName: () => "smoke",
    registerCommand: (name, spec) => commands.set(name, spec),
    registerTool: spec => tools.set(spec.name, spec),
    typebox: { Type: new Proxy({}, { get: () => (...args) => ({ args }) }) },
    sendMessage() {}, sendUserMessage() {},
  };
  globalThis.fetch = async (url, options = {}) => {
    if (new URL(url).pathname.endsWith("/mcp")) {
      const body = JSON.parse(options.body);
      calls.push(body.params);
      return Response.json({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: JSON.stringify(reply(body.params.arguments)) }] } });
    }
    return Response.json({ ok: true });
  };
  supervisorAgent(pi);
  const write = spyOn(process.stdout, "write").mockImplementation(text => { printed.push(String(text)); return true; });
  return {
    tools, calls, printed, ctx,
    command: async args => { try { await commands.get("supervisor").handler(args, ctx); } finally { write.mockRestore(); } },
  };
}

test("the cron tool forwards create with agent:self resolved to this session", async () => {
  const h = harness(() => ({ cron_id: "crn_1", name: "news", schedule: "every 2m", enabled: true }));
  const tool = h.tools.get("cron");
  expect(tool).toBeDefined();
  const res = await tool.execute("call_1", {
    action: "create", name: "news", prompt: "search", schedule: "every 2m",
    tools: ["web_search"], maxCost: "0.05", maxTime: "5m", deliver: ["agent:self", "file:/tmp/out.md"],
  }, undefined, undefined, h.ctx);
  expect(res.isError).toBeUndefined();
  expect(h.calls).toHaveLength(1);
  expect(h.calls[0].name).toBe("cron");
  expect(h.calls[0].arguments).toEqual({
    action: "create", name: "news", prompt: "search", schedule: "every 2m",
    tools: ["web_search"], max_cost: "0.05", max_time: "5m", deliver: ["agent:sess-cron", "file:/tmp/out.md"],
  });
});

test("/supervisor cron add parses flags, schedule and prompt, and list renders rows", async () => {
  let h = harness(() => ({ cron_id: "crn_2" }));
  await h.command("cron add every 2m --to agent:self --tools read,web_search --max-cost 0.1 --name digest -- Summarize today's news -- briefly");
  expect(h.calls[0].arguments).toEqual({
    action: "create", name: "digest", prompt: "Summarize today's news -- briefly", schedule: "every 2m",
    tools: ["read", "web_search"], max_cost: "0.1", deliver: ["agent:sess-cron"],
  });
  h = harness(() => ({ count: 1, crons: [{ cron_id: "crn_2", name: "digest", schedule: "every 2m", enabled: true, next_run_at: "2026-12-07T10:02:00Z", last_status: "done", run_count: 3, deliver: ["agent", "file"] }] }));
  await h.command("cron list");
  expect(h.printed.join("")).toContain("crn_2  digest  [every 2m]  next 2026-12-07T10:02:00Z, last done, 3 runs, to agent+file");
});

test("/supervisor cron add without a prompt fails before calling the Supervisor", async () => {
  const h = harness(() => ({}));
  await h.command("cron add every 2m");
  expect(h.calls).toHaveLength(0);
  expect(h.printed.join("")).toContain("needs ` -- ` before the prompt");
});
