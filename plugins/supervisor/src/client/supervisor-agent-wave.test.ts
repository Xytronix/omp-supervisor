import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// `remote` spawn with `wave`: members of one wave in a session deliver together once the
// last settles, in spawn order. Hook mode passes the wave to omp as deliveryGroup; external
// and fallback mode hold the delivery in the plugin tracker.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_BOOTSTRAP"];
let oldEnv, home, homedirSpy;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-wave-"));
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

const mcpText = (id, value) => Response.json({ jsonrpc: "2.0", id, result: { content: [{ type: "text", text: JSON.stringify(value) }] } });
const terminal = status => !["running", "queued", "pending", "starting"].includes(status);

function harness(how, entries = []) {
  const hooks = new Map(), timers = new Map(), sent = [], registered = [], completions = [];
  const status = new Map(), reports = new Map();
  let next = 0, tool;
  const ctx = {
    hasUI: true, cwd: "/test", isIdle: () => true,
    sessionManager: { getSessionId: () => "sess-wave", getEntries: () => entries },
    ui: { notify() {}, setWidget() {} },
    setTimeout: (fn, delay) => { const id = ++next; timers.set(id, { fn, delay }); return id; },
    setInterval: (fn, delay) => { const id = ++next; timers.set(id, { fn, delay, interval: true }); return id; },
    clearTimer: id => timers.delete(id),
  };
  if (how === "hook") ctx.asyncJobs = { register: (label, run, options) => { registered.push({ label, options }); return `bg_${registered.length}`; } };
  if (how === "external") {
    ctx.agents = {
      registerExternal: spec => { registered.push(spec); return { id: `ext_${spec.execution.jobId}`, update() {}, complete: result => completions.push({ jobId: spec.execution.jobId, ...result }) }; },
    };
  }
  const pi = {
    on: (event, fn) => hooks.set(event, fn), getSessionName: () => "smoke",
    registerCommand() {},
    registerTool: spec => { tool = spec; },
    typebox: { Type: new Proxy({}, { get: () => (...args) => ({ args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { settings: { getGlobalSettings: () => ({}), getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage: (message, options) => sent.push({ message, options }),
    appendEntry: (customType, data) => entries.push({ type: "custom", customType, data }),
  };
  globalThis.fetch = async (url, options = {}) => {
    const u = new URL(url);
    if (u.pathname.endsWith("/register")) return Response.json({ agent_id: "agt_wave", agent_token: "wave-session" });
    if (u.pathname.endsWith("/inbox")) return Response.json({ deliveries: [] });
    if (u.pathname.endsWith("/mcp")) {
      const body = JSON.parse(options.body);
      const name = body.params?.name, args = body.params?.arguments ?? {};
      if (name === "run") {
        // The spawn title is the capitalized display name: "a" becomes "A".
        const jobId = `sub_${args.title.toLowerCase()}`;
        status.set(jobId, "running");
        return mcpText(body.id, { job_id: jobId, machine: "box-a", status: "running" });
      }
      if (name === "events") {
        const s = status.get(args.job_id);
        return mcpText(body.id, { from_cursor: args.after, next_cursor: args.after, events: [], status: s, stream_closed: terminal(s), has_more: false });
      }
      if (name === "result") return mcpText(body.id, { status: status.get(args.job_id), machine: "box-a", report: reports.get(args.job_id) ?? `report of ${args.job_id}` });
      if (name === "cancel") {
        status.set(args.job_id, "canceled");
        return mcpText(body.id, { job_id: args.job_id, status: "canceled" });
      }
      if (body.method === "tools/list") return Response.json({ jsonrpc: "2.0", id: body.id, result: { tools: [] } });
    }
    return Response.json({ ok: true });
  };
  supervisorAgent(pi);
  const spawn = async (name, wave) => {
    const res = await tool.execute(`call_${name}`, { op: "spawn", message: `task ${name}`, name, ...(wave === undefined ? {} : { wave }) }, undefined, undefined, ctx);
    expect(res.isError).toBeUndefined();
    return `sub_${name}`;
  };
  const pump = async () => {
    for (let i = 0; i < 5; i++) {
      for (const timer of [...timers.values()]) if (timer.interval && timer.delay === 2000) timer.fn();
      for (let j = 0; j < 10; j++) await new Promise(resolve => setTimeout(resolve, 0));
    }
  };
  return {
    sent, registered, completions, status, reports, entries, spawn, pump,
    finish: async (jobId, final = "done") => { status.set(jobId, final); await pump(); },
    cancel: jobId => tool.execute("call_cancel", { op: "cancel", to: jobId }, undefined, undefined, ctx),
    start: () => hooks.get("session_start")({}, ctx),
    stop: () => hooks.get("session_shutdown")(),
  };
}

const ids = message => message.details.jobs ? message.details.jobs.map(job => job.jobId) : [message.details.jobId];

test("hook mode hands the wave to omp as deliveryGroup and leaves other jobs unchanged", async () => {
  const h = harness("hook");
  try {
    await h.start();
    await h.spawn("a", "w1");
    await h.spawn("b", "w1");
    await h.spawn("c");
    await h.spawn("d", "  ");
    expect(h.registered.map(entry => entry.options.deliveryGroup)).toEqual(["w1", "w1", undefined, undefined]);
    expect(Object.keys(h.registered[2].options)).toEqual(["intent"]);
    expect(Object.keys(h.registered[3].options)).toEqual(["intent"]);
  } finally { await h.stop(); }
});

test("fallback mode holds a wave until its last member settles and sends one message in spawn order", async () => {
  const h = harness("fallback");
  try {
    await h.start();
    await h.spawn("a", "w1");
    await h.spawn("b", "w1");
    await h.spawn("c");
    await h.spawn("d", "w2");
    await h.finish("sub_c");
    expect(h.sent.map(entry => ids(entry.message))).toEqual([["sub_c"]]);
    expect(h.sent[0].message.details).toEqual({ jobId: "sub_c", name: "C", machine: "box-a", status: "done" });
    await h.finish("sub_b");
    expect(h.sent).toHaveLength(1);
    await h.finish("sub_d");
    expect(h.sent.map(entry => ids(entry.message))).toEqual([["sub_c"], ["sub_d"]]);
    h.reports.set("sub_a", "boom");
    await h.finish("sub_a", "failed");
    expect(h.sent).toHaveLength(3);
    const wave = h.sent[2];
    expect(ids(wave.message)).toEqual(["sub_a", "sub_b"]);
    expect(wave.message.details.wave).toBe("w1");
    expect(wave.options).toEqual({ deliverAs: "followUp", triggerTurn: true });
    expect(wave.message.content.indexOf("sub_a")).toBeLessThan(wave.message.content.indexOf("sub_b"));
    expect(wave.message.content).toContain("ended: failed");
    expect(wave.message.content).toContain("boom");
    expect(wave.message.content).toContain("report of sub_b");
  } finally { await h.stop(); }
});

test("fallback mode: a cancelled member releases the rest and a later spawn starts a new wave", async () => {
  const h = harness("fallback");
  try {
    await h.start();
    await h.spawn("a", "w1");
    await h.spawn("b", "w1");
    await h.finish("sub_b");
    expect(h.sent).toHaveLength(0);
    await h.cancel("sub_a");
    await h.pump();
    expect(h.sent.map(entry => ids(entry.message))).toEqual([["sub_b"]]);
    await h.spawn("c", "w1");
    await h.finish("sub_c");
    expect(h.sent.map(entry => ids(entry.message))).toEqual([["sub_b"], ["sub_c"]]);
  } finally { await h.stop(); }
});

test("fallback mode: a session restored mid-wave still groups the wave", async () => {
  const entries = [];
  const first = harness("fallback", entries);
  try {
    await first.start();
    await first.spawn("a", "w1");
    await first.spawn("b", "w1");
    await first.finish("sub_b");
    expect(first.sent).toHaveLength(0);
  } finally { await first.stop(); }
  expect(entries.filter(entry => entry.data.state === "spawned").map(entry => entry.data.wave)).toEqual(["w1", "w1"]);
  expect(entries.some(entry => entry.data.state === "settled")).toBe(false);
  const second = harness("fallback", entries);
  try {
    second.status.set("sub_a", "running");
    second.status.set("sub_b", "done");
    await second.start();
    await second.pump();
    expect(second.sent).toHaveLength(0);
    await second.finish("sub_a");
    expect(second.sent.map(entry => ids(entry.message))).toEqual([["sub_a", "sub_b"]]);
  } finally { await second.stop(); }
});

test("external mode passes the wave as deliveryGroup and still holds completions for hosts that ignore it", async () => {
  const h = harness("external");
  try {
    await h.start();
    await h.spawn("a", "w1");
    await h.spawn("b", "w1");
    await h.spawn("c");
    await h.spawn("d", "w2");
    await h.spawn("e", "w2");
    expect(h.registered.map(spec => spec.deliveryGroup)).toEqual(["w1", "w1", undefined, "w2", "w2"]);
    expect("deliveryGroup" in h.registered[2]).toBe(false);
    // This fake host ignores deliveryGroup, as omp builds without it do: the plugin's hold alone groups the wave.
    await h.finish("sub_c");
    expect(h.completions.map(entry => entry.jobId)).toEqual(["sub_c"]);
    await h.finish("sub_b");
    await h.finish("sub_e");
    expect(h.completions.map(entry => entry.jobId)).toEqual(["sub_c"]);
    await h.finish("sub_a", "failed");
    expect(h.completions.map(entry => [entry.jobId, entry.status])).toEqual([["sub_c", "done"], ["sub_a", "failed"], ["sub_b", "done"]]);
    await h.finish("sub_d", "canceled");
    expect(h.completions.map(entry => [entry.jobId, entry.status]).slice(3)).toEqual([["sub_d", "cancelled"], ["sub_e", "done"]]);
    expect(h.sent).toHaveLength(0);
  } finally { await h.stop(); }
});
