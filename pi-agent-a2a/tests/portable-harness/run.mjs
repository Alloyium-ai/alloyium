/**
 * Offline harness for packages/pi-a2a/extensions/a2a-shim-bridge.ts.
 * One scenario per process (an uncaught exception must be observable).
 *
 *   node run.mjs <scenario>
 */
import fs from "node:fs";
import childProcess from "node:child_process";
import { EventEmitter } from "node:events";
import { createRequire, syncBuiltinESMExports } from "node:module";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { bridgeConfig, configFixture } from "../package/live-config-fixture.mjs";

import { REAL_A2A_SEND_SCHEMA } from "../harness/real-schema.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO = path.resolve(HERE, "..", "..");
const EXT = process.env.HARNESS_EXT ?? path.join(REPO, "packages", "pi-a2a", "extensions", "a2a-shim-bridge.ts");
const FAKE = path.join(HERE, "..", "harness", "fake-shim.mjs");
const NODE = fs.realpathSync(process.execPath);
// Use pi's installed loader. Do not download a separate TypeScript runner.
const requirePi = createRequire(import.meta.resolve("@earendil-works/pi-coding-agent"));
const { createJiti } = requirePi("jiti");
const jiti = createJiti(import.meta.url, { moduleCache: false, fsCache: false });
// The task workspace can be noexec. Only the fake shim runs through Node.
const spawn = childProcess.spawn;
childProcess.spawn = (file, args, options) => {
  if (file.endsWith("redis-server")) return spawn(file, args, options);
  if (file !== fixtureBinary) throw new Error(`offline harness refused child: ${file}`);
  return spawn(process.execPath, [FAKE, ...args], { ...options, env: fixtureChildEnv });
};
syncBuiltinESMExports();

const scenario = process.argv[2];
if (!scenario) {
  console.error("usage: run.mjs <scenario>");
  process.exit(2);
}

const work = fs.mkdtempSync(path.join(process.env.PI_A2A_TEST_ARTIFACT_ROOT || os.tmpdir(), `a2ah-${scenario}-`));
const fixtureBinary = path.join(work, "fixture-shim");
fs.writeFileSync(fixtureBinary, "#!/bin/sh\nexit 1\n", { mode: 0o700 });
let liveFixture;
let fixtureChildEnv;
let fixtureConfig;
const ctrlFile = path.join(work, "ctrl.jsonl");
const spawnLog = path.join(work, "spawns.log");
fs.writeFileSync(ctrlFile, "");
fs.writeFileSync(spawnLog, "");

const results = [];
let failed = 0;
function check(label, cond, detail = "") {
  if (cond) results.push(`  PASS ${label}`);
  else {
    failed++;
    results.push(`  FAIL ${label}${detail ? ` :: ${detail}` : ""}`);
  }
}
function report() {
  console.log(`SCENARIO ${scenario}`);
  for (const r of results) console.log(r);
  console.log(failed === 0 ? `RESULT ${scenario} OK` : `RESULT ${scenario} FAILED (${failed})`);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function ctrl(cmd) {
  fs.appendFileSync(ctrlFile, `${JSON.stringify(cmd)}\n`);
}
function spawnCount() {
  return fs
    .readFileSync(spawnLog, "utf8")
    .split("\n")
    .filter((l) => l.trim()).length;
}
function lastChildPid() {
  const lines = fs.readFileSync(spawnLog, "utf8").split("\n").filter((l) => l.trim());
  if (!lines.length) return undefined;
  return Number(lines[lines.length - 1].split(" ")[1]);
}
function alive(pid) {
  if (!pid) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

// ---- mock ExtensionAPI ------------------------------------------------------
function makeHarness() {
  const handlers = new Map();
  const tools = new Map();
  const commands = new Map();
  const userMessages = [];
  const messages = [];
  const notifications = [];
  const statuses = new Map();
  const ui = {
    select: async () => undefined,
    confirm: async () => false,
    input: async () => undefined,
    notify: (message, type) => notifications.push({ message, type }),
    onTerminalInput: () => () => {},
    setStatus: (key, text) => statuses.set(key, text),
    setWorkingMessage: () => {},
    setWorkingVisible: () => {},
    setWorkingIndicator: () => {},
    setHiddenThinkingLabel: () => {},
    setWidget: () => {},
    setFooter: () => {},
  };
  const bus = new EventEmitter();
  const pi = {
    events: {
      on: (event, handler) => { bus.on(event, handler); return () => bus.off(event, handler); },
      emit: (event, payload) => bus.emit(event, payload),
    },
    on: (event, handler) => handlers.set(event, handler),
    registerTool: (tool) => tools.set(tool.name, tool),
    registerCommand: (name, cmd) => commands.set(name, cmd),
    sendUserMessage: (text, opts) => {
      if (process.env.HARNESS_THROW_ON_SEND) throw new Error("prompt exploded");
      userMessages.push({ text, opts });
    },
    sendMessage: (m, opts) => messages.push({ m, opts }),
  };
  const ctx = { ui };
  return {
    pi,
    ui,
    ctx,
    handlers,
    tools,
    commands,
    userMessages,
    messages,
    notifications,
    statuses,
    sessionStart: () => handlers.get("session_start")?.({ type: "session_start" }, ctx),
    sessionShutdown: () => handlers.get("session_shutdown")?.({ type: "session_shutdown" }, ctx),
    status: async () => {
      const t = tools.get("a2a_shim_status");
      const r = await t.execute("id", {}, undefined);
      return r.details;
    },
  };
}

async function boot(envOverrides = {}, opts = {}) {
  // Isolate from the ambient environment. A fleet-worker shell exports
  // A2A_PI_INBOUND (and friends); left alone they leak into every scenario and
  // flip the default-lane assertions (inbound becomes a passive toast, so the
  // "wait for a turn" scenarios time out). Clear every A2A_PI_*/A2A_SHIM_BIN knob
  // the harness owns, then apply the scenario's explicit overrides below.
  for (const k of Object.keys(process.env)) {
    if (k === "A2A_SHIM_BIN" || k.startsWith("A2A_PI_")) delete process.env[k];
  }
  delete process.env.A2A_CONFIG_REDIS_URL;
  Object.assign(process.env, envOverrides);
  liveFixture = await configFixture(path.join(work, "redis"));
  const childEnv = { A2A_AGENT_ID: "operator-pi", A2A_CORE_SOCK: "/fake/core.sock",
    FAKE_CTRL: ctrlFile, FAKE_SPAWN_LOG: spawnLog,
    ...Object.fromEntries(Object.entries(envOverrides).filter(([key]) => key.startsWith("FAKE_"))),
  };
  fixtureChildEnv = childEnv;
  const lane = { followup: "followUp", nextturn: "nextTurn" }[envOverrides.A2A_PI_INBOUND] ?? envOverrides.A2A_PI_INBOUND ?? "followUp";
  fixtureConfig = bridgeConfig(fixtureBinary, childEnv, { lane });
  await liveFixture.publish(fixtureConfig);
  process.env.A2A_CONFIG_REDIS_URL = liveFixture.address;
  const mod = await jiti.import(EXT);
  const h = makeHarness();
  mod.default(h.pi);
  await waitFor(() => h.tools.has("a2a_shim_status"));
  if (opts.attach !== false) h.sessionStart();
  return h;
}

async function waitFor(fn, ms = 8000, label = "condition") {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timeout waiting for ${label}`);
    await sleep(25);
  }
}
const waitConnected = (h) => waitFor(async () => (await h.status()).state === "connected", 8000, "connected");

// ---- inbound helpers --------------------------------------------------------
let envSeq = 0;
function directMsg(over = {}) {
  const id = over.id ?? `01ENV${++envSeq}`;
  return {
    content: over.content ?? "PROBE ping",
    meta: {
      feed: "a2a",
      kind: "direct",
      subject: "alloyium.a2a.agent.operator-pi.inbox",
      from: over.from ?? "pi-probe-1",
      to: "operator-pi",
      type: over.type ?? "request",
      id,
      ts: "2026-07-25T18:00:00.000Z",
      notifId: over.notifId ?? id,
      ...(over.lane ? { lane: over.lane } : {}),
      ...(over.metaExtra ?? {}),
    },
  };
}

// ---- schema helpers ---------------------------------------------------------
const clone = (o) => JSON.parse(JSON.stringify(o));
const json = (o) => JSON.stringify(o);
/** Deep-equal INCLUDING key order (JSON.stringify preserves insertion order). */
const sameJson = (a, b) => json(a) === json(b);
/** Recursively drop every `type` that sits next to an `enum` — undoes the fix. */
function stripInferredEnumTypes(node) {
  if (Array.isArray(node)) return node.map(stripInferredEnumTypes);
  if (!node || typeof node !== "object") return node;
  const out = {};
  for (const [k, v] of Object.entries(node)) {
    if (k === "type" && "enum" in node) continue;
    out[k] = stripInferredEnumTypes(v);
  }
  return out;
}

// ---- scenarios --------------------------------------------------------------
const scenarios = {
  async "review-live-limits"() {
    const h = await boot();
    await waitConnected(h);
    h.pi.events.emit("adaptive-compaction:hold", {});
    for (let i = 0; i < 5; i++) ctrl({ op: "notify", params: directMsg({ id: `LIVE${i}` }) });
    await waitFor(async () => (await h.status()).queued === 5);
    fs.writeFileSync(ctrlFile, ""); // don't replay already-consumed fixture control on respawn
    fixtureConfig = { ...fixtureConfig, limits: { ...fixtureConfig.limits, pendingCap: 2, seenCap: 2, maxLineChars: 4096 } };
    const updated = await liveFixture.publish(fixtureConfig);
    await waitFor(async () => (await h.status()).connected && (await h.status()).config_audit.revision === updated.revision);
    check("live queue shrink evicts immediately", (await h.status()).queued === 2 && (await h.status()).counters.dropped_overflow === 3);
    check("live update preserves compaction hold", (await h.status()).holding && h.userMessages.length === 0);
    const expires = await liveFixture.publish({ ...fixtureConfig, lane: "steer", limits: { ...fixtureConfig.limits, holdMaxMs: 1 } });
    await waitFor(async () => (await h.status()).config_audit.revision === expires.revision && (await h.status()).counters.hold_expired === 1);
    check("shorter live hold deadline flushes retained events", h.userMessages.length === 2 && h.userMessages[0].text.includes("id=LIVE3") && h.userMessages[1].text.includes("id=LIVE4"));
    check("queued messages use the new live lane", h.userMessages.every(m => m.opts.deliverAs === "steer"));
    await waitConnected(h);
    ctrl({ op: "notify", params: directMsg({ id: "LIVE4" }) });
    await waitFor(async () => (await h.status()).counters.duplicates === 1);
    for (let i = 5; i < 8; i++) ctrl({ op: "notify", params: directMsg({ id: `LIVE${i}` }) });
    await waitFor(() => h.userMessages.length === 5);
    ctrl({ op: "notify", params: directMsg({ id: "LIVE4" }) });
    await waitFor(() => h.userMessages.length === 6);
    check("live seen bound evicts old keys", (await h.status()).counters.duplicates === 1);
    ctrl({ op: "line", data: "x".repeat(5000) });
    await waitFor(async () => (await h.status()).counters.dropped_oversize > 0);
    ctrl({ op: "notify", params: directMsg({ id: "AFTER-LIMIT" }) });
    await waitFor(() => h.userMessages.length === 7);
    check("live frame cap rejects a completed oversize frame and recovers", (await h.status()).counters.dropped_oversize > 0);
    h.sessionShutdown();
  },

  async "hold-inbound"() {
    const h = await boot();
    await waitConnected(h);
    h.pi.events.emit("adaptive-compaction:hold", { sessionId: "hold-test" });
    for (let i = 0; i < 3; i++) ctrl({ op: "notify", params: directMsg({ id: `H${i}` }) });
    ctrl({ op: "notify", params: directMsg({ id: "HS", lane: "steer" }) });
    ctrl({ op: "notify", params: directMsg({ id: "HT", lane: "nextturn" }) });
    ctrl({ op: "notify", params: directMsg({ id: "HN", lane: "notify", content: "held notify" }) });
    await waitFor(async () => (await h.status()).counters.queued === 5 && (await h.status()).counters.delivered === 1);
    check("hold queues prompts and nextturn", h.userMessages.length === 0 && h.messages.length === 0);
    check("notify bypasses hold", h.notifications.some((n) => n.message.includes("held notify")));
    check("status exposes hold and queue", (await h.status()).holding === true && (await h.status()).queued === 5 && h.statuses.get("a2a").includes("hold=true queued=5"));
    ctrl({ op: "notify", params: directMsg({ id: "H0" }) });
    await waitFor(async () => (await h.status()).counters.duplicates === 1);
    h.pi.events.emit("adaptive-compaction:release", { sessionId: "hold-test", outcome: "complete" });
    check("release delivers each prompt in order", h.userMessages.length === 4 && ["H0", "H1", "H2", "HS"].every((id, i) => h.userMessages[i].text.includes(`id=${id}`)));
    check("release preserves lanes", h.userMessages[0].opts.deliverAs === "followUp" && h.userMessages[3].opts.deliverAs === "steer" && h.messages[0].opts.deliverAs === "nextTurn");
    check("release clears status and queue", (await h.status()).holding === false && (await h.status()).queued === 0 && h.statuses.get("a2a").includes("hold=false queued=0"));
    h.pi.events.emit("adaptive-compaction:release", { outcome: "complete" });
    check("duplicate release does not redeliver", h.userMessages.length === 4);
    h.sessionShutdown();
    h.pi.events.emit("adaptive-compaction:hold", {});
    check("shutdown removes hold subscription", (await h.status()).holding === false);
  },

  async "hold-off"() {
    const h = await boot({ A2A_PI_INBOUND: "off" });
    await waitConnected(h);
    h.pi.events.emit("adaptive-compaction:hold", {});
    ctrl({ op: "notify", params: directMsg({ id: "OFF1" }) });
    ctrl({ op: "notify", params: directMsg({ id: "OFF2", lane: "notify" }) });
    await waitFor(async () => (await h.status()).counters.suppressed === 2);
    h.pi.events.emit("adaptive-compaction:release", {});
    check("off suppresses during a hold", (await h.status()).queued === 0 && (await h.status()).counters.delivered === 0 && h.userMessages.length === 0);
    h.sessionShutdown();
  },

  async "hold-flush"() {
    const h = await boot({}, { attach: false });
    await waitFor(async () => (await h.status()).connected);
    for (let i = 0; i < 3; i++) ctrl({ op: "notify", params: directMsg({ id: `F${i}` }) });
    await waitFor(async () => (await h.status()).queued === 3);
    // Hold before readiness. Attaching must preserve the queue.
    h.pi.events.emit("adaptive-compaction:hold", {});
    h.sessionStart();
    check("attach preserves held queue", (await h.status()).queued === 3 && h.userMessages.length === 0);
    const send = h.pi.sendUserMessage;
    h.pi.sendUserMessage = (text, options) => {
      send(text, options);
      if (h.userMessages.length === 1) h.pi.events.emit("adaptive-compaction:hold", {});
    };
    h.pi.events.emit("adaptive-compaction:release", {});
    check("new hold stops flush and retains remainder", h.userMessages.length === 1 && (await h.status()).queued === 2 && (await h.status()).holding);
    ctrl({ op: "notify", params: directMsg({ id: "F3" }) });
    await waitFor(async () => (await h.status()).queued === 3);
    h.pi.events.emit("adaptive-compaction:release", {});
    check("remainder precedes new inbound on release", h.userMessages.length === 4 && ["F0", "F1", "F2", "F3"].every((id, i) => h.userMessages[i].text.includes(`id=${id}`)));
    h.sessionShutdown();
  },

  async "hold-expiry"() {
    const h = await boot();
    await waitConnected(h);
    const now = Date.now, set = globalThis.setTimeout, clear = globalThis.clearTimeout, error = console.error;
    const timers = new Set(), errors = [];
    let offset = 0;
    Date.now = () => now() + offset;
    globalThis.setTimeout = (fn, ms, ...args) => {
      if (ms < 3600000) return set(fn, ms, ...args);
      const timer = { fn, unreferenced: false, unref() { this.unreferenced = true; } };
      timers.add(timer);
      return timer;
    };
    globalThis.clearTimeout = (timer) => { if (!timers.delete(timer)) clear(timer); };
    console.error = (...args) => { errors.push(args.join(" ")); error(...args); };
    try {
      h.pi.events.emit("adaptive-compaction:hold", {});
      h.pi.events.emit("adaptive-compaction:hold", {});
      ctrl({ op: "notify", params: directMsg({ id: "EXPIRE" }) });
      await waitFor(async () => (await h.status()).queued === 1);
      check("hold arms one unreferenced watchdog", timers.size === 1 && [...timers][0].unreferenced);
      offset = 3600001;
      [...timers][0].fn();
      check("expired hold flushes automatically", h.userMessages.length === 1 && !((await h.status()).holding) && (await h.status()).queued === 0);
      check("expiry logs and counts the failure", (await h.status()).counters.hold_expired === 1 && errors.some((e) => e.includes("[a2a-shim-bridge]") && e.includes("hold expired")));
      check("expiry clears the hold timer", timers.size === 0);
    } finally {
      Date.now = now;
      globalThis.setTimeout = set;
      globalThis.clearTimeout = clear;
      console.error = error;
      h.sessionShutdown();
    }
  },


  // ---------- AC1: connect, footer, no pi.notify ----------
  async "ac1-connect"() {
    const h = await boot();
    await waitConnected(h);
    const s = await h.status();
    check("AC1 state connected", s.state === "connected", JSON.stringify(s));
    check("AC1 tools proxied", s.tools === 2 && h.tools.has("a2a_send"), `tools=${s.tools}`);
    check("AC1 footer shows tool count", h.statuses.get("a2a") === "a2a ● 2 tools hold=false queued=0", String(h.statuses.get("a2a")));
    check("AC1 /a2a-reconnect registered", h.commands.has("a2a-reconnect"));
    const src = fs.readFileSync(EXT, "utf8");
    check("AC1 no pi.notify reference", !/pi as any\)\.notify/.test(src));
    h.sessionShutdown();
  },

  // ---------- dormant when not enabled ----------
  async "ac0-dormant"() {
    process.env.A2A_SHIM_BIN = NODE;
    delete process.env.A2A_PI_ENABLE;
    delete process.env.A2A_PI_SHIM_ENV;
    delete process.env.A2A_CONFIG_REDIS_URL;
    const mod = await jiti.import(EXT);
    const h = makeHarness();
    mod.default(h.pi);
    await sleep(300);
    check("dormant: no tools registered", h.tools.size === 0, `tools=${h.tools.size}`);
    check("dormant: no commands registered", h.commands.size === 0);
    check("dormant: no child spawned", spawnCount() === 0, `spawns=${spawnCount()}`);
  },

  // ---------- AC2/AC3: inbound direct request renders + delivers ----------
  async "ac2-inbound-direct"() {
    const h = await boot();
    await waitConnected(h);
    ctrl({ op: "notify", params: directMsg({ id: "01JABCDEF", content: "PROBE ping" }) });
    await waitFor(() => h.userMessages.length === 1, 5000, "user message");
    const { text, opts } = h.userMessages[0];
    check("AC2 header", text.startsWith("[a2a inbound · direct · from pi-probe-1]"), text.split("\n")[0]);
    check("AC2 routing line", text.includes("from=pi-probe-1 to=operator-pi type=request id=01JABCDEF"));
    check("AC2 body verbatim", text.includes("PROBE ping"));
    check("AC3 reply footer with corr", text.includes('a2a_send(to="pi-probe-1", type="reply", corr="01JABCDEF"'));
    check("AC2 default lane followUp", opts?.deliverAs === "followUp", JSON.stringify(opts));
    const s = await h.status();
    check("AC2 delivered counter", s.counters.delivered === 1, JSON.stringify(s.counters));
    h.sessionShutdown();
  },

  // ---------- AC4: non-a2a notification is surfaced, not dropped ----------
  async "ac4-non-a2a"() {
    const h = await boot();
    await waitConnected(h);
    ctrl({ op: "notify", params: { content: "hi", meta: { feed: "nats", kind: "direct" } } });
    await waitFor(async () => (await h.status()).counters.undeliverable === 1, 5000, "undeliverable");
    check("AC4 no turn", h.userMessages.length === 0);
    check("AC4 warning toast", h.notifications.some((n) => n.type === "warning"), JSON.stringify(h.notifications));
    h.sessionShutdown();
  },

  // ---------- AC5: dedupe ----------
  async "ac5-dedupe"() {
    const h = await boot();
    await waitConnected(h);
    const m = directMsg({ id: "01DUP", notifId: "01DUP" });
    ctrl({ op: "notify", params: m });
    await waitFor(() => h.userMessages.length === 1, 5000, "first turn");
    ctrl({ op: "notify", params: m });
    await waitFor(async () => (await h.status()).counters.duplicates === 1, 5000, "duplicate");
    check("AC5 exactly one turn", h.userMessages.length === 1, `turns=${h.userMessages.length}`);
    h.sessionShutdown();
  },

  // ---------- AC6: bounded dedupe FIFO (512) ----------
  async "ac6-seen-cap"() {
    const h = await boot();
    await waitConnected(h);
    for (let i = 0; i < 600; i++) ctrl({ op: "notify", params: directMsg({ id: `K${i}`, notifId: `K${i}` }) });
    await waitFor(() => h.userMessages.length === 600, 20000, "600 turns");
    // K0 must have been evicted (600 > 512) -> redelivered; K599 still remembered.
    ctrl({ op: "notify", params: directMsg({ id: "K599", notifId: "K599" }) });
    await waitFor(async () => (await h.status()).counters.duplicates === 1, 5000, "K599 duplicate");
    ctrl({ op: "notify", params: directMsg({ id: "K0", notifId: "K0" }) });
    await waitFor(() => h.userMessages.length === 601, 5000, "K0 redelivered");
    const s = await h.status();
    check("AC6 newest key still deduped", s.counters.duplicates === 1, JSON.stringify(s.counters));
    check("AC6 oldest key evicted at 512", h.userMessages.length === 601, `turns=${h.userMessages.length}`);
    h.sessionShutdown();
  },

  // ---------- AC7: per-message lane override ----------
  async "ac7-lane-steer"() {
    const h = await boot();
    await waitConnected(h);
    ctrl({ op: "notify", params: directMsg({ lane: "steer" }) });
    await waitFor(() => h.userMessages.length === 1, 5000, "steer turn");
    check("AC7 steer lane honoured", h.userMessages[0].opts?.deliverAs === "steer", JSON.stringify(h.userMessages[0].opts));
    ctrl({ op: "notify", params: directMsg({ lane: "bogus" }) });
    await waitFor(() => h.userMessages.length === 2, 5000, "bogus lane turn");
    check("AC7 unknown lane falls back to default", h.userMessages[1].opts?.deliverAs === "followUp");
    h.sessionShutdown();
  },

  // ---------- AC8: nextturn ----------
  async "ac8-lane-nextturn"() {
    const h = await boot();
    await waitConnected(h);
    ctrl({ op: "notify", params: directMsg({ lane: "nextturn" }) });
    await waitFor(() => h.messages.length === 1, 5000, "sendMessage");
    check("AC8 no turn triggered", h.userMessages.length === 0);
    check("AC8 nextTurn deliverAs", h.messages[0].opts?.deliverAs === "nextTurn");
    check("AC8 custom message type", h.messages[0].m.customType === "a2a-inbound");
    h.sessionShutdown();
  },

  // ---------- AC9: respawn with backoff + visible state ----------
  async "ac9-respawn"() {
    const h = await boot();
    await waitConnected(h);
    const pid = lastChildPid();
    process.kill(pid, "SIGKILL");
    await waitFor(async () => (await h.status()).state === "reconnecting", 5000, "reconnecting");
    const footer = h.statuses.get("a2a");
    check("AC9 footer shows reconnect countdown", /^a2a ◌ reconnect in \d+s \(1\/8\) hold=false queued=0$/.test(footer ?? ""), String(footer));
    await waitFor(async () => (await h.status()).state === "connected", 10000, "reconnected");
    check("AC9 new child spawned", spawnCount() === 2, `spawns=${spawnCount()}`);
    check("AC9 footer back to connected", h.statuses.get("a2a") === "a2a ● 2 tools hold=false queued=0");
    h.sessionShutdown();
  },

  // ---------- AC10: /a2a-reconnect resets the backoff ----------
  async "ac10-force-reconnect"() {
    const h = await boot();
    await waitConnected(h);
    process.kill(lastChildPid(), "SIGKILL");
    await waitFor(async () => (await h.status()).respawn_attempts >= 1, 5000, "attempt counted");
    const before = (await h.status()).respawn_attempts;
    await h.commands.get("a2a-reconnect").handler([], h.ctx);
    await waitFor(async () => (await h.status()).state === "connected", 10000, "reconnected");
    const s = await h.status();
    check("AC10 attempts reset to 0", s.respawn_attempts === 0, `before=${before} after=${s.respawn_attempts}`);
    check("AC10 reconnect toast", h.notifications.some((n) => /reconnect requested/.test(n.message)));
    h.sessionShutdown();
  },

  // ---------- AC11: teardown kills the child ----------
  async "ac11-shutdown"() {
    const h = await boot();
    await waitConnected(h);
    const pid = lastChildPid();
    check("AC11 child alive before shutdown", alive(pid));
    h.sessionShutdown();
    await waitFor(() => !alive(pid), 5000, "child reaped");
    check("AC11 child terminated", !alive(pid));
    await sleep(1500);
    check("AC11 no respawn after shutdown", spawnCount() === 1, `spawns=${spawnCount()}`);
    const s = await h.status();
    check("AC11 state stopped", s.state === "stopped", s.state);
  },

  // ---------- AC12: pre-session queue, flushed in order ----------
  async "ac12-pre-session-queue"() {
    const h = await boot({}, { attach: false });
    await waitFor(async () => (await h.status()).connected === true, 8000, "connected");
    ctrl({ op: "notify", params: directMsg({ id: "Q1", content: "first" }) });
    ctrl({ op: "notify", params: directMsg({ id: "Q2", content: "second" }) });
    await waitFor(async () => (await h.status()).counters.queued === 2, 5000, "queued 2");
    check("AC12 nothing delivered pre-session", h.userMessages.length === 0);
    h.sessionStart();
    await waitFor(() => h.userMessages.length === 2, 5000, "flushed");
    check("AC12 flushed in order", h.userMessages[0].text.includes("first") && h.userMessages[1].text.includes("second"));
    const s = await h.status();
    check("AC12 queue drained", s.counters.queued === 0);
    h.sessionShutdown();
  },

  // ---------- AC13: environment and dotenv cannot override the DB projection
  async "ac13-env-precedence"() {
    const envFile = path.join(work, "precedence.env");
    fs.writeFileSync(envFile, "A2A_PI_INBOUND=notify\nA2A_AGENT_ID=forged\n");
    const h = await boot({ A2A_PI_INBOUND: "steer", A2A_PI_SHIM_ENV: envFile }, { envFile });
    await waitConnected(h);
    const s = await h.status();
    check("AC13 lane from database projection", s.default_lane === "steer", s.default_lane);
    check("AC13 dotenv identity ignored", s.agent_id === "operator-pi" && s.core_sock === "/fake/core.sock");
    h.sessionShutdown();
  },

  // ---------- AC14: status shape ----------
  async "ac14-status-fields"() {
    const h = await boot();
    await waitConnected(h);
    const s = await h.status();
    for (const k of ["ok", "state", "agent_id", "core_sock", "shim_bin", "connected", "tools", "default_lane", "respawn_attempts", "last_error", "holding", "queued", "counters"]) {
      check(`AC14 field ${k}`, k in s, JSON.stringify(s));
    }
    for (const k of ["delivered", "duplicates", "suppressed", "queued", "dropped_overflow", "undeliverable"]) {
      check(`AC14 counter ${k}`, k in s.counters, JSON.stringify(s.counters));
    }
    h.sessionShutdown();
  },

  // ---------- tool proxying still works ----------
  async "tools-call"() {
    const h = await boot();
    await waitConnected(h);
    const r = await h.tools.get("a2a_send").execute("call-1", { to: "x", body: "y" }, undefined);
    check("tools/call proxied", r.content?.[0]?.text === "ok:a2a_send", JSON.stringify(r));
    check("tools/call not an error", r.isError === false);
    h.sessionShutdown();
  },

  // ---------- tool JSON-RPC error object is returned verbatim, not as transport failure ----------
  async "tools-call-error"() {
    const h = await boot({ FAKE_TOOL_ERROR: "1" });
    await waitConnected(h);
    const r = await h.tools.get("a2a_send").execute("call-1", {}, undefined);
    check("tool error isError", r.isError === true, JSON.stringify(r));
    check("tool error payload verbatim", /tool blew up/.test(r.content?.[0]?.text ?? ""), JSON.stringify(r));
    check("tool error not mislabelled as transport", !/a2a-shim unavailable/.test(r.content?.[0]?.text ?? ""));
    h.sessionShutdown();
  },

  // ================= FINDINGS =================

  // ---------- H1: connect-then-die must grow the backoff ----------
  async "h1-backoff-growth"() {
    const h = await boot({ FAKE_DIE_AFTER_LIST_MS: "150" });
    const attempts = [];
    const t0 = Date.now();
    while (Date.now() - t0 < 12000) {
      attempts.push((await h.status()).respawn_attempts);
      await sleep(200);
    }
    const n = spawnCount();
    const max = Math.max(...attempts);
    console.log(`  [h1] children in 12s = ${n}, max respawn_attempts = ${max}`);
    check("H1 backoff grows past 1s (<=6 children in 12s)", n <= 6, `children=${n}`);
    check("H1 respawn_attempts climbs (>=3)", max >= 3, `max=${max}`);
    h.sessionShutdown();
  },

  // ---------- H1: connect-then-die must eventually reach `down` (real timings) ----------
  async "h1-reaches-down"() {
    const h = await boot({ FAKE_DIE_AFTER_LIST_MS: "150" });
    const s = await waitFor(async () => {
      const st = await h.status();
      return st.state === "down" ? st : null;
    }, 200000, "state down");
    check("H1 reaches down", s.state === "down", JSON.stringify(s));
    check("H1 down toast raised", h.notifications.some((n) => n.type === "error" && /shim down after 8 attempts/.test(n.message)), JSON.stringify(h.notifications));
    check("H1 footer shows down", /^a2a ✕ down/.test(h.statuses.get("a2a") ?? ""), String(h.statuses.get("a2a")));
    console.log(`  [h1] children before down = ${spawnCount()}`);
    h.sessionShutdown();
  },

  // ---------- H2: EPIPE on a live-but-closed stdin must not kill the process ----------
  async "h2-epipe"() {
    const h = await boot();
    await waitConnected(h);
    process.on("uncaughtException", (e) => {
      console.log(`  [h2] UNCAUGHT EXCEPTION: ${e && e.message}`);
      report();
      process.exit(42);
    });
    ctrl({ op: "close-stdin" });
    await sleep(400);
    const r = await h.tools.get("a2a_send").execute("call-1", { to: "x" }, undefined);
    await sleep(1200);
    check("H2 survived the EPIPE write", true);
    check("H2 tool call reports unavailability", r.isError === true, JSON.stringify(r));
    const s = await h.status();
    check("H2 routed into the reconnect path", ["reconnecting", "connecting", "connected"].includes(s.state), JSON.stringify(s));
    h.sessionShutdown();
  },

  // ---------- M3: first-connect failure reason must survive into last_error ----------
  async "m3-last-error"() {
    const h = await boot({
      FAKE_INIT_ERROR: "1",
      FAKE_INIT_FLUSH_MS: "100",
      FAKE_INIT_STDERR: "handshake rejected: session_exists",
    });
    const s = await waitFor(async () => {
      const st = await h.status();
      return st.last_error ? st : null;
    }, 10000, "last_error");
    console.log(`  [m3] last_error = ${JSON.stringify(s.last_error)}`);
    check("M3 no [object Object]", !/\[object Object\]/.test(s.last_error), s.last_error);
    check("M3 carries the JSON-RPC message", /core hello failed/.test(s.last_error), s.last_error);
    check("M3 carries the data.code", /hello_failed/.test(s.last_error), s.last_error);
    check("M3 session_exists surfaces (OPERATOR-PI.md step 2)", /session_exists/.test(s.last_error), s.last_error);
    h.sessionShutdown();
  },

  async "m3-rejection-stall"() {
    const h = await boot({
      FAKE_INIT_ERROR: "1",
      FAKE_INIT_STDERR: "session_exists",
      FAKE_INIT_FLUSH_MS: "100",
      FAKE_INIT_STALL: "1",
      FAKE_IGNORE_SIGTERM: "1",
    });
    const status = await waitFor(async () => {
      const current = await h.status();
      return current.last_error ? current : null;
    }, 9000, "bounded teardown after rejected initialization");
    check("stalled shim exited with delayed reason", /session_exists/.test(status.last_error), status.last_error);
    h.sessionShutdown();
  },

  // ---------- M3b: stderr read after 'exit' still reaches last_error (CI run 991) ----------
  // A grandchild writes the reason 300 ms after the shim exits: the bridge must
  // wait for the stdio 'close', not the process 'exit', to build last_error.
  async "m3b-late-stderr"() {
    const h = await boot({
      FAKE_INIT_ERROR: "1",
      FAKE_INIT_STDERR: "handshake rejected: session_exists",
      FAKE_INIT_STDERR_LATE_MS: "300",
    });
    const s = await waitFor(async () => {
      const st = await h.status();
      return st.last_error ? st : null;
    }, 10000, "last_error");
    console.log(`  [m3b] last_error = ${JSON.stringify(s.last_error)}`);
    check("M3b carries the start failure", /core hello failed/.test(s.last_error), s.last_error);
    check("M3b stderr written after exit surfaces", /session_exists/.test(s.last_error), s.last_error);
    h.sessionShutdown();
  },

  // ---------- M3c: a grandchild that holds stderr cannot stall the exit path ----------
  async "m3c-held-stderr"() {
    const t0 = Date.now();
    const h = await boot({
      FAKE_INIT_ERROR: "1",
      FAKE_INIT_STDERR: "held pipe line",
      FAKE_INIT_STDERR_LATE_MS: "8000",
    });
    const s = await waitFor(async () => {
      const st = await h.status();
      return st.last_error ? st : null;
    }, 10000, "last_error");
    const elapsed = Date.now() - t0;
    console.log(`  [m3c] last_error = ${JSON.stringify(s.last_error)} after ${elapsed} ms`);
    check("M3c exit path runs after the kill grace", /core hello failed/.test(s.last_error), s.last_error);
    check("M3c held pipe line is not waited for", !/held pipe line/.test(s.last_error), s.last_error);
    check("M3c bounded before the grandchild writes", elapsed < 8000, String(elapsed));
    h.sessionShutdown();
  },

  // ---------- M4: inbound during the teardown grace must not vanish into a dead queue ----------
  async "m4-shutdown-window"() {
    // The child ignores SIGTERM, so it is still alive and streaming for the
    // whole KILL_GRACE_MS window — exactly the real teardown grace.
    const h = await boot({ FAKE_IGNORE_SIGTERM: "1" });
    await waitConnected(h);
    const errs = [];
    const origErr = console.error;
    console.error = (...a) => {
      errs.push(a.join(" "));
      origErr(...a);
    };
    h.sessionShutdown();
    ctrl({ op: "notify", params: directMsg({ id: "01SHUT", content: "during teardown" }) });
    await sleep(1200);
    console.error = origErr;
    const s = await h.status();
    check("M4 not silently queued", s.counters.queued === 0, JSON.stringify(s.counters));
    check("M4 counted as a shutdown drop", (s.counters.dropped_shutdown ?? 0) === 1, JSON.stringify(s.counters));
    check("M4 envelope id logged for recovery", errs.some((l) => l.includes("01SHUT") && /a2a-inbox-messages/.test(l)), JSON.stringify(errs.slice(-4)));
    check("M4 no turn after shutdown", h.userMessages.length === 0);
  },

  // ---------- M6: dedupe keys must not be burned before delivery ----------
  async "m6-overflow-forget"() {
    const h = await boot({}, { attach: false });
    await waitFor(async () => (await h.status()).connected === true, 8000, "connected");
    // 300 events before session_start -> PENDING_CAP 256 -> 44 oldest dropped.
    for (let i = 0; i < 300; i++) ctrl({ op: "notify", params: directMsg({ id: `O${i}`, notifId: `O${i}` }) });
    await waitFor(async () => (await h.status()).counters.dropped_overflow === 44, 20000, "44 dropped");
    const s1 = await h.status();
    check("M6 queue capped at 256", s1.counters.queued === 256, JSON.stringify(s1.counters));
    // The core redelivers a dropped envelope: it must NOT be swallowed as a
    // duplicate. Re-queueing it evicts the next-oldest (O44), so the queue stays
    // at the 256 cap and dropped_overflow goes 44 -> 45.
    ctrl({ op: "notify", params: directMsg({ id: "O0", notifId: "O0" }) });
    await waitFor(async () => (await h.status()).counters.dropped_overflow === 45, 5000, "redelivered O0 re-queued");
    const s2 = await h.status();
    check("M6 dropped key is redeliverable", s2.counters.duplicates === 0, JSON.stringify(s2.counters));
    check("M6 queue still capped", s2.counters.queued === 256, JSON.stringify(s2.counters));
    h.sessionStart();
    await waitFor(() => h.userMessages.length === 256, 10000, "flush");
    check("M6 redelivered envelope reached the model", h.userMessages.some((m) => m.text.includes("id=O0")));
    check("M6 evicted envelope did not", !h.userMessages.some((m) => m.text.includes("id=O44")));
    h.sessionShutdown();
  },

  // ---------- M6b: a delivery that throws must not burn the key ----------
  async "m6b-exception-forget"() {
    process.env.HARNESS_THROW_ON_SEND = "1";
    const h = await boot();
    await waitConnected(h);
    ctrl({ op: "notify", params: directMsg({ id: "X1", notifId: "X1" }) });
    await waitFor(async () => (await h.status()).counters.undeliverable === 1, 5000, "undeliverable");
    delete process.env.HARNESS_THROW_ON_SEND;
    ctrl({ op: "notify", params: directMsg({ id: "X1", notifId: "X1" }) });
    await waitFor(() => h.userMessages.length === 1, 5000, "redelivery succeeds");
    const s = await h.status();
    check("M6b failed delivery is retryable", s.counters.duplicates === 0, JSON.stringify(s.counters));
    check("M6b redelivery reached the model", h.userMessages[0].text.includes("id=X1"));
    h.sessionShutdown();
  },

  // ---------- L7: a channel notification carrying a stray id must not vanish ----------
  async "l7-stray-id"() {
    const h = await boot();
    await waitConnected(h);
    ctrl({ op: "notify", id: 77, params: directMsg({ id: "01STRAY", content: "stray id" }) });
    await waitFor(() => h.userMessages.length === 1, 5000, "delivered despite id");
    check("L7 delivered despite stray id", h.userMessages[0].text.includes("01STRAY"));
    // and a genuinely unroutable frame is counted + logged, never silent
    const errs = [];
    const origErr = console.error;
    console.error = (...a) => {
      errs.push(a.join(" "));
      origErr(...a);
    };
    ctrl({ op: "line", data: JSON.stringify({ jsonrpc: "2.0", id: 91, method: "sampling/createMessage", params: {} }) });
    await sleep(600);
    console.error = origErr;
    const s = await h.status();
    check("L7 unroutable frame counted", (s.counters.unroutable ?? 0) === 1, JSON.stringify(s.counters));
    check("L7 unroutable frame logged", errs.some((l) => /unroutable/.test(l)), JSON.stringify(errs.slice(-3)));
    h.sessionShutdown();
  },

  // ---------- L8: no UI -> console fallback; undeliverable surfaced on attach ----------
  async "l8-notify-fallback"() {
    const h = await boot({}, { attach: false });
    await waitFor(async () => (await h.status()).connected === true, 8000, "connected");
    const errs = [];
    const origErr = console.error;
    console.error = (...a) => {
      errs.push(a.join(" "));
      origErr(...a);
    };
    ctrl({ op: "notify", params: { content: "hi", meta: { feed: "nats", kind: "direct" } } });
    await waitFor(async () => (await h.status()).counters.undeliverable === 1, 5000, "undeliverable");
    await sleep(200);
    console.error = origErr;
    check("L8 console fallback before session_start", errs.some((l) => /unrecognised channel notification/.test(l)), JSON.stringify(errs.slice(-4)));
    h.sessionStart();
    await sleep(200);
    check("L8 undeliverable surfaced when the UI attaches", h.notifications.some((n) => /undeliverable/.test(n.message)), JSON.stringify(h.notifications));
    h.sessionShutdown();
  },

  // ---------- L9: `off` must not fill the pre-session queue ----------
  async "l9-off-no-queue"() {
    const h = await boot({ A2A_PI_INBOUND: "off" }, { attach: false });
    await waitFor(async () => (await h.status()).connected === true, 8000, "connected");
    for (let i = 0; i < 300; i++) ctrl({ op: "notify", params: directMsg({ id: `M${i}`, notifId: `M${i}` }) });
    await waitFor(async () => (await h.status()).counters.suppressed === 300, 20000, "suppressed 300");
    const s = await h.status();
    check("L9 nothing queued while muted", s.counters.queued === 0, JSON.stringify(s.counters));
    check("L9 no false drop counter", s.counters.dropped_overflow === 0, JSON.stringify(s.counters));
    h.sessionStart();
    await sleep(200);
    check("L9 no false permanent drop footer", h.statuses.get("a2a-drop") === undefined, String(h.statuses.get("a2a-drop")));
    check("L9 muted messages never delivered", h.userMessages.length === 0);
    h.sessionShutdown();
  },

  // ---------- L10: an unterminated frame must not grow without bound ----------
  async "l10-oversize-line"() {
    const h = await boot();
    await waitConnected(h);
    global.gc?.();
    const before = process.memoryUsage().heapUsed;
    // 48 MiB of newline-less garbage: unbounded buffering shows up as ~linear
    // heap growth, a capped reader stays flat no matter how much arrives.
    for (let i = 0; i < 48; i++) ctrl({ op: "bigline", size: 1024 * 1024 });
    await sleep(6000);
    // Sample the PEAK while the frame is still un-terminated: this is exactly
    // what an unbounded reader is holding on to inside the pi process.
    global.gc?.();
    const grew = process.memoryUsage().heapUsed - before;
    ctrl({ op: "line", data: "" }); // terminate the oversize frame
    await sleep(500);
    ctrl({ op: "notify", params: directMsg({ id: "AFTER", content: "still alive" }) });
    await waitFor(() => h.userMessages.length === 1, 10000, "recovered after oversize frame");
    const s = await h.status();
    console.log(`  [l10] gc=${typeof global.gc} dropped_oversize=${s.counters.dropped_oversize} heap delta=${(grew / 1048576).toFixed(1)}MiB of 48MiB written`);
    check("L10 oversize frame dropped + counted", (s.counters.dropped_oversize ?? 0) >= 20, JSON.stringify(s.counters));
    check("L10 buffer bounded (<8MiB heap growth for 48MiB written)", grew < 8 * 1024 * 1024, `${grew}`);
    check("L10 stream recovers after the drop", h.userMessages[0].text.includes("AFTER"));
    h.sessionShutdown();
  },

  // ================= SCHEMA NORMALIZATION (Moonshot strict validator) =========

  // ---------- S1: the REAL a2a_send schema, as registered into pi ----------
  async "s1-real-schema"() {
    const h = await boot();
    await waitConnected(h);
    const reg = h.tools.get("a2a_send").parameters;
    const t = reg.properties.type;
    const de = reg.properties.direct_encryption;
    check("S1 enum node gains type:string", t.type === "string", json(t));
    check("S1 enum + default preserved", sameJson(t.enum, ["msg", "request", "reply"]) && t.default === "msg", json(t));
    check("S1 second bare enum also typed", de.type === "string", json(de));
    check("S1 already-typed nodes untouched", sameJson(reg.properties.to, REAL_A2A_SEND_SCHEMA.properties.to));
    check("S1 nested items untouched", sameJson(reg.properties.requires_features, REAL_A2A_SEND_SCHEMA.properties.requires_features));
    check("S1 additionalProperties:false survives", reg.additionalProperties === false, json(reg.additionalProperties));
    check("S1 required survives", sameJson(reg.required, ["to", "body"]));
    // Nothing else changed: removing the two inferred types must reproduce the
    // shim's schema byte-for-byte, key order included (no enum node in the real
    // schema carries a type of its own, so the strip is exact).
    check("S1 nothing else changed (order included)", sameJson(stripInferredEnumTypes(reg), REAL_A2A_SEND_SCHEMA), json(reg));
    const s = await h.status();
    check("S1 counter reports 2 nodes normalized", s.counters.schema_normalized === 2, json(s.counters));
    check("S1 no normalization failures", s.counters.schema_failures === 0, json(s.counters));
    // a2a_peers has no enums at all -> untouched, and it still registers.
    check("S1 enum-free tool untouched", sameJson(h.tools.get("a2a_peers").parameters, { type: "object", properties: {}, additionalProperties: true }));
    h.sessionShutdown();
  },

  // ---------- S2: normalizer unit contract (pure / idempotent / recursive) ----
  async "s2-normalize-unit"() {
    const { normalizeJsonSchema } = await jiti.import(EXT);
    const norm = input => normalizeJsonSchema(input, 64);
    check("S2 exported", typeof norm === "function");

    // -- inference by value type
    const inferences = [
      [["a", "b"], "string"],
      [[1, 2, 3], "integer"],
      [[1, 2.5], "number"],
      [[1.5], "number"],
      [[true, false], "boolean"],
    ];
    for (const [values, want] of inferences) {
      const r = norm({ enum: values });
      check(`S2 ${json(values)} -> ${want}`, r.schema.type === want && r.normalized === 1, json(r));
    }

    // -- never guess
    const leaveAlone = [
      ["empty enum", { enum: [] }],
      ["mixed string/number", { enum: ["a", 1] }],
      ["mixed number/boolean", { enum: [1, true] }],
      ["contains null", { enum: ["a", null] }],
      ["contains object", { enum: [{ a: 1 }] }],
      ["contains array", { enum: [["a"]] }],
    ];
    for (const [label, input] of leaveAlone) {
      const r = norm(input);
      check(`S2 ${label} left alone`, !("type" in r.schema) && r.normalized === 0, json(r));
    }

    // -- a node that already has `type` is never touched, even a wrong-looking one
    const typed = norm({ type: "number", enum: ["a", "b"] });
    check("S2 already-typed node untouched", typed.schema.type === "number" && typed.normalized === 0, json(typed));

    // -- recursion through every supported keyword
    const deep = {
      type: "object",
      properties: {
        a: { enum: ["x"] },
        nested: { type: "object", properties: { b: { enum: [1, 2] } } },
        list: { type: "array", items: { enum: ["i"] } },
        tuple: { type: "array", items: [{ enum: ["t0"] }, { enum: [0, 1] }] },
        bag: { type: "object", additionalProperties: { enum: ["ap"] } },
        closed: { type: "object", additionalProperties: false },
      },
      $defs: { d1: { enum: ["def"] } },
      definitions: { d2: { enum: ["legacy"] } },
      allOf: [{ enum: ["all"] }],
      anyOf: [{ enum: ["any"] }],
      oneOf: [{ enum: ["one"] }],
      not: { enum: ["not"] },
    };
    const before = clone(deep);
    const r = norm(deep);
    const s = r.schema;
    check("S2 properties.*", s.properties.a.type === "string");
    check("S2 nested properties", s.properties.nested.properties.b.type === "integer");
    check("S2 items (single schema)", s.properties.list.items.type === "string");
    check("S2 items (tuple)", s.properties.tuple.items[0].type === "string" && s.properties.tuple.items[1].type === "integer");
    check("S2 additionalProperties (schema)", s.properties.bag.additionalProperties.type === "string");
    check("S2 additionalProperties:false survives", s.properties.closed.additionalProperties === false);
    check("S2 $defs", s.$defs.d1.type === "string");
    check("S2 definitions", s.definitions.d2.type === "string");
    check("S2 allOf/anyOf/oneOf", s.allOf[0].type === "string" && s.anyOf[0].type === "string" && s.oneOf[0].type === "string");
    check("S2 not", s.not.type === "string");
    // a, nested.b, list.items, tuple[0], tuple[1], bag.additionalProperties,
    // $defs.d1, definitions.d2, allOf[0], anyOf[0], oneOf[0], not = 12
    check("S2 counted every node", r.normalized === 12, `normalized=${r.normalized}`);

    // -- PURITY: the shim's object is also read elsewhere; it must be untouched
    check("S2 pure: input unmodified", sameJson(deep, before), json(deep));
    check("S2 pure: returns a new object", s !== deep);

    // -- IDEMPOTENCY
    const second = norm(s);
    check("S2 idempotent: no further changes", second.normalized === 0 && sameJson(second.schema, s), json(second));

    // -- key ORDER preserved, inferred type appended
    const ordered = norm({ description: "d", enum: ["a"], default: "a" });
    check("S2 key order preserved", json(ordered.schema) === json({ description: "d", enum: ["a"], default: "a", type: "string" }), json(ordered.schema));

    // -- non-object inputs pass through
    for (const v of [undefined, null, true, false, 7, "x"]) {
      const p = norm(v);
      check(`S2 passthrough ${json(v) ?? "undefined"}`, p.schema === v && p.normalized === 0);
    }

    // -- a cycle must terminate, not hang or blow the stack
    const cyc = { type: "object", properties: { self: null, leaf: { enum: ["c"] } } };
    cyc.properties.self = cyc;
    const rc = norm(cyc);
    check("S2 cycle terminates", rc.schema.properties.leaf.type === "string", json(rc.normalized));
    check("S2 cycle node returned verbatim", rc.schema.properties.self === cyc);

    // -- a repeated (shared, non-cyclic) reference is resolved once
    const shared = { enum: ["s"] };
    const rr = norm({ properties: { a: shared, b: shared }, type: "object" });
    check("S2 shared ref normalized once", rr.normalized === 1 && rr.schema.properties.a === rr.schema.properties.b, json(rr));

    // -- pathological depth must not blow the stack
    let deepest = { enum: ["bottom"] };
    for (let i = 0; i < 5000; i++) deepest = { type: "object", properties: { n: deepest } };
    let threw = null;
    try {
      norm(deepest);
    } catch (e) {
      threw = e;
    }
    check("S2 pathological depth survives", threw === null, String(threw));
  },

  // ---------- S3: a normalization failure must never cost the session its tools
  async "s3-normalize-fallback"() {
    const boom = { type: "object", __boom: true, properties: { t: { enum: ["a", "b"] } } };
    const origKeys = Object.keys;
    // Fault injection at the boundary: real (JSON-parsed) schemas cannot throw,
    // so the only way to exercise the fallback is to make the walk itself fail.
    Object.keys = (o) => {
      if (o && typeof o === "object" && o.__boom) throw new Error("normalize exploded");
      return origKeys(o);
    };
    let h;
    try {
      h = await boot({ FAKE_EXTRA_TOOLS: JSON.stringify([{ name: "a2a_boom", inputSchema: boom }]) });
      await waitConnected(h);
    } finally {
      Object.keys = origKeys;
    }
    const reg = h.tools.get("a2a_boom")?.parameters;
    check("S3 tool still registered", !!reg, "missing");
    check("S3 original schema passed through unchanged", sameJson(reg, boom), json(reg));
    check("S3 no invented type on the enum node", !("type" in (reg?.properties?.t ?? {})), json(reg?.properties?.t));
    const s = await h.status();
    check("S3 failure counted", s.counters.schema_failures === 1, json(s.counters));
    check("S3 other tools still normalized", h.tools.get("a2a_send").parameters.properties.type.type === "string");
    check("S3 the other 2 tools still registered", h.tools.has("a2a_send") && h.tools.has("a2a_peers"));
    check("S3 connection unaffected", s.state === "connected" && s.tools === 3, json(s));
    h.sessionShutdown();
  },
};

const fn = scenarios[scenario];
if (!fn) {
  console.error(`unknown scenario: ${scenario}\nknown: ${Object.keys(scenarios).join(", ")}`);
  process.exit(2);
}

try {
  await fn();
} catch (e) {
  failed++;
  results.push(`  FAIL <scenario threw> :: ${e?.stack ?? e}`);
}
if (liveFixture) await liveFixture.close();
report();
await sleep(150);
process.exit(failed === 0 ? 0 : 1);
