/**
 * a2a-shim-bridge — makes a Pi agent a node on the Alloyium A2A
 * dev fleet by acting as an MCP stdio client to the release-pinned Rust
 * `a2a-shim` binary, which in turn talks to the host-local a2a-core. This
 * extension spawns the shim, proxies every shim tool into Pi via
 * `pi.registerTool`, and delivers inbound A2A messages into the Pi session as
 * model turns attributed to the sending peer.
 *
 * adaptive-compaction:hold queues inbound prompts until adaptive-compaction:release.
 * The notify lane bypasses the hold. Without these events, delivery stays unchanged.
 * Pi throws "Cannot submit a prompt while compaction is in progress" and swallows
 * the sendUserMessage error. The bridge cannot observe that failure, so it must hold.
 *
 * The shim + core own NATS and signing. The separate live-config reader owns
 * the Redis configuration subscription; this file owns MCP transport + Pi glue.
 *
 * Shim MCP protocol (newline-delimited JSON-RPC 2.0 over the child's
 * stdin/stdout; one compact JSON object per line):
 *   1. -> request  initialize (id 1) { protocolVersion, capabilities, clientInfo }
 *   2. -> notify   notifications/initialized (no id)
 *   3. -> request  tools/list (id 2) -> result.tools: {name,description,inputSchema}[]
 *   *  -> request  tools/call { name, arguments } (id 3+) per Pi tool invocation
 *   <- inbound  notifications/claude/channel (no id) — an A2A event. The shim
 *      forwards the core's notification verbatim (a2a_core.ts _doAddUdsSession):
 *        params.content : string — the message body (core-sanitized, truncated)
 *        params.meta    : buildA2AAttrs(env, subject, kind), i.e. the sender's
 *                         envelope attrs merged first, then the unspoofable
 *                         structural keys { feed:"a2a", kind:"direct"|"topic",
 *                         subject, from, to, type, id, ts, thread?, corr? },
 *                         plus notifId (=== id) when kind === "direct".
 *      There is NO params.text and NO params.message.
 *
 * Runtime configuration is an audited database projection in Redis. The only
 * environment inputs bootstrap that connection or point at Vault secret files.
 */

import { dirname, join, relative, isAbsolute } from "node:path";
import { LiveConfig, liveConfigFromEnvironment, type BridgeConfig, type Revision } from "./live-config.ts";
import { version as packageVersion } from "../package.json";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { accessSync, constants as fsConstants, lstatSync, readFileSync, existsSync } from "node:fs";
import type { Readable } from "node:stream";
import { Type } from "typebox";
import type { ExtensionAPI, ExtensionContext, ExtensionUIContext } from "@earendil-works/pi-coding-agent";

type TextContent = { type: "text"; text: string };
// `details` is required: ToolDefinition.execute must resolve to an
// AgentToolResult, whose `details` is not optional. Every return path sets it.
type ToolResult = { content: TextContent[]; isError: boolean; details: unknown };
type Pending = { resolve: (v: unknown) => void; reject: (e: unknown) => void; timer: ReturnType<typeof setTimeout> };
type ShimTool = { name: string; description?: string; inputSchema?: unknown };

type InboundKind = "direct" | "topic";
type InboundType = "msg" | "request" | "reply";
/** Delivery lanes. `off` is operator-only (a default, never a per-message override). */
type Lane = "steer" | "followUp" | "nextTurn" | "notify";
type DefaultLane = Lane | "off";
type ConnState = "connecting" | "connected" | "reconnecting" | "down" | "stopped";
type SessionHold = { holding: boolean; since: number };

interface InboundEvent {
  body: string; // params.content
  kind: InboundKind;
  from: string;
  to: string;
  type: InboundType;
  id: string;
  ts: string;
  subject?: string;
  thread?: string;
  corr?: string;
  notifId?: string;
  dedupeKey?: string; // notifId ?? id
  lane?: Lane; // per-message override parsed from meta.lane
  meta: Record<string, unknown>; // raw, for tool details / renderers
}

// These constants identify the logging source and MCP protocol, not deployment knobs.
const TAG = "[a2a-shim-bridge]";
const INBOUND_METHOD = "notifications/claude/channel";
const INIT_PARAMS = {
  protocolVersion: "2024-11-05",
  capabilities: { experimental: { "claude/channel": {} } },
  clientInfo: { name: "pi-a2a-shim-bridge", version: packageVersion },
};

/** Attach the package bridge using the shared live configuration plane. */
export default function (pi: ExtensionAPI): void {
  attachBridge(pi);
}

// Pi's session event bus is shared by all extension API objects. This is a
// protocol identifier; the claim must be synchronous to prevent duplicate readers.
const CLAIM_EVENT = "alloyium:pi-a2a:claim";
function isClaim(request: unknown): request is { active: boolean; version: string } {
  if (!isSchemaNode(request)) return false;
  try {
    const active = Object.getOwnPropertyDescriptor(request, "active");
    const version = Object.getOwnPropertyDescriptor(request, "version");
    return active?.writable === true && typeof active.value === "boolean" &&
      version?.writable === true && typeof version.value === "string";
  } catch { return false; }

}
function attachBridge(pi: ExtensionAPI): void {
  let live: LiveConfig | undefined;
  try { live = liveConfigFromEnvironment(); }
  catch { console.error(`${TAG} invalid config bootstrap; bridge dormant`); return; }
  if (!live) return;
  const claim = { active: false, version: "" };
  pi.events.emit(CLAIM_EVENT, claim);
  if (claim.active) {
    console.error(`${TAG} duplicate load skipped (active bridge ${claim.version}); remove the legacy extension declaration`);
    return;
  }
  const releaseClaim = pi.events.on(CLAIM_EVENT, (request: unknown) => {
    if (!isClaim(request)) return;
    request.active = true;
    request.version = packageVersion;
  });
  let bridge: ShimBridge | undefined;
  let context: ExtensionContext | undefined;
  let closed = false;
  // Compaction belongs to the Pi session, including periods before the first
  // valid config and while transport activation is disabled or unavailable.
  const hold: SessionHold = { holding: false, since: 0 };
  const holdSubscriptions = [
    pi.events.on("adaptive-compaction:hold", () => {
      if (hold.holding) return;
      hold.holding = true;
      hold.since = Date.now();
      bridge?.holdChanged();
    }),
    pi.events.on("adaptive-compaction:release", () => {
      hold.holding = false;
      hold.since = 0;
      bridge?.holdChanged();
    }),
  ];
  pi.on("session_start", (_event, ctx) => { context = ctx; bridge?.attachContext(ctx); });
  pi.on("session_shutdown", async () => {
    closed = true;
    live.close();
    for (const unsubscribe of holdSubscriptions) unsubscribe();
    try { await bridge?.shutdown(); }
    finally { releaseClaim(); }
  });
  live.start(revision => {
    if (closed) return;
    if (!revision || !revision.config.enabled) {
      bridge?.suspend(revision);
      return;
    }
    if (bridge) { bridge.applyConfig(revision); return; }
    bridge = new ShimBridge(pi, revision, live.childBootstrap(), hold);
    bridge.registerStatusTool();
    if (context) bridge.attachContext(context);
    pi.registerCommand("a2a-reconnect", {
      description: "Force the a2a-shim bridge to reconnect now",
      handler: async (_args, ctx) => { bridge?.forceReconnect(); ctx.ui.notify("a2a: reconnect requested", "info"); },
    });
    const current = bridge;
    void current.start().catch(e => current.handleStartFailure(e));
  });
}

class ShimBridge {
  private shimBin = "";

  private get defaultLane(): DefaultLane { return this.revision.config.lane; }
  private get toolTimeoutMs(): number { return this.revision.config.limits.toolTimeoutMs; }
  private get limits(): BridgeConfig["limits"] { return this.revision.config.limits; }
  private readonly pending = new Map<number, Pending>();
  private child?: ReturnType<typeof spawn>;
  /** Bumped per spawn so a dead child's late events cannot tear down its successor. */
  private childGen = 0;
  /** Revoked before teardown: a live child can outlast its accepted revision. */
  private transportEpoch = 0;
  private idCounter = 3; // ids 1 (initialize) and 2 (tools/list) reserved for the handshake
  private connected = false;
  private exited = false;
  private toolCount = 0;
  private readonly advertisedTools = new Set<string>();
  private readonly retiredTools = new Set<string>();
  private readonly restoreTools = new Set<string>();
  /** Ring of the child's most recent stderr lines; the shim reports the real
   *  handshake rejection reason (e.g. `session_exists`) there and nowhere else. */
  private stderrTail: string[] = [];

  // ---- UI + readiness (ctx.ui captured from session_start) ------------------
  private ui?: ExtensionUIContext;
  private ready = false;
  private readonly pendingInbound: InboundEvent[] = [];
  private get holding(): boolean { return this.hold.holding; }
  private get holdSince(): number { return this.hold.since; }
  private holdTimer?: ReturnType<typeof setTimeout>;
  private flushing = false;

  // ---- dedupe: lives on the bridge so it survives a shim respawn ------------
  private readonly seen = new Set<string>();
  private readonly seenOrder: string[] = [];

  // ---- connection state / respawn ------------------------------------------
  private state: ConnState = "connecting";
  private respawnAttempt = 0;
  private respawnTimer?: ReturnType<typeof setTimeout>;
  private dwellTimer?: ReturnType<typeof setTimeout>;
  private shuttingDown = false;
  private shutdownPromise?: Promise<void>;
  /** Include children whose transports exited before their processes did. */
  private readonly terminations = new Map<ReturnType<typeof spawn>, Promise<void>>();
  private suspended = false;
  private lastError: string | null = null;
  private startFailReason?: string;

  private readonly counters = {
    hold_expired: 0,
    delivered: 0,
    duplicates: 0,
    suppressed: 0,
    dropped_overflow: 0,
    dropped_shutdown: 0,
    dropped_oversize: 0,
    undeliverable: 0,
    unroutable: 0,
    /** Schema nodes given an inferred `type` across the CURRENT tool set. */
    schema_normalized: 0,
    /** Tools whose schema failed normalization and were registered verbatim. */
    schema_failures: 0,
  };

  constructor(private readonly pi: ExtensionAPI, private revision: Revision, private readonly bootstrap: Record<string, string>, private readonly hold: SessionHold) {
    if (this.holding) this.armHoldWatchdog();
  }

  /** Apply a validated audited revision without restarting the Pi session. */
  applyConfig(revision: Revision): void {
    if (revision.revision === this.revision.revision && !this.suspended) return;
    this.suspended = false;
    this.revision = revision;
    this.invalidateTransport("live configuration changed");
    // A revision replaces the child transport too: identity, binary, schema and
    // every in-flight timer must use the new revision, never a cached old value.
    this.clearRespawnTimer();
    this.clearDwellTimer();
    if (this.holdTimer) clearTimeout(this.holdTimer);
    if (this.holding) this.armHoldWatchdog();
    while (this.seenOrder.length > this.limits.seenCap) this.forget(this.seenOrder[0]);
    this.trimPending();
    while (this.stderrTail.length > this.limits.stderrTail) this.stderrTail.shift();
    this.forceReconnect();
  }

  async start(): Promise<void> {
    if (this.suspended || this.shuttingDown) return;
    this.setState("connecting");
    this.spawnChild();
    const generation = this.childGen;
    const epoch = this.transportEpoch;
    const current = (): boolean => !this.suspended && !this.shuttingDown &&
      generation === this.childGen && epoch === this.transportEpoch;
    let listed: { tools?: ShimTool[] } | undefined;
    try {
      await this.request("initialize", INIT_PARAMS, 1, this.limits.handshakeTimeoutMs);
      if (!current()) return;
      this.notifyRpc("notifications/initialized");
      listed = (await this.request("tools/list", {}, 2, this.limits.handshakeTimeoutMs)) as typeof listed;
      if (!current()) return;
    } catch (e) {
      // Revocation already owns teardown/respawn. A stale rejection must not
      // reach handleStartFailure and kill a replacement transport.
      if (!current()) return;
      throw e;
    }
    const tools = Array.isArray(listed?.tools) ? listed!.tools : [];
    // The schema counters describe the tool set currently registered, not a
    // lifetime total: every respawn re-registers the same ~33 schemas, and an
    // ever-growing count would say nothing useful about what the model sees.
    this.counters.schema_normalized = 0;
    this.counters.schema_failures = 0;
    // registerTool is idempotent by name (loader.js: extension.tools.set(name, …)
    // + refreshTools()), so re-registering after a respawn overwrites cleanly.
    this.reconcileTools(tools);
    this.connected = true;
    // Do NOT reset the backoff here. A successful handshake proves the shim
    // started, not that it will stay up — and a shim that dies right after
    // `tools/list` would otherwise reset the counter on every cycle, pinning
    // the backoff at ~1s and hammering the shared live a2a-core indefinitely.
    // The counter is forgiven only after RESPAWN_DWELL_MS of continuous uptime.
    this.armDwellReset();
    this.lastError = null;
    this.setState("connected");
    this.flushPending();
    console.error(`${TAG} connected: proxied ${tools.length} tool(s) from a2a-shim (lane=${this.defaultLane})`);
  }

  registerStatusTool(): void {
    this.safeRegister({
      name: "a2a_shim_status",
      label: "A2A Shim Status",
      description: "Show a2a-shim bridge status: connection state, respawn attempts and inbound counters.",
      parameters: Type.Object({}),
      execute: async (): Promise<{ content: TextContent[]; details: unknown }> => {
        const status = {
          package_version: packageVersion,
          config_audit: { revision: this.revision.revision, actor: this.revision.actor, reason: this.revision.reason, rollbackOf: this.revision.rollbackOf, sha256: this.revision.sha256 },
          ok: this.connected && this.state === "connected",
          state: this.state,
          agent_id: this.revision.config.identity.agentId,
          core_sock: this.revision.config.identity.coreSocket,
          shim_bin: this.shimBin,
          connected: this.connected,
          tools: this.toolCount,
          default_lane: this.defaultLane,
          holding: this.holding,
          queued: this.pendingInbound.length,
          respawn_attempts: this.respawnAttempt,
          last_error: this.lastError,
          counters: {
            hold_expired: this.counters.hold_expired,
            delivered: this.counters.delivered,
            duplicates: this.counters.duplicates,
            suppressed: this.counters.suppressed,
            queued: this.pendingInbound.length,
            dropped_overflow: this.counters.dropped_overflow,
            dropped_shutdown: this.counters.dropped_shutdown,
            dropped_oversize: this.counters.dropped_oversize,
            undeliverable: this.counters.undeliverable,
            unroutable: this.counters.unroutable,
            schema_normalized: this.counters.schema_normalized,
            schema_failures: this.counters.schema_failures,
          },
        };
        return { content: [{ type: "text", text: JSON.stringify(status) }], details: status };
      },
    });
  }

  // ---- lifecycle ----------------------------------------------------------

  /**
   * Capture the live UI context. Only `ctx.ui` is retained: in TUI mode it is a
   * set of arrow functions closed over the live InteractiveMode, so it stays
   * valid for the session's lifetime. Other ctx fields (notably ctx.signal) are
   * point-in-time and must not be cached.
   */
  attachContext(ctx: ExtensionContext): void {
    this.ui = ctx.ui;
    this.ready = true;
    this.syncActiveTools();
    this.renderState();
    this.renderDropWarning();
    // Anything that failed to parse or deliver before the UI existed was only
    // ever a console.error; replay it now that there is somewhere to say it.
    if (this.counters.undeliverable > 0) {
      this.toast(
        `a2a: ${this.counters.undeliverable} inbound event(s) undeliverable before this session started (see a2a_shim_status)`,
        "warning",
      );
    }
    this.flushPending();
  }

  /**
   * Terminate the child before pi discards this extension instance. Fires for
   * every session_shutdown reason (quit | reload | new | resume | fork); each of
   * those replaces the session and builds a fresh extension instance, so this
   * bridge is never reused afterwards.
   */
  shutdown(): Promise<void> {
    if (this.shutdownPromise) return this.shutdownPromise;
    this.shuttingDown = true;
    this.invalidateTransport("session shutdown");
    this.clearHold();
    this.clearRespawnTimer();
    this.clearDwellTimer();
    const child = this.child;
    this.ui?.setStatus("a2a", undefined);
    this.ui?.setStatus("a2a-drop", undefined);
    this.ui = undefined;
    this.ready = false;
    // Anything still queued dies with this instance. Name it on the console so
    // it is recoverable from the core's inbox rather than lost without trace.
    if (this.pendingInbound.length > 0) {
      const discarded = this.pendingInbound.splice(0, this.pendingInbound.length);
      this.counters.dropped_shutdown += discarded.length;
      const ids = discarded.map((e) => e.notifId ?? e.id ?? "?").join(",");
      console.error(
        `${TAG} ${discarded.length} queued inbound event(s) discarded at session teardown: ${truncate(ids, this.limits.diagnosticChars)} — recover with a2a-inbox-messages {action:"list", handled:false}`,
      );
    }
    if (!child) {
      this.setState("stopped");
    } else {
      this.killChild(child);
    }
    // Pi exits after awaiting this handler. Retain referenced termination
    // timers and wait for every child, including a retired broken transport.
    this.shutdownPromise = Promise.all(this.terminations.values()).then(() => {});
    return this.shutdownPromise;
  }

  /** Stop only transport; retain session holds, queues and dedupe until shutdown. */
  suspend(revision?: Revision): void {
    if (this.suspended && (!revision || revision.revision === this.revision.revision)) return;
    if (revision) this.revision = revision;
    this.suspended = true;
    this.invalidateTransport("live configuration unavailable or disabled");
    this.clearRespawnTimer();
    this.clearDwellTimer();
    if (this.holdTimer) clearTimeout(this.holdTimer);
    this.holdTimer = undefined;
    this.trimPending();
    while (this.seenOrder.length > this.limits.seenCap) this.forget(this.seenOrder[0]);
    this.reconcileTools([]);
    if (this.child) this.killChild(this.child);
    this.setState("stopped");
  }

  /** `/a2a-reconnect`: clear the backoff and try again right now. */
  forceReconnect(): void {
    if (this.shuttingDown || this.suspended) return;
    this.invalidateTransport("transport reconnect requested");
    this.clearDwellTimer();
    this.setState("reconnecting");
    this.clearRespawnTimer();
    this.respawnAttempt = 0;
    const child = this.child;
    if (child) {
      // Let the exit handler drive the respawn so there is only one spawn path.
      this.killChild(child);
      return;
    }
    this.exited = false;
    void this.start().catch((e) => this.handleStartFailure(e));
  }

  /**
   * A rejected handshake does not necessarily mean the child died (e.g. an
   * initialize timeout). Kill it so no shim is left owning the core session,
   * and let the exit handler run the backoff.
   */
  handleStartFailure(e: unknown): void {
    if (this.shuttingDown || this.suspended) return;
    const reason = `start failed: ${msg(e)}`;
    const child = this.child;
    if (this.exited || !child) {
      this.onExit(reason);
      return;
    }
    this.startFailReason = reason;
    // A rejecting shim can flush its diagnostic after its RPC error. Give it
    // a bounded chance to exit. Timeouts and transport failures stop at once.
    if (e instanceof RpcError && child.exitCode === null && child.signalCode === null) {
      const timer = setTimeout(() => {
        if (this.child === child && child.exitCode === null && child.signalCode === null) {
          this.killChild(child);
        }
      }, this.limits.killGraceMs);
      timer.unref();
      child.once("close", () => clearTimeout(timer));
      return;
    }
    this.killChild(child);
  }

  // ---- child process ------------------------------------------------------

  private spawnChild(): void {
    this.shimBin = resolveShimBin(this.revision.config.shim);
    const child = spawn(this.shimBin, [], { stdio: ["pipe", "pipe", "pipe"], env: { ...this.bootstrap, ...this.revision.config.secretFiles } });
    this.child = child;
    this.stderrTail = [];
    // Late events from a superseded child must never tear down its successor.
    const gen = ++this.childGen;
    const epoch = this.transportEpoch;
    const current = (): boolean => gen === this.childGen;
    child.on("error", (e) => {
      if (!current()) return;
      console.error(`${TAG} spawn error: ${msg(e)}`);
      this.onExit(`spawn error: ${msg(e)}`);
    });
    // 'exit' can fire before the last stderr chunk is read, so `last_error`
    // would miss the shim's rejection reason (CI run 991, M3). 'close' fires
    // only after the process exited AND its stdio streams ended: that is the
    // completion signal. A grandchild that inherited a pipe can hold it open,
    // so after the live kill grace the bridge closes its ends of the pipes.
    child.on("exit", () => {
      if (!current()) return;
      this.boundCloseWait(child);
    });
    child.on("close", (code, signal) => {
      if (!current()) return;
      this.onExit(`exit code=${code} signal=${signal}`);
    });
    // Every child stream needs an 'error' listener. Between the child's death
    // and Node's stream teardown, `stdin.destroyed` is still false and write()
    // returns normally; the EPIPE arrives ASYNCHRONOUSLY as an 'error' event,
    // so no try/catch around write() can catch it. With no listener that is an
    // uncaught exception and the whole pi session dies with it.
    for (const [label, stream] of [
      ["stdin", child.stdin],
      ["stdout", child.stdout],
      ["stderr", child.stderr],
    ] as const) {
      stream?.on("error", (e: unknown) => {
        if (!current()) return;
        this.handleStreamError(label, e);
      });
    }
    if (child.stdout) {
      this.readLines(child.stdout, "stdout", (line) => {
        if (!current()) return;
        // Keep shutdown's existing discard accounting, but never accept
        // responses or inbound delivery from a revoked live configuration.
        if (epoch !== this.transportEpoch && !this.shuttingDown) return;
        try {
          this.handleLine(line);
        } catch (e) {
          console.error(`${TAG} line handler error: ${msg(e)}`);
        }
      });
    }
    if (child.stderr) {
      this.readLines(child.stderr, "stderr", (line) => {
        if (!current()) return;
        console.error(`[a2a-shim stderr] ${line}`);
        const trimmed = line.trim();
        if (!trimmed) return;
        this.stderrTail.push(trimmed);
        while (this.stderrTail.length > this.limits.stderrTail) this.stderrTail.shift();
      });
    }
  }

  /**
   * A broken stdio stream is a dead transport even when the process lingers, so
   * reap the child and drive the normal respawn path instead of dying.
   */
  private handleStreamError(which: "stdin" | "stdout" | "stderr", e: unknown): void {
    const reason = `child ${which} error: ${msg(e)}`;
    console.error(`${TAG} ${reason}`);
    const child = this.child;
    // The stream is gone but the process may still be alive and still owning the
    // core session; kill it so the respawn cannot hit `session_exists`.
    if (child && !this.exited) this.killChild(child);
    this.onExit(reason);
  }

  /**
   * Newline-delimited reader with a hard frame cap. `readline.createInterface`
   * has no max line length, so a newline-less stream would grow its buffer
   * without bound inside the pi process; over-long frames are dropped, counted
   * and logged, and the reader resynchronises on the next newline.
   */
  private readLines(stream: Readable, label: string, onLine: (line: string) => void): void {
    let buf = "";
    let discarding = false;
    stream.setEncoding("utf8");
    stream.on("data", (chunk: string) => {
      buf += chunk;
      for (;;) {
        const nl = buf.indexOf("\n");
        if (nl < 0) break;
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 1);
        if (discarding) {
          discarding = false; // this newline only terminates the dropped frame
          continue;
        }
        if (line.length > this.limits.maxLineChars) {
          this.counters.dropped_oversize++;
          console.error(`${TAG} ${label} frame exceeded live bound; dropped`);
          continue;
        }
        onLine(line);
      }
      if (buf.length > this.limits.maxLineChars) {
        this.counters.dropped_oversize++;
        console.error(
          `${TAG} ${label} frame exceeded ${this.limits.maxLineChars} chars without a newline; dropped (dropped_oversize=${this.counters.dropped_oversize})`,
        );
        buf = "";
        discarding = true;
      }
    });
  }

  /**
   * Bound the wait between the child's 'exit' and its 'close'. Destroying the
   * read ends makes Node emit 'close', so the exit path always runs once.
   */
  private boundCloseWait(child: ReturnType<typeof spawn>): void {
    const t = setTimeout(() => {
      child.stdout?.destroy();
      child.stderr?.destroy();
    }, this.limits.killGraceMs);
    if (typeof t.unref === "function") t.unref();
    child.once("close", () => clearTimeout(t));
  }

  private killChild(child: ReturnType<typeof spawn>): void {
    if (this.terminations.has(child) || child.exitCode !== null || child.signalCode !== null) return;
    const grace = this.limits.killGraceMs;
    const termination = new Promise<void>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout>;
      const finish = (error?: Error): void => {
        clearTimeout(timer);
        child.off("exit", onExit);
        child.off("error", onError);
        error ? reject(error) : resolve();
      };
      const onExit = (): void => finish();
      const onError = (): void => {
        // A failed spawn never created a process to reap. Other errors do
        // not establish termination; the bounded kill path must still run.
        if (!child.pid) finish();
      };
      child.once("exit", onExit);
      child.on("error", onError);
      timer = setTimeout(() => {
        try { child.kill("SIGKILL"); } catch { /* confirm exit below */ }
        timer = setTimeout(() => finish(new Error("shim did not exit after forced termination")), grace);
      }, grace);
      try { child.kill("SIGTERM"); } catch { /* confirm exit or force termination */ }
    });
    this.terminations.set(child, termination);
    void termination.then(
      () => { this.terminations.delete(child); },
      error => { console.error(`${TAG} child termination failed: ${msg(error)}`); },
    );
  }

  private onExit(reason: string): void {
    if (this.exited) return;
    this.exited = true;
    this.invalidateTransport("shim exited");
    this.child = undefined;
    // The connection did not survive the dwell window, so the backoff counter
    // is NOT forgiven — this is what makes the cap unbypassable.
    this.clearDwellTimer();
    const why = this.startFailReason ?? reason;
    this.startFailReason = undefined;
    // The shim reports the real rejection (`session_exists`, `core unavailable`
    // detail, config errors) on stderr and nowhere else, so fold the tail in:
    // OPERATOR-PI.md tells the operator to look for it in `last_error`.
    const tail = this.stderrTail.filter((l) => l.length > 0);
    this.lastError = tail.length > 0 ? `${why} [shim stderr: ${tail.join(" | ")}]` : why;
    console.error(`${TAG} shim exited: ${this.lastError}`);
    if (this.shuttingDown || this.suspended) {
      this.setState("stopped");
      return;
    }
    if (this.respawnAttempt >= this.limits.respawnMaxAttempts) {
      // Past the fast-backoff cap we do NOT stay down: an unattended session
      // that has gone deaf is the exact failure this bridge exists to prevent.
      // Drop to a slow heartbeat (one connect attempt every 5 minutes) so the
      // session self-heals when the core or the peer session comes back, while
      // keeping the load on the shared live core negligible.
      const alreadyDown = this.state === "down";
      this.setState("down");
      if (!alreadyDown) {
        this.toast(
          `a2a: shim down after ${this.limits.respawnMaxAttempts} attempts (${this.lastError}); retrying every ${this.limits.respawnHeartbeatMs}ms. /a2a-reconnect to retry now.`,
          "error",
        );
      }
      this.scheduleRespawn(this.limits.respawnHeartbeatMs);
      return;
    }
    const base = Math.min(this.limits.respawnMaxMs, this.limits.respawnBaseMs * 2 ** this.respawnAttempt);
    const delay = base;
    this.respawnAttempt++;
    this.setState("reconnecting", `${Math.round(delay / 1000)}s (${this.respawnAttempt}/${this.limits.respawnMaxAttempts})`);
    this.scheduleRespawn(delay);
  }

  private scheduleRespawn(delayMs: number): void {
    this.clearRespawnTimer();
    const t = setTimeout(() => {
      this.respawnTimer = undefined;
      if (this.shuttingDown || this.suspended) return;
      this.exited = false; // allow a fresh spawn
      void this.start().catch((e) => this.handleStartFailure(e));
    }, delayMs);
    if (typeof t.unref === "function") t.unref();
    this.respawnTimer = t;
  }

  private clearRespawnTimer(): void {
    if (this.respawnTimer) {
      clearTimeout(this.respawnTimer);
      this.respawnTimer = undefined;
    }
  }

  /**
   * Forgive the backoff only once the connection has stayed up for the dwell
   * window (H1). Armed on a successful handshake, cancelled by `onExit`, so a
   * connect-then-die shim keeps climbing 1s → 2s → … → 30s → `down`.
   * Unref'd: it must never hold the pi process open.
   */
  private armDwellReset(): void {
    this.clearDwellTimer();
    const t = setTimeout(() => {
      this.dwellTimer = undefined;
      this.respawnAttempt = 0;
    }, this.limits.respawnDwellMs);
    if (typeof t.unref === "function") t.unref();
    this.dwellTimer = t;
  }

  private clearDwellTimer(): void {
    if (this.dwellTimer) {
      clearTimeout(this.dwellTimer);
      this.dwellTimer = undefined;
    }
  }

  private setState(state: ConnState, detail?: string): void {
    this.state = state;
    this.renderState(detail);
  }

  /**
   * Paint connection state into the footer. console.error is invisible in the
   * TUI (the renderer paints over stderr), so the status bar is the only
   * always-visible surface for state the operator must see.
   */
  private renderState(detail?: string): void {
    const text =
      this.state === "connected"
        ? `a2a ● ${this.toolCount} tools`
        : this.state === "connecting"
          ? `a2a ◌ connecting`
          : this.state === "reconnecting"
            ? `a2a ◌ reconnect in ${detail ?? "…"}`
            : this.state === "down"
              ? `a2a ✕ down — retrying every ${this.limits.respawnHeartbeatMs}ms (/a2a-reconnect)`
              : `a2a — stopped`;
    this.ui?.setStatus("a2a", truncate(`${text} hold=${this.holding} queued=${this.pendingInbound.length}`, this.limits.statusTextChars));
  }

  /**
   * Toast when there is a UI, console otherwise. `ui` is unset before
   * `session_start` and again after `shutdown()`, and a bare `this.ui?.notify`
   * in those windows is a silent no-op — the operator would never learn that an
   * inbound event was rejected or that a dispatch failed.
   */
  private toast(text: string, level: "info" | "warning" | "error"): void {
    if (this.ui) this.ui.notify(text, level);
    else console.error(`${TAG} ${level}: ${text}`);
  }

  /** Persistent, never auto-cleared: a real (bounded, recoverable) drop happened. */
  private renderDropWarning(): void {
    if (this.counters.dropped_overflow === 0) return;
    this.ui?.setStatus(
      "a2a-drop",
      `a2a ⚠ ${this.counters.dropped_overflow} inbound dropped — recover with a2a-inbox-messages`,
    );
  }

  // ---- JSON-RPC framing ---------------------------------------------------

  /** Revoke RPCs synchronously, before a child gets its termination grace. */
  private invalidateTransport(reason: string): void {
    this.transportEpoch++;
    this.connected = false;
    for (const pending of [...this.pending.values()]) pending.reject(new Error(reason));
  }

  private write(obj: unknown): void {
    const child = this.child;
    if (!child || !child.stdin || child.stdin.destroyed) throw new Error("shim stdin unavailable");
    child.stdin.write(JSON.stringify(obj) + "\n");
  }

  private notifyRpc(method: string, params?: unknown): void {
    try {
      this.write(params === undefined ? { jsonrpc: "2.0", method } : { jsonrpc: "2.0", method, params });
    } catch (e) {
      console.error(`${TAG} notify write failed (${method}): ${msg(e)}`);
    }
  }

  private request(method: string, params: unknown, id: number, timeoutMs: number, signal?: AbortSignal): Promise<unknown> {
    return new Promise<unknown>((resolve, reject) => {
      let settled = false;
      const finish = (fn: (v: unknown) => void, v: unknown): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (signal) signal.removeEventListener("abort", onAbort);
        this.pending.delete(id);
        fn(v);
      };
      const onAbort = (): void => finish(reject, new Error("aborted"));
      const timer = setTimeout(() => finish(reject, new Error("timeout")), timeoutMs);
      this.pending.set(id, {
        resolve: (v) => finish(resolve, v),
        reject: (e) => finish(reject, e),
        timer,
      });
      if (signal) {
        if (signal.aborted) return finish(reject, new Error("aborted"));
        signal.addEventListener("abort", onAbort, { once: true });
      }
      try {
        this.write({ jsonrpc: "2.0", id, method, params });
      } catch (e) {
        finish(reject, e instanceof Error ? e : new Error(String(e)));
      }
    });
  }

  private handleLine(line: string): void {
    const trimmed = line.trim();
    if (!trimmed) return;
    let m: any;
    try {
      m = JSON.parse(trimmed);
    } catch {
      return; // tolerate non-JSON log noise on stdout
    }
    if (!m || typeof m !== "object") return;
    // Response: numeric id + result|error -> settle the correlated request.
    if (typeof m.id === "number" && ("result" in m || "error" in m)) {
      const p = this.pending.get(m.id);
      if (!p) return;
      // Reject with a real Error carrying the JSON-RPC payload: the shim reports
      // first-connect failures as an error OBJECT, and `String(obj)` would turn
      // the only diagnosis the operator has into "[object Object]".
      if ("error" in m && m.error !== undefined) p.reject(rpcError(m.error));
      else p.resolve(m.result);
      return;
    }
    // Channel notifications are routed on their METHOD, not on the absence of an
    // id: a frame that carries a stray id is still an inbound A2A message and
    // must never be dropped on a technicality.
    if (typeof m.method === "string") {
      if (m.method === INBOUND_METHOD) {
        this.handleInbound(m.params);
        return;
      }
      // Any other notification (incl. the echoed notifications/initialized) is
      // ignored by design, and that is not a drop worth counting.
      if (m.id === undefined) return;
    }
    // Anything else (e.g. a server->client request) is out of scope — but it is
    // counted and logged, never dropped silently.
    this.counters.unroutable++;
    console.error(`${TAG} unroutable frame ignored (unroutable=${this.counters.unroutable}): ${truncate(trimmed, this.limits.diagnosticChars)}`);
  }

  // ---- tools --------------------------------------------------------------

  private reconcileTools(tools: ShimTool[]): void {
    const next = new Set(tools.filter(tool => typeof tool?.name === "string" && tool.name.length > 0).map(tool => tool.name));
    const active = this.activeTools();
    for (const name of this.advertisedTools) {
      if (next.has(name)) continue;
      if (active?.includes(name)) this.restoreTools.add(name);
      this.retiredTools.add(name);
      // Pi has no unregisterTool API. Replace its retained definition with an
      // inert, empty schema and exclude the name from the model's active set.
      this.safeRegister({
        name, label: name, description: "Unavailable in the current A2A shim tool set.",
        parameters: Type.Object({}), execute: async (): Promise<ToolResult> => errResult("A2A tool is unavailable in the current shim"),
      });
    }
    this.advertisedTools.clear();
    for (const name of next) this.advertisedTools.add(name);
    for (const tool of tools) if (tool && next.has(tool.name)) this.registerProxyTool(tool);
    this.toolCount = next.size;
    this.syncActiveTools();
  }

  private activeTools(): string[] | undefined {
    // Action methods are unavailable until Pi binds its runtime. Reconcile
    // again at session_start if the first handshake precedes that binding.
    if (!this.ready || typeof this.pi.getActiveTools !== "function") return;
    return this.pi.getActiveTools();
  }

  private syncActiveTools(): void {
    const active = this.activeTools();
    if (!active) return;
    const next = active.filter(name => !this.retiredTools.has(name) || this.advertisedTools.has(name));
    for (const name of this.restoreTools) {
      if (this.advertisedTools.has(name) && !next.includes(name)) next.push(name);
    }
    this.pi.setActiveTools(next);
    for (const name of this.advertisedTools) {
      this.retiredTools.delete(name);
      this.restoreTools.delete(name);
    }
  }

  private registerProxyTool(tool: ShimTool): void {
    if (!tool || !tool.name) return;
    this.safeRegister({
      name: tool.name,
      label: tool.name,
      description: tool.description ?? `A2A shim tool ${tool.name}`,
      // The shim's JSON Schema, normalized for strict validators (see
      // `normalizeToolSchema`). Pi accepts a plain object.
      parameters: (this.normalizeToolSchema(tool.name, tool.inputSchema) ?? Type.Object({})) as any,
      // NOTE: validated args are the 2nd arg (params), never the 1st.
      execute: (_toolCallId: string, params: any, signal: AbortSignal | undefined): Promise<ToolResult> =>
        this.callTool(tool.name, params, signal),
    });
  }

  /**
   * Make one shim schema safe for strict provider validators before it is
   * registered. See `normalizeJsonSchema`: the only change is an inferred
   * `type` on `enum` nodes that have none.
   *
   * Fail-soft by construction. Normalization is a convenience for one class of
   * provider, never a precondition for having tools: if it throws for any
   * reason the shim's own schema is registered unchanged (the behaviour that is
   * already proven against lenient providers) and the failure is counted and
   * logged rather than costing the session its A2A tools.
   */
  private normalizeToolSchema(name: string, schema: unknown): unknown {
    try {
      const { schema: out, normalized } = normalizeJsonSchema(schema, this.limits.schemaMaxDepth);
      this.counters.schema_normalized += normalized;
      return out;
    } catch (e) {
      this.counters.schema_failures++;
      console.error(`${TAG} schema normalization failed for ${name} (${msg(e)}); registering the shim schema unchanged`);
      return schema;
    }
  }

  private async callTool(name: string, params: unknown, signal?: AbortSignal): Promise<ToolResult> {
    if (!this.advertisedTools.has(name)) return errResult("A2A tool is unavailable in the current shim");
    if (this.shuttingDown || !this.connected || this.exited || !this.child) return errResult("a2a-shim not running");
    const epoch = this.transportEpoch;
    try {
      const result = (await this.request(
        "tools/call",
        { name, arguments: params ?? {} },
        this.nextId(),
        this.toolTimeoutMs,
        signal,
      )) as { content?: TextContent[]; isError?: boolean } | undefined;
      // A response can settle just before adoption, with this continuation
      // queued after it. Pending-map rejection alone cannot revoke that result.
      if (epoch !== this.transportEpoch) return errResult("a2a-shim transport superseded");
      return {
        content: result?.content ?? [{ type: "text", text: JSON.stringify(result) }],
        isError: !!result?.isError,
        details: {},
      };
    } catch (e) {
      // A rejected JSON-RPC error is the shim answering, not the transport
      // failing: return its payload verbatim (RpcError keeps the raw object).
      if (e instanceof RpcError) {
        return { content: [{ type: "text", text: JSON.stringify(e.payload) }], isError: true, details: {} };
      }
      // Everything else (timeout / aborted / shim exited / write failure) is a
      // transport failure -> "a2a-shim unavailable".
      if (e instanceof Error) return errResult(`a2a-shim unavailable: ${e.message}`);
      return { content: [{ type: "text", text: JSON.stringify(e) }], isError: true, details: {} };
    }
  }

  // ---- inbound A2A events -------------------------------------------------

  private handleInbound(params: any): void {
    let ev: InboundEvent | null = null;
    try {
      ev = parseInbound(params);
      if (!ev) {
        // NOT a silent drop: an unrecognised channel notification is surfaced.
        this.counters.undeliverable++;
        this.toast(`a2a: unrecognised channel notification (see a2a_shim_status)`, "warning");
        return;
      }
      if (ev.dedupeKey && this.seen.has(ev.dedupeKey)) {
        this.counters.duplicates++;
        return;
      }
      // Burn the dedupe key only AFTER the event has been committed. Remembering
      // it first means a message the bridge then drops (overflow) or fails to
      // deliver keeps its key, and the core's redelivery / `injected_assumed`
      // reopen is swallowed as a duplicate — a silent, permanent loss.
      if (this.deliver(ev) && ev.dedupeKey) this.remember(ev.dedupeKey);
    } catch (e) {
      this.counters.undeliverable++;
      if (ev?.dedupeKey) this.forget(ev.dedupeKey); // stay redeliverable
      this.toast(`a2a: inbound dispatch failed: ${msg(e)}`, "error");
    }
  }

  /** @returns true when the event reached a terminal disposition and its dedupe key may be burned. */
  private deliver(ev: InboundEvent): boolean {
    if (this.suspended && !this.shuttingDown) {
      this.enqueuePending(ev);
      return true;
    }
    // `off` is the operator's mute switch, so it is checked BEFORE the sender's
    // per-message override (a peer must not be able to un-mute the console) and
    // BEFORE the readiness gate — a muted console must not fill the pre-session
    // queue and trip a false, permanent "N inbound dropped" footer.
    if (this.defaultLane === "off") {
      this.counters.suppressed++;
      return true;
    }
    if (this.shuttingDown) {
      // The session is being torn down and both `ui` and the queue are about to
      // be discarded with this instance, so queueing here would destroy the
      // message silently. The shim has already acked it (the core marks the row
      // injected=1 and will not re-inject), so name it loudly on the console:
      // the inbox row is the recovery route.
      this.counters.dropped_shutdown++;
      console.error(
        `${TAG} inbound arrived during session teardown and was NOT delivered: id=${ev.id || "?"} notifId=${ev.notifId ?? "-"} from=${ev.from} — recover with a2a-inbox-messages {action:"list", handled:false}`,
      );
      return false;
    }
    if (!this.ready || !this.ui) {
      this.enqueuePending(ev);
      return true;
    }
    const lane = ev.lane ?? this.defaultLane;
    if (this.holding && lane !== "notify") {
      this.enqueuePending(ev);
      return true;
    }
    if (lane === "notify") {
      this.ui.notify(`a2a ${ev.kind} from ${ev.from}: ${firstLine(ev.body, this.limits.notifyChars)}`, "info");
      this.counters.delivered++;
      return true;
    }
    const text = renderInbound(ev);
    if (lane === "nextTurn") {
      // nextTurn is only available on sendMessage (custom message). It triggers
      // no turn: the content enters context with the operator's next prompt.
      this.pi.sendMessage(
        { customType: "a2a-inbound", content: text, display: true, details: ev.meta },
        { deliverAs: "nextTurn" },
      );
    } else {
      // lane is "steer" | "followUp". ALWAYS pass deliverAs: when the agent is
      // streaming and it is absent, prompt() throws and agent-session.js
      // swallows the error into runner.emitError -> permanent message loss.
      this.pi.sendUserMessage(text, { deliverAs: lane });
    }
    this.counters.delivered++;
    return true;
  }

  /** Reconcile the session's compaction state even while transport is paused. */
  holdChanged(): void {
    if (this.shuttingDown) return;
    if (this.holdTimer) clearTimeout(this.holdTimer);
    this.holdTimer = undefined;
    if (this.holding && !this.suspended) this.armHoldWatchdog();
    this.renderState();
    if (!this.holding) this.flushPending();
  }

  private armHoldWatchdog(): void {
    const remaining = this.limits.holdMaxMs - (Date.now() - this.holdSince);
    this.holdTimer = setTimeout(() => {
      if (!this.holding || this.shuttingDown) return;
      if (Date.now() - this.holdSince <= this.limits.holdMaxMs) {
        this.armHoldWatchdog();
        return;
      }
      this.clearHold();
      this.counters.hold_expired++;
      console.error(`${TAG} inbound compaction hold expired after ${this.limits.holdMaxMs}ms; flush queued events`);
      this.flushPending();
    }, Math.max(1, remaining + 1));
    this.holdTimer.unref();
  }

  private clearHold(): void {
    if (this.holdTimer) clearTimeout(this.holdTimer);
    this.holdTimer = undefined;
    this.hold.holding = false;
    this.hold.since = 0;
    this.renderState();
  }

  /** Queue events before session_start or during a compaction hold. */
  private enqueuePending(ev: InboundEvent): void {
    this.pendingInbound.push(ev);
    this.trimPending();
  }

  private trimPending(): void {
    while (this.pendingInbound.length > this.limits.pendingCap) {
      const dropped = this.pendingInbound.shift();
      this.counters.dropped_overflow++;
      if (dropped) {
        // Release the dedupe key: the core may redeliver this envelope and it
        // must not be swallowed as a duplicate on the way back in.
        if (dropped.dedupeKey) this.forget(dropped.dedupeKey);
        console.error(
          `${TAG} pre-session queue overflow, dropped: id=${dropped.id || "?"} notifId=${dropped.notifId ?? "-"} from=${dropped.from} — recover with a2a-inbox-messages {action:"list", handled:false}`,
        );
      }
    }
    if (this.counters.dropped_overflow > 0) this.renderDropWarning();
    this.renderState();
  }

  private flushPending(): void {
    if (this.flushing || this.holding || !this.ready || !this.ui || this.shuttingDown || this.suspended) return;
    this.flushing = true;
    try {
      // Remove only the next event. A new hold leaves the remainder queued in order.
      while (this.pendingInbound.length > 0 && !this.holding && !this.shuttingDown) {
        const ev = this.pendingInbound.shift()!;
        try {
          if (!this.deliver(ev) && ev.dedupeKey) this.forget(ev.dedupeKey);
        } catch (e) {
          this.counters.undeliverable++;
          if (ev.dedupeKey) this.forget(ev.dedupeKey);
          this.toast(`a2a: inbound dispatch failed: ${msg(e)}`, "error");
        }
      }
    } finally {
      this.flushing = false;
      this.renderState();
    }
  }

  /** Bounded FIFO of seen dedupe keys. On the bridge, so it survives respawn. */
  private remember(key: string): void {
    if (this.seen.has(key)) return;
    this.seen.add(key);
    this.seenOrder.push(key);
    if (this.seenOrder.length > this.limits.seenCap) {
      const evicted = this.seenOrder.shift();
      if (evicted !== undefined) this.seen.delete(evicted);
    }
  }

  /** Undo a `remember`: the event turned out not to be delivered after all. */
  private forget(key: string): void {
    if (!this.seen.delete(key)) return;
    const i = this.seenOrder.indexOf(key);
    if (i >= 0) this.seenOrder.splice(i, 1);
  }

  // ---- helpers ------------------------------------------------------------

  private nextId(): number {
    return this.idCounter++;
  }

  private safeRegister(tool: unknown): void {
    try {
      this.pi.registerTool(tool as any);
    } catch (e) {
      console.error(`${TAG} registerTool failed: ${msg(e)}`);
    }
  }
}

const str = (v: unknown): string | undefined => (typeof v === "string" && v.length > 0 ? v : undefined);

/**
 * Parse an inbound `notifications/claude/channel` into a typed event.
 * Wire shape (a2a_core.ts _doAddUdsSession -> serverRef.notification):
 *   params.content : string  — the message body (core-sanitized, truncated)
 *   params.meta    : buildA2AAttrs(env, subject, kind) + notifId when direct
 * Returns null when the notification is not a deliverable A2A message; the
 * caller surfaces that rather than dropping it silently.
 */
function parseInbound(params: any): InboundEvent | null {
  if (params == null || typeof params !== "object") return null;
  const meta = params.meta;
  if (meta == null || typeof meta !== "object") return null;
  if (meta.feed !== "a2a") return null;
  const kind: InboundKind | null = meta.kind === "direct" ? "direct" : meta.kind === "topic" ? "topic" : null;
  if (!kind) return null;
  if (typeof params.content !== "string") return null;
  const type: InboundType = meta.type === "request" ? "request" : meta.type === "reply" ? "reply" : "msg";
  const id = str(meta.id) ?? "";
  const notifId = kind === "direct" ? (str(meta.notifId) ?? id) : undefined;
  return {
    body: params.content,
    kind,
    from: str(meta.from) ?? "unknown-peer",
    to: str(meta.to) ?? "",
    type,
    id,
    ts: str(meta.ts) ?? "",
    subject: str(meta.subject),
    thread: str(meta.thread),
    corr: str(meta.corr),
    notifId,
    dedupeKey: notifId || id || undefined,
    lane: parseLane(meta.lane),
    meta: meta as Record<string, unknown>,
  };
}

/**
 * Render the text handed to the model. The routing footer goes AFTER the body
 * deliberately, so a long body cannot push the reply instruction out of view.
 * `corr` is only legal on type "reply" — the channel validator rejects it on
 * anything else — so it is only ever suggested when answering a request.
 */
function renderInbound(ev: InboundEvent): string {
  const head =
    ev.kind === "direct"
      ? `[a2a inbound · direct · from ${ev.from}]`
      : `[a2a inbound · topic ${ev.to.replace(/^topic:/, "")} · from ${ev.from}]`;
  const line1 = `from=${ev.from} to=${ev.to} type=${ev.type} id=${ev.id} ts=${ev.ts}`;
  const line2 = [
    ev.subject ? `subject=${ev.subject}` : "",
    ev.thread ? `thread=${ev.thread}` : "",
    ev.corr ? `corr=${ev.corr}` : "",
  ]
    .filter(Boolean)
    .join(" ");
  const foot =
    ev.kind === "topic"
      ? `[end a2a message · this was a broadcast on ${ev.to}; to answer the sender call a2a_send(to="${ev.from}", type="msg", body="…")]`
      : ev.type === "request"
        ? `[end a2a message · to answer this peer call a2a_send(to="${ev.from}", type="reply", corr="${ev.id}", body="…")]`
        : `[end a2a message · to answer this peer call a2a_send(to="${ev.from}", type="msg", body="…")]`;
  return [head, line1, line2, "", ev.body, "", foot].filter((s, i) => !(i === 2 && s === "")).join("\n");
}

/** Per-message lane override. Unknown values return undefined: never a drop. */
function parseLane(v: unknown): Lane | undefined {
  const s = typeof v === "string" ? v.trim().toLowerCase() : "";
  if (s === "steer") return "steer";
  if (s === "followup" || s === "follow_up" || s === "follow-up") return "followUp";
  if (s === "nextturn" || s === "next_turn" || s === "next-turn") return "nextTurn";
  if (s === "notify") return "notify";
  return undefined;
}

function firstLine(s: string, max: number): string {
  const line = s.split("\n", 1)[0] ?? "";
  return truncate(line, max);
}

// ---- JSON Schema normalization ---------------------------------------------
//
// The shim advertises valid JSON Schema, and this bridge passes it through by
// design. But `enum` constrains values on its own, so a node like
//   "type": { "enum": ["msg","request","reply"], "default": "msg" }   (a2a_send)
// is legal with NO `type` keyword — and some provider-side validators are
// stricter than the spec. Moonshot rejects the WHOLE tool set with
//   tools.function.parameters is not a valid moonshot flavored json schema,
//   details: <At path 'properties.type': type is not defined>
// which, since pi's configured default provider is moonshot/kimi-k3, makes a
// bare `./operator-pi.sh` fail on every request the moment A2A tools register.
//
// The fix belongs here, not in the shim: the schema is correct, the consumer is
// picky. This is deliberately the most conservative repair that clears the
// validator — infer `type` from the enum's own values, touch nothing else.

/** A JSON object node (not an array, not null). */
function isSchemaNode(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/**
 * Assign without letting a literal `__proto__` key mutate the prototype.
 * `JSON.parse` produces `__proto__` as an ordinary own property, but `obj[k]=v`
 * would set the prototype instead — silently dropping the key and changing the
 * object's semantics.
 */
function setSchemaKey(obj: Record<string, unknown>, key: string, value: unknown): void {
  if (key === "__proto__") Object.defineProperty(obj, key, { value, writable: true, enumerable: true, configurable: true });
  else obj[key] = value;
}

/**
 * Infer the JSON Schema `type` implied by an enum's values, or undefined when
 * it cannot be inferred WITHOUT guessing. Empty, mixed-type, or null/object/
 * array enums return undefined and leave the node untouched: a wrong `type` is
 * far worse than a missing one, because it would reject valid arguments.
 */
function inferEnumType(values: unknown[]): string | undefined {
  if (values.length === 0) return undefined;
  let allString = true;
  let allNumber = true;
  let allInteger = true;
  let allBoolean = true;
  for (const v of values) {
    if (v === null || typeof v === "object") return undefined; // null / object / array: never guess
    if (typeof v !== "string") allString = false;
    if (typeof v !== "boolean") allBoolean = false;
    if (typeof v !== "number" || !Number.isFinite(v)) {
      allNumber = false;
      allInteger = false;
    } else if (!Number.isInteger(v)) {
      allInteger = false;
    }
  }
  if (allString) return "string";
  if (allInteger) return "integer"; // only when EVERY value is an integer
  if (allNumber) return "number";
  if (allBoolean) return "boolean";
  return undefined; // mixed
}

/**
 * Return a copy of `schema` in which every node that has an `enum` but no
 * `type` gains the `type` implied by its enum values, plus how many nodes were
 * changed.
 *
 * Contract:
 *  - PURE. The input is never mutated; the shim's object is also what
 *    `a2a_shim_status` and any future reporting reads, and a hidden in-place
 *    edit would be a side effect at a distance.
 *  - IDEMPOTENT. A node that already has `type` is never touched, so
 *    normalizing an already-normalized schema changes nothing and counts 0.
 *  - Nothing else changes: no keyword is added, removed, reordered or
 *    rewritten; the inferred `type` is appended so existing key order survives.
 *  - Recurses through `properties.*`, `items` (schema or tuple), `additional-
 *    Properties`, `$defs` / `definitions`, and `allOf` / `anyOf` / `oneOf` /
 *    `not`. Non-schema values are shared, not copied.
 *  - Terminates on anything. Repeated references are resolved once and cached,
 *    a node already on the current path (a cycle) is returned verbatim, and
 *    depth is bounded by live configuration.
 *
 * Exported for the offline harness.
 */
export function normalizeJsonSchema(input: unknown, maxDepth: number): { schema: unknown; normalized: number } {
  if (!Number.isSafeInteger(maxDepth) || maxDepth <= 0) throw new Error("invalid schema depth");
  let normalized = 0;
  const done = new Map<object, unknown>();
  const onPath = new Set<object>();

  const walk = (node: unknown, depth: number): unknown => {
    if (!isSchemaNode(node)) return node; // booleans (`additionalProperties: false`), strings, null …
    if (done.has(node)) return done.get(node);
    // A cycle, or a schema nested deeper than any real one: hand back the
    // original subtree untouched rather than recursing into it.
    if (onPath.has(node) || depth >= maxDepth) return node;
    onPath.add(node);
    try {
      const out: Record<string, unknown> = {};
      for (const key of Object.keys(node)) {
        setSchemaKey(out, key, walkKeyword(key, node[key], depth));
      }
      if (!("type" in node) && Array.isArray(node.enum)) {
        const inferred = inferEnumType(node.enum);
        if (inferred !== undefined) {
          setSchemaKey(out, "type", inferred);
          normalized++;
        }
      }
      done.set(node, out);
      return out;
    } finally {
      onPath.delete(node);
    }
  };

  /** Map a keyword's value, recursing only into the ones that hold schemas. */
  const walkKeyword = (key: string, value: unknown, depth: number): unknown => {
    switch (key) {
      case "properties":
      case "$defs":
      case "definitions": {
        if (!isSchemaNode(value)) return value;
        const out: Record<string, unknown> = {};
        for (const k of Object.keys(value)) setSchemaKey(out, k, walk(value[k], depth + 1));
        return out;
      }
      case "items": // a single schema, or (draft-07) a tuple of schemas
        return Array.isArray(value) ? value.map((v) => walk(v, depth + 1)) : walk(value, depth + 1);
      case "allOf":
      case "anyOf":
      case "oneOf":
        return Array.isArray(value) ? value.map((v) => walk(v, depth + 1)) : value;
      case "additionalProperties":
      case "not":
        return walk(value, depth + 1);
      default:
        return value; // shared, never copied and never rewritten
    }
  };

  return { schema: walk(input, 0), normalized };
}

/** Verify an installed registry package and digest before every spawn. */
export function resolveShimBin(shim: BridgeConfig["shim"]): string {
  const rel = relative(shim.packageRoot, shim.binary);
  if (!rel || rel.startsWith("..") || isAbsolute(rel)) throw new Error("shim binary is outside its installed package");
  // Every ancestor is checked: a regular final file behind a directory symlink
  // or a git checkout is still an invalid deployment.
  for (let dir = shim.binary; ; dir = dirname(dir)) {
    if (lstatSync(dir).isSymbolicLink()) throw new Error("shim package contains a symlink");
    if (existsSync(join(dir, ".git"))) throw new Error("shim may not run from a git checkout");
    if (dirname(dir) === dir) break;
  }
  // This filename is the registry package provenance protocol, emitted by CI.
  const receiptPath = join(shim.packageRoot, "alloyium-package.json");
  if (lstatSync(receiptPath).isSymbolicLink()) throw new Error("package receipt may not be a symlink");
  const receipt = JSON.parse(readFileSync(receiptPath, "utf8"));
  if (receipt.registry !== shim.registry || receipt.version !== shim.version || receipt.binary !== rel || receipt.sha256 !== shim.sha256 || receipt.configProtocol !== shim.configProtocol) throw new Error("registry package receipt mismatch");
  if (!lstatSync(shim.binary).isFile()) throw new Error("shim is not a regular file");
  accessSync(shim.binary, fsConstants.X_OK);
  const got = createHash("sha256").update(readFileSync(shim.binary)).digest("hex");
  if (got !== shim.sha256) throw new Error("registry shim digest mismatch");
  return shim.binary;
}

function errResult(text: string): ToolResult {
  return { content: [{ type: "text", text }], details: {}, isError: true };
}

/**
 * A JSON-RPC `error` member rejected as a real Error, with the raw payload kept
 * so `callTool` can still hand the shim's own error back verbatim. Without this
 * the payload reaches `msg()` as a plain object and every first-connect failure
 * reads `start failed: [object Object]`.
 */
class RpcError extends Error {
  constructor(
    message: string,
    readonly payload: unknown,
  ) {
    super(message);
    this.name = "RpcError";
  }
}

function rpcError(err: unknown): Error {
  if (err instanceof Error) return err;
  return new RpcError(msg(err), err);
}

function truncate(s: string, max: number): string {
  return s.length > max ? `${s.slice(0, max - 1)}…` : s;
}

/**
 * Human-readable reason for anything throwable. JSON-RPC error objects
 * (`{code, message, data:{code}}`) are unwrapped to `message (code)`; the shim
 * puts the machine-readable reason in `data.code`, and `String(obj)` destroys
 * it. Falls back to JSON so a reason is never lost to "[object Object]".
 */
function msg(e: unknown): string {
  if (e instanceof Error) return e.message;
  if (e && typeof e === "object") {
    const o = e as { message?: unknown; code?: unknown; data?: { code?: unknown } };
    const text = typeof o.message === "string" && o.message.length > 0 ? o.message : undefined;
    const code =
      str(o.data?.code) ?? (typeof o.code === "string" || typeof o.code === "number" ? String(o.code) : undefined);
    if (text) return code ? `${text} (${code})` : text;
    try {
      return JSON.stringify(e) ?? String(e);
    } catch {
      return String(e);
    }
  }
  return String(e);
}
