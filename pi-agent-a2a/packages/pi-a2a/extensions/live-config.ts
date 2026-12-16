/** Audited DB projections, read atomically from Redis; no local config fallback. */
import net from "node:net";
import tls from "node:tls";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { isAbsolute } from "node:path";

// These are protocol identifiers shared with the DB -> Redis projector.
const READ = `return {redis.call('GET', KEYS[1]), cjson.encode(redis.call('XREVRANGE', KEYS[2], '+', '-', 'COUNT', 1))}`;
// Node uses signed 32-bit milliseconds for timers; larger delays become 1 ms.
const TIMER_MAX = 2 ** 31 - 1;
export const LIMIT_NAMES = [
  "toolTimeoutMs", "handshakeTimeoutMs", "schemaMaxDepth", "seenCap", "pendingCap",
  "holdMaxMs", "respawnBaseMs", "respawnMaxMs", "respawnMaxAttempts",
  "respawnHeartbeatMs", "killGraceMs", "respawnDwellMs", "maxLineChars",
  "stderrTail", "statusTextChars", "diagnosticChars", "notifyChars",
  "storeTimeoutMs", "storeMaxBytes", "storeReconnectMs",
] as const;
type Limit = typeof LIMIT_NAMES[number];
type ConfigReply = { value: unknown; bytes: number };
export interface BridgeConfig {
  enabled: boolean;
  shim: { binary: string; sha256: string; packageRoot: string; registry: string; version: string; configProtocol: "pi-a2a-redis/v1" };
  identity: { agentId: string; coreSocket: string };
  secretFiles: Record<string, string>;
  lane: "steer" | "followUp" | "nextTurn" | "notify" | "off";
  limits: Record<Limit, number>;
  bounds: Record<Limit, { min: number; max: number }>;
}
export interface Revision {
  revision: number;
  actor: string;
  reason: string;
  source: "database";
  rollbackOf: number | null;
  sha256: string;
  config: BridgeConfig;
}
function object(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}
function positive(v: unknown): v is number {
  return Number.isSafeInteger(v) && Number(v) > 0 && Number(v) <= TIMER_MAX;
}
function text(v: unknown): v is string {
  return typeof v === "string" && v.trim().length > 0 && !/[\r\n\0]/.test(v);
}
/** Validate the entire revision, including audit identity and operator bounds. */
export function validateRevision(raw: unknown, audit: unknown): Revision {
  if (!object(raw) || !object(raw.config) || !object(audit)) throw new Error("missing live config or audit");
  if (!Number.isSafeInteger(raw.revision) || Number(raw.revision) <= 0 || raw.source !== "database" ||
      !text(raw.actor) || !text(raw.reason) ||
      !(raw.rollbackOf === null || (Number.isSafeInteger(raw.rollbackOf) && Number(raw.rollbackOf) > 0 && Number(raw.rollbackOf) < Number(raw.revision)))) {
    throw new Error("invalid config audit metadata");
  }
  for (const key of ["revision", "actor", "reason", "source", "rollbackOf", "sha256"]) {
    if (String(raw[key]) !== audit[key]) throw new Error("config is not the audit head");
  }
  if (raw.sha256 !== createHash("sha256").update(JSON.stringify(raw.config)).digest("hex")) throw new Error("config digest mismatch");
  const c = raw.config;
  if (typeof c.enabled !== "boolean" || typeof c.lane !== "string" ||
      !["steer", "followUp", "nextTurn", "notify", "off"].includes(c.lane)) throw new Error("invalid activation or lane");
  if (!object(c.limits) || !object(c.bounds)) throw new Error("missing limit bounds");
  for (const name of LIMIT_NAMES) {
    const bound = c.bounds[name];
    const value = c.limits[name];
    if (!object(bound) || !positive(bound.min) || !positive(bound.max) || bound.max < bound.min ||
        !positive(value) || value < bound.min || value > bound.max) throw new Error(`invalid bounded limit: ${name}`);
  }
  if (Number(c.limits.respawnBaseMs) > Number(c.limits.respawnMaxMs)) throw new Error("invalid backoff range");
  if (!object(c.shim) || !text(c.shim.binary) || !isAbsolute(c.shim.binary) ||
      !text(c.shim.packageRoot) || !isAbsolute(c.shim.packageRoot) ||
      typeof c.shim.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(c.shim.sha256) ||
      !text(c.shim.version) || !text(c.shim.registry)) throw new Error("missing versioned registry shim");
  const registry = new URL(c.shim.registry);
  if (registry.protocol !== "https:" || registry.username || registry.password) throw new Error("invalid registry provenance");
  if (c.shim.configProtocol !== "pi-a2a-redis/v1") throw new Error("shim must support live Redis configuration");
  if (!object(c.identity) || !text(c.identity.agentId) || !text(c.identity.coreSocket) || !isAbsolute(c.identity.coreSocket)) throw new Error("missing identity or absolute socket");
  if (!object(c.secretFiles) || Object.entries(c.secretFiles).some(([key, value]) => !/^[A-Z_][A-Z0-9_]*_FILE$/.test(key) || !text(value) || !isAbsolute(value))) throw new Error("invalid Vault secret file paths");
  return raw as unknown as Revision;
}
function encode(args: string[]): Buffer {
  return Buffer.from(`*${args.length}\r\n` + args.map(v => `$${Buffer.byteLength(v)}\r\n${v}\r\n`).join(""));
}
// Our Redis commands return flat arrays of scalars. Nested replies are invalid
// in this protocol, so the decoder never recursively walks attacker input.
function decode(buf: Buffer): { value: unknown; used: number } | undefined {
  const scalar = (at: number): { value: unknown; used: number } | undefined => {
    const end = buf.indexOf("\r\n", at);
    if (end < 0) return;
    const head = buf.subarray(at, end).toString();
    const start = end + 2; // RESP specifies a two-byte CRLF terminator.
    if (head[0] === "-") throw new Error("Redis rejected config command");
    if (head[0] === "+" || head[0] === ":") return { value: head.slice(1), used: start };
    if (head[0] !== "$") throw new Error("invalid Redis scalar");
    const n = Number(head.slice(1));
    if (n === -1) return { value: null, used: start }; // RESP null bulk string.
    if (!Number.isSafeInteger(n) || n < 0) throw new Error("invalid Redis length");
    if (buf.length < start + n + 2) return;
    if (buf.subarray(start + n, start + n + 2).toString() !== "\r\n") throw new Error("invalid Redis terminator");
    return { value: buf.subarray(start, start + n).toString(), used: start + n + 2 };
  };
  if (buf[0] !== 42) return scalar(0); // '*' is the RESP array marker.
  const end = buf.indexOf("\r\n");
  if (end < 0) return;
  const n = Number(buf.subarray(1, end).toString());
  if (!Number.isSafeInteger(n) || n < 0) throw new Error("invalid Redis array length");
  const values = [];
  let used = end + 2;
  for (let i = 0; i < n; i++) {
    const item = scalar(used);
    if (!item) return;
    values.push(item.value);
    used = item.used;
  }
  return { value: values, used };
}
/** One session's live config subscription, with bounded bootstrap connections. */
export class LiveConfig {
  private readonly url: URL;
  private readonly key: string;
  private readonly bootstrap: { timeout: number; bytes: number; reconnect: number };
  private latest?: Revision;
  private stopped = false;
  private timer?: ReturnType<typeof setTimeout>;
  private resyncTimer?: ReturnType<typeof setTimeout>;
  private resync?: () => void;
  private sockets = new Set<net.Socket>();
  private onUpdate?: (revision: Revision | undefined) => void;
  private refreshing = false;
  private dirty = false;
  private watcher?: net.Socket;
  private generation = 0;
  constructor(address: string, private readonly secretFile?: string) {
    this.url = new URL(address);
    if (!["redis:", "rediss:"].includes(this.url.protocol) || !this.url.hostname || !this.url.port ||
        this.url.username || this.url.password || this.url.hash || !/^\/\d+$/.test(this.url.pathname)) throw new Error("invalid Redis bootstrap address");
    // TCP ports are unsigned 16-bit protocol values, not operator defaults.
    if (!Number.isSafeInteger(Number(this.url.port)) || Number(this.url.port) <= 0 || Number(this.url.port) >= 2 ** 16 ||
        !Number.isSafeInteger(Number(this.url.pathname.slice(1)))) throw new Error("invalid Redis port or database");
    this.key = this.url.searchParams.get("key") ?? "";
    const get = (name: string): number => {
      const value = Number(this.url.searchParams.get(name));
      if (!positive(value)) throw new Error(`missing bounded bootstrap connection setting: ${name}`);
      return value;
    };
    if (!text(this.key)) throw new Error("missing config connection key");
    if (secretFile && !isAbsolute(secretFile)) throw new Error("Vault credential file path must be absolute");
    this.bootstrap = { timeout: get("timeout_ms"), bytes: get("max_bytes"), reconnect: get("reconnect_ms") };
  }
  /** Pass only connection bootstrap and Vault file pointers to the shim. */
  childBootstrap(): Record<string, string> {
    return { A2A_CONFIG_REDIS_URL: this.url.href, ...(this.secretFile ? { A2A_CONFIG_SECRET_FILE: this.secretFile } : {}) };
  }
  /** Subscribe before reading, so an update racing the first read is retained. */
  start(onUpdate: (revision: Revision | undefined) => void): void {
    this.onUpdate = onUpdate;
    void this.watch();
  }
  /** Release all network and retry resources when Pi closes the session. */
  close(): void {
    this.stopped = true;
    this.generation++;
    if (this.timer) clearTimeout(this.timer);
    if (this.resyncTimer) clearTimeout(this.resyncTimer);
    this.resync = undefined;
    for (const socket of this.sockets) socket.destroy();
    this.sockets.clear();
  }
  private async connection(recoveryRead = false): Promise<{ socket: net.Socket; call: (...args: string[]) => Promise<ConfigReply>; listen: (fn: (v: unknown) => void) => void }> {
    // Connection setup must remain reachable after a live deadline reduction.
    const timeout = this.bootstrap.timeout;
    const options = { host: this.url.hostname.replace(/^\[|\]$/g, ""), port: Number(this.url.port) };
    const socket = this.url.protocol === "rediss:" ? tls.connect(options) : net.connect(options);
    this.sockets.add(socket);
    let buffer = Buffer.alloc(0);
    let receiver: ((v: unknown) => void) | undefined;
    let waiter: { resolve: (v: ConfigReply) => void; reject: (e: unknown) => void; timer: ReturnType<typeof setTimeout> } | undefined;
    socket.on("data", chunk => {
      try {
        const liveBytes = this.latest?.config.limits.storeMaxBytes ?? this.bootstrap.bytes;
        // Atomic reads keep an independently configured recovery floor. A live
        // reduction must not prevent reading a larger correction or rollback.
        const maxBytes = recoveryRead ? Math.max(liveBytes, this.bootstrap.bytes) : liveBytes;
        if (buffer.length + chunk.length > maxBytes) throw new Error("config reply exceeds live bound");
        buffer = Buffer.concat([buffer, chunk]);
        for (;;) {
          const result = decode(buffer);
          if (!result) break;
          buffer = buffer.subarray(result.used);
          // Pubsub messages can arrive while PING is in flight. They are not
          // its reply and must still trigger an atomic configuration read.
          if (Array.isArray(result.value) && result.value[0] === "message") receiver?.(result.value);
          else if (waiter) { const w = waiter; waiter = undefined; clearTimeout(w.timer); w.resolve({ value: result.value, bytes: result.used }); }
          else receiver?.(result.value);
        }
      } catch { socket.destroy(new Error("invalid config response")); }
    });
    socket.on("error", () => {});
    socket.on("close", () => {
      this.sockets.delete(socket);
      if (waiter) { clearTimeout(waiter.timer); waiter.reject(new Error("config connection lost")); waiter = undefined; }
    });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => socket.destroy(new Error("config connection timeout")), timeout);
      socket.once(this.url.protocol === "rediss:" ? "secureConnect" : "connect", () => { clearTimeout(timer); resolve(); });
      socket.once("error", () => { clearTimeout(timer); reject(new Error("config connection failed")); });
      socket.once("close", () => { clearTimeout(timer); reject(new Error("config connection closed")); });
    });
    if (this.stopped) { socket.destroy(); throw new Error("subscription closed"); }
    const call = (...args: string[]): Promise<ConfigReply> => new Promise((resolve, reject) => {
      if (socket.destroyed || waiter) { reject(new Error("config connection unavailable")); return; }
      // PING detects failure using the live deadline. AUTH, SELECT, SUBSCRIBE
      // and atomic recovery reads use the independent bootstrap connection
      // deadline, so an accepted revision cannot prevent its own rollback.
      const deadline = !recoveryRead && args[0] === "PING"
        ? this.latest?.config.limits.storeTimeoutMs ?? timeout : timeout;
      const timer = setTimeout(() => socket.destroy(new Error("config read timeout")), deadline);
      waiter = { resolve, reject, timer };
      socket.write(encode(args), error => { if (error) socket.destroy(error); });
    });
    try {
      if (this.secretFile) {
        const secret = JSON.parse(readFileSync(this.secretFile, "utf8"));
        if (!text(secret.username) || !text(secret.password)) throw new Error("invalid Vault Redis credential file");
        await call("AUTH", secret.username, secret.password);
      }
      await call("SELECT", this.url.pathname.slice(1));
    } catch (error) { socket.destroy(); throw error; }
    return { socket, call, listen: fn => { receiver = fn; } };
  }
  private async watch(): Promise<void> {
    try {
      const conn = await this.connection();
      this.watcher = conn.socket;
      this.generation++;
      conn.listen(value => { if (Array.isArray(value) && value[0] === "message") void this.refresh(); });
      conn.socket.once("close", () => { if (this.watcher === conn.socket) { this.watcher = undefined; this.retry(); } });
      await conn.call("SUBSCRIBE", `${this.key}:changed`);
      await this.refresh();
      // The live reconnect cadence also bounds resynchronization. PING tests
      // the subscription path; the atomic read recovers lost notifications
      // even when a proxy continues answering PING on an otherwise stale feed.
      this.resync = () => {
        if (this.stopped || this.watcher !== conn.socket || conn.socket.destroyed) return;
        if (this.resyncTimer) clearTimeout(this.resyncTimer);
        this.resyncTimer = setTimeout(async () => {
          this.resyncTimer = undefined;
          try {
            const { value: pong } = await conn.call("PING");
            // RESP2 subscribed connections return a two-element pong array.
            if (!Array.isArray(pong) || pong.length !== 2 || pong[0] !== "pong") throw new Error("invalid subscription heartbeat");
            await this.refresh();
          } catch { if (this.watcher === conn.socket) this.retry(); }
          finally { if (this.watcher === conn.socket) this.resync?.(); }
        }, this.latest?.config.limits.storeReconnectMs ?? this.bootstrap.reconnect);
        this.resyncTimer.unref();
      };
      this.resync();
    } catch { this.retry(); }
  }
  private retry(): void {
    if (this.stopped || this.timer) return;
    this.generation++;
    if (this.resyncTimer) clearTimeout(this.resyncTimer);
    this.resyncTimer = undefined;
    this.resync = undefined;
    const watcher = this.watcher;
    this.watcher = undefined;
    watcher?.destroy();
    this.onUpdate?.(undefined);
    this.timer = setTimeout(() => { this.timer = undefined; void this.watch(); }, this.latest?.config.limits.storeReconnectMs ?? this.bootstrap.reconnect);
    this.timer.unref();
  }
  private async refresh(): Promise<void> {
    if (this.stopped) return;
    if (this.refreshing) { this.dirty = true; return; }
    this.refreshing = true;
    try {
      do {
        this.dirty = false;
        const generation = this.generation;
        const conn = await this.connection(true);
        let reply: ConfigReply;
        try { reply = await conn.call("EVAL", READ, "2", this.key, `${this.key}:audit`); }
        finally { conn.socket.destroy(); }
        const { value } = reply;
        if (!Array.isArray(value) || value.length !== 2 || typeof value[0] !== "string" || typeof value[1] !== "string") throw new Error("missing config projection");
        const rows = JSON.parse(value[1]);
        const fields = rows[0]?.[1];
        if (!Array.isArray(fields)) throw new Error("missing config audit");
        const audit: Record<string, unknown> = {};
        for (let i = 0; i < fields.length; i += 2) audit[fields[i]] = fields[i + 1];
        const revision = validateRevision(JSON.parse(value[0]), audit);
        // Include the audit head, UTF-8 bytes and RESP framing, not just config
        // JSON. Reject before the revision can replace any live reader limits.
        if (revision.config.limits.storeMaxBytes < reply.bytes) throw new Error("config reply exceeds proposed live bound");
        if (this.latest && (revision.revision < this.latest.revision || (revision.revision === this.latest.revision && JSON.stringify(revision) !== JSON.stringify(this.latest)))) throw new Error("config revision regressed");
        if (generation !== this.generation || !this.watcher || this.watcher.destroyed) continue;
        this.latest = revision;
        if (!this.stopped) this.onUpdate?.(revision);
      } while (this.dirty && !this.stopped);
    } catch { if (!this.stopped) this.onUpdate?.(undefined); }
    finally {
      this.refreshing = false;
      // A pubsub update changes the next deadline immediately. A running
      // heartbeat schedules itself after completion, so calls never overlap.
      if (this.resyncTimer) this.resync?.();
    }
  }
}
/** Bootstrap only the Redis connection and a Vault-managed credential file. */
export function liveConfigFromEnvironment(): LiveConfig | undefined {
  const address = process.env.A2A_CONFIG_REDIS_URL?.trim();
  return address ? new LiveConfig(address, process.env.A2A_CONFIG_SECRET_FILE) : undefined;
}
