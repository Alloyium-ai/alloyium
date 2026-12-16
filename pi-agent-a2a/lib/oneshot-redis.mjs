// A minimal Redis client: RESP2 over one TCP socket, no dependencies.
//
// The queue needs about twenty Redis commands (hashes, sets, streams, SET NX
// PX, INCR) and nothing else. A dependency would pin the launcher tree to a
// library whose reconnection, TLS and cluster behaviour we neither use nor
// audit, so this file holds the protocol instead: one command at a time on one
// connection, in order, which is exactly what Redis guarantees for a single
// connection.
//
import net from "node:net";

export class RedisError extends Error {}
/** A reply of the form `-ERR ...`: the connection stays usable. */
export class RedisReplyError extends RedisError {}
/** The reply did not arrive in time, or the socket died waiting for it. */
export class RedisConnectionError extends RedisError {}

const CRLF = Buffer.from("\r\n");

/** The bulk-string length of an argument (UTF-8 bytes, not characters). */
function byteLength(v) {
  return Buffer.isBuffer(v) ? v.length : Buffer.byteLength(String(v));
}

// RESP2 command: *<n>\r\n$<len>\r\n<bytes>\r\n for every argument. A number is
// written as its decimal form; a Buffer is written as it is.
export function encodeCommand(args) {
  if (!Array.isArray(args) || args.length === 0) throw new RedisError("a command needs at least one argument");
  const parts = [Buffer.from(`*${args.length}\r\n`)];
  for (const a of args) {
    if (a === undefined || a === null) throw new RedisError(`argument ${args.indexOf(a)} of ${args[0]} is ${String(a)}`);
    parts.push(Buffer.from(`$${byteLength(a)}\r\n`), Buffer.isBuffer(a) ? a : Buffer.from(String(a), "utf8"), CRLF);
  }
  return Buffer.concat(parts);
}

// The CRLF-terminated head of a reply, or null while it has not arrived.
function line(buf, from) {
  const i = buf.indexOf(CRLF, from);
  return i < 0 ? null : buf.subarray(from, i).toString("utf8");
}

/**
 * An incremental RESP2 decoder. `feed` returns the values that became complete
 * with this chunk and keeps the remainder for the next one, so a reply split
 * across TCP segments (or several replies in one segment) decodes correctly.
 *
 * An error reply yields a RedisReplyError value rather than throwing, because
 * the stream stays in sync after one; a malformed stream throws, because it
 * does not and the connection must be dropped.
 */
export class RespDecoder {
  constructor() {
    this.buf = Buffer.alloc(0);
  }

  feed(chunk) {
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : Buffer.from(chunk);
    const out = [];
    for (;;) {
      const r = this.decode(0);
      if (r === null) break;
      this.buf = this.buf.subarray(r.next);
      out.push(r.value);
    }
    // The buffer is re-sliced on every value; a reply over the cap is a bug or
    // an attack, so it is refused instead of growing forever.
    if (this.buf.length > 64 * 1024 * 1024) throw new RedisError("the unread reply buffer passed 64 MiB");
    return out;
  }

  // One value at <from>: {value, next}, or null when it is not complete yet.
  decode(from) {
    const head = line(this.buf, from);
    if (head === null) return null;
    const body = from + head.length + 2;
    const type = head[0];
    if (type === "+" || type === "-") {
      const value = head.slice(1);
      return { value: type === "-" ? new RedisReplyError(value) : value, next: body };
    }
    if (type === ":") return { value: Number(head.slice(1)), next: body };
    if (type === "$") {
      const len = Number(head.slice(1));
      if (!Number.isInteger(len) || len < -1) throw new RedisError(`bad bulk length ${head.slice(1)}`);
      if (len === -1) return { value: null, next: body };
      if (this.buf.length < body + len + 2) return null;
      // Bulk strings decode as UTF-8 text. The queue stores JSON, paths and
      // ids, and a nested HGETALL must not come back as an array of Buffers.
      return { value: this.buf.subarray(body, body + len).toString("utf8"), next: body + len + 2 };
    }
    if (type === "*") {
      const n = Number(head.slice(1));
      if (!Number.isInteger(n) || n < -1) throw new RedisError(`bad array length ${head.slice(1)}`);
      if (n === -1) return { value: null, next: body };
      const items = [];
      let at = body;
      for (let i = 0; i < n; i += 1) {
        const r = this.decode(at);
        if (r === null) return null;
        items.push(r.value);
        at = r.next;
      }
      return { value: items, next: at };
    }
    throw new RedisError(`unknown RESP type ${JSON.stringify(type)} in ${JSON.stringify(head)}`);
  }
}

// redis://host:port[/db]. TLS (rediss://) is refused rather than silently
// downgraded: the dev bus is plain and private, and a client that quietly
// stopped speaking TLS would be worse than one that says no.
export function parseRedisUrl(url) {
  let u;
  try {
    u = new URL(url);
  } catch {
    throw new RedisError(`${url} is not a redis:// URL`);
  }
  if (u.protocol === "rediss:") throw new RedisError("rediss:// (TLS) is not supported; the dev bus is plain redis://");
  if (u.protocol !== "redis:") throw new RedisError(`${url} is not a redis:// URL`);
  if (u.password) throw new RedisError("a password in the URL is not supported; the dev bus takes none");
  const host = u.hostname || "127.0.0.1";
  const port = u.port ? Number(u.port) : 6379;
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new RedisError(`${url} has a bad port`);
  const db = u.pathname && u.pathname !== "/" ? Number(u.pathname.slice(1)) : 0;
  if (!Number.isInteger(db) || db < 0) throw new RedisError(`${url} has a bad database number`);
  return { host, port, db };
}

/**
 * One Redis connection with a lazy reconnect and a FIFO of waiters.
 *
 * `call` resolves with the reply (a string, a number, a Buffer, an array, or
 * null) and rejects with RedisReplyError for an `-ERR` reply or
 * RedisConnectionError for a socket failure or a timeout. A failed call drops
 * the socket and every waiter on it, because a reply can no longer be matched
 * to its command; the next call reconnects.
 */
export class Redis {
  // socketFactory is injectable so a suite can hand back a socket it controls;
  // it is NOT called `connect`, which is this class's own method.
  constructor({ url, timeoutMs = 5000, socketFactory = (o) => net.connect(o), onError = () => {} }) {
    const { host, port, db } = parseRedisUrl(url);
    Object.assign(this, { host, port, db, timeoutMs, socketFactory, onError });
    this.sock = null;
    // The socket this client is currently building. A socket only becomes
    // `sock` once it has connected, and every event handler checks it still
    // speaks for this client before it acts: an abandoned connect must never
    // drop the live socket or fail commands that have nothing to do with it.
    this.active = null;
    this.connecting = null;
    this.pending = [];
    this.decoder = new RespDecoder();
  }

  get connected() {
    return this.sock !== null;
  }

  /**
   * Bring the connection up, at most once at a time.
   *
   * The connect promise is memoised: `/metrics`'s collect() and the poll loop
   * share one client by design, and two concurrent `call()`s that each opened a
   * socket produced two sockets feeding one decoder, so replies could be matched
   * to the wrong waiter — and the store reads those replies as its launch-guard
   * and idempotency decisions.
   */
  async connect() {
    if (this.sock) return;
    if (!this.connecting) {
      this.connecting = this.openSocket().finally(() => { this.connecting = null; });
    }
    await this.connecting;
    // Re-read after the await. A drop that landed while we were connecting means
    // the socket we just built is already gone; writing to it would fail with a
    // raw TypeError rather than a RedisConnectionError.
    if (!this.sock) throw this.goneWhileConnecting();
  }

  /**
   * Open one socket and make it the client's own.
   *
   * Returns:
   *   A promise that resolves once the socket is connected and selected its db,
   *   and rejects with RedisConnectionError when it is not — including when it
   *   was replaced or dropped while it was being built, which is what keeps an
   *   abandoned socket from ever becoming `sock`.
   */
  async openSocket() {
    const sock = this.socketFactory({ host: this.host, port: this.port, noDelay: true });
    this.active = sock;
    this.decoder = new RespDecoder();
    // Attached before the connect is awaited, and each guarded on identity, so a
    // socket that dies during its own handshake is seen and is then mute.
    sock.on("data", (chunk) => { if (this.active === sock) this.onData(chunk); });
    sock.on("error", (e) => { if (this.active === sock) this.drop(new RedisConnectionError(`${this.host}:${this.port}: ${e.message}`)); });
    sock.on("close", () => { if (this.active === sock) this.drop(new RedisConnectionError(`${this.host}:${this.port} closed the connection`)); });
    await new Promise((resolve, reject) => {
      const done = (fn, err) => {
        sock.off("connect", onOk).off("error", onErr).off("close", onGone);
        fn(err);
      };
      const onOk = () => done(resolve);
      const onErr = (e) => done(reject, new RedisConnectionError(`cannot reach ${this.host}:${this.port}: ${e.message}`));
      // A socket that closes without ever erroring must not leave the handshake
      // (and every caller waiting on this.connecting) parked until the timeout.
      const onGone = () => done(reject, this.goneWhileConnecting());
      sock.setTimeout(this.timeoutMs, () => {
        sock.destroy();
        done(reject, new RedisConnectionError(`connecting to ${this.host}:${this.port} timed out`));
      });
      sock.once("connect", onOk);
      sock.once("error", onErr);
      sock.once("close", onGone);
    });
    sock.setTimeout(0);
    if (this.active !== sock) throw this.goneWhileConnecting();
    this.sock = sock;
    if (this.db !== 0) await this.call("SELECT", this.db);
  }

  /** The error for a socket that is not (or is no longer) this client's own. */
  goneWhileConnecting() {
    return new RedisConnectionError(`${this.host}:${this.port} closed the connection while connecting`);
  }

  onData(chunk) {
    let values;
    try {
      values = this.decoder.feed(chunk);
    } catch (e) {
      this.drop(e instanceof RedisError ? e : new RedisError(`protocol error: ${e.message}`));
      return;
    }
    for (const v of values) {
      const w = this.pending.shift();
      if (!w) continue; // a reply nobody waits for (a pubsub push): ignore it
      clearTimeout(w.timer);
      if (v instanceof RedisReplyError) w.reject(v);
      else w.resolve(v);
    }
  }

  // Fail every waiter and forget the socket. A repeat drop is a no-op.
  drop(err) {
    const waiters = this.pending.splice(0);
    const s = this.sock ?? this.active;
    this.sock = null;
    this.active = null;
    if (s) s.destroy();
    for (const w of waiters) w.reject(err);
    if (waiters.length) this.onError(err);
  }

  async call(...args) {
    const flat = Array.isArray(args[0]) ? args[0] : args;
    await this.connect();
    const sock = this.sock;
    if (!sock) throw this.goneWhileConnecting();
    const payload = encodeCommand(flat);
    return new Promise((resolve, reject) => {
      const w = { resolve, reject, timer: null };
      w.timer = setTimeout(() => {
        // A command that does not answer desyncs the whole connection: the
        // late reply would resolve the next waiter, and the socket would sit
        // one reply out of step forever. So a timeout is a drop — every
        // in-flight command rejects and the socket goes with it; the next
        // call opens a fresh connection where replies line up again.
        //
        // But only if this command is still waiting: a preceding drop already
        // cleared the batch, and a stale timer must not destroy the socket a
        // later call is building (a timeout is one event per live batch).
        if (this.pending.indexOf(w) === -1) return;
        this.drop(new RedisConnectionError(`${flat[0]} did not answer in ${this.timeoutMs} ms`));
      }, this.timeoutMs);
      this.pending.push(w);
      sock.write(payload, (err) => {
        if (!err) return;
        // A failed write desyncs the connection the way a timeout does: the
        // bytes of this command, and the replies to the ones already sent,
        // can no longer be matched to their waiters. So it is a drop — the
        // whole in-flight batch rejects and the socket goes with it; the next
        // call reconnects. Splicing out the writer alone (the old code) left
        // the rest of the FIFO behind a socket that is at best dead and at
        // worst merely stalled, where a late reply would resolve the wrong
        // waiter. A stale callback must not drop a later socket: a preceding
        // drop already cleared this batch.
        if (this.pending.indexOf(w) === -1) return;
        this.drop(new RedisConnectionError(`writing ${flat[0]} failed: ${err.message}`));
      });
    });
  }

  async quit() {
    if (!this.sock) return;
    try {
      await this.call("QUIT");
    } catch {
      /* the socket goes anyway */
    }
    // The awaited QUIT can race a timeout: drop() already destroyed the socket
    // and nulled it, in which case there is nothing left to close.
    const s = this.sock;
    this.sock = null;
    if (this.active === s) this.active = null;
    if (s) s.destroy();
  }
}

// A client that never touches a socket: every command answers through fn.
// Used by the suites and by any caller that wants the store over another
// transport.
export function fakeClient(fn) {
  return { call: async (...args) => fn(Array.isArray(args[0]) ? args[0] : args), quit: async () => {}, connected: false };
}