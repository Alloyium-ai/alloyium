#!/usr/bin/env node
/**
 * fake a2a-shim: speaks the real core wire shape (newline-delimited JSON-RPC 2.0
 * on stdin/stdout) so the real bridge extension can be driven offline.
 *
 * Env knobs:
 *   FAKE_SPAWN_LOG          append "<ts> <pid>" on start (child counting)
 *   FAKE_TOOLS              number of tools to advertise (default 2)
 *   FAKE_CTRL               control file (JSONL); polled, each new line is an op
 *   FAKE_INIT_ERROR         respond to initialize with a JSON-RPC error OBJECT
 *   FAKE_INIT_ERROR_MSG     (default "core hello failed")
 *   FAKE_INIT_ERROR_CODE    (default "hello_failed")
 *   FAKE_INIT_STDERR        line written to stderr before exiting on init error
 *   FAKE_INIT_STDERR_LATE_MS a grandchild that inherits stderr writes the
 *                           FAKE_INIT_STDERR line this many ms after the fake
 *                           exits (the CI run 991 order: exit before stderr)
 *   FAKE_DIE_AFTER_LIST_MS  exit(1) N ms after answering tools/list
 *   FAKE_TOOL_ERROR         answer tools/call with a JSON-RPC error object
 *   FAKE_EXTRA_TOOLS        JSON array of extra {name, inputSchema} tools
 *
 * Control ops (one JSON object per line in FAKE_CTRL):
 *   {op:"notify", params:{...}}          emit notifications/claude/channel
 *   {op:"notify", id:7, params:{...}}    ... carrying a stray id (L7)
 *   {op:"line", data:"..."}              raw line + "\n"
 *   {op:"raw", data:"..."}               raw bytes, no newline
 *   {op:"bigline", size:N}               N chars, no newline (L10)
 *   {op:"stderr", data:"..."}            write to stderr
 *   {op:"close-stdin"}                   close fd 0 but stay alive (EPIPE, H2)
 *   {op:"exit", code:N}                  exit
 */
import fs from "node:fs";
import { spawn } from "node:child_process";
import readline from "node:readline";
import { REAL_A2A_SEND_SCHEMA } from "./real-schema.mjs";

const env = process.env;
if (env.FAKE_SPAWN_LOG) {
  try {
    fs.appendFileSync(env.FAKE_SPAWN_LOG, `${Date.now()} ${process.pid}\n`);
  } catch {
    /* ignore */
  }
}

// Reproduce the real teardown grace: a shim that does not die on SIGTERM stays
// alive (and keeps streaming inbound) for the bridge's full KILL_GRACE_MS.
if (env.FAKE_IGNORE_SIGTERM) process.on("SIGTERM", () => {});

const out = (obj) => process.stdout.write(JSON.stringify(obj) + "\n");
const toolCount = Number(env.FAKE_TOOLS ?? 2);
const names = ["a2a_send", "a2a_peers"];

const tools = Array.from({ length: toolCount }, (_, i) => ({
  name: names[i] ?? `a2a_tool_${i}`,
  description: `fake tool ${i}`,
  inputSchema:
    names[i] === "a2a_send" ? REAL_A2A_SEND_SCHEMA : { type: "object", properties: {}, additionalProperties: true },
}));

// Extra tools with caller-supplied schemas (schema-normalization scenarios).
if (env.FAKE_EXTRA_TOOLS) {
  try {
    for (const t of JSON.parse(env.FAKE_EXTRA_TOOLS)) tools.push({ description: `extra ${t.name}`, ...t });
  } catch {
    /* ignore */
  }
}

function applyCtrl(cmd) {
  switch (cmd.op) {
    case "notify": {
      const frame = { jsonrpc: "2.0", method: "notifications/claude/channel", params: cmd.params };
      if (cmd.id !== undefined) frame.id = cmd.id;
      out(frame);
      break;
    }
    case "line":
      process.stdout.write(`${cmd.data ?? ""}\n`);
      break;
    case "raw":
      process.stdout.write(cmd.data ?? "");
      break;
    case "bigline":
      process.stdout.write("x".repeat(cmd.size ?? 1024));
      break;
    case "stderr":
      process.stderr.write(`${cmd.data ?? ""}\n`);
      break;
    case "close-stdin":
      try {
        process.stdin.pause();
        fs.closeSync(0);
      } catch {
        /* ignore */
      }
      break;
    case "exit":
      process.exit(cmd.code ?? 0);
      break;
    default:
      break;
  }
}

if (env.FAKE_CTRL) {
  let offset = 0;
  setInterval(() => {
    let buf;
    try {
      buf = fs.readFileSync(env.FAKE_CTRL);
    } catch {
      return;
    }
    if (buf.length <= offset) return;
    const text = buf.subarray(offset).toString("utf8");
    const lastNl = text.lastIndexOf("\n");
    if (lastNl < 0) return;
    offset += Buffer.byteLength(text.slice(0, lastNl + 1), "utf8");
    for (const line of text.slice(0, lastNl).split("\n")) {
      if (!line.trim()) continue;
      try {
        applyCtrl(JSON.parse(line));
      } catch {
        /* ignore */
      }
    }
  }, 15);
}

/** The init-error stderr line: now, or later from a grandchild holding the pipe. */
function writeInitStderr(line, lateMs) {
  if (!(lateMs > 0)) {
    process.stderr.write(`${line}\n`);
    return;
  }
  const script = `setTimeout(() => process.stderr.write(${JSON.stringify(`${line}\n`)}), ${lateMs})`;
  spawn(process.execPath, ["-e", script], { stdio: ["ignore", "ignore", "inherit"] }).unref();
}

readline.createInterface({ input: process.stdin }).on("line", (line) => {
  let m;
  try {
    m = JSON.parse(line);
  } catch {
    return;
  }
  if (!m || typeof m !== "object") return;
  if (m.method === "initialize") {
    if (env.FAKE_INIT_ERROR) {
      const lateMs = Number(env.FAKE_INIT_STDERR_LATE_MS ?? 0);
      // Start the grandchild while it can still inherit the diagnostic pipe.
      if (env.FAKE_INIT_STDERR && lateMs > 0) writeInitStderr(env.FAKE_INIT_STDERR, lateMs);
      out({
        jsonrpc: "2.0",
        id: m.id,
        error: {
          code: -32001,
          message: env.FAKE_INIT_ERROR_MSG ?? "core hello failed",
          data: { code: env.FAKE_INIT_ERROR_CODE ?? "hello_failed" },
        },
      });
      const delay = Number(env.FAKE_INIT_FLUSH_MS ?? 0);
      if (env.FAKE_INIT_STDERR && !(lateMs > 0)) {
        setTimeout(() => writeInitStderr(env.FAKE_INIT_STDERR, 0), delay);
      }
      if (!env.FAKE_INIT_STALL) setTimeout(() => process.exit(1), delay + 40);
      return;
    }
    out({
      jsonrpc: "2.0",
      id: m.id,
      result: {
        protocolVersion: "2024-11-05",
        capabilities: { experimental: { "claude/channel": {} } },
        serverInfo: { name: "fake-a2a-shim", version: "0.0.0" },
      },
    });
    return;
  }
  if (m.method === "tools/list") {
    out({ jsonrpc: "2.0", id: m.id, result: { tools } });
    if (env.FAKE_DIE_AFTER_LIST_MS !== undefined) {
      setTimeout(() => process.exit(1), Number(env.FAKE_DIE_AFTER_LIST_MS));
    }
    return;
  }
  if (m.method === "tools/call") {
    if (env.FAKE_TOOL_ERROR) {
      out({
        jsonrpc: "2.0",
        id: m.id,
        error: { code: -32001, message: "tool blew up", data: { code: "tool_failed" } },
      });
      return;
    }
    out({
      jsonrpc: "2.0",
      id: m.id,
      result: { content: [{ type: "text", text: `ok:${m.params?.name}` }], isError: false },
    });
    return;
  }
});

process.stdin.on("end", () => process.exit(0));
process.stdin.on("error", () => process.exit(0));
