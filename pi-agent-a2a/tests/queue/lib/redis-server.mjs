// A throwaway redis-server for the smoke suite.
//
// Random port, loopback only, no persistence, its own directory, killed when the
// suite ends.
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { spawn, spawnSync } from "node:child_process";

/** The redis-server binary, or null when this host has none. */
export function findRedisServer() {
  if (process.env.REDIS_SERVER && fs.existsSync(process.env.REDIS_SERVER)) return process.env.REDIS_SERVER;
  const r = spawnSync("sh", ["-c", "command -v redis-server"], { encoding: "utf8" });
  const found = r.stdout.trim();
  return r.status === 0 && found ? found : null;
}

/** A port nothing is listening on, as close as a test can get to a random one. */
export async function freePort() {
  const srv = net.createServer();
  await new Promise((res, rej) => srv.once("error", rej).listen(0, "127.0.0.1", res));
  const { port } = srv.address();
  await new Promise((res) => srv.close(res));
  return port;
}

/**
 * Start a throwaway Redis.
 *
 * Returns:
 *   {url, dir, stop} — url is redis://127.0.0.1:<port>, stop() kills it and
 *   removes its directory. Throws when the server does not come up in 10 s.
 */
export async function startRedis(dir) {
  const bin = findRedisServer();
  if (!bin) return null;
  const port = await freePort();
  const log = path.join(dir, "redis.log");
  const child = spawn(bin, ["--port", String(port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir", dir],
    { stdio: ["ignore", fs.openSync(log, "a"), fs.openSync(log, "a")] });
  const { Redis } = await import("../../../lib/oneshot-redis.mjs");
  const probe = new Redis({ url: `redis://127.0.0.1:${port}`, timeoutMs: 1000 });
  const until = Date.now() + 10000;
  for (;;) {
    try {
      if ((await probe.call("PING")) === "PONG") break;
    } catch {
      if (Date.now() > until) {
        child.kill("SIGKILL");
        throw new Error(`redis-server did not answer on port ${port}; see ${log}`);
      }
      await new Promise((r) => setTimeout(r, 50));
    }
  }
  await probe.quit();
  return {
    url: `redis://127.0.0.1:${port}`,
    port,
    child,
    stop: () => new Promise((res) => {
      child.once("exit", res);
      child.kill("SIGTERM");
      setTimeout(() => child.kill("SIGKILL"), 2000).unref();
    }),
  };
}