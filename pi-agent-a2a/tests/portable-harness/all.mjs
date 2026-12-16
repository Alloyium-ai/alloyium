/** Run every scenario in its own process and summarise. */
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const RUN = path.join(HERE, "run.mjs");

const ALL = [
  "review-live-limits",
  "hold-inbound",
  "hold-off",
  "hold-flush",
  "hold-expiry",
  "ac0-dormant",
  "ac1-connect",
  "ac2-inbound-direct",
  "ac4-non-a2a",
  "ac5-dedupe",
  "ac6-seen-cap",
  "ac7-lane-steer",
  "ac8-lane-nextturn",
  "ac9-respawn",
  "ac10-force-reconnect",
  "ac11-shutdown",
  "ac12-pre-session-queue",
  "ac13-env-precedence",
  "ac14-status-fields",
  "tools-call",
  "tools-call-error",
  "h1-backoff-growth",
  "h2-epipe",
  "m3-last-error",
  "m3-rejection-stall",
  "m3b-late-stderr",
  "m3c-held-stderr",
  "m4-shutdown-window",
  "m6-overflow-forget",
  "m6b-exception-forget",
  "l7-stray-id",
  "l8-notify-fallback",
  "l9-off-no-queue",
  "l10-oversize-line",
  "s1-real-schema",
  "s2-normalize-unit",
  "s3-normalize-fallback",
];

const only = process.argv.slice(2);
const list = only.length ? only : ALL;

const summary = [];
for (const s of list) {
  const code = await new Promise((res) => {
    const p = spawn(process.execPath, [RUN, s], {
      cwd: path.resolve(HERE, "..", ".."),
      stdio: ["ignore", "inherit", "inherit"],
      env: { ...process.env, NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --expose-gc`.trim() },
    });
    p.on("exit", (c) => res(c ?? 1));
  });
  summary.push([s, code]);
}

console.log("\n================ SUMMARY ================");
let bad = 0;
for (const [s, c] of summary) {
  if (c !== 0) bad++;
  console.log(`${c === 0 ? "OK  " : `FAIL(${c})`} ${s}`);
}
console.log(`${summary.length - bad}/${summary.length} scenarios OK`);
process.exit(bad === 0 ? 0 : 1);
