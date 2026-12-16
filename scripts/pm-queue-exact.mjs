// Exact show/cancel bridge for the PM forced-command boundary.
//
// This source is streamed to `node --input-type=module -` inside the live
// oneshot-dispatcher container.  It deliberately does not call the operator CLI's
// resolveId helper, whose unique-substring fallback is inappropriate at a public
// mutation boundary.
const EXIT_OK = 0;
const EXIT_USAGE = 2;
const EXIT_REFUSED = 3;
const EXIT_BUS = 4;
const [libraryRoot, redisTimeoutRaw, verb, id, format = ""] = process.argv.slice(2);

if (
  !/^\/[A-Za-z0-9._/-]+$/.test(libraryRoot ?? "") ||
  libraryRoot.includes("//") ||
  libraryRoot.endsWith("/") ||
  libraryRoot.split("/").some((segment) => segment === "." || segment === "..") ||
  !/^[1-9][0-9]{2,4}$/.test(redisTimeoutRaw ?? "") ||
  Number(redisTimeoutRaw) > 30000 ||
  !["show", "cancel"].includes(verb) ||
  !id ||
  (format && format !== "--json")
) {
  process.stderr.write("pm-queue: exact bridge usage refused\n");
  process.exit(EXIT_USAGE);
}

const { Redis } = await import(`${libraryRoot}/oneshot-redis.mjs`);
const { loadConfig } = await import(`${libraryRoot}/oneshot-queue-config.mjs`);
const { QueueStore } = await import(`${libraryRoot}/oneshot-queue-store.mjs`);
const { showText } = await import(`${libraryRoot}/oneshot-queue-model.mjs`);

const configFile = process.env.ONESHOT_Q_CONFIG ?? "/opt/oneshot/config/oneshot-dispatcher.json";
const configEnv = { ...process.env };
delete configEnv.ONESHOT_Q_CLIENT_CONFIG;
const { cfg, errors, warnings } = loadConfig(configFile, {
  env: configEnv,
  home: process.env.HOME ?? "",
});
for (const warning of warnings) process.stderr.write(`pm-queue: ${warning}\n`);
if (errors.length) {
  for (const error of errors) process.stderr.write(`pm-queue: ${error}\n`);
  process.exit(EXIT_REFUSED);
}

const redis = new Redis({ url: cfg.redis_url, timeoutMs: Number(redisTimeoutRaw) });
try {
  const store = new QueueStore({
    client: redis,
    prefix: cfg.prefix,
    capacity: cfg.capacity,
    ceilings: cfg.worker_limits?.capacity,
  });
  const job = await store.get(id); // Exact Redis key lookup only.
  if (!job || job.id !== id) {
    process.stderr.write(`pm-queue: no such exact job: ${id}\n`);
    process.exitCode = EXIT_REFUSED;
  } else if (verb === "show") {
    process.stdout.write(format === "--json" ? `${JSON.stringify(job)}\n` : `${showText(job)}\n`);
    process.exitCode = EXIT_OK;
  } else {
    // Pass the exact observed record. QueueStore's transition then checks its execution
    // custody; it never re-resolves an id through the CLI substring fallback.
    const result = await store.cancel(id, job);
    if (!result.ok) {
      process.stderr.write(`pm-queue: ${result.reason}\n`);
      process.exitCode = EXIT_REFUSED;
    } else {
      process.stdout.write(
        `${id} cancelled${job.state === "running" ? " (the run itself continues; the launcher owns it)" : ""}\n`,
      );
      if (result.notified === false) {
        process.stdout.write(`${id}: the result event could not be published; the dispatcher will send it\n`);
      }
      process.exitCode = EXIT_OK;
    }
  }
} catch (error) {
  process.stderr.write(`pm-queue: queue unavailable: ${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = EXIT_BUS;
} finally {
  await redis.quit();
}
