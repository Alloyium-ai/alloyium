import assert from "node:assert/strict"
import { spawnSync } from "node:child_process"
import { createHash, generateKeyPairSync, randomUUID } from "node:crypto"
import { once } from "node:events"
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs"
import { createServer } from "node:net"
import { tmpdir } from "node:os"
import { dirname, join } from "node:path"
import test from "node:test"
import { fileURLToPath } from "node:url"
import { agentEndpoint } from "../src/mcp.ts"
import { origin } from "../src/sdlc.ts"

test("signed clients use IPv4 loopback only for the integrated development alias", () => {
  assert.equal(agentEndpoint(origin).href, "http://127.0.0.1:8088/api/agent")
  assert.equal(
    agentEndpoint("http://localhost:8080").href,
    "http://localhost:8080/api/agent",
  )
  assert.equal(
    agentEndpoint("https://portal.example").href,
    "https://portal.example/api/agent",
  )
  for (const url of [
    "http://alloyium.localhost:8087",
    "http://alloyium.localhost.example:8088",
    "http://portal.example",
    "http://other.localhost:8088",
    "https://user:pass@portal.example",
  ])
    assert.throws(() => agentEndpoint(url))
})

// No provider, deployment or real identity needed. The wrappers exercise
// normal argument handling, manifest checks and private config generation.
test("host peers add only the requested project client, separate from the A2A identity", async (t) => {
  const root = fileURLToPath(new URL("../../", import.meta.url))
  if (
    !existsSync(join(root, "a2a_core.ts")) &&
    !existsSync(join(root, "scripts/run-claude-a2a.sh")) &&
    !existsSync(join(root, "scripts/run-codex-a2a.sh"))
  )
    return t.skip(
      "Host launchers are absent from the standalone workspace export",
    )
  const home = mkdtempSync(join(tmpdir(), "alloyium-peer-"))
  const socket = createServer()
  t.after(() => {
    socket.close()
    rmSync(home, { recursive: true, force: true })
  })
  const file = (name: string, text: string, mode = 0o600) => {
    const path = join(home, name)
    mkdirSync(dirname(path), { recursive: true })
    writeFileSync(path, text, { mode })
    return path
  }
  const endpoint = join(home, ".run/alloyium/dev/a2a-core/core.sock")
  mkdirSync(dirname(endpoint), { recursive: true })
  socket.listen(endpoint)
  await once(socket, "listening")
  const commit = "a".repeat(40)
  const shim = file(
    commit + "/a2a-shim/target/release/a2a-shim",
    "#!/bin/sh\nexit 0\n",
    0o700,
  )
  file(
    ".config/alloyium/dev/release.env",
    [
      "ALLOYIUM_RELEASE_DIR=" + join(home, commit),
      "ALLOYIUM_RELEASE_COMMIT=" + commit,
      "ALLOYIUM_RELEASE_SHIM_SHA256=" +
        createHash("sha256").update(readFileSync(shim)).digest("hex"),
      "",
    ].join("\n"),
  )
  const seed = file(".config/alloyium/seeds/fixture.seed", "unused fixture")
  const provider = file(
    "bin/provider",
    "#!/bin/sh\nprintf '%s\\n' \"$@\"\n",
    0o700,
  )
  file(
    "bin/bun",
    `#!/bin/sh
case "$1" in
 */codex-tui-peer.ts) printf '%s\\n' "$@";;
 */deployment_contract.ts)
   case "$2" in
    shell) echo "export ALLOYIUM_HOST_ID=local ALLOYIUM_BUS_ID=trial A2A_SILENT_SUBS_KEY=demo";;
    verify) exit 0;;
    *) exit 99;;
   esac;;
 *) exit 99;;
esac
`,
    0o700,
  )
  const { privateKey } = generateKeyPairSync("ed25519", {
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
    publicKeyEncoding: { type: "spki", format: "pem" },
  })
  const keyFile = file("private/agent.key", privateKey)
  const tenant = randomUUID(),
    delegation = randomUUID()
  const cfg = file(
    'private/my "trial".json',
    JSON.stringify({ origin, tenant, delegation, keyFile }),
  )
  const args = [join(root, "enterprise/src/mcp.ts"), "--project", cfg]
  const launch = (kind: string, ...options: string[]) => {
    const result = spawnSync(
      join(root, "scripts/run-" + kind + "-a2a.sh"),
      options,
      {
        timeout: 15000,
        encoding: "utf8",
        env: {
          HOME: home,
          PATH: join(home, "bin") + ":" + process.env.PATH,
          CODEX_BIN: provider,
          CLAUDE_BIN: provider,
          A2A_AGENT_ID: "fixture",
          CLAUDE_APPEND_SYSTEM_PROMPT_FILE: "",
          A2A_SIGNING_KEY: seed,
          CHANNELS: root,
        },
      },
    )
    assert.ifError(result.error)
    const output = result.stdout.split("\n")
    const manifest = output.includes("--mcp-config")
      ? readFileSync(output[output.indexOf("--mcp-config") + 1], "utf8")
      : "{}"
    for (const sensitive of [
      keyFile,
      tenant,
      delegation,
      privateKey.split("\n")[1],
    ]) {
      assert.ok(!(manifest + result.stdout + result.stderr).includes(sensitive))
    }
    return { status: result.status, output, manifest: JSON.parse(manifest) }
  }
  const project = ["--project-agent", cfg]
  const claude = launch("claude", ...project)
  assert.equal(claude.status, 0)
  assert.ok(claude.output.includes("--strict-mcp-config"))
  assert.ok(claude.output.includes("server:alloyium"))
  assert.equal(claude.manifest.mcpServers.alloyium.command, shim)
  assert.deepEqual(claude.manifest.mcpServers.alloyium_project, {
    command: process.execPath,
    args,
  })
  assert.deepEqual(Object.keys(launch("claude").manifest.mcpServers), [
    "alloyium",
  ])
  const firstConfig = claude.output[claude.output.indexOf("--mcp-config") + 1]
  const next = file(
    "private/next.json",
    JSON.stringify({ origin, tenant, delegation: randomUUID(), keyFile }),
  )
  const check = launch("claude", "--check", "--project-agent", next)
  assert.equal(check.status, 0)
  assert.ok(!check.output.includes("mcp_config=" + firstConfig))
  assert.equal(statSync(firstConfig).mode & 0o777, 0o600)
  assert.deepEqual(
    JSON.parse(readFileSync(firstConfig, "utf8")),
    claude.manifest,
  )

  for (const mode of ["--tool-only", "--peer"]) {
    const codex = launch("codex", mode, ...project)
    assert.equal(codex.status, 0)
    assert.ok(
      codex.output.includes('mcp_servers.a2a_tools.command="' + shim + '"'),
    )
    const config = codex.output.filter((arg) =>
      arg.startsWith("mcp_servers.alloyium_project="),
    )
    assert.equal(config.length, 1)
    assert.ok(config[0].includes("args = " + JSON.stringify(args)))
  }
  assert.ok(
    !launch("codex").output.some((arg) => arg.includes("alloyium_project")),
  )
  chmodSync(keyFile, 0o644)
  assert.equal(launch("codex", ...project).status, 2)
  assert.equal(launch("claude", ...project).status, 2)
})
