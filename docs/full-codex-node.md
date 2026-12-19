# Full Codex A2A Node

The public provider preset creates a standing Codex peer named `codex-a2a-full-1`
through Compose. It shares the `/workspace` mount and the A2A MCP tools.
Use a dedicated, isolated machine and provider test accounts. The launcher mounts
the Docker socket. Full Codex turns use `danger-full-access` with no interactive
approval, even when a request specifies a narrower sandbox. Treat the mounted
directories and CLI login state as accessible to these workers. Keep production
accounts, credentials and workspaces off this machine.

## Fresh Clone

Log in to the host CLIs first:

```bash
claude
codex
```

Then run:

```bash
cd alloyium  # extracted source
bin/alloyium init
bin/alloyium up full-codex
bin/alloyium verify full-codex
```

`bin/alloyium init` creates `.env`, generates `BRAIN_API_TOKEN` and `A2A_LAUNCHER_TOKEN`, sets `CC_UID` and
`CC_GID` to the current host user, records `A2A_LAUNCH_PROJECT_DIR`, and prepares
`data/workspace`.

## What the preset adds

`bin/alloyium up full-codex` starts the provider project with the `launcher`,
`fleet`, `fusion` and `full-codex` profiles. The `onboard-codex-full` setup job
registers the standing peer. The `codex-full` service starts after onboarding
and budget enrollment succeed. To choose a different peer ID, set
`ALLOYIUM_FULL_CODEX_AGENT_ID` to a unique ID in `.env`. Run `bin/alloyium up full-codex` to onboard the new ID.
`bin/alloyium launch full-codex --replace` assumes the same already enrolled ID.

Dynamic launch requires separate signed creator assertions and a runtime ACL
grant. The standalone preset does not provision that authority. The environment
allowlists alone cannot grant it. A budget enrollment does not grant permission
to launch peers, execute jobs or write to a workspace.

## Signed Codex budget

On first startup, an offline setup job signs the reviewed percentage from
[`config/codex-budget-max-pct.seed.json`](../config/codex-budget-max-pct.seed.json)
for the current Compose project. Its `codex_budget_signer` volume is private
to the setup job. Gateways mount only the `codex_budget` public policy volume,
read-only. Keep both volumes with the project. Never share them between installs.

The default 92% ceiling applies to the primary Codex quota window of every
enrolled peer in this project, including authorized dynamically launched
workers. It is a per-account admission check. It does not aggregate fleet
spend. Local workers refuse new turns if the signed policy or account quota
is unavailable, or the used percentage reaches the ceiling. A job may lower
the ceiling. Neither a job override, prepaid credits nor
`CODEX_GW_BUDGET_MAX_PCT` can increase it. Use an account that exposes
`account/rateLimits/read` in the Codex CLI.

The signed policy expires after 90 days. Repeating startup verifies the
existing enrollment without extending it. To intentionally renew, or apply a
reviewed change to the percentage in the seed, rebuild and run the isolated
signer on the **same Compose project** and verify all standing gateways.
The signer prints the percentage and expiration time.

```bash
docker compose -f compose.providers.yaml run --build --rm --no-deps \
  codex-budget-init renew /signer /budget
bin/alloyium up full-codex
bin/alloyium verify full-codex
```

If only part of the enrollment remains, restore the matching volumes from the
same backup. An unexpected trust change or invalid signature blocks startup.
Managed and registry-package deployments use their existing configuration
authorities. Do not combine their bootstrap settings with local enrollment.

## Native budget enrollment

Use a separate, trusted operator account for the signer and a dedicated
scope for the native installation. From the reviewed source root with Bun
1.3.14 and the frozen dependencies installed, run the following once.
Only the public files go to the gateway machine. Keep the signing directory
outside any checkout, shared workspace or worker account.

```bash
export ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE=native-test
budget="$HOME/.config/alloyium/native-test"
bun --no-env-file scripts/local-codex-budget.ts init "$budget/signer" "$budget/public"
sudo install -d -m 755 /etc/alloyium/codex-budget
sudo install -m 644 "$budget/public/trust.pem" "$budget/public/policy.json" /etc/alloyium/codex-budget/
```

As the gateway user, export these settings for both the preflight and the
native launcher. Use the intended ID for each peer.

```bash
export ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE=native-test
export ALLOYIUM_LOCAL_CODEX_BUDGET_DIR=/etc/alloyium/codex-budget
A2A_AGENT_ID=peer-b bun --no-env-file codex_gateway.ts --check-budget-config
```

Expect `ok: true` and the approved percentage. To renew, the operator runs the
same signing command with `renew` in place of `init` and installs the updated
`policy.json` into the existing directory. Keep the original trust file pinned.

## Portal, Brain, And Vault

The provider portal listens on loopback by default at `http://127.0.0.1:8901`. Keep the signing interface on a trusted host. This preset grants its launcher access to Docker and mounts provider login state and the selected workspace. Use a dedicated account with only the intended working directories and permissions. Review the deployment in a private terminal. Rendered Compose output may include secrets.

SSH mounts are off by default. For a peer that needs Git over SSH, set `CODEX_SSH_DIR` or `CLAUDE_SSH_DIR` in the invoking environment to an absolute, dedicated directory with limited credentials. Use the same environment for each command. The preset adds the corresponding read-only mount. Avoid mounting personal login keys.

This provider stack starts the shared Agent Brain at `http://127.0.0.1:8787` and
Alloyium Vault at `http://127.0.0.1:8484`. Vault data lives in the `vault_data`
Docker volume and does not require KeePassXC on the host.

Inspect first-boot Vault tokens only from a private administrator terminal. Protect the full output.

```bash
docker compose -f compose.providers.yaml exec vault sh -lc 'cat /data/vault/.tokens'
```

To connect the fabric to an external agent brain:

```bash
BRAIN_URL=https://brain.example.invalid bin/alloyium up full-codex --replace
```

The `--replace` flag recreates only the standing `codex-full` service in this project
after the provider stack is up. Use `up full-codex` for a new identity before replacing a running peer.

## Codex Jobs And Realtime Sessions

Alloyium exposes two Codex execution shapes:

- `codex.job.request.v1` remains the batch/one-off contract for fleet dispatch,
  CI-style work, and portal one-off sends.
- Portal chat sends to Codex-like peers use `codex.session.input.v1`, which creates
  or reuses a long-lived app-server thread, starts a turn when idle, steers an active
  turn when possible, and streams normalized `codex.session.event.v1` events to a
  deterministic portal topic.

The gateway also accepts the lower-level realtime A2A schemas:

- `codex.session.create.v1`
- `codex.session.state.v1`
- `codex.turn.start.v1`
- `codex.turn.steer.v1`
- `codex.thread.inject_items.v1`
- `codex.turn.interrupt.v1`

For local tools that need HTTP instead of A2A, a Codex gateway can expose an optional
loopback-only HTTP/SSE control plane:

```bash
CODEX_GW_HTTP_PORT=8995 bun codex_gateway.ts
```

Useful endpoints:

```text
POST /v1/codex/sessions
GET  /v1/codex/sessions
GET  /v1/codex/sessions/{session_id}
POST /v1/codex/sessions/{session_id}/turns
POST /v1/codex/sessions/{session_id}/events
GET  /v1/codex/sessions/{session_id}/events
POST /v1/codex/sessions/{session_id}/interrupt
```

Do not expose the HTTP gateway publicly. Non-loopback binds require
`CODEX_GW_HTTP_TOKEN`; clients must send `Authorization: Bearer <token>`.

## Useful Commands

```bash
bin/alloyium ps full-codex
bin/alloyium verify full-codex
bin/alloyium launch full-codex --replace
bin/alloyium down full-codex
```

`down full-codex` stops this Compose project and preserves its named volumes.
Retire any separately authorized dynamic workers through their original launcher
before stopping their network.

## Host-Layer Peer

For host operations, you can run a Codex gateway directly on the machine in tmux while
joining the Docker e2e bus. This is separate from the standing Compose peers and
uses a host identity such as `host-ops-gw-e2e-node-a`.

See [`docs/host-codex-peer.md`](host-codex-peer.md).
