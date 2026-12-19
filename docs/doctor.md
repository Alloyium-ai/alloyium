# Diagnose a local Alloyium installation

Use Doctor from a trusted checkout with Bash and host Bun 1.3.14. It installs nothing. The offline source check needs neither Docker nor a login.

```sh
bin/alloyium doctor source --strict --json
bin/alloyium doctor host
bin/alloyium doctor
bin/alloyium doctor --target full-codex
```

Omit the group to check the installation. The default target is the integrated workspace. Run provider checks from the separate provider checkout. Export the same `COMPOSE_PROJECT_NAME` used at startup if you customized it. Doctor skips automatic loading of `.env`. It uses the current shell for explicitly selected settings.

## Choose one group

| Group | What a pass establishes |
| --- | --- |
| `source` | The selected layout has its entry points. The reviewed knowledge catalog and learning manifest match their file digests. Verify the full distribution separately with `sha256sum --quiet -c SHA256SUMS` in a clean release. |
| `host` | The local Docker Engine responds and the Compose and Buildx plugins report versions. |
| `services` | Setup jobs exited successfully and the selected application or provider services report healthy. TEI has only a running-state check. Use `bin/alloyium verify full-codex` separately to verify peer presence and the signed Codex policy inside each standing gateway. |
| `fabric` | Docker reports healthy NATS, registry Redis, core and portal. A signed message exchange needs separate evidence. |
| `storage` | Docker reports healthy Brain and Vault. Use `bin/alloyium verify` separately for the integrated authorization tests. |
| `review` | The core bridge and reviewer have Docker health checks. Progress remains unverified. See [queue recovery](../GETTING_STARTED.md#queue-recovery) for the internal readiness and parked-work checks. |
| `queue` | The portal uses the stock dedicated Redis binding and its store reports healthy. Execution is a separate requirement. |
| `learning` | The [manifest](fleet-prompts/self-learning/manifest.json) verifies and the requested portable profile resolves. |
| `prompts` | The explicitly selected local Codex profile resolves or the Claude append file is readable. Provider acceptance stays unverified. |
| `history` | The workspace history reader source exists. Task coverage requires an authorized view in My work. |
| `budgets` | The public distribution has no fleet-wide spending authority. A focused check fails. The [signed Codex quota ceiling](full-codex-node.md#signed-codex-budget) is a separate per-account check. |
| `companion` | Local settings pass structural checks and Docker reports successful init and healthy overlay services. Workspace discovery and the active settings generation remain unverified. |

`review` and `companion` apply only to core. `bin/alloyium companion doctor` is an alias. Run `bin/alloyium companion verify` for a fresh check of the existing client lease and poll. Confirm tools and permitted peers independently in the [intended workspace](companion.md#connect-your-workspace). Neither an offline smoke result nor Docker health proves hosted access.

A healthy but empty Queue tab can be expected. This distribution includes a view, handoff code and an optional result relay. It lacks a one-shot executor. The Compose service called `worker` belongs to Authentik. The focused queue check requires execution and exits 1. A whole-install check skips the unbundled executor. Doctor never connects to a custom queue. Its status stays unverified.

## Check a learning profile

```sh
ALLOYIUM_LEARNING_PROFILE=portable-v1 bin/alloyium doctor learning
CODEX_AGENT_ROLE=developer bin/alloyium doctor prompts
```

The first command validates a [reviewed portable selection](fleet-prompts/self-learning/README.md). An unset selection checks the bundled catalog guide. `off` opts out. Neither command launches a peer. Use an absolute path for `CLAUDE_APPEND_SYSTEM_PROMPT_FILE`. An empty setting disables the append. Doctor leaves implicit home-directory prompt files alone.

To check a previously prepared portable launch, also set `ALLOYIUM_DOCTOR_LAUNCH_DIR` to its absolute private directory and set the same explicit profile. Doctor compares local plan, script and block digests with `learning-receipt.json`. For Claude it also verifies the prepared append file and MCP configuration. A dry run can pass this check. The receipt detects drift and cannot authenticate a writer or prove what a model received.

## CI and safety

`--json` prints one `alloyium.doctor.v1` object with target, group, strict mode, UTC observation time, ordered checks and `exit_code`. Each check carries an ID, status, scope, requirement flag, reason code, duration in milliseconds and an optional action key. Use the keys for automation. Run without `--json` for guidance.

* **0** means required checks passed. Review advisory unverified results.
* **1** means a failure or a required unverified result. Focused `review`, `prompts` and `history` checks require evidence outside this passive reader. Use `source --strict` for offline CI. Strict mode also rejects warnings and advisory unknowns, including those in whole-install reports.
* **2** indicates invalid arguments, missing Bun or a runner error.

Docker checks use a local Unix socket, version commands and filtered project metadata. Each command has a 2.5-second deadline. Inspect is limited to 128 containers and 64 KiB of output. Other contexts, mismatched checkout labels and duplicate services cannot establish health. Doctor never runs a container command, queries a model, reads a tunnel key, sends messages, changes settings or saves a report. Output omits raw errors, paths, environment values, prompt text, peer IDs and logs. Review deployment details before sharing any report.
