# Test Claude and Codex in one workspace

Run this acceptance check on a fresh, trusted Linux VM with a local Docker Engine and Compose v2. It adds two narrow inference peers to the integrated workspace. They use its private Redis and NATS services and the same network as Companion. They accept only a signed, encrypted challenge from each other. Use [full-codex](full-codex-node.md) separately for general jobs, code changes and launches.

## Build and check the bus

Use a clean public checkout or verified release archive. Keep this directory, local Docker socket and project name for the entire trial. Do not reuse another deployment's project, volumes, accounts or tunnel. Leave `.env` absent. Export project settings in the shell for every command. If using AgentGate, keep Docker commands local to this VM and run interactive sign-ins through a private human terminal.

```sh
export COMPOSE_PROJECT_NAME=alloyium-trial
docker compose up -d --wait
bin/alloyium verify
bin/alloyium peers build
bin/alloyium peers start
bin/alloyium peers check
```

The peer overlay uses two dedicated named volumes per peer for its CLI home and signing identity plus inbox. It publishes no ports and attaches no host files, launcher, shared workspace or Docker socket. The Codex budget initializer has no network. It signs a new project-specific policy and shares only the verification material with the Codex peer. A missing, invalid or expired policy prevents startup. Never mount the signer volume in a peer.

`check` requires no logins. Both `integration-claude` and `integration-codex` must find their partner via `a2a_peers`, exchange encrypted requests and replies, and report distinct request and reply IDs with `encrypted: true` and `inference: false`. This proves signed transport and local discovery only.

## Verify real inference

Use dedicated test accounts with permission to run the selected models and read Codex quota. From a **private terminal**, complete the interactive logins. Keep one-time codes and credentials out of transcripts, arguments, chat and source control. Login containers use a separate network and the corresponding CLI home only.

```sh
bin/alloyium peers login claude
bin/alloyium peers login codex
bin/alloyium peers verify
bin/alloyium peers exercise
```

`verify` checks CLI sign-in status and the signed Codex quota ceiling. The Codex account must report a usable primary rate limit below that ceiling. The peer cannot use prepaid credits to override it. The default model comes from [the public configuration](../config/codex-model-defaults.json). If your account uses another model, export `ALLOYIUM_PEER_CODEX_MODEL` before `peers start` and repeat that command to update the peer.

**Exercise uses quota.** It authorizes one challenge per receiver locally for 30 seconds. Each sender submits a fresh random string to its partner. Claude Code and Codex must each uppercase their challenge exactly. The Claude CLI has no tools. Codex uses a read-only turn with shell and A2A tools disabled. A repeated request cannot authorize a new turn. The command exits successfully only after both correlated replies match and prints redacted receipts with `inference: true`. Record the two receipts. If one fails, check provider availability and quota before retrying. A retry uses new challenges and can incur more charges.

## Check the hosted connector

Follow [Companion setup](companion.md#connect-your-workspace) to create a separate tunnel and restricted runtime key for a test ChatGPT workspace. Use a new private Companion settings directory outside the checkout. Run these commands in the private terminal.

```sh
export ALLOYIUM_COMPANION_DIR="$HOME/.config/alloyium/trial-companion"
bin/alloyium companion install
bin/alloyium companion configure --peer integration-claude --peer integration-codex
bin/alloyium companion start
bin/alloyium companion verify
```

In that workspace, have the authorized administrator select the test tunnel for a custom MCP connector. In a fresh chat using this connector, check the tool list. Expect only `a2a_peers`, `a2a_peer_detail` and `a2a_peer_capabilities`. List peers and confirm only `integration-claude` and `integration-codex` appear, both with encryption. Verify that sending and inbox access are unavailable. Compare hosted discovery results with the local peer IDs. Repeat discovery after `bin/alloyium companion restart`. Keep the discovery grant read-only. These peers do not accept jobs or messages from the connector. See [reviewed messaging](companion.md#enable-reviewed-messaging) for the separate approval process for other deployments.

## Restart and retire

Stop Companion first if used. `peers stop` targets only the peers and their budget initializer. Repeat `peers start` and `peers check` to test identity reuse before final shutdown.

```sh
bin/alloyium companion stop  # if configured
bin/alloyium peers stop
docker compose down
```

These commands preserve volumes, including CLI login state. Revoke test access, disable the test connector and tunnel, and retire the disposable VM and disks when finished.
