# Connect ChatGPT to Alloyium Companion

Companion gives a ChatGPT workspace a dedicated Alloyium peer over OpenAI Secure MCP Tunnel. The client connects outbound. You do not need to expose the portal, Redis, NATS or an MCP port to the internet.

**Start with discovery.** The default policy lets the connector list the portal peer and inspect its public capabilities. It cannot read the inbox, send requests or run commands. [Reviewed messaging](#enable-reviewed-messaging) is a separate opt-in.

To discover Claude and Codex in this workspace, first [start and check the integrated peers](integrated-peers.md). Configure the test connector with `--peer integration-claude --peer integration-codex` in place of the default portal selection. Expect exactly those two IDs. Discovery does not invoke either model. The separate `full-codex` project has its own network and registry.

## Check a clean installation

Use a trusted Linux x86-64 host with Bash 5, GNU coreutils, GNU tar, flock, Docker Engine with BuildKit and a current Docker Compose plugin. Check that `docker compose version` and `docker buildx version` both work. Use the default integrated workspace in `compose.yaml`. The provider presets are a separate deployment. Use a clean checkout or verified source archive. Run every command at its root.

```sh
sha256sum --quiet -c SHA256SUMS
bin/alloyium companion smoke
```

The build downloads pinned images, Bun and Rust dependencies and [OpenAI tunnel-client v0.0.16](https://github.com/openai/tunnel-client/tree/v0.0.16). It checks both the upstream archive and the executable. You do not need a host Bun or Rust installation. If your build network uses a private CA, set `ALLOYIUM_COMPANION_BUILD_CA` to the absolute path of a trusted CA bundle for the build. It does not change runtime trust.

The test starts its own Docker project, uses disposable identities and a local control plane on an internal network, then removes the test project. It exercises actual MCP calls through the downloaded client, the Rust shim and the dedicated core. It checks discovery, a denied send, encrypted loopback messaging, and removal of the messaging grant after restart. It uses synthetic peers and does not test your OpenAI account or your running workspace.

### Diagnosing a slow first start

On a cold guest Docker allows a 45-second startup period and up to 20 seconds per health probe. Each smoke phase waits up to five minutes for the core. The hosted startup command allows up to seven minutes for the stack. Docker can report a failed check earlier if the retry limit is reached.

If smoke fails, keep the probe times, exit codes and lifecycle state printed before cleanup. A nonzero exit indicates a failed check. A negative exit or a probe lasting the entire timeout warrants checking guest CPU and disk load. A `starting` marker can be normal while the core initializes. A `running` marker still requires a verified current policy and both owner locks. For repeated `companion_core_projection_unavailable` or `tunnel_projection_unavailable`, check the local authority's health and guest clock before retrying. Keep signature and freshness checks enabled. Never share a full Docker inspection, environment dump or unredacted logs.

## Start the fleet and build Companion

For an isolated test alongside an existing installation, use a disposable VM with a fresh clone and no existing host credentials. The integrated workspace binds loopback ports 3000, 8088, 8901 and 9000 by default. Changing the Compose project name separates volumes and networks, but the host ports can still collide. The optional full-codex preset mounts host logins and is unnecessary for Companion.

```sh
docker compose up -d --wait
bin/alloyium verify
bin/alloyium companion install
```

Use the [operator guide](operator-guide.md) for upgrades and first sign-in. If the base stack uses a custom `COMPOSE_PROJECT_NAME`, export it for every command. Use one Companion installation per project. For multiple projects, also set a different absolute `ALLOYIUM_COMPANION_DIR` outside the checkout for each project. The default is `$HOME/.config/alloyium/companion-local`.

## Connect your workspace

For a hosted installation test, create a dedicated test tunnel in a test workspace. Use a new runtime key and synthetic peers. Keep the existing installation, its settings directory and its connector separate.

1. In [OpenAI Tunnels](https://platform.openai.com/settings/organization/tunnels), create a tunnel scoped to the intended ChatGPT workspace. Creating it requires Tunnels Read and Manage. Allow about 30 seconds for activation.
2. Create a [restricted runtime key](https://platform.openai.com/settings/organization/api-keys) with Tunnels Read and Use. Its principal needs those permissions for the tunnel. Keep admin keys out of Companion. See [OpenAI's permission guide](https://github.com/openai/tunnel-client/blob/v0.0.16/docs/permissions.md).
3. Run the commands below in a private terminal. Enter the tunnel ID and runtime key at the prompts. The CLI hides the key, stages the settings with owner-only permissions and copies the key into a dedicated client volume at startup.

```sh
bin/alloyium companion configure
bin/alloyium companion start
bin/alloyium companion status
bin/alloyium companion verify
```

Expect a completed init job, healthy authority, core and client services, and a fresh peer lease and control-plane poll. The initial connection may take a minute. A failed start can leave services running. Check `bin/alloyium companion logs`, then run `bin/alloyium companion stop` before troubleshooting credentials.

4. Open [ChatGPT connector settings](https://chatgpt.com/#settings/Connectors) while the client is healthy. Create a custom MCP connection, choose **Tunnel**, and select the tunnel or paste its ID. The connector administrator needs Tunnels Read and Use. Limit workspace access to intended users. They share one peer and one set of grants.
5. In a new chat, select the connector and ask it to list Alloyium peers. Verify that only `a2a-portal` is visible and that the catalog contains `a2a_peers`, `a2a_peer_detail` and `a2a_peer_capabilities`. Verify the workspace, peer list and permissions before sharing the connector.

To select other peers, repeat `--peer ID` when configuring. Each invocation replaces the previous list. The following form reads the key from an existing private file. Do not put the key in an argument, environment variable or repository file.

```sh
bin/alloyium companion configure --tunnel-id "$TUNNEL_ID" --peer a2a-portal --peer reviewer < "$RUNTIME_KEY_FILE"
bin/alloyium companion restart
bin/alloyium companion verify
```

## Enable reviewed messaging

A messaging grant allows connected users to send signed messages, requests and replies to the named peers, and to list, read, wait for and acknowledge messages from them. A request can start work on a recipient. The connector uses the peer `companion-nodeb-1`. Acknowledgment keeps the message and marks it handled. Authorize only trusted recipients and connector users.

Review the exact source revision (`bin/alloyium companion revision`), peer list, workspace, data exposure and receiving agent permissions. Keep separate code review, security review and QA records in an owner-only directory (0700) outside the checkout, in three distinct nonempty files named `code_review`, `security_review` and `qa`. The CLI records SHA-256 fingerprints. It cannot authenticate the reviewers or assess their decisions. Keep the original records, obtain approval for changes, and never substitute the smoke test's inputs for real reviews.

```sh
bin/alloyium companion configure --tunnel-id "$TUNNEL_ID" \
  --peer reviewer --enable-messaging "$REVIEW_DIRECTORY" < "$RUNTIME_KEY_FILE"
bin/alloyium companion restart
bin/alloyium companion verify
```

Refresh the connector's tools. Expect `a2a_send` and `a2a-inbox-messages` in addition to discovery. Use an authorized test recipient to confirm a short message and reply. Messages are limited to 4096 bytes. Use a fresh lowercase UUID as the operation ID per intended send. If a result is uncertain, reconcile the inbox and receipt before retrying with the same ID. Duplicate IDs are refused. A durable receipt confirms publication only. Use `direct_encryption: required` when delivery must be encrypted and check that the recipient supports it.

To revoke messaging, stop Companion, run `configure` without `--enable-messaging`, start it and refresh the connector. Check that both messaging tools disappeared. Staging settings alone leaves the running grant unchanged.

## Operational boundaries

Use this profile on a single trusted Docker host. The default Compose network shares Redis and NATS with the local fleet. Keep untrusted containers off it. The signed configuration protects Companion grants but cannot make a shared Docker daemon or an unauthenticated local bus a multi-tenant boundary. Inbox content can persist in the local database even when hidden by a later grant. Treat the Docker volumes and backups as confidential.

Local Companion uses Linux file locks on the Docker volumes. Leave the private `anchor.json.lock` files in place. The kernel releases a lock when the reader exits, including during a forced container restart. Stop the previous Companion containers before upgrading. An older installation that left a lock directory blocks startup. Preserve the volume and verify the previous owner has stopped before any manual recovery. Older readers cannot use volumes that have switched to file locks. Keep a pre-upgrade backup for rollbacks.

See [operations and recovery](runbooks/companion-registry-service.md) for key rotation, upgrades, troubleshooting and shutdown.
