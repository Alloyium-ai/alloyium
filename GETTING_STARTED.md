# Runtime layout and shared knowledge

Run `docker compose up --build -d --wait` from this directory. No host config file is needed. A one-time setup job initializes the portal identity, verifies its Redis registration and writes a random Brain credential. Vault initializes its own KDBX file and bootstrap credential in a separate volume. No agent receives a master token. On each later start the same keys are verified and reused.

## Integrated software delivery

From the source distribution root, `docker compose up` starts the fleet and SDLC together. See [first sign-in](README.md#first-sign-in). Use `docker compose up --build -d --wait` when rebuilding after source changes. The read-only provisioning script mounts are relative to this distribution. There are no host credential, SSH or Docker socket mounts. Keep all ports on loopback. Use `A2A_PORTAL_HOST_PORT` to change the portal port. The other three origins must match the configured OIDC callbacks.

The two Authentik users are provisioned into Engineering. Workspace access checks membership and current permissions. Group mappings apply at login. To revoke access, suspend workspace membership and revoke the relevant sessions as well as removing repository access. The local portal is for the trusted operator. Anyone with host access can read local volumes, including Vault's encrypted database and its key. This deployment does not isolate departments on the fleet bus.

### Agent chat in the workspace

Sign in as `alex` and open [Rooms](http://alloyium.localhost:8088/#rooms). Select a topic or agent at the top. To keep the conversation open while you work, choose **Open beside My work**. The **Chat** button next to Ask Alloyium opens the same conversation. Your private question and your message to the fleet have separate drafts. Reloading clears unsent messages.

The integrated stack enables `ALLOYIUM_WORKSPACE_CHAT=1` on the workspace and portal. They share an internal network for chat. The workspace checks the Authentik session and installation membership, then calls a fixed set of portal endpoints. See [operator permissions](docs/operator-guide.md#fleet-portal). The standalone workspace has team rooms and a [local chat sample](http://localhost:8080/?sample=1#rooms).

### Review flow

The included private repository is the only automatic enrollment. The provisioner creates a read-only repository collaborator for the reviewer, with API scopes to read code and write issue comments. It removes the provisioning copy of the administrator password after setup. The bridge receives a read token. Neither service has an administrator credential.

The receiver accepts bounded HMAC-SHA256 deliveries at `/hooks/forgejo` on the private network. It checks the enrolled repository name and numeric ID, then commits the delivery UUID and PR number to SQLite before acknowledging. The bridge compares the Forgejo PR and reviews with the last observed state. A minute-by-minute sweep covers missed changes to current open pulls and checks previously open pulls for closure. It cannot reconstruct an unseen PR opened and closed entirely during downtime.

The transactional outbox publishes signed `forgejo.event.v1` envelopes to `FORGEJO_EVENTS`. The `alloyium-code-review` durable consumer verifies the signer, repository and NATS subject. It processes open, reopened, synchronized, retargeted and draft transitions, skips closed, draft and superseded revisions, and records submitted reviews and lifecycle events. It fetches a bounded diff and checks the current head again before posting. A bot-authored marker prevents another comment on the same revision after retries. A user posting the same marker cannot suppress a review.

Delivery is at least once. The spool retries transport failures. JetStream retains up to 30 days or 256 MiB and refuses new entries at capacity. The local outbox retains unacknowledged events. Monitor disk space during outages. A processed event receipt lasts 31 days. Review evidence uses a stable Brain slug, `sdlc/events/<event-id>`. A crash between sending a notification and writing the receipt can repeat the portal notification. A shared Brain note is distinct from a private draft or a verified procedure. Neither PR approval nor an agent response promotes knowledge automatically.

### Ticket development and owner notifications

Use **New task** to choose queued or self development and record a requested backend, model, reasoning effort and enrolled endpoint alias. The workspace checks ownership when settings change. Self development prevents a second development claim. It leaves independent review enabled. Workspace tasks and Forgejo issues have separate identifiers.

For the included Forgejo repository, issue 1 and PR 2 are enrolled during setup. The local portal is the explicitly assigned starter recipient. It receives the independent reviewer's signed approval or change request. An operator can enroll another issue and an existing fleet peer from inside this Compose project.

```sh
docker compose exec sdlc-review bun portable/control.ts ticket 1

# Replace the sample numbers and peer with an open issue, its PR and an enrolled signing identity.
docker compose exec sdlc-review bun portable/control.ts assign 8 developer-a queued '{"backend":"pi","model":"local","effort":"high","endpoint":"local"}'
docker compose exec sdlc-review bun portable/control.ts start 8
docker compose exec sdlc-review bun portable/control.ts bind 8 9
```

A queued start sends a signed `ticket.start` instruction with the validated preferences to the designated peer. That peer must support those preferences and provide its own execution environment. A `self` start records the work without dispatching a second developer. Repeating a start on the same assignment is safe. Bind a pull only after verifying its owner. The local installer never chooses an owner from issue content, PR prose or model output. It checks the configured repository and open PR and pins the source branch and the enrolled public key. Operators control these commands through Docker access.

For an intentional handoff, inspect `ticket 8` and append the current assignment version to `assign 8 developer-b self null 1`. This clears prior preferences and requires version 1. Earlier queued starts are fenced by their assignment version. A conflicting PR binding fails closed. A PR can have only one ticket. The server validates the signed verdict against the current PR and native review before directed delivery. The reviewer must be independent, on the configured list and reviewing the current commit. The directed message carries IDs and the outcome. A receipt proves transport acceptance, not that a person read the message.

Set `ALLOYIUM_VERDICT_REVIEWERS` to a comma-separated list of allowed Forgejo logins. Its default is `reviewer`. Set `ALLOYIUM_VERDICTS=off` and recreate the reviewer to hold directed delivery without turning off the review feed. Re-enable it with `on`. Held events are revalidated. The shared topic and Brain continue to receive the configured event metadata.

### Queue recovery

Keep the `ledger`, `spool`, enrollment and credential volumes together during backup and restore. The reviewer commits validated events to SQLite before acknowledging JetStream. It checkpoints the comment, Brain write, topic notification and final receipt. The comparison marker includes repository, pull, head, target and base revision. A change to either side gets a fresh comparison. Old head-only markers are unconfirmed.

```sh
bin/alloyium verify
docker compose exec sdlc-review bun portable/control.ts status
docker compose exec forge-events bun portable/control.ts bridge-status
```

`/health` reports process liveness. `/ready` reports queue progress and parked work on the internal service ports. Check the last webhook delivery after a restart. An idle hook is unverified until a new delivery arrives. The sweep can recover a missed event. It cannot prove the webhook is enabled.

Correct the reported dependency, permissions or binding first. For an unknown owner, a successful binding wakes the waiting verdict automatically. Use only IDs returned by the operator commands. Replaying a completed job is a no-op.

```sh
docker compose exec sdlc-review bun portable/control.ts history "$JOB_ID"
docker compose exec sdlc-review bun portable/control.ts replay "$JOB_ID"
docker compose exec forge-events bun portable/control.ts reobserve "$PR_NUMBER"
docker compose exec forge-events bun portable/control.ts republish "$EVENT_ID"
```

Rate limits and transient outages receive jittered backoff. The maximum is eight attempts within a ten-minute retry budget. Missing objects get four attempts. Authorization failures park immediately. Completed jobs age out after 32 days and history after 90 days. Parked work remains on disk until recovered. Track free space, oldest pending age and parked counts. Avoid running multiple reviewers against independent copies of the ledger.

### Optional model review

The default reviewer works offline after installation using rule checks. To add model observations, set both variables for an OpenAI-compatible service reachable from the reviewer container, then run `docker compose up -d`. Use the service's actual model alias.

```sh
export ALLOYIUM_REVIEW_BASE_URL=https://model.example.org/v1
export ALLOYIUM_REVIEW_MODEL=your-model-alias
```

Only enable a trusted endpoint authorized to receive repository code. Inference sends the reviewed procedure and concept plus the first 24,000 characters of a diff of at most 512 KiB. Oversized patches are flagged for manual inspection. The model has no tools and no access to the checkout, private drafts, Vault or Brain. Its text is advisory and can include details from the patch. Inference failure leaves the local checks active.

For a provider requiring authentication, mount a secret readable by the container user with an external Compose override. Never place a key in this file or in the URL.

```yaml
services:
  sdlc-review:
    environment:
      ALLOYIUM_REVIEW_KEY_FILE: /run/secrets/review-key
    secrets: [review-key]
secrets:
  review-key:
    file: ${REVIEW_KEY_PATH:?use an absolute file path outside the checkout}
```

Use `docker compose -f compose.yaml -f /path/to/override.yaml up -d` for that deployment. Removing the two model settings restores local-only checks.

### Troubleshooting

- `docker compose ps -a` shows completed setup jobs and healthy services. `docker compose logs --tail 40 forge-events sdlc-review` shows event types and delivery stages. Treat local logs as sensitive.
- The first cold start downloads pinned images and builds the Rust relay. Wait for the workspace before claiming passwords. There is no second handoff or reset on restart.
- In the workspace, open **My work**. The current PR shows **Agent review posted** only when a matching bot comment is visible. On long comment threads check Forgejo directly. Open `#sdlc` in **Rooms → Agent chat** to see revision evidence.
- Back up the full project, including `spool`, both Postgres databases, `forge-data`, `target`, `sdlc-app` and the named credential volumes. Do not mix them across projects. The old standalone starter used different volumes. Stop it before starting this stack. Its users and repositories are not migrated.

## Paths

Run `bun runtime_paths.ts` for the resolved host paths. Existing service-specific file variables such as `A2A_INBOX_DB`, `A2A_PORTAL_STORE` and `A2A_UDS_SOCKET_PATH` have priority. Use absolute paths for explicit root overrides. Native services use the XDG variables below, then the conventional locations in the user's home. Compose supplies fixed in-container roots and project-scoped named volumes. Change container paths and mounts together via an external Compose override.

| Override | Host default | Local container |
| --- | --- | --- |
| ALLOYIUM_CONFIG_DIR | XDG_CONFIG_HOME/alloyium | /etc/alloyium |
| ALLOYIUM_DATA_DIR | XDG_DATA_HOME/alloyium | /var/lib/alloyium |
| ALLOYIUM_STATE_DIR | XDG_STATE_HOME/alloyium | /var/lib/alloyium/state |
| ALLOYIUM_RUNTIME_DIR | XDG_RUNTIME_DIR/alloyium or state/run | /run/alloyium |
| ALLOYIUM_CACHE_DIR | XDG_CACHE_HOME/alloyium | /tmp/alloyium |
| ALLOYIUM_IDENTITIES_DIR | config/identities | /run/identity, portal only after setup |
| ALLOYIUM_WORKSPACE_DIR | data/workspaces | /workspaces |
| ALLOYIUM_KNOWLEDGE_DIR | data/knowledge | /app/knowledge, packaged catalog |
| BRAIN_API_TOKEN_FILE | operator-supplied | /run/brain/token, core, reviewer and Brain |

The Brain database and content live in `brain` at `/data`. Vault uses `vault` at `/data/vault`. The other core volumes are `registry`, `bus`, `state`, `portal`, `auth`, `identity` and `workspace`. The `socket` volume is recreated safely on startup. A new project name creates a separate installation. Never point this stack at another deployment's data directories.

## Knowledge workflow

1. Inspect the [shared learning guide](knowledge/docs/self-learning.md). The core exposes `a2a_shared_list` and `a2a_shared_get` over MCP. Read by exact kind and filename. Scripts are returned as text.
2. Record procedures with `a2a_skill_save` and reasons with `a2a_concept_save`. Read with `a2a_skill_get` and `a2a_concept_get`. These Brain entries are unreviewed and visible to local peers in this trust domain. Keep private drafts out of this shared store.
3. Ask an independent reviewer to reproduce the evidence. For approved material add a file under `knowledge/skills`, `knowledge/concepts`, `knowledge/scripts` or `knowledge/docs`. Add the exact filename, kind and SHA-256 to `knowledge/verified.json` in the same reviewed change. Build the images again. The digest verifies integrity. Review authority belongs to the maintainers of the manifest.
4. Native installations may point `ALLOYIUM_KNOWLEDGE_DIR` at a read-only copy. Individual `ALLOYIUM_SKILLS_DIR`, `ALLOYIUM_CONCEPTS_DIR`, `ALLOYIUM_SCRIPTS_DIR` and `ALLOYIUM_DOCS_DIR` overrides keep the same manifest. Pre-existing site files stay outside the distribution.

## Verify

`bin/alloyium verify` checks that unauthorized Brain and Vault reads are denied, the bridge rejects unsigned requests, a durable consumer is registered, portal sending is enabled and catalog contents match their digests. Use `docker compose exec -T a2a-core bun portable/check.ts --write-test` only in a test project to write a sample skill and concept. After a stop and restart, pass `--read-test` to retrieve them without writing.

To test real Claude and Codex inference on the same private bus as Companion, follow [the integrated peer guide](docs/integrated-peers.md). Its optional overlay uses separate test logins and signed, encrypted challenges.

For a local provider deployment follow [the separate full node instructions](docs/full-codex-node.md). That mode mounts sensitive host resources. Inspect its config on a private terminal before enabling it.

## Optional native peers

On a trusted host with a separately configured bus, set NATS_URL and REDIS_URL and run `bun install --frozen-lockfile`. Put the reviewed directory at ALLOYIUM_KNOWLEDGE_DIR. Before starting Codex, [enroll and verify its signed budget](docs/full-codex-node.md#native-budget-enrollment). Use `./a2a-launch.sh peer-a claude --webhook` for an interactive host session or `./a2a-launch.sh peer-b codex --shim` with a local core socket and installed shim. Credentials for these CLI providers stay on the host. The default Compose deployment keeps both bus ports private.

The optional Kai profile requires a dedicated read-only Vault credential in the kai_reader field of a private JSON file selected by KAI_VAULT_TOKENS_FILE. Keep it outside the checkout. The default install leaves this integration off. The live integration tests require ALLOYIUM_TEST_KAI=1 and write to a test session.
