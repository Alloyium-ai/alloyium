# Alloyium workspace

Run a local organization with its own identities, private drafts, approved releases, agent tasks, rooms and adoption reports. The included identities and board are fictional. The default assistant searches authorized evidence locally. An optional model endpoint can synthesize answers. No model account, host login or existing infrastructure is required.

For automatic event-driven reviews, use `docker compose up` from the full distribution root. For a standalone software delivery trial, use the [Forgejo and Authentik starter](sdlc/README.md). Run `docker compose up -d --wait` in `sdlc` to provision a private repository, two SSO identities and a review queue on port 8088. The commands below start the separate Keycloak workspace.

## Explore the workspace

Select **Explore a sample workspace** from the sign-in screen to try **My work** with a fictional review queue. Choose **Insights** to compare departments, or press **Ctrl+K** or **⌘K** to search. The sample uses fixed answers and local decisions. It makes no API requests and resets on reload.

| Installation | My work sample | Executive overview sample |
| --- | --- | --- |
| Integrated stack | [Open My work](http://alloyium.localhost:8088/?sample=1) | [Open report](http://alloyium.localhost:8088/?sample=1#overview) |
| Standalone workspace | [Open My work](http://localhost:8080/?sample=1) | [Open report](http://localhost:8080/?sample=1#overview) |

In a signed-in workspace, **My work** lists pending reviews in submission order. Use **Agents** to change which agents appear in the sidebar for this visit. **View permissions** shows your access by unit. **Ask Alloyium** can open the oldest pending decision directly from your authorized list. The paperclip inserts a shared release title into the question. Other questions use the configured assistant.

**Insights** appears with growth reporting access. The overview shows the organization total when available, otherwise the first authorized scope. Each row is a separate report. Department totals already contribute to the organization total. The current month covers activity so far in UTC.

## Start on a development machine

Use Docker with the Compose v2 plugin, a working internet connection for the first build, and free loopback ports 8080 and 8180. From the directory with this README, run the following commands.

```sh
docker compose up --build --wait
docker compose run --rm --no-deps first-login
docker compose run --rm --no-deps verify
```

Open [the workspace](http://localhost:8080). Use **localhost** throughout the login flow. The local Keycloak issuer uses that exact host. The interactive helper prints the generated temporary passwords once. Store them securely and sign in within the first day. Keycloak prompts for a new password. The helper has no Docker log driver. If the handoff expires, rotate only the affected example account in a private terminal.

```sh
docker compose run --rm --no-deps recover alex
```

The local realm's recovery client has user management authority. Protect its operator volume like an administrative password. Do not reuse the example realm for production.

| Example sign-in | Try this |
| --- | --- |
| alex | Open Agent Brain → Private. Submit the dependency concept for Engineering with evidence and select reviewer. |
| reviewer | Use a separate browser profile. Review the frozen content, audience and evidence. Verify and share. Open the shared release, create a task, complete it and record the result. |
| finance | Confirm the restricted Engineering item is absent. Create a Finance procedure with its own scope. |
| steward | Review a protected grant proposed by alex for a third person. Both authorizers must be distinct from the recipient. |

The access page accepts an ordinary seat with optional group and job filters. Both filters must match on one seat. The example seats use `oncall` and `responder`. A restricted release follows this audience. A department-shared release also permits a separately approved portfolio reader over its responsible unit. A Finance grant covers Finance descendants. A root grant covers all department-shared releases. Neither grants private drafts, raw records, execution or reporting. Restrict sensitive material before sharing. The 209-unit reference tree in `config/organization.json` is used for opt-in tests. The local install uses a small example directory.

Select **Insights** and then **Detailed reports** to compare UTC month-end stock, first publications and successful independent reuse. A completed, distinct task and a successful receipt are required. Views and the original owner's use do not count. A script also needs a successful run. Receipts are user-attested outcomes unless the system has run evidence. They do not estimate hours or dollars saved.

## Verification and improvements

A private draft has an owner and a whole-content revision. A submission freezes the content, dependency digests, responsible unit, audience and reviewer. The assigned reviewer cannot be the author. A script or follow-up revision requires an independent evaluation. Use Evaluate to record named checks and evidence. All checks must pass and a successor must include the prior regression suite. A failed independent use creates one private correction for the owner without copying the consumer's task text. A replacement stays private until reviewed. Withdrawing a revision disables its dependents. To roll back, request a new review of the earlier approved revision in Reviews.

Data access is re-evaluated on requests, tool calls and delivery. The portal refreshes every four seconds. Previously downloaded material cannot be recalled from an external recipient. The isolated source profile has no public exports of knowledge and no general-purpose shell.

## Agents and MCP

Generate a unique Ed25519 pair per agent in a protected directory outside the source tree. Register only its public key under Agents.

```sh
umask 077
openssl genpkey -algorithm ED25519 -out agent.key
openssl pkey -in agent.key -pubout -out agent.pub
```

Create a task assigned to that agent, open it and choose **Delegate**. Select exact resources, units, purpose, duration and actions. Copy the resulting JSON to an agent-local file and add the absolute `keyFile` path to the private key. The workload signs each request. The browser never sends its cookie to the worker. A new signed request needs a unique nonce within 30 seconds of portal time. A task has one human recipient. A delegation cannot grant more authority than its owner. Reissue work after a policy change.

Use Node 24.12 or later with `npm ci --ignore-scripts` for the optional stdio client. Configure the MCP client command as `node src/mcp.ts /absolute/path/to/agent.json`. The four tools search, run, check and cancel. For the bundled blocker example, submit the exact script in alex's drafts and record a passing independent evaluation. Grant `knowledge.read`, `knowledge.discover`, `compute.read` and `script.run` on that revision in Engineering. Use project 1 and epic 1. The run requires the catalog digest from search and the approved revision ID and digest. The supported program is exactly `src/blockers.mjs`. Only IDs, enumerated statuses and typed edges enter the child process. The script reads a local example board, while code and snippet releases are text. Arbitrary generated programs and live external tools are disabled.

### Workspace report history

Open **My work → Report history** to see your standalone and delegated read recipes, newest first. Open an assigned task and choose **Report history** to narrow the list. Expand **Run references** for the attempt and evidence IDs. The view refreshes every five seconds while open. It is empty until you run a report on a configured board. The integrated Forgejo example does not seed a board.

The read-only `POST /api/swarmHistory` action accepts a JSON body, your current browser session, origin and CSRF header. Use `{}` for the latest ten reports. Optional filters are `task_id` for the parent workspace task, `run_id` for a history root, `limit` from 1 to 25 and `cursor` from the previous page's `next_cursor`. Omit the cursor to refresh from the newest report. A stale cursor returns 409. Signed agents cannot read this endpoint. Every page checks current ownership, task access, script permissions, release visibility and board access.

Reports submitted under one delegation share its ID as `run_id`. Each child uses its compute UUID as `task_id` and `compute_run_id`. Standalone reports use their compute UUID for all three. Use `compute_run_id` for the existing status and cancel tools. Replaying a submission with the same idempotency key preserves the original IDs.

History derives from the tenant's existing PostgreSQL workspace rows, follows their backup and retention policy and needs no schema migration. A report has one queue entry, at most one worker claim and one terminal outcome. The claim records an attempt ID independent of its private lease. Older reports can show **Partial history**. Unknown board reads, timestamps and harness versions stay null. The view excludes report bodies, prompts and worker logs. It does not track external fleet runs, costs or retries outside the workspace queue.

## Configuration and administration

The default bootstrap generates independent values in named volumes. Only the portal and Keycloak publish ports. No Docker socket or home directory is mounted. Keep the volumes paired through upgrades. The browser backend uses OIDC authorization code, S256 PKCE, signed ID tokens, hashed sessions and origin plus CSRF checks. The trial uses a loopback HTTP issuer and development-mode Keycloak. External deployments require an HTTPS origin and issuer, a confidential client with exact redirects and a separately managed identity database.

| Setting | Purpose |
| --- | --- |
| `STATE` | Parent directory for operator and service files. Defaults to `/state`. |
| `CONFIG_FILE` | Read-only portal settings replacing `/state/app/config.json`. Required fields are `origin`, `issuer`, `clientId`, `clientSecret` and `database`. |
| `PORTAL_ORIGIN`, `ISSUER`, `BACKCHANNEL` | Local bootstrap origins and backchannel receiver. The bundled profile is restricted to localhost. |
| `BIND`, `PORT` | Portal listener, normally port 8080. Docker publishes loopback only. |
| `KEYCLOAK_INTERNAL` | Optional container-only transport for the local issuer. Browser URLs and the issuer stay unchanged. |
| `DATABASE_URL`, `ADMIN_DATABASE_URL` | Optional runtime and migration connections for isolated tests. Prefer credential files. |
| `NATS_URL`, `REDIS_URL` | Internal demonstration peer endpoints. The signed challenge uses an independent probe key. |
| `model` | Optional object in the portal settings with `url`, `name` and optional `token` for a trusted Chat Completions endpoint. Configure the complete HTTPS endpoint. |

Enabling a model sends questions, authorized release excerpts, task counts and permitted totals to that endpoint. Obtain organizational approval first. The model cannot mutate state. The UI offers a task preview which requires a separate human action. The model-free path uses local search and counts.

Use `GET /api/openapi.json` after sign-in or `node src/schema.ts` for the workspace operation schemas. Register `/auth/callback` and `/auth/backchannel` on the portal origin and `/` for logout. User identities are bound to the issuer and exact subject. A replacement Keycloak deployment needs its own subject mappings. Corporate directory ingestion is an operator action.

```sh
docker compose run --rm --no-deps operator inventory
docker compose run --rm --no-deps -v "$PWD/transfer:/transfer:ro" operator sync "$ORG" /transfer/feed.json /transfer/policy.json /transfer/feed.sig
```

Use a protected transfer directory outside the application source. The trust policy contains the pinned `issuer`, an Ed25519 PEM `publicKey` and `mapping`, indexed by immutable upstream group IDs. Each mapping contains an existing unit ID and arrays of allowed local groups and jobs. Sign the exact UTF-8 feed bytes and provide the binary detached signature. The feed contains `tenant`, `issuer`, increasing integer `revision`, `validUntil` in Unix milliseconds within one hour and a full `entries` array. Each entry contains `subject`, `name`, Boolean `enabled` and `groups`. Refresh the full feed before expiry. The workspace fails closed on expiry. A feed cannot reinstate a local suspension or grant a protected role. Keep the operator trust policy independent from the feed producer.

## Back up, recover and upgrade

The operator snapshot covers one workspace, including audit and review records. Back up the identity database and bootstrap volumes separately. Stop new writes before taking a coordinated volume snapshot. Use a separately held 32-byte random key. Make the transfer destination writable by container UID 1000. Set `ORG` from inventory.

```sh
umask 077
mkdir -p transfer
openssl rand -out transfer/key 32
docker compose run --rm --no-deps -v "$PWD/transfer:/transfer" operator backup "$ORG" /transfer/workspace.bin /transfer/key
docker compose run --rm --no-deps -v "$PWD/transfer:/transfer:ro" operator inspect "$ORG" /transfer/workspace.bin /transfer/key
```

Move the key to a separate secret store. For recovery use the same command as inspect with `restore` in a separate installation where the target ID is absent and identity bindings have been restored. Restore rejects existing IDs and invalid proofs. It disables agents and schedules and clears delegations. Reissue grants only after checking directory freshness. Restoring never touches the original installation.

```sh
docker compose ps
docker compose logs --tail=60 portal migrate peer
docker compose down
docker compose up --build --wait
docker compose run --rm --no-deps verify
```

Normal shutdown retains volumes. Before upgrading, record the exact source revision, protect paired snapshots, rehearse restore on a second stack and test verification. For rollback, start the previous release against its matching restored volumes in isolation. Do not downgrade an upgraded database in place. **Destructive reset** deletes the entire local project including identities and records with `docker compose down --volumes`. Only do this for a disposable installation you intend to erase.

## Development checks and limits

Run `bin/check` with Node 24 and Docker Compose. Run `npx playwright install chromium` and `bin/compose-test` for an isolated Docker trial on unused ports. The latter creates a unique Compose project and deletes only its own trial volumes. The browser workflow consumes initial example passwords and changes them, so use a disposable stack. The PostgreSQL integration test requires a dedicated disposable database and both test database URLs. Set `DISPOSABLE_TEST=yes` only for that installation.

The source profile serializes writes per organization in one PostgreSQL JSON document protected by row-level security. This is intended for an evaluation. Validate throughput, retention, backups, MFA policy, recipient redaction and identity-provider lifecycle before onboarding business data. This profile does not include private deployment automation or a hosted model. The source license is AGPL-3.0-only. See LICENSE and LICENSE-DOCS.

## Empty organizations and private imports

To create an organization, prepare a trusted JSON document with a new UUID as `tenant`, the exact configured `issuer`, a display `name`, a `directory` of `empty` or `enterprise`, a Boolean `separatePublisher` and exactly two `stewards`. Each steward needs a display name and an immutable `subject` from that issuer. The stewards receive organizational and access administration. This operation installs no example people, analytics readers, portfolio grants, releases or demo boards. The enterprise option builds all 209 units. Run the inventory command to get their new IDs, then map membership with a signed feed.

```sh
docker compose run --rm --no-deps -v "$PWD/transfer:/transfer:ro" operator create /transfer/organization.json
docker compose run --rm --no-deps -v "$PWD/transfer:/transfer:ro" operator dry-run "$ORG" /transfer/archive.json /transfer/trusted.pub /transfer/archive.sig
```

An archive contains the exact issuer, tenant ID, source identifier and items. Each item binds a ref, ownerSubject, kind, version, title, body and bodyDigest. Hash the canonical UTF-8 JSON object with sorted keys body, kind and title using SHA-256. Sign the exact archive bytes with a separate trusted Ed25519 key. Review the dry run and replace `dry-run` with `import` to commit the batch. Unknown owners are counted and skipped. Only private drafts are created. Changed bytes under the same source version fail the batch. Replaying the same archive leaves existing drafts intact. Use a separate organization for a rehearsal. A restored snapshot must have a free organization ID.


## Workspace assets

The bundled Latin variable font comes from `@fontsource-variable/inter` 5.3.2 under the [SIL Open Font License](web/inter-LICENSE.txt). The verified library card uses an AI-generated illustration. The graphs and work lists are rendered from the selected workspace data.
