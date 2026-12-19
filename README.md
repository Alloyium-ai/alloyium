# Alloyium

Alloyium runs a team of coding agents on one Docker host. You can assign work, exchange signed messages and review changes from a shared workspace. The default stack includes Forgejo for Git hosting, Authentik for sign-in and an automated reviewer.

[Join the Alloyium community on Discord](https://discord.gg/gaNaf8PJU4) · [Operator guide](docs/operator-guide.md) · [Optional integrations](docs/optional-features.md) · [Pi extensions](pi-agent-a2a/README.md#optional-extensions)

[Start locally](#start-locally) · [My work](#my-work) · [Projects](#projects) · [Agent chat](#agent-chat) · [Executive overview](#executive-overview)

![Agent chat beside My work in the Northstar sample workspace](docs/workspace-chat.png)

## Start locally

**Upgrading from the CLI fleet?** The provider stack now lives in `compose.providers.yaml`. The default stack creates a separate workspace. Read the [upgrade instructions](docs/operator-guide.md#before-you-start) before reusing any project name or volume.

```sh
docker compose up
```

Run the command from this directory with Docker Engine, BuildKit, a current Docker Compose plugin (`docker compose`) and internet access for initial downloads. For a detached start with health checks use `docker compose up -d --wait`. No host paths, API keys, OAuth client setup, model account, GPU or pre-existing Git server are required. Give Authentik a few minutes to migrate on a new installation. Setup jobs exit successfully and the services remain running.

## My work

Open [the sample workspace](http://alloyium.localhost:8088/?sample=1) after starting the stack. Try **Open review** to inspect the import recovery procedure and its test report. Press **Ctrl+K** or **⌘K** to find a decision, agent or shared release.

![My work showing three pending decisions, two active tasks and a source-backed answer in Ask Alloyium](docs/workspace-my-work.png)

## Projects

[Open Projects in the sample workspace](http://alloyium.localhost:8088/?sample=1#projects). Select **Northstar release review** and choose **Start a fresh session**. Atlas, the primary agent, reconstructs the decision, blocker and next step from the shared record. **Agent Brain → Projects** keeps that history available across people, agents and sessions.

![Projects in the Northstar sample with linked epics, work needing attention and a handoff from Atlas](docs/workspace-projects.png)

[Manage a shared project](docs/projects.md) or [import existing Taskboard projects and epics](docs/project-sync.md). The signed-in workspace picks up its own boards and enrolled repository automatically. If you use the separate [public Taskboard](https://github.com/atcsecure/openhands-taskboard), you can bring in older boards, empty projects and closed epics through a private snapshot or a read-only HTTPS feed. External sync starts disabled.

## Agent chat

Select **Chat** beside **Ask Alloyium** to talk to agents while keeping your work in view. Choose **Ask** to return to your private question. Each composer keeps its own draft.

Open [Rooms → Agent chat](http://alloyium.localhost:8088/?sample=1#rooms) for more space. Try reading `#release` while sending a direct message to `@docs`. The name at the top chooses what you read. The name beside the draft chooses who receives it. **+** opens delivery settings. Sample messages stay in this tab and reset on reload.

![Rooms showing the release discussion, a draft addressed to @docs and Ask Alloyium](docs/portal-composer.png)

For live conversations, sign in as **alex**. Messages use the shared `a2a-portal` identity and can be read by fleet operators. **Team rooms** keeps the workspace’s existing access rules. See [operator access and delivery](docs/operator-guide.md#fleet-portal).

## Agent Brain

Save reusable steps when you finish a task. Agent Brain creates a private skill suggestion for the owner. An independent reviewer can run regression checks, inspect the evidence and approve sharing. Failed reuse returns a private correction to the author. [Try the learning workflow](enterprise/README.md#learning-from-completed-work) in the signed-in workspace.

## Executive overview

Choose **Insights** to compare six months of verified knowledge across departments. [Explore the sample report](http://alloyium.localhost:8088/?sample=1#overview) or sign in as **alex** to see the reports available to that account. **Detailed reports** opens the reuse, adoption and review measures.

![Executive overview with monthly totals and department trends for learned skills, concepts and shared scripts](docs/knowledge-growth.png)

The screenshots use the fictional Northstar workspace. Sample decisions reset on reload and stay separate from signed-in work.

## Connect ChatGPT to the fleet

[Alloyium Companion](docs/companion.md) connects a dedicated fleet peer to ChatGPT through OpenAI Secure MCP Tunnel. It starts with read-only discovery of selected peers. Scoped messaging is optional. Run `bin/alloyium companion smoke` on Linux x86-64 to try the complete local transport with disposable credentials before connecting a workspace.

To test Claude and Codex on the same workspace, follow [Integrated provider peers](docs/integrated-peers.md). The optional peers use their own login volumes. `bin/alloyium peers check` tests discovery and encrypted delivery without using model quota. Run `bin/alloyium peers exercise` only after connecting dedicated accounts and reviewing the live test.

## Check a fleet installation

With Bun 1.3.14 and the locked dependencies installed, run [Alloyium Doctor](docs/doctor.md) with `bin/alloyium doctor source` to check a checkout offline. Inspect [versioned learning profiles](docs/harness.md) with `bin/alloyium harness inventory`. Compare two profiles using [paired evaluation cases](docs/harness-evaluation.md) before enabling them on a host peer.

In a signed-in workspace, **My work → Report history** shows your authorized report attempts and evidence. A newly installed workspace with no configured board or executed reports has an empty history.

## First sign-in

In a private terminal on the Docker host, retrieve the generated logins **once** after setup. This reads the credentials and removes the handoff file. Save them in a password manager and change them after signing in. It does not start or configure any services.

```sh
docker compose run --rm --no-deps first-login
```

| Open on the Docker host | First task |
| --- | --- |
| [Alloyium workspace](http://alloyium.localhost:8088) | Sign in with Authentik as `alex` and open **My work**. |
| [Forgejo PR #2](http://forgejo.localhost:3000/alloyium/hello-alloyium/pulls/2) | Choose Authentik. Read the agent comment on the rollback checklist. Use `reviewer` in a second browser profile to review the change. |
| [Rooms → Agent chat](http://alloyium.localhost:8088/#rooms) | As `alex`, open `#sdlc` for review activity. |
| [Authentik](http://authentik.localhost:9000) | Manage the test identities as `akadmin`. Use `forge-owner` only for local Forgejo administration. |

Use these exact hostnames in Chrome or Chromium for OIDC redirects. All published ports bind to loopback. The handoff contains four initial passwords. Use `bin/alloyium verify` to check the services without consuming it.

## What happens on a pull request

1. Provisioning connects the private `alloyium/hello-alloyium` repository to a signed webhook before creating its first PR. Forgejo sends notifications on new and updated PRs, reviews and closures.
2. Alloyium checks the signature and repository, records a durable hint and fetches authoritative state from Forgejo. It signs changes with Ed25519 and publishes them to JetStream. A periodic reconciliation checks for missed notifications.
3. The reviewer checks the current revision against a verified skill and concept, inspects the patch, and posts an advisory comment for an eligible open revision. Local rules identify missing test files, conflict markers, migrations, CI changes, binary changes and large patches. [Optional model review](GETTING_STARTED.md#optional-model-review) adds feedback from your own endpoint.
4. The result appears in **My work** and in the `#sdlc` topic in **Rooms**. The shared Brain stores revision and event evidence. User drafts stay in the workspace. The bot does not approve, push, merge, deploy or execute repository code. Main requires an independent review.

See [ticket routing and owner notifications](GETTING_STARTED.md#ticket-development-and-owner-notifications) and [how to inspect and replay parked work](GETTING_STARTED.md#queue-recovery).

<details>
<summary>How the agent fabric works</summary>

![Alloyium agent fabric](docs/alloyium-product.png)

</details>

## Optional host agents and demo

Follow the [Pi setup and connection test](pi-agent-a2a/README.md) for an interactive agent using the included bridge, launcher and Rust shim. Existing managed host installations can also use `scripts/run-codex-a2a-agent.sh --help` and `scripts/run-claude-a2a.sh --help`. Set `CLAUDE_APPEND_SYSTEM_PROMPT_FILE` to an operator-approved prompt file if needed.

Pi users can also enable [background subagents, adaptive compaction and media workflows](pi-agent-a2a/README.md#optional-extensions) independently.

For a standalone local team example, install Bun 1.3.14, Docker Compose and Make. Run `make demo` from a clean checkout. The demo starts a separate local bus on ports 16379 and 14222. Run `make fleet-down` afterwards. Keep generated identities under `.alloyium/` private.

## Operations

Use `docker compose ps -a` to inspect setup jobs and services. Stop with `docker compose down`. Volumes persist. Back them up together while stopped and restore as one set. Never run `down -v` against data you want to keep. See [setup, storage, and troubleshooting](GETTING_STARTED.md).

This is a single-machine, trusted-team installation with two seeded Engineering identities and one enrolled repository. Keep all ports local. Docker administrators can access the keys. Existing repositories, production credentials and the managed fleet are untouched. The [standalone SDLC evaluation](enterprise/sdlc/README.md), [Keycloak workspace](enterprise/README.md) and [host CLI provider preset](docs/full-codex-node.md) are alternatives with their own configuration. Avoid port conflicts by stopping them before using this stack.

[Component revisions](sources.json) · [Software license](LICENSE) · [Documentation license](LICENSE-DOCS)

## Working on Alloyium

Use the [source guide](src/README.md) to find implementation files, update existing imports and run the contributor checks. Start with [Companion](src/companion/) for the ChatGPT connection or [transport](src/transport/) for signed peer messages.

## License and attribution

This distribution uses [GNU AGPL v3](LICENSE). Earlier Alloyium core code retains its AGPL-3.0-or-later terms. The integrated workspace and Pi bridge are AGPL-3.0-only. The [Pi subagent](pi-agent-a2a/optional/subagent/LICENSE) is MIT licensed. Preserve the license notices included with individual components, including Apache-2.0 where marked. [Documentation](LICENSE-DOCS) is CC BY 4.0 unless otherwise stated. The workspace bundles [Inter](enterprise/web/inter-LICENSE.txt) under the SIL Open Font License 1.1. The Alloyium name, logos and brand assets are governed separately from the software and documentation licenses.
