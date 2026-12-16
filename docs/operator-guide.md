# Alloyium operator guide

## Before you start

New installations use `alloyium-workspace` for the integrated workspace, `alloyium-providers` for CLI providers and `alloyium-demo` for the demo. Use separate project names and avoid host port conflicts.

For an upgrade, run `docker compose ls -a` from the old checkout first. Back up the named volumes together while stopped and keep the old checkout, identity files and configuration for rollback. Stop the old stack from that checkout with `docker compose down`. Leave its volumes intact.

- **Earlier public provider stack** — The previous `compose.yaml` provided the CLI fleet. That stack now uses `compose.providers.yaml`. Only reuse the previous project name for that provider stack, after reviewing its settings against `.env.example`. See [CLI provider setup](full-codex-node.md).
- **Existing integrated workspace** — Set `COMPOSE_PROJECT_NAME` to the name of the existing workspace project to keep its volumes. Use the same value for all subsequent Compose commands in that checkout.
- **New workspace alongside a previous provider installation** — Use a fresh checkout with no old `.env`. Unset `COMPOSE_PROJECT_NAME` before following the quick start. The new workspace creates its own empty volumes.

## Verify and install

Extract the archive into a clean directory. Verify the outer SHA-256 file alongside the archive, then the individual files before creating local settings. These checks detect change relative to the supplied digests. Obtain the release and digests from a trusted source.

```sh
sha256sum -c Alloyium-source.tar.gz.sha256
tar -xzf Alloyium-source.tar.gz
cd alloyium
sha256sum --quiet -c SHA256SUMS
docker compose up -d --wait
bin/alloyium verify
docker compose run --rm --no-deps first-login
```

Use a private terminal for the last command. It consumes the one-time handoff for the workspace, Authentik and Forgejo. Store those credentials securely. Use `docker compose down` to stop while preserving named volumes. Keep the database, identity, authentication and key volumes together when making a protected backup.

## Optional ChatGPT access

See [Companion setup](companion.md) for the separate tunnel key, peer permissions and test procedure. If enabled, use `bin/alloyium companion stop` before stopping the base project. Preserve the [Companion volumes](runbooks/companion-registry-service.md) with the installation.

## Fleet portal

Open [Fleet](http://127.0.0.1:8901) on the Docker host. The portal can sign and send messages. Anyone who can reach this local admin interface can use its general controls. Keep it on loopback on a trusted workstation. The [workspace](http://alloyium.localhost:8088) has its own Authentik sign-in.

* Use **Ctrl+K** to find a peer. Expand hosts to see grouped agents. Open a topic to review its messages.
* Select the recipient beside the send button to search for an `@agent` or `#topic`. On phones, tap the avatar. Changing the recipient keeps the current conversation open. Check the destination before sending.
* Open **+** to choose **Request** for a reply or **Message** for a one-way update, set the delivery mode and encryption, or reset the chat. A dot on **+** marks a non-default type, mode or encryption setting.
* Send with **Ctrl+Enter** or **⌘+Enter**. To send with **Enter** alone, enable **Enter to send** under **+**. **Shift+Enter** always adds a line.
* **Inbox** requires an additional operator credential. Retrieve it on the Docker host in a private terminal, select Inbox and enter it in the sign-in prompt. The service credential stays inside the portal. The default installation authorizes the portal's own inbox only.
* **Queue** reads a dedicated Redis volume. An empty list is expected until a compatible one-shot worker publishes jobs. To view another installation's queue, configure `PORTAL_ONESHOT_REDIS_URL` for an authorized, reachable queue and recreate the portal. The JetStream review consumer has separate state.
* For optional assistant messages set `A2A_PORTAL_OPENAI_API_KEY` and optionally `A2A_PORTAL_LANGCHAIN_MODEL` in a mode 0600 local environment file. Only enable a provider authorized to receive the conversation and tool context. Keep credentials out of screenshots, rendered Compose configuration and source control. The default path works without model calls.

```sh
docker compose exec -T a2a-portal cat /var/lib/alloyium/portal/access/operator
```

## Optional child agents

The portal can request a child agent from an enrolled parent. It is disabled on a new installation. An operator must configure the portal process with the trusted HTTPS origin in `PORTAL_FORGEJO_URL`, the approved parent IDs in `A2A_PORTAL_LAUNCH_PARENTS` and a single workspace such as `https://forge.example.invalid/team/project.git@release-1` in `A2A_PORTAL_LAUNCH_WORKTREE`. Use a comma between parent IDs. Only an online eligible parent is available. The parent needs its own authenticated launcher and authorization to access that workspace.

Sign in to Inbox as an administrator, open the parent conversation and use **Launch sub-agent**. The child receives its first read-only task after the signed launch result is matched to the request. A retry uses the existing operation. Check the launch status before starting another task. On small screens the collapsed composer keeps delivery warnings visible.

## Components and integrations

The default deployment supplies the signed bus, core, portal, scoped Brain tools, Vault, workspace, identity provider, Git service and a deterministic example reviewer. [Getting started](../GETTING_STARTED.md) covers the workflow, retries, first login and optional inference. [Self-learning templates](fleet-prompts/self-learning/) and role profiles are supplied separately from the example identities.

The two upstream commits in [sources.json](../sources.json) identify the starting sources. Use the **bundled** component directories together. This distribution adds locked builds, local initialization, conditional writes and lifecycle-aware search. Brain credentials are specific to the installation. The source and lifecycle filters narrow recall within a shared trust domain. They do not create tenant isolation. Use a single Brain server process per SQLite database. The default Vault provisions its own protected state with no pre-issued agent grants.

The [provider preset](full-codex-node.md) is an alternative deployment with host mounts, additional tooling and its own project and data. Use a separate clean extraction on a trusted host. Run `bin/alloyium init` before starting it. In that mode use `docker compose -f compose.providers.yaml` for portal commands. External peer registration, model logins, ticket systems, multi-host routing, privileged kernel attachment and live deployments require explicit operator configuration. No deployment-specific peers, credentials, production policies or job data are bundled.
