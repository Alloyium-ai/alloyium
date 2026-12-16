# Optional integrations

The local workspace starts with both additional notification paths off. The built-in code reviewer already receives repository events through its own service. Enable these options only when another agent needs direct notifications.

## ChatGPT through Secure MCP Tunnel

[Set up Companion](companion.md) to expose selected peer tools through an outbound connection. The base workspace leaves it off. Companion uses its own runtime key and peer identity, separate from the portal's optional assistant.

## Job completion notifications

Set `A2A_PORTAL_ONESHOT_A2A_RELAY_ENABLED=1` on the Docker host and recreate the portal with `docker compose up -d a2a-portal`. The portal reads terminal results from the configured queue over `PORTAL_ONESHOT_REDIS_URL` and sends them to known requesters. Check [relay status](http://127.0.0.1:8901/api/oneshot/relay). An empty queue is normal until a compatible job producer writes results. This option does not start a job dispatcher.

## Notifications from an additional Forgejo instance

The bundled Forgejo instance restricts webhook destinations to its own event bridge. Keep that restriction in place. Use this optional endpoint with a separate trusted Forgejo instance that can reach the portal through a private network.

Generate a separate signing secret in a protected directory outside your checkout. Make the file readable only by the portal user. Use an explicit override such as the following, stored alongside your Compose file as `compose.override.yaml`.

```yaml
services:
  a2a-portal:
    environment:
      A2A_PORTAL_FORGEJO_HOOK_ENABLED: "1"
      FORGEJO_WEBHOOK_SECRET_FILE: /run/secrets/portal-hook
      FORGEJO_WEBHOOK_DEFAULT_AGENT: review-agent
    secrets:
      - portal-hook
secrets:
  portal-hook:
    file: ${PORTAL_HOOK_FILE:?Set PORTAL_HOOK_FILE to the absolute path of the signing secret}
```

Replace `review-agent` with an enrolled agent. Start the portal and confirm that [receiver status](http://127.0.0.1:8901/api/hooks/forgejo/status) reports a configured secret. Configure Forgejo to send JSON to `POST /api/hooks/forgejo` on the portal using the same secret. For an instance on the same Docker host, use a reverse proxy that exposes only this path over authenticated TLS. Keep the administration port on loopback. Restrict webhook access to the trusted network.

The receiver verifies an HMAC-SHA256 signature over the original body. It recognizes `pull_request`, `pull_request_comment` and `actions`. A matching job result can route the message to its requester by repository, pull request and commit. Other deliveries use the configured default. Treat messages as notifications. Review and merge permissions are separate. A missing secret or invalid signature returns HTTP 401. Recreate the portal after rotating the file to clear its cache.

## Restricted jobs

A deployment with a signed runtime configuration can publish `a2a.agent.tool_profile` for an exact target such as `agent:review-job`. Start with a single target. A wildcard applies to all matching sessions. This example allows reads and one note per session.

```json
{
  "tools": ["a2a_recall", "a2a_brain_get", "a2a_remember"],
  "note_sources": ["review-notes"],
  "note_supersedes": false,
  "allow_skill_correct": false,
  "max_skill_saves_per_session": 0,
  "max_note_saves_per_session": 1
}
```

The Brain service must already permit the source. Invalid matching rows deny tool access. A failed read cannot expand the catalog for a restricted job. A session verified to have no matching row keeps the normal authorization checks. Removing one task dependency additionally requires an exact `taskboard:task:<task_id>:dependency:delete:<dependency_id>` grant. A broad Taskboard grant cannot remove a dependency.

## Host peers and portal workers

`scripts/run-claude-a2a.sh --agent-id named-peer --check` checks an enrolled name against the host seed store. A managed `claude-host-shim-<host>-<number>` name must match the local host. Use `CLAUDE_APPEND_SYSTEM_PROMPT_FILE` for a reviewed file, or set it to an empty value to disable the optional prompt.

On the provider stack, a launcher operator may set both `A2A_LAUNCH_PORTAL_NPROC_BROKER` to an enrolled broker ID and `A2A_LAUNCH_PORTAL_WORKTREE` to an exact HTTPS workspace such as `https://forge.example.org/team/project.git@release-stable`. A matching isolated Codex child launched by that broker for the same portal operation gets a soft and hard process limit of 16,384. Confirm that this is appropriate for the host user before enabling it. Other workers inherit the Docker default.
