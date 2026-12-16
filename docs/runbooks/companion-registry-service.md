# Companion operations

Use [Companion setup](../companion.md) for a new installation. The public Compose overlay builds its own image from source and uses a separate local manifest. It requires no private registry, prebuilt package, PostgreSQL role, managed secret service or host-specific systemd unit.

## Service layout

| Service | Responsibility |
| --- | --- |
| companion-init | A networkless one-shot job prepares private volumes and copies the selected configuration. |
| companion-authority | Enrolls separate core and peer identities, signs the configuration and renews a source observation every ten seconds. Its private volume holds the authoritative revision and signing key. |
| companion-core | Serves the dedicated Unix socket and owns the signed receiver, durable inbox and audit policy. |
| companion | Verifies the payload, starts OpenAI's client and connects its stdio subprocess through the Rust shim. No host ports are published. |

The Compose hostnames `nodea` and `nodeb` are internal logical names. The local contract uses services `redis` and `nats` within the project. The opt-in deployment flag is set only in the overlay. Managed deployments keep their separate registry and trust requirements. Never run this local authority against a shared managed configuration store.

## Routine operations

- Check `bin/alloyium companion status`, `bin/alloyium companion verify` and `bin/alloyium companion logs`. Redact anything sensitive before sharing diagnostics. Never post a profile, bootstrap, runtime key, signing seed or volume dump.
- Run `bin/alloyium companion stop` before stopping the base fleet. This drains the client first, stops only the overlay and removes its container key copy. The host configuration, identities and persistent inbox remain. Use `start` to resume.
- To rotate a key, stop, configure with a replacement key, start, verify a connector read and revoke the old key in OpenAI. If compromised, revoke it immediately and disable the connector. Configuration changes require restart.
- Before upgrades, stop Companion and back up the protected host settings, all Companion volumes and the fleet's Redis and NATS volumes as a consistent set. Use the same project and settings directory after upgrading. Verify the new source inventory, run `install`, review grants again and run `start` and `verify`. For rollback, stop, restore the matching backup if needed and rebuild the earlier verified source. Never mix identities, anchors or databases from different installations.

## Lifecycle recovery

1. If a service remains unhealthy, inspect the status and logs. Confirm the base core, Redis and NATS are healthy, disk space is adequate and the installed image matches `bin/alloyium companion revision`. Check the tunnel ID, workspace assignment and Tunnels Read and Use permissions for a client poll failure.
2. A missing authority stops renewal. Consumers reject stale grants after their validity window. For immediate shutdown, use `stop` and disable the hosted connector. A failed drain or ownership conflict must be resolved before serving another client. Check for a second Compose project sharing the volumes and confirm that prior processes have exited.
3. Stop through the CLI and restart once the dependency has recovered. The lifecycle guard can archive a stale marker from an ended owner. Never edit ownership records, erase audit evidence, remove locks or force a second process onto the same socket.
4. If the source, trust, registration or identity checks still fail, leave the overlay stopped. Check for a partial restore or an unexpected volume/project change. Restore the matching installation as a unit. Deleting an individual volume can invalidate the installation. Avoid `docker compose down -v` on a fleet you intend to keep.

## Retire the connector

Remove access in ChatGPT, revoke the dedicated runtime key and stop Companion. Remove the dedicated tunnel in OpenAI if it has no other users. Retire the host configuration and protected backups according to retention policy. Keep identity and audit state with its original fleet until decommissioning. Do not reuse its peer credentials elsewhere.
