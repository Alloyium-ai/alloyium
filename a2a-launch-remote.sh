#!/usr/bin/env bash
# Retired mutable rsync/tmux remote launcher.
set -euo pipefail

cat >&2 <<'EOF'
REFUSE: a2a-launch-remote.sh is retired for the managed Alloyium dev fleet.

It copied a mutable working tree to another host and then advertised the result
on the .45 bus. That bypassed the full-SHA release manifest, pinned shim, image
digests, scoped credential predecessor, and non-downgradable yolo/GPU policy.

Use one of the managed paths instead:
  - standing nodeb/nodec peers: docs/host-codex-peer.md and the
    alloyium-dev systemd user units;
  - ephemeral/subagent work: the host's managed A2A launcher using the release
    manifest's digest-pinned Codex or Claude image;
  - fleet execution: bun a2a_fleet_orchestrator.ts run --execute --canary|--full.

Do not restore rsync, mutable branch checkout, or remote tmux launch behavior
for peers that connect to 192.0.2.45 Redis/NATS.
EOF
exit 2
