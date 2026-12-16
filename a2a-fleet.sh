#!/usr/bin/env bash
# Retired v1 tmux fleet driver.
set -euo pipefail

cat >&2 <<'EOF'
REFUSE: a2a-fleet.sh is retired for managed fleet execution.

Convert a legacy specification once, review the v2 policy, then use the guarded
orchestrator and digest-pinned A2A launcher:

  bun a2a_fleet_orchestrator.ts convert-v1 <legacy.spec> \
    --out <spec.v2.json> --runtime codex --provider docker-codex \
    --sandbox danger-full-access

  bun a2a_fleet_orchestrator.ts validate <spec.v2.json>
  bun a2a_fleet_orchestrator.ts run --execute --canary <spec.v2.json>
  bun a2a_fleet_orchestrator.ts run --execute --full <spec.v2.json>

The managed fleet requires write access, danger-full-access, approvals never,
no GPU unless opted in, the .45 bus contract, and immutable release/image
provenance. Do not restore the v1 local/remote tmux or rsync launch paths.
EOF
exit 2
