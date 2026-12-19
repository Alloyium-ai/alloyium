#!/usr/bin/env bash
# Run via bin/alloyium companion smoke. Only the build and base image pulls need Internet access.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
if [[ ! ${COMPANION_SOURCE_SHA:-} =~ ^[0-9a-f]{40}$ ]]; then
  exec bin/alloyium companion smoke
fi

scratch="$(mktemp -d /tmp/alloyium-companion.XXXXXXXXXXXX)"
project="companion-test-${scratch##*.}"
project="${project,,}"
export ALLOYIUM_COMPANION_DIR="$scratch/config"
export COMPOSE_PROJECT_NAME="$project"
export COMPOSE_DISABLE_ENV_FILE=1
image="alloyium-companion:$project"
cat > "$scratch/offline.yaml" <<YAML
networks:
  fabric: {internal: true}
services:
  companion-init: {image: $image}
  companion-authority: {image: $image}
  companion-core: {image: $image}
  companion: {image: $image}
YAML
files=(-f compose.yaml -f compose.companion.yaml -f "$scratch/offline.yaml")
if [[ "${ALLOYIUM_COMPANION_SMOKE_SLOW:-0}" == 1 ]]; then
  # Exercise the real start and health commands with limited CPU. Keep the
  # authority and its signed renewal cadence independent from the slow reader.
  cat > "$scratch/slow.yaml" <<'YAML'
services:
  companion-core:
    cpus: 0.25
YAML
  files+=(-f "$scratch/slow.yaml")
fi
if [[ -n "${ALLOYIUM_COMPANION_BUILD_CA:-}" ]]; then
  files+=(-f compose.presets/companion-build-ca.yaml)
fi
stack() { docker compose -p "$project" "${files[@]}" "$@"; }
# Docker truncates probe output and discards it on teardown. Print only Docker
# timestamps, exit codes and the fixed-format lifecycle records. Never dump
# arbitrary command output, container environment or configuration.
health_history() {
  local service="$1" id
  id="$(stack ps -a -q "$service")" || return
  [[ -n "$id" ]] || return 0
  printf 'Recent %s probes (start end exit)\n' "$service"
  docker inspect --format '{{with .State.Health}}{{range .Log}}{{println "probe" .Start .End .ExitCode}}{{println .Output}}{{end}}{{end}}' "$id" |
    grep -Ex 'probe [0-9T:.+Z-]+ [0-9T:.+Z-]+ -?[0-9]+|\{"event":"companion_core_probe","state":"(absent|starting|running|drained|draining|drain_requested|tunnel_drain_unresolved)","updated_at":(null|"[0-9T:.Z-]+")\}|\{"error":"companion_core_preflight_failed","cause":"(companion|tunnel)_[a-z_]+"\}'
}
cleanup() {
  status=$?
  trap - EXIT
  if (( status )); then
    stack ps -a || :
    health_history companion-authority || :
    health_history companion-core || :
    stack logs --tail 30 --no-log-prefix companion-init companion-authority companion-core |
      grep -Ex '\{"error":"(companion|tunnel|runtime_config)_[a-z_]+"(,"cause":"(companion|tunnel)_[a-z_]+")?\}' || :
  fi
  stack down --timeout 8 -v --remove-orphans || status=1
  if docker image inspect "$image" >/dev/null 2>&1; then
    docker image rm "$image" >/dev/null || status=1
  fi
  rm -rf -- "$scratch"
  exit "$status"
}
trap cleanup EXIT

configure() {
  export ALLOYIUM_COMPANION_DIR="$scratch/config"
  printf '%s\n' offline-check-only | bin/alloyium companion configure --tunnel-id tunnel_22222222222222222222222222222222 "$@"
  ALLOYIUM_COMPANION_DIR="$(realpath "$scratch/config/current")"
}
probe() {
  printf '\nChecking %s\n' "$1"
  stack up -d --wait --wait-timeout 300 --no-build --pull never companion-core
  stack run --no-deps --rm -T -e COMPANION_SMOKE=1 -e "COMPANION_SMOKE_MESSAGING=$2" \
    --entrypoint bun companion portable/companion-check.ts --offline
  stack stop companion-core
  stack stop companion-authority
  stack rm -f companion-core companion-authority companion-init
}

configure
stack build companion
stack up -d --wait --wait-timeout 120 redis nats
# Seed one visible and one hidden peer, without publishing any host ports.
for peer in a2a-portal hidden-peer; do
  stack exec -T redis redis-cli SET "alloyium:a2a:presence:$peer" '{"version":"smoke"}' | grep -qx OK
done
probe 'fresh install' 0

# Test inputs only, discarded with this isolated network and its volumes.
mkdir "$scratch/reviews"
for role in code_review security_review qa; do
  printf 'Offline test fixture for %s\n' "$role" > "$scratch/reviews/$role"
done
configure --peer companion-nodeb-1 --enable-messaging "$scratch/reviews"
probe 'retained-volume restart with messaging' 1
configure
probe 'revocation of messaging access' 0
echo 'Companion smoke passed with a local control plane. No hosted tunnel was contacted.'
