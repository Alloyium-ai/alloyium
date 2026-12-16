#!/bin/bash
set -euo pipefail
umask 077
root=$(git rev-parse --show-toplevel)
work="$root/.cache/agentgate-native-install-${GITHUB_RUN_ID:-remote}"
mkdir -p "$work"
image=forge.example.invalid/sample-owner/alloyium-policy-control@sha256:2b454b3c02558bb832bedfe5cc3955bd0b4136a6acaca8197babbcabba350090
bun=oven/bun@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f
holder="agentgate-install-tools-${GITHUB_RUN_ID:-remote}"
cleanup() { docker rm "$holder" >/dev/null 2>&1 || true; }
trap cleanup EXIT
if [ -n "${REGISTRY_USERNAME:-}" ] && [ -n "${REGISTRY_PASSWORD:-}" ]; then
 printf '%s' "$REGISTRY_PASSWORD" | docker login forge.example.invalid -u "$REGISTRY_USERNAME" --password-stdin
fi
docker pull "$image"
docker create --name "$holder" "$image" >/dev/null
docker cp "$holder:/opt/alloyium-control/config-enroll" "$work/config-enroll"
if [ -n "${GITHUB_WORKSPACE:-}" ] && [ -n "${HOSTNAME:-}" ]; then
 mounts=(--volumes-from "$HOSTNAME")
else
 mounts=(-v "$root:$root")
fi
docker run --rm "${mounts[@]}" -w "$root" -e AGENTGATE_CI_WORK="$work" -e TMPDIR="$work" "$bun" bash -c '
 set -euo pipefail
 apt-get update -qq
 apt-get install -y -qq --no-install-recommends python3-venv python3-cryptography >/dev/null
 bun install --frozen-lockfile --ignore-scripts
 bun build --compile scripts/mint-runtime-config-credentials.ts --outfile "$AGENTGATE_CI_WORK/mint-runtime-config-credentials"
 bun build tools/agentgate-native-install/native-browser.mjs --target node --external playwright --outfile "$AGENTGATE_CI_WORK/browser-parsed.js"
 python3 -m venv --system-site-packages "$AGENTGATE_CI_WORK/venv"
 mkdir -m 700 "$AGENTGATE_CI_WORK/fixtures"
 AGENTGATE_TEST_ROOT="$AGENTGATE_CI_WORK/fixtures" AGENTGATE_TEST_ADMIN="$AGENTGATE_CI_WORK" AGENTGATE_TEST_MINT="$AGENTGATE_CI_WORK/mint-runtime-config-credentials" "$AGENTGATE_CI_WORK/venv/bin/python" -m unittest discover -s tools/agentgate-native-install -p "test_*.py" -v
'
docker run --rm "${mounts[@]}" -w "$root" \
 node@sha256:c3de60bf2f9dd0ac6370e6117950ff62d6e339527e7472301c9c78a017978392 \
 node --test tools/agentgate-native-install/denied-login.test.mjs
