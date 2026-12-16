#!/bin/sh
set -eu
umask 077
root=$(git rev-parse --show-toplevel)
case "$GITHUB_RUN_ID" in ''|*[!a-zA-Z0-9_-]*) exit 2;; esac
run="agentgate-public-scan-$GITHUB_RUN_ID"
stage="$root/.$run"
holder="$run-stage"
volume="$run-files"
scratch="$run-scratch"
node='node@sha256:c3de60bf2f9dd0ac6370e6117950ff62d6e339527e7472301c9c78a017978392'
if [ -e "$stage" ] || docker inspect "$holder" >/dev/null 2>&1 || docker volume inspect "$volume" >/dev/null 2>&1 || docker volume inspect "$scratch" >/dev/null 2>&1;then exit 2;fi
trap 'rm -rf -- "$stage"; docker rm -f "$holder" >/dev/null 2>&1 || true; docker volume rm "$volume" "$scratch" >/dev/null 2>&1 || true' EXIT INT TERM
mkdir -m 700 "$stage"
docker volume create "$volume" >/dev/null
docker volume create "$scratch" >/dev/null
docker create --name "$holder" -v "$volume:/source" "$node" >/dev/null
# Normalize only copied public source files. POSIX commands also work on the BusyBox runner.
for file in "$root"/tools/agentgate-public-acceptance/*.mjs;do
  name=$(basename "$file")
  cp "$file" "$stage/$name"
  chmod 644 "$stage/$name"
  docker cp "$stage/$name" "$holder:/source/$name"
done
docker rm "$holder" >/dev/null
docker run --rm --network none --read-only --cap-drop ALL --security-opt no-new-privileges:true --cpus 1 --memory 256m --pids-limit 128 -v "$volume:/source:ro" -v "$scratch:/scratch" -e AGENTGATE_TEST_SCRATCH=/scratch "$node" node --test /source/log-scan.test.mjs /source/private-output.test.mjs /source/scan-probe.test.mjs /source/native-login.test.mjs
