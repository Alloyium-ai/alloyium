#!/usr/bin/env bash
# Native host adapter. Compose has its own gateway launcher.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
exec bun portable/launch.ts "$@"
