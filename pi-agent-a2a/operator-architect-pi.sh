#!/usr/bin/env bash
set -euo pipefail
exec "$(cd "$(dirname "$0")" && pwd -P)/lib/pi-a2a-launch.sh" pi-agent-architect01:architect "$@"
