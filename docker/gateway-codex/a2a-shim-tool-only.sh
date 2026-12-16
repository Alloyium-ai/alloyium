#!/usr/bin/env sh
set -eu

export A2A_TOOL_ONLY=1
export A2A_SHIM_TOOL_ONLY=1

exec /usr/local/bin/a2a-shim "$@"
