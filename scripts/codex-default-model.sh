#!/usr/bin/env bash
# THE ONE shell reader of config/codex-model-defaults.json (ticket 11659, ticket 11663).
#
# a2a-launch.sh, scripts/dev-fleet-nodea-up.sh and scripts/materialize-dev-host-config.sh
# call this instead of restating a model id or an effort level, so adding or changing a family
# or the default effort is a one-line edit in the config and never a script change.
#
# Usage: codex-default-model.sh [field]      field defaults to `default_model`.
#        Fields: default_model | default_effort | portal_langchain_model
#
# CODEX_MODEL_DEFAULTS_FILE overrides the config path (tests point it at a fixture).
# python3 is required, and every caller already requires it.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
config="${CODEX_MODEL_DEFAULTS_FILE:-$script_dir/../config/codex-model-defaults.json}"
field="${1:-default_model}"

# A missing or blank field is a hard error: the config is the ONE source, so a half-written file
# must fail the caller loudly instead of letting it continue with an empty model or effort.
exec python3 -c '
import json, sys
config, field = sys.argv[1], sys.argv[2]
try:
    value = json.load(open(config)).get(field)
except OSError as exc:
    sys.stderr.write(f"codex_model_defaults_unreadable:{config}:{exc}\n")
    sys.exit(2)
except ValueError as exc:
    sys.stderr.write(f"codex_model_defaults_invalid_json:{config}:{exc}\n")
    sys.exit(2)
if not isinstance(value, str) or not value.strip():
    sys.stderr.write(f"codex_model_defaults_missing_{field}:{config}\n")
    sys.exit(2)
print(value.strip())
' "$config" "$field"
