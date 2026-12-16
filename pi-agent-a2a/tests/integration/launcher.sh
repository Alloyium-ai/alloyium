#!/usr/bin/env bash
# Run from a clean release root. Test argument handling without an inference call.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export HOME="$scratch/home"
mkdir -p "$scratch"/{bin,pi-agent-a2a/{lib,extensions,node_modules/.bin},home/.pi/agent/agents}
cp bin/alloyium-pi "$scratch/bin/"
cp pi-agent-a2a/lib/pi-a2a-launch.sh "$scratch/pi-agent-a2a/lib/"
cat > "$scratch/pi-agent-a2a/node_modules/.bin/pi" <<'SH'
#!/usr/bin/env bash
set -eu
test "$A2A_PI_ENABLE" = 1
test "$A2A_PI_INBOUND" = followup
printf '%s\n' "$@"
SH
chmod 700 "$scratch/pi-agent-a2a/node_modules/.bin/pi"
cd "$scratch"
export A2A_PI_SHIM_ENV="$HOME/identity"
printf '%s\n' 'A2A_AGENT_ID=test-pi' 'COMMENT=$(touch marker)' > "$A2A_PI_SHIM_ENV"
chmod 644 "$A2A_PI_SHIM_ENV"
reject() { if bin/alloyium-pi "$@" > /dev/null 2>&1; then echo 'Invalid launch succeeded' >&2; exit 1; fi; }
reject test-pi
chmod 600 "$A2A_PI_SHIM_ENV"
reject other-id
reject test-pi:../outside
reject test-pi:missing
reject test-pi --resume-session
ln -s "$A2A_PI_SHIM_ENV" "$HOME/link"
A2A_PI_SHIM_ENV="$HOME/link" reject test-pi
A2A_CONFIG_REDIS_URL=unused reject test-pi
role="$HOME/.pi/agent/agents/coder.md"
printf '%s\n' '---' 'model: example/fixture' '---' 'Review test fixtures.' > "$role"
bin/alloyium-pi test-pi:coder --continue 'two words' > args
grep -Fxq 'example/fixture' args
grep -Fxq -- '-c' args
grep -Fxq -- "$role" args
grep -Fxq 'two words' args
if grep -Fxq -- '--approve' args; then exit 1; fi
bin/alloyium-pi test-pi:coder --model example/explicit --resume-session session-id > args
grep -Fxq 'session-id' args
grep -Fxq 'example/explicit' args
if grep -Fxq 'example/fixture' args; then exit 1; fi
# The same Pi directory determines extension discovery and personal roles.
export PI_CODING_AGENT_DIR="$HOME/custom Pi"
mkdir -p "$PI_CODING_AGENT_DIR"/{agents,extensions}
custom="$PI_CODING_AGENT_DIR/agents/coder.md"
printf '%s\n' '---' 'model: example/custom' '---' 'Check the custom profile.' > "$custom"
ext="$PI_CODING_AGENT_DIR/extensions/a2a-shim-bridge.ts"
src="$scratch/pi-agent-a2a/extensions/a2a-shim-bridge.ts"
touch "$ext" "$src"
reject test-pi:coder
rm "$ext"
bin/alloyium-pi test-pi:coder > args
grep -Fxq "$custom" args
grep -Fxq 'example/custom' args
grep -Fxq "$src" args
ln -s "$src" "$ext"
PI_CODING_AGENT_DIR='~/custom Pi' bin/alloyium-pi test-pi:coder > args
grep -Fxq "$custom" args
if grep -Fxq -- '-e' args; then exit 1; fi
test ! -e marker
echo 'Pi launch permissions, identity, role, arguments and session checks passed'
