#!/usr/bin/env bash
set -euo pipefail

spec="${1-}"
if [[ -z "$spec" ]]; then
  echo "pi-a2a-launch: usage: ${BASH_SOURCE[0]} <identity>[:<role>] [pi args...]" >&2
  exit 2
fi
shift
identity="${spec%%:*}"
role=""
[[ "$spec" == *:* ]] && role="${spec#*:}"
if [[ ! "$identity" =~ ^[a-z][a-z0-9-]{0,63}$ ]]; then
  echo "pi-a2a-launch: invalid identity '$identity' (must match ^[a-z][a-z0-9-]{0,63}\$)" >&2
  exit 2
fi
if [[ -n "$spec" && "$spec" == *:* && ! "$role" =~ ^[a-z][a-z0-9-]{0,63}$ ]]; then
  echo "pi-a2a-launch: invalid role '$role' (must match ^[a-z][a-z0-9-]{0,63}\$)" >&2
  exit 2
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
prefix="${identity^^}"
prefix="${prefix//-/_}"
if [[ -n "$role" ]]; then
  launcher="./operator-$role-pi.sh"
else
  launcher="./$identity.sh"
fi

knob() {
  local name="${prefix}_$1"
  printf '%s' "${!name:-$2}"
}

fable_flag=""
resume_session=""
continue_flag=""
pass_args=()
args=("$@")
i=0
while (( i < ${#args[@]} )); do
  arg="${args[i]}"
  case "$arg" in
    --enable-fable-pi) fable_flag=on ;;
    --disable-fable-pi) fable_flag=off ;;
    --continue) continue_flag=1 ;;
    --resume-session)
      i=$((i + 1))
      if (( i < ${#args[@]} )); then
        resume_session="${args[i]}"
      else
        echo "$identity: --resume-session requires a <session-uuid> argument" >&2
        exit 2
      fi
      ;;
    --resume-session=*) resume_session="${arg#--resume-session=}" ;;
    *) pass_args+=("$arg") ;;
  esac
  i=$((i + 1))
done
set -- ${pass_args[@]+"${pass_args[@]}"}

export A2A_PI_ENABLE=1
export A2A_PI_SHIM_ENV="${A2A_PI_SHIM_ENV:-$HOME/.config/alloyium/seeds/$identity.shim.env}"
export A2A_PI_INBOUND="${A2A_PI_INBOUND:-followup}"

if [[ ! -f "$A2A_PI_SHIM_ENV" || ! -r "$A2A_PI_SHIM_ENV" || -L "$A2A_PI_SHIM_ENV" || ! -O "$A2A_PI_SHIM_ENV" || "$(stat -c %a -- "$A2A_PI_SHIM_ENV")" != 600 ]]; then
  echo "$identity: expected an owned mode-0600 regular shim env: $A2A_PI_SHIM_ENV" >&2
  exit 1
fi

shim_env_agent_id() {
  local line key found=""
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line%$'\r'}
    [[ -z "$line" || "$line" == '#'* || "$line" != *=* ]] && continue
    key=${line%%=*}
    key="${key#"${key%%[![:space:]]*}"}"
    key="${key%"${key##*[![:space:]]}"}"
    [[ "$key" == "A2A_AGENT_ID" ]] && found=${line#*=}
  done <"$1"
  printf '%s' "$found"
}
shim_agent="$(shim_env_agent_id "$A2A_PI_SHIM_ENV")"
if [[ -z "$shim_agent" ]]; then
  echo "$identity: $A2A_PI_SHIM_ENV sets no A2A_AGENT_ID — refusing to let the ambient environment decide who this session is." >&2
  exit 1
fi
if [[ "$shim_agent" != "$identity" ]]; then
  echo "$identity: $A2A_PI_SHIM_ENV declares A2A_AGENT_ID='$shim_agent', not '$identity' —" >&2
  echo "$identity: this session would join the bus as the WRONG peer. Fix A2A_PI_SHIM_ENV." >&2
  exit 1
fi

pi_agent_dir="${PI_CODING_AGENT_DIR:-$HOME/.pi/agent}"
case "$pi_agent_dir" in
  '~') pi_agent_dir="$HOME" ;;
  '~/'*) pi_agent_dir="$HOME/${pi_agent_dir:2}" ;;
esac
export PI_CODING_AGENT_DIR="$pi_agent_dir"
ext_link="$pi_agent_dir/extensions/a2a-shim-bridge.ts"
ext_src="$repo_root/extensions/a2a-shim-bridge.ts"
bridge_args=(-e "$ext_src")
if [[ -e "$ext_link" || -L "$ext_link" ]]; then
  if [[ ! -L "$ext_link" || ! -f "$ext_link" || "$(realpath "$ext_link")" != "$(realpath "$ext_src")" ]]; then
    echo "$identity: another global A2A extension is configured. Resolve it before launching." >&2
    exit 1
  fi
  bridge_args=()
fi
pi_bin="$repo_root/node_modules/.bin/pi"
[[ -x "$pi_bin" ]] || { echo "Run npm ci --ignore-scripts inside pi-agent-a2a first." >&2; exit 1; }
if [[ -n "${A2A_CONFIG_REDIS_URL:-}" ]]; then
  echo "This launcher uses local identity files. Use the separately configured live bridge for Redis projections." >&2
  exit 2
fi
if [[ -z "${A2A_SHIM_BIN:-}" && -z "${ALLOYIUM_RELEASE_MANIFEST:-}" && -z "${ALLOYIUM_DEV_CONFIG_DIR:-}" && -x "$repo_root/../a2a-shim/target/release/a2a-shim" ]]; then
  export A2A_SHIM_BIN="$repo_root/../a2a-shim/target/release/a2a-shim"
fi
if [[ -n "${A2A_SHIM_BIN:-}" && ( ! -x "$A2A_SHIM_BIN" || ! -f "$A2A_SHIM_BIN" || -L "$A2A_SHIM_BIN" ) ]]; then
  echo "Invalid A2A_SHIM_BIN" >&2
  exit 1
fi

role_args=()
if [[ -n "$role" ]]; then
  role_default="$pi_agent_dir/agents/$role.md"
  builtin_role="$role"
  case "$role" in pm) builtin_role=project-manager ;; coder) builtin_role=developer ;; researcher) builtin_role=deep-research ;; esac
  if [[ ! -e "$role_default" && -f "$repo_root/../agents/roles/$builtin_role/SOUL.md" ]]; then
    role_default="$repo_root/../agents/roles/$builtin_role/SOUL.md"
  fi
else
  role_default=""
fi
role_file="$(knob ROLE_FILE "$role_default")"
if [[ -n "$role_file" ]]; then
  if [[ ! -r "$role_file" ]]; then
    echo "$identity: role prompt not readable: $role_file" >&2
    echo "$identity: this identity is defined by its persona — refusing to start without it." >&2
    echo "$identity: override with ${prefix}_ROLE_FILE=<path> $launcher" >&2
    exit 1
  fi
  role_args=(--append-system-prompt "$role_file")
fi

caller_model=0
caller_provider=0
caller_exclude_tools=0
for arg in "$@"; do
  case "$arg" in
    --model | --model=*) caller_model=1 ;;
    --provider | --provider=*) caller_provider=1 ;;
    --exclude-tools | --exclude-tools=* | -xt) caller_exclude_tools=1 ;;
  esac
done

valid_thinking_level() {
  case "$1" in
    off | minimal | low | medium | high | xhigh | max) return 0 ;;
    *) return 1 ;;
  esac
}

model_ref_base() {
  local ref=$1 suffix
  if [[ "$ref" == *:* ]]; then
    suffix=${ref##*:}
    if valid_thinking_level "$suffix"; then
      printf '%s' "${ref%:*}"
      return 0
    fi
  fi
  printf '%s' "$ref"
}

yaml_scalar() {
  local v=$1 rest
  v="${v#"${v%%[![:space:]]*}"}"
  case "$v" in
    \"*)
      rest=${v#\"}
      [[ "$rest" == *\"* ]] && rest=${rest%%\"*}
      v=$rest
      ;;
    \'*)
      rest=${v#\'}
      [[ "$rest" == *\'* ]] && rest=${rest%%\'*}
      v=$rest
      ;;
    *) v=${v%%[[:space:]]*} ;;
  esac
  v="${v#"${v%%[![:space:]]*}"}"
  v="${v%"${v##*[![:space:]]}"}"
  printf '%s' "$v"
}

parse_role_model() {
  local file=$1 line candidate="" seen=0 first=1
  role_model_pin=""
  role_model_pin_error=""
  [[ -f "$file" && -r "$file" ]] || return 0
  while IFS= read -r line || [[ -n "$line" ]]; do
    line=${line%$'\r'}
    line="${line%"${line##*[![:space:]]}"}"
    if [[ $first == 1 ]]; then
      first=0
      [[ "$line" == "---"* ]] || return 0
      continue
    fi
    if [[ "$line" == "---"* ]]; then
      if [[ $seen -gt 1 ]]; then
        role_model_pin_error="names model: $seen times; pi's YAML parser rejects duplicate keys"
        return 0
      fi
      role_model_pin=$candidate
      return 0
    fi
    [[ "$line" == "model:"* ]] || continue
    seen=$((seen + 1))
    [[ $seen -gt 1 ]] && continue
    candidate=$(yaml_scalar "${line#model:}")
  done <"$file"
  return 0
}

knob_is_set() {
  local name="${prefix}_$1"
  [[ -n "${!name:-}" ]]
}

role_model_pin=""
role_model_pin_error=""
[[ -n "$role_file" ]] && parse_role_model "$role_file"

model_default=""
models_url_default=""
model_ref="$(knob MODEL "${role_model_pin:-$model_default}")"
models_url="$(knob MODELS_URL "$models_url_default")"

pin_governs=0
if [[ "$caller_model" == 0 && "$caller_provider" == 0 && -n "$role_file" ]] && ! knob_is_set MODEL; then
  pin_governs=1
fi

if [[ $pin_governs == 1 && -n "$role_model_pin_error" ]]; then
  echo "$identity: $role_file $role_model_pin_error." >&2
  echo "$identity: fix the role file, or override it with" >&2
  echo "  ${prefix}_MODEL=<provider>/<id> $launcher" >&2
  echo "  $launcher --model <provider>/<id>          # one-off" >&2
  exit 2
fi

if [[ "$caller_model" == 0 && "$caller_provider" == 0 && "$model_ref" == *:* ]]; then
  ref_level=${model_ref##*:}
  if ! valid_thinking_level "$ref_level"; then
    if [[ $pin_governs == 1 ]]; then
      echo "$identity: $role_file pins model '$model_ref', whose ':$ref_level' is not a pi thinking level." >&2
      echo "$identity: valid levels: off, minimal, low, medium, high, xhigh, max." >&2
      echo "$identity: pi would read the whole string as a model ID (resolveCliModel runs with" >&2
      echo "$identity: allowInvalidThinkingLevelFallback=false), so this would not fail loudly at runtime." >&2
      echo "$identity: fix the role file's model: line, or override it with" >&2
      echo "  ${prefix}_MODEL=<provider>/<id> $launcher" >&2
      echo "  $launcher --model <provider>/<id>          # one-off" >&2
      exit 2
    fi
    echo "$identity: warning: ${prefix}_MODEL='$model_ref' ends ':$ref_level', which is not a pi thinking" >&2
    echo "$identity: warning: level (off, minimal, low, medium, high, xhigh, max). pi will read the whole" >&2
    echo "$identity: warning: string as a model ID rather than erroring. Launching anyway." >&2
  fi
fi

preflight_model() {
  local ref=$1 url=$2 id body ids
  id=$(model_ref_base "$ref")
  id=${id#*/}
  if ! command -v curl >/dev/null 2>&1; then
    echo "$identity: warning: curl not found, skipping the model preflight ($ref)" >&2
    return 0
  fi
  if ! body=$(curl -s --connect-timeout 2 -m 4 "$url" 2>/dev/null) || [[ -z "$body" ]]; then
    echo "$identity: warning: $url unreachable, launching anyway ($ref unverified)" >&2
    return 0
  fi
  ids=$(printf '%s' "$body" | grep -o '"id"[[:space:]]*:[[:space:]]*"[^"]*"' | sed 's/.*: *"//; s/"$//' | grep -v '^modelperm-' | sort -u) || true
  if [[ -z "$ids" ]]; then
    echo "$identity: warning: no model ids in $url, launching anyway ($ref unverified)" >&2
    return 0
  fi
  if grep -Fxq -- "$id" <<<"$ids"; then
    return 0
  fi
  echo "$identity: model '$id' is NOT served by $url — every turn would fail with model_not_found." >&2
  echo "$identity: models actually offered: $(printf '%s' "$ids" | head -20 | paste -sd, -)$([[ $(printf '%s\n' "$ids" | wc -l) -gt 20 ]] && echo ' …')" >&2
  echo "$identity: relaunch with an id that exists, e.g." >&2
  echo "  $launcher --model <provider>/<id>          # one-off" >&2
  echo "  ${prefix}_MODEL=<provider>/<id> $launcher" >&2
  echo "  ${prefix}_MODELS_URL=<url> $launcher      # if the id lives on another endpoint" >&2
  echo "  ${prefix}_SKIP_MODEL_CHECK=1 $launcher   # bypass this check" >&2
  return 1
}

model_args=()
if [[ "$caller_model" == 0 && "$caller_provider" == 0 && -n "$model_ref" ]]; then
  if [[ -n "$models_url" && -z "$(knob SKIP_MODEL_CHECK "")" ]]; then
    preflight_model "$model_ref" "$models_url" || exit 1
  fi
  model_args=(--model "$model_ref")
fi
approve_args=()
approve="$(knob APPROVE 0)"
case "$approve" in
  1 | true | yes | on) approve_args=(--approve) ;;
  0 | false | no | off) ;;
  *)
    echo "$identity: ${prefix}_APPROVE='$approve' is not a boolean (1/0, true/false, yes/no, on/off)" >&2
    exit 2
    ;;
esac

fable_ext="${A2A_PI_FABLE_PI_EXT:-}"
fable_pkg_tools="${A2A_PI_FABLE_PKG_TOOLS-pi_fable_route,pi_fable_agents,pi_fable_goal,pi_fable_finding,pi_fable_status}"
fable_mode="$fable_flag"
if [[ -z "$fable_mode" ]]; then
  fable_mode="$(knob FABLE_PI "$([[ -n "$role" ]] && echo off || echo none)")"
fi
fable_args=()
case "$fable_mode" in
  on)
    if [[ ! -r "$fable_ext" ]]; then
      echo "$identity: --enable-fable-pi: extension not readable: $fable_ext" >&2
      echo "$identity: point A2A_PI_FABLE_PI_EXT at it, or drop the flag." >&2
      exit 1
    fi
    export PI_ASSISTANT_MODE="${PI_ASSISTANT_MODE:-dev}"
    export FABLE_FAST_MODEL="${FABLE_FAST_MODEL:-$model_ref}"
    fable_args=(--extension "$fable_ext")
    if [[ "$model_ref" != vllm-* && "$caller_model" == 0 ]]; then
      echo "$identity: warning: fable-pi needs vLLM/xgrammar structured output; '$model_ref' is not a vllm-* provider." >&2
      echo "$identity: warning: expect 'Stream ended without finish_reason' mid-task." >&2
    fi
    ;;
  off)
    if [[ -n "$fable_pkg_tools" ]]; then
      if [[ "$caller_exclude_tools" == 1 ]]; then
        echo "$identity: warning: your --exclude-tools replaces the launcher's (pi keeps the last one)," >&2
        echo "$identity: warning: so the pi-fable package tools are NOT suppressed. Add them yourself:" >&2
        echo "$identity: warning:   --exclude-tools $fable_pkg_tools,<yours>" >&2
      else
        fable_args=(--exclude-tools "$fable_pkg_tools")
      fi
    fi
    ;;
  none) ;;
  *)
    echo "$identity: ${prefix}_FABLE_PI='$fable_mode' is not on|off|none" >&2
    exit 2
    ;;
esac

continue_flag="${continue_flag-}"
if [[ -z "$resume_session" ]]; then
  resume_session="$(knob RESUME_SESSION "")"
fi
if [[ -z "$continue_flag" ]]; then
  case "$(knob CONTINUE "")" in
    1 | true | yes | on) continue_flag=1 ;;
  esac
fi

caller_session=0
for arg in "$@"; do
  case "$arg" in
    --session | --session=*) caller_session=1 ;;
  esac
done

session_args=()
if [[ -n "$resume_session" ]]; then
  if [[ -n "$continue_flag" ]]; then
    echo "$identity: warning: both --continue and a resume session were given; the explicit session wins." >&2
  fi
  if [[ "$caller_session" == 1 ]]; then
    echo "$identity: warning: both --resume-session and a native --session were given;" >&2
    echo "$identity: warning: the native --session is later on the line and wins (pi is last-one-wins)." >&2
  fi
  session_args=(--session "$resume_session")
elif [[ -n "$continue_flag" && "$caller_session" == 0 ]]; then
  session_args=(-c)
elif [[ -n "$continue_flag" && "$caller_session" == 1 ]]; then
  echo "$identity: warning: both --continue and a native --session were given; the explicit --session wins." >&2
fi

exec "$pi_bin" "${bridge_args[@]}" "${model_args[@]}" "${session_args[@]}" "${role_args[@]}" "${approve_args[@]}" "${fable_args[@]}" "$@"
