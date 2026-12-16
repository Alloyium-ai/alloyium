#!/bin/bash
# Registry push with bounded retries for the image publication workflows (ticket 14055).
#
# A transient blob or manifest error can fail one push. push_retry pushes the reference again;
# layers that the registry already holds make a retry cheap. Repository Actions variables set
# the bounds through the step environment:
#   REGISTRY_PUSH_ATTEMPTS             attempts for one reference, 1 to 10 (default 4)
#   REGISTRY_PUSH_RETRY_DELAY_SECONDS  wait before attempt n+1 is n times this value, 1 to 60 (default 5)
# An unset or empty variable uses its default. An invalid value stops the push before Docker runs.
#
# Source this file. It defines functions only and does not change the options of the caller.

# registry_push_setting <name> <default> <maximum>: print the validated value of one push setting.
registry_push_setting() {
  local name=$1 fallback=$2 maximum=$3 value
  value=${!name:-$fallback}
  # The length test runs first, so the numeric test never sees a value that overflows Bash.
  if [[ ! $value =~ ^[1-9][0-9]*$ ]] || (( ${#value} > ${#maximum} || value > maximum )); then
    printf '::error::%s must be an integer from 1 to %s\n' "$name" "$maximum" >&2
    return 2
  fi
  printf '%s\n' "$value"
}

# push_retry <reference>: push one image reference and retry a failed push within the bounds.
push_retry() {
  local ref=$1 attempts delay n=1
  attempts=$(registry_push_setting REGISTRY_PUSH_ATTEMPTS 4 10) || return 2
  delay=$(registry_push_setting REGISTRY_PUSH_RETRY_DELAY_SECONDS 5 60) || return 2
  until docker push "$ref"; do
    if (( n >= attempts )); then
      printf '::error::push failed after %s attempts: %s\n' "$n" "$ref"
      return 1
    fi
    printf 'push attempt %s failed for %s; retrying in %ss\n' "$n" "$ref" "$((n * delay))"
    sleep "$((n * delay))"
    n=$((n + 1))
  done
}
