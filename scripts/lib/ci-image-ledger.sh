#!/bin/bash
# Image ownership ledger for CI steps that build with the classic Docker builder (ticket 12711).
#
# A CI step must remove every image that it builds, and only those images. The functions below:
#   1. take a snapshot of all image IDs before the first build (ci_image_ledger_open),
#   2. record the top image of each build stage that the step created (ci_image_build),
#   3. remove the recorded images by ID in reverse order (ci_image_ledger_cleanup),
#   4. prove that no recorded image and no image with the run prefix is left (ci_image_ledger_verify).
# Removal by ID also removes the untagged parent images of each top. Docker refuses an ID that has
# another tag, a child image or a container, so a removal never deletes an image that is shared.
# Build with --no-cache: a step then never uses, and never removes, an image of a concurrent job.
#
# Source this file. It defines functions only and does not change the options of the caller.
#
# Invariants (classic builder output protocol, not tunables): the builder prints
# "Step <n>/<m> : <INSTRUCTION> ..." before each instruction and " ---> <12 hex digits>" after it.

ci_image_ledger_log() {
  printf 'ci-image-ledger: %s\n' "$*" >&2
}

# ci_image_ledger_open <ledger>: create an empty ledger and the snapshot of existing image IDs.
ci_image_ledger_open() {
  local ledger=$1 ids
  mkdir -p -- "$(dirname -- "$ledger")" || return 1
  ids=$(docker images -aq --no-trunc) || { ci_image_ledger_log "cannot list images before the build"; return 1; }
  printf '%s\n' "$ids" | sort -u >"$ledger.before" || return 1
  : >"$ledger"
}

# ci_image_exists <image>: 0 when the image exists, 1 when Docker reports no such image, 2 on any other error.
ci_image_exists() {
  local error
  if error=$(docker image inspect --format '{{.Id}}' "$1" 2>&1 >/dev/null); then
    return 0
  fi
  if [[ ${error,,} == *"no such image"* ]]; then
    return 1
  fi
  ci_image_ledger_log "cannot inspect $1: $error"
  return 2
}

# ci_image_stage_tops <build log>: print the short ID of the last image of each stage that ran an
# instruction after its FROM line. A stage with only a FROM line has no built image.
ci_image_stage_tops() {
  local line top='' top_is_base=0 after_from=0
  local step_pattern='^Step [0-9]+/[0-9]+ : ([A-Za-z]+)' image_pattern='^ ---> ([0-9a-f]{12})$'
  while IFS= read -r line || [[ -n $line ]]; do
    line=${line%$'\r'}
    if [[ $line =~ $step_pattern ]]; then
      if [[ ${BASH_REMATCH[1]^^} == FROM ]]; then
        if [[ -n $top && $top_is_base == 0 ]]; then printf '%s\n' "$top"; fi
        top='' after_from=1
      else
        after_from=0
      fi
    elif [[ $line =~ $image_pattern ]]; then
      top=${BASH_REMATCH[1]} top_is_base=$after_from after_from=0
    fi
  done <"$1"
  if [[ -n $top && $top_is_base == 0 ]]; then printf '%s\n' "$top"; fi
  return 0
}

# ci_image_full_tag <tag>: print the tag as Docker stores it. A name with no tag gets ":latest".
ci_image_full_tag() {
  local tag=$1
  if [[ ${tag##*/} != *:* ]]; then
    tag+=:latest
  fi
  printf '%s\n' "$tag"
}

# ci_image_record <ledger> <image> <own tag>: add the full image ID to the ledger only when this step
# built it. The caller passes an image ID that its own build printed as a step result: that is the
# build evidence. The record refuses an image that existed before the step (the snapshot), an image
# with a tag other than <own tag>, and an image with a registry digest of another repository.
# Docker 29 with the containerd image store gives a local build a digest of its own repository, so a
# digest alone does not show that the image came from a registry (review 6555, ticket 12745).
ci_image_record() {
  local ledger=$1 ref=$2 own_tag own_repository facts id digests tags tag digest
  own_tag=$(ci_image_full_tag "$3")
  own_repository=${own_tag%:*}
  [[ -f $ledger.before ]] || { ci_image_ledger_log "no snapshot for $ledger"; return 1; }
  # Use range, not join: Docker 26 types RepoTags as []interface{} and refuses join.
  facts=$(docker image inspect --format '{{.Id}}|{{range .RepoDigests}}{{.}},{{end}}|{{range .RepoTags}}{{.}},{{end}}' "$ref") ||
    { ci_image_ledger_log "cannot inspect built image $ref"; return 1; }
  IFS='|' read -r id digests tags <<<"$facts"
  if [[ ! $id =~ ^sha256:[0-9a-f]{64}$ ]]; then
    ci_image_ledger_log "refuse $ref: unexpected image ID '$id'"
    return 1
  fi
  if grep -qxF -- "$id" "$ledger.before"; then
    ci_image_ledger_log "refuse $id: it existed before this step"
    return 0
  fi
  IFS=',' read -r -a tags <<<"$tags"
  for tag in "${tags[@]}"; do
    if [[ -n $tag && $tag != "$own_tag" ]]; then
      ci_image_ledger_log "refuse $id: it has the foreign tag $tag"
      return 0
    fi
  done
  IFS=',' read -r -a digests <<<"$digests"
  for digest in "${digests[@]}"; do
    if [[ -n $digest && ${digest%@*} != "$own_repository" ]]; then
      ci_image_ledger_log "refuse $id: it has a registry digest of another repository ($digest)"
      return 0
    fi
  done
  grep -qxF -- "$id" "$ledger" || printf '%s\n' "$id" >>"$ledger"
}

# ci_image_build <ledger> <build log> <tag> <docker build arguments...>: build the image with the tag,
# keep the build output in the log, and record each stage top that this step built. The ledger gets
# the partial build on a failure too. The return status is the status of docker build.
ci_image_build() {
  local -
  set +e
  local ledger=$1 log=$2 tag=$3 status top record_status=0
  shift 3
  docker build -t "$tag" "$@" 2>&1 | tee -- "$log"
  status=${PIPESTATUS[0]}
  while IFS= read -r top; do
    ci_image_record "$ledger" "$top" "$tag" || record_status=1
  done < <(ci_image_stage_tops "$log")
  if [[ $status == 0 && $record_status != 0 ]]; then
    status=1
  fi
  return "$status"
}

# ci_image_ledger_cleanup <ledger>: remove each recorded image by ID, newest first. Refuse an entry
# that is not a full image ID or that existed before the step.
ci_image_ledger_cleanup() {
  local ledger=$1 failed=0 index id exists
  local -a ids=()
  [[ -f $ledger ]] || return 0
  [[ -f $ledger.before ]] || { ci_image_ledger_log "refuse $ledger: no snapshot"; return 1; }
  mapfile -t ids <"$ledger"
  for ((index = ${#ids[@]} - 1; index >= 0; index--)); do
    id=${ids[index]}
    [[ -n $id ]] || continue
    if [[ ! $id =~ ^sha256:[0-9a-f]{64}$ ]]; then
      ci_image_ledger_log "refuse ledger entry '$id': not a full image ID"
      failed=1
      continue
    fi
    if grep -qxF -- "$id" "$ledger.before"; then
      ci_image_ledger_log "refuse $id: it existed before this step"
      failed=1
      continue
    fi
    ci_image_exists "$id" && exists=0 || exists=$?
    if [[ $exists == 1 ]]; then
      continue
    fi
    if [[ $exists == 0 ]] && docker image rm "$id"; then
      continue
    fi
    ci_image_exists "$id" && exists=0 || exists=$?
    if [[ $exists != 1 ]]; then
      ci_image_ledger_log "could not remove $id"
      failed=1
    fi
  done
  return "$failed"
}

# ci_image_ledger_verify <ledger> <repository prefix>: fail when a recorded image ID still exists or
# when an image repository starts with the prefix.
ci_image_ledger_verify() {
  local ledger=$1 prefix=$2 failed=0 id ref exists listing
  if [[ -z $prefix ]]; then
    ci_image_ledger_log "an image repository prefix is required"
    return 2
  fi
  if [[ -f $ledger ]]; then
    while IFS= read -r id; do
      [[ -n $id ]] || continue
      ci_image_exists "$id" && exists=0 || exists=$?
      if [[ $exists != 1 ]]; then
        ci_image_ledger_log "leftover recorded image $id"
        failed=1
      fi
    done <"$ledger"
  fi
  listing=$(docker images --format '{{.Repository}}:{{.Tag}} {{.ID}}') ||
    { ci_image_ledger_log "cannot list images"; return 2; }
  while read -r ref id; do
    if [[ -n $ref && $ref == "$prefix"* ]]; then
      ci_image_ledger_log "leftover image $ref ($id)"
      failed=1
    fi
  done <<<"$listing"
  if [[ $failed == 0 ]]; then
    printf 'ci-image-ledger: no recorded image and no %s* image is left\n' "$prefix"
  fi
  return "$failed"
}
