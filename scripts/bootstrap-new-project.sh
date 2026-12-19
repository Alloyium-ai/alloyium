#!/usr/bin/env bash
# bootstrap-new-project.sh — create a Forgejo repo, taskboard project, and spec epic
# with the SDLC role identities and branch protection already in place.
#
# Every mutation is idempotent. Every mutation is verified with a new read.
# A 200, 201, or 204 response is not proof that the state persisted.
#
#   ./bootstrap-new-project.sh --name <repo-name> --org <forgejo-org> \
#       --description "<one line>" [--epic-title "<title>"] [--dry-run]
#
# Credentials are read into shell memory. They are not printed, written, or passed
# in a process argument. The script refuses shell tracing before it reads them.
#
#   FORGEJO_ADMIN_TOKEN   Administrator PAT with read:user,
#                         write:organization, and write:repository.
#                         Default source: ~/git/OPS/forgejo.home.token
#   TASKBOARD_API_TOKEN   Default source: ~/.config/alloyium/dev/core.env

if [[ $- == *x* ]]; then
  printf 'FATAL: shell tracing is enabled. Run this script without bash -x or set -x.\n' >&2
  exit 1
fi
if [[ $- == *a* ]]; then
  printf 'FATAL: shell allexport is enabled. Run this script without bash -a or set -a.\n' >&2
  exit 1
fi
set -euo pipefail

say() { printf '%s\n' "$*"; }
step() { printf '\n== %s\n' "$*"; }
die() { printf 'FATAL: %s\n' "$*" >&2; exit 1; }

valid_service_url() {
  local value="$1"
  [[ "$value" =~ ^https://[A-Za-z0-9.-]+(:[0-9]{1,5})?$ \
    || "$value" =~ ^http://(127\.0\.0\.1|localhost)(:[0-9]{1,5})?$ ]]
}

FORGEJO_URL="${FORGEJO_URL:-https://forge.example.invalid}"
FORGEJO_URL="${FORGEJO_URL%/}"
valid_service_url "$FORGEJO_URL" \
  || die "FORGEJO_URL must be an HTTPS origin. Plain HTTP is allowed only on loopback."
API="$FORGEJO_URL/api/v1"
CORE_ENV="${CORE_ENV:-$HOME/.config/alloyium/dev/core.env}"
ADMIN_TOKEN_FILE="${ADMIN_TOKEN_FILE:-$HOME/git/OPS/forgejo.home.token}"

NAME=""; ORG=""; DESCRIPTION=""; DRY_RUN=0
EPIC_TITLE="M0 — Specification: scope, interfaces, acceptance criteria"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --name)
      [[ $# -ge 2 ]] || die "--name needs a value"
      NAME="$2"; shift 2 ;;
    --org)
      [[ $# -ge 2 ]] || die "--org needs a value"
      ORG="$2"; shift 2 ;;
    --description)
      [[ $# -ge 2 ]] || die "--description needs a value"
      DESCRIPTION="$2"; shift 2 ;;
    --epic-title)
      [[ $# -ge 2 ]] || die "--epic-title needs a value"
      EPIC_TITLE="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    *) die "unknown argument: $1" ;;
  esac
done
[[ -n "$NAME" ]] || die "--name is required"
[[ -n "$ORG" ]] || die "--org is required"
[[ -n "$DESCRIPTION" ]] || die "--description is required"
[[ "$NAME" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || die "--name contains unsupported characters"
[[ "$ORG" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || die "--org contains unsupported characters"
# Use the same title for lookup, creation and read-back. Taskboard trims
# before storing and limits titles to 512 UTF-16 units for workspace clients.
EPIC_TITLE="$(unset FORGEJO_ADMIN_TOKEN TASKBOARD_API_TOKEN TASKBOARD_BEARER_TOKEN; python3 -c '
import sys
title = sys.argv[1].strip()
if not title or len(title.encode("utf-16-le")) > 1024:
    raise SystemExit(1)
print(title)
' "$EPIC_TITLE")" || die "--epic-title must contain 1 to 512 UTF-16 units after trimming"

# ── ROLE ACCESS MATRIX ────────────────────────────────────────────────────────
# These identities move work through the delivery gates.
#
#   agent-developer         write  authors branches and opens PRs
#   agent-orchestrator      write  the merge whitelist identity
#   agent-code-reviewer     read   posts official reviews; Forgejo needs read
#   agent-security-auditor  read   posts official reviews; Forgejo needs read
#   codex-gw                write  launcher and worker pushes
#   agent-qa                read   verifies; does not author or merge
#   agent-project-manager   read   verifies evidence; does not author or merge
COLLABORATORS=(
  "agent-developer:write"
  "agent-orchestrator:write"
  "agent-code-reviewer:read"
  "agent-security-auditor:read"
  "codex-gw:write"
  "agent-qa:read"
  "agent-project-manager:read"
)

ADMIN_TOKEN="${FORGEJO_ADMIN_TOKEN:-}"
export -n ADMIN_TOKEN
unset FORGEJO_ADMIN_TOKEN
if [[ -z "$ADMIN_TOKEN" && -r "$ADMIN_TOKEN_FILE" ]]; then
  IFS= read -r ADMIN_TOKEN < "$ADMIN_TOKEN_FILE" || true
fi
[[ -n "$ADMIN_TOKEN" ]] || die "no admin token. Set FORGEJO_ADMIN_TOKEN or provide $ADMIN_TOKEN_FILE"
[[ "$ADMIN_TOKEN" != *$'\n'* && "$ADMIN_TOKEN" != *$'\r'* && "$ADMIN_TOKEN" != *\"* && "$ADMIN_TOKEN" != *\\* ]] \
  || die "the admin token contains characters that cannot be sent safely"

# curl reads the secret header from standard input. The token is not in argv.
unset BOOTSTRAP_AUTH_SCHEME BOOTSTRAP_AUTH_SECRET
auth_curl() {
  local BOOTSTRAP_AUTH_SCHEME BOOTSTRAP_AUTH_SECRET
  BOOTSTRAP_AUTH_SCHEME="$1"
  BOOTSTRAP_AUTH_SECRET="$2"
  export -n BOOTSTRAP_AUTH_SCHEME BOOTSTRAP_AUTH_SECRET
  shift 2
  printf 'header = "Authorization: %s %s"\n' "$BOOTSTRAP_AUTH_SCHEME" "$BOOTSTRAP_AUTH_SECRET" \
    | curl -q --noproxy '*' --config - "$@"
}

HTTP_BODY=""
HTTP_CODE=""
admin_request() {
  local raw
  if ! raw="$(auth_curl token "$ADMIN_TOKEN" -sS -w $'\n%{http_code}' "$@")"; then
    die "Forgejo request transport failed"
  fi
  HTTP_CODE="${raw##*$'\n'}"
  HTTP_BODY="${raw%$'\n'*}"
  [[ "$HTTP_CODE" =~ ^[0-9][0-9][0-9]$ ]] || die "Forgejo returned an invalid HTTP status"
}

read_env_value() {
  local wanted="$1" file="$2" line value=""
  while IFS= read -r line || [[ -n "$line" ]]; do
    case "$line" in
      "$wanted="*) value="${line#*=}" ;;
      "export $wanted="*) value="${line#*=}" ;;
    esac
  done < "$file"
  if [[ "$value" == \"*\" && "$value" == *\" ]]; then
    value="${value:1:${#value}-2}"
  elif [[ "$value" == \'*\' && "$value" == *\' ]]; then
    value="${value:1:${#value}-2}"
  fi
  printf '%s' "$value"
}

TASKBOARD_BASE="${TASKBOARD_URL:-}"
TASKBOARD_TOKEN="${TASKBOARD_API_TOKEN:-${TASKBOARD_BEARER_TOKEN:-}}"
export -n TASKBOARD_TOKEN
unset TASKBOARD_API_TOKEN TASKBOARD_BEARER_TOKEN
if [[ -r "$CORE_ENV" ]]; then
  if [[ -z "$TASKBOARD_BASE" ]]; then
    TASKBOARD_BASE="$(read_env_value TASKBOARD_URL "$CORE_ENV")"
  fi
  if [[ -z "$TASKBOARD_TOKEN" ]]; then
    TASKBOARD_TOKEN="$(read_env_value TASKBOARD_API_TOKEN "$CORE_ENV")"
    if [[ -z "$TASKBOARD_TOKEN" ]]; then
      TASKBOARD_TOKEN="$(read_env_value TASKBOARD_BEARER_TOKEN "$CORE_ENV")"
    fi
  fi
fi
TASKBOARD_BASE="${TASKBOARD_BASE%/}"
export -n TASKBOARD_TOKEN
[[ -n "$TASKBOARD_BASE" ]] || die "TASKBOARD_URL is not set (expected in $CORE_ENV)"
[[ -n "$TASKBOARD_TOKEN" ]] || die "TASKBOARD_API_TOKEN is not set (expected in $CORE_ENV)"
valid_service_url "$TASKBOARD_BASE" \
  || die "TASKBOARD_URL must be an HTTPS origin. Plain HTTP is allowed only on loopback."
[[ "$TASKBOARD_TOKEN" != *$'\n'* && "$TASKBOARD_TOKEN" != *$'\r'* && "$TASKBOARD_TOKEN" != *\"* && "$TASKBOARD_TOKEN" != *\\* ]] \
  || die "the taskboard token contains characters that cannot be sent safely"

taskboard_request() {
  local raw
  if ! raw="$(auth_curl Bearer "$TASKBOARD_TOKEN" -sS -w $'\n%{http_code}' "$@")"; then
    die "taskboard request transport failed"
  fi
  HTTP_CODE="${raw##*$'\n'}"
  HTTP_BODY="${raw%$'\n'*}"
  [[ "$HTTP_CODE" =~ ^[0-9][0-9][0-9]$ ]] || die "taskboard returned an invalid HTTP status"
}

permission_rank() {
  case "$1" in
    none) printf '0' ;;
    read) printf '1' ;;
    write) printf '2' ;;
    admin) printf '3' ;;
    owner) printf '4' ;;
    *) return 1 ;;
  esac
}

check_team_access() {
  local endpoint="$1" label="$2" automatic_only="$3" paginated="$4"
  local page=1 count rows team_id team_name actual wanted user pair members member_page member_count

  while true; do
    admin_request "$endpoint?limit=100&page=$page"
    [[ "$HTTP_CODE" == "200" ]] || die "could not inspect $label teams (HTTP $HTTP_CODE). No mutation was made."
    count="$(printf '%s' "$HTTP_BODY" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))' 2>/dev/null)" \
      || die "$label team response is not valid JSON"
    rows="$(printf '%s' "$HTTP_BODY" | python3 -c '
import json, sys
automatic_only = sys.argv[1] == "1"
for team in json.load(sys.stdin):
    if automatic_only and not team.get("includes_all_repositories", False):
        continue
    units = team.get("units", []) or []
    code_permission = (team.get("units_map", {}) or {}).get("repo.code")
    if not code_permission and "repo.code" in units:
        code_permission = team.get("permission", "none")
    if code_permission and code_permission != "none":
        print("{}\t{}\t{}".format(team.get("id", "?"), team.get("name", "?"), code_permission))
' "$automatic_only" 2>/dev/null)" || die "could not parse $label team access"

    while IFS=$'\t' read -r team_id team_name actual; do
      [[ -n "$team_id" ]] || continue
      permission_rank "$actual" >/dev/null || die "$label team '$team_name' has an unknown code permission"
      members=""
      member_page=1
      while true; do
        admin_request "$API/teams/$team_id/members?limit=100&page=$member_page"
        [[ "$HTTP_CODE" == "200" ]] \
          || die "could not inspect members of $label team '$team_name' (HTTP $HTTP_CODE). No mutation was made."
        member_count="$(printf '%s' "$HTTP_BODY" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))' 2>/dev/null)" \
          || die "$label team member response is not valid JSON"
        members+="$(printf '%s' "$HTTP_BODY" | python3 -c 'import json,sys; print("\n".join(str(u.get("login", "")) for u in json.load(sys.stdin)))' 2>/dev/null)"$'\n'
        (( member_count == 0 )) && break
        ((member_page += 1))
      done

      for pair in "${COLLABORATORS[@]}"; do
        user="${pair%%:*}"
        wanted="${pair##*:}"
        if printf '%s' "$members" | grep -Fxq "$user" \
          && (( $(permission_rank "$actual") > $(permission_rank "$wanted") )); then
          die "$user requests $wanted access but $label team '$team_name' grants $actual code access. Fix team membership before setup. No mutation was made."
        fi
      done
    done <<< "$rows"

    [[ "$paginated" == "0" ]] && break
    (( count == 0 )) && break
    ((page += 1))
  done
}

step "0. preflight — verify that the token is an administrator"
admin_request "$API/user"
[[ "$HTTP_CODE" == "200" ]] || die "the Forgejo token was rejected (HTTP $HTTP_CODE)"
identity="$(printf '%s' "$HTTP_BODY" | python3 -c '
import json, sys
d = json.load(sys.stdin)
login = d.get("login", "")
is_admin = str(d.get("is_admin", False)).lower()
print(f"{login}\t{is_admin}")
' 2>/dev/null)" || die "the Forgejo identity response is not valid JSON"
IFS=$'\t' read -r who is_admin <<< "$identity"
say "   token authenticates as: ${who:-<unknown>} (is_admin=${is_admin:-false})"
[[ "$is_admin" == "true" ]] || die "the token is not an administrator. No mutation was made."

step "1. preflight — require an organization owner"
admin_request "$API/orgs/$ORG"
[[ "$HTTP_CODE" == "200" ]] \
  || die "'$ORG' is not a Forgejo organization (HTTP $HTTP_CODE). Do not use a user repository route."
say "   organization '$ORG' verified"

step "2. preflight — inspect the repository"
admin_request "$API/repos/$ORG/$NAME"
case "$HTTP_CODE" in
  200)
    repo_exists=1
    say "   $ORG/$NAME already exists — create will be skipped"
    ;;
  404)
    repo_exists=0
    say "   $ORG/$NAME does not exist"
    ;;
  *) die "repository preflight failed (HTTP $HTTP_CODE)" ;;
esac

step "3. preflight — require all role identities"
missing_users=()
for pair in "${COLLABORATORS[@]}"; do
  user="${pair%%:*}"
  admin_request "$API/users/$user"
  case "$HTTP_CODE" in
    200) say "   $user exists" ;;
    404) missing_users+=("$user") ;;
    *) die "could not verify Forgejo user '$user' (HTTP $HTTP_CODE)" ;;
  esac
done
if (( ${#missing_users[@]} > 0 )); then
  die "provision these Forgejo identities before setup: ${missing_users[*]}"
fi

step "4. preflight — reject inherited role access"
check_team_access "$API/orgs/$ORG/teams" "organization" 1 1
if [[ "$repo_exists" == "1" ]]; then
  # Forgejo 11 returns this complete list and ignores page and limit.
  check_team_access "$API/repos/$ORG/$NAME/teams" "repository" 0 0
fi
say "   team access does not exceed the role matrix"

step "5. preflight — verify taskboard access"
taskboard_request "$TASKBOARD_BASE/api/projects"
[[ "$HTTP_CODE" == "200" ]] || die "taskboard preflight failed (HTTP $HTTP_CODE). No mutation was made."
say "   taskboard access verified"

if [[ "$DRY_RUN" == "1" ]]; then
  say ""
  say "DRY RUN — all preflight checks passed. No mutation was made."
  exit 0
fi

step "6. create or verify the repository"
if [[ "$repo_exists" == "0" ]]; then
  repo_payload="$(python3 -c '
import json, sys
print(json.dumps({"name": sys.argv[1], "private": True, "auto_init": True, "default_branch": "main", "description": sys.argv[2]}))
' "$NAME" "$DESCRIPTION")"
  admin_request -X POST "$API/orgs/$ORG/repos" \
    -H 'Content-Type: application/json' --data-binary "$repo_payload"
  create_code="$HTTP_CODE"
  admin_request "$API/repos/$ORG/$NAME"
  [[ "$HTTP_CODE" == "200" ]] \
    || die "repository creation did not persist (write HTTP $create_code, read HTTP $HTTP_CODE)"
  say "   create read-back succeeded (write HTTP $create_code)"
else
  admin_request "$API/repos/$ORG/$NAME"
  [[ "$HTTP_CODE" == "200" ]] || die "the existing repository is no longer readable"
fi
printf '%s' "$HTTP_BODY" | python3 -c '
import json, sys
d = json.load(sys.stdin)
expected = {"full_name": sys.argv[1], "private": True, "default_branch": "main", "description": sys.argv[2]}
bad = {key: (d.get(key), value) for key, value in expected.items() if d.get(key) != value}
if bad:
    print(f"repository read-back mismatch: {bad}", file=sys.stderr)
    raise SystemExit(1)
' "$ORG/$NAME" "$DESCRIPTION" || die "repository settings do not match the requested state"
admin_request "$API/repos/$ORG/$NAME/branches/main"
[[ "$HTTP_CODE" == "200" ]] || die "the auto-initialized main branch is not readable"
say "   verified: $ORG/$NAME is private and has main"

step "7. reconcile protection for main before access grants"
create_protection='{
  "rule_name":"main","required_approvals":2,
  "apply_to_admins":true,
  "enable_approvals_whitelist":true,
  "approvals_whitelist_username":["agent-code-reviewer","agent-security-auditor"],
  "enable_merge_whitelist":true,"merge_whitelist_usernames":["agent-orchestrator"],
  "merge_whitelist_teams":[],
  "enable_push":false,"enable_push_whitelist":false,
  "push_whitelist_usernames":[],"push_whitelist_teams":[],
  "push_whitelist_deploy_keys":false,
  "block_on_rejected_reviews":true,"block_on_official_review_requests":true,
  "block_on_outdated_branch":true,
  "dismiss_stale_approvals":true,"ignore_stale_approvals":true,
  "require_signed_commits":false,
  "protected_file_patterns":"","unprotected_file_patterns":"",
  "enable_status_check":false,"status_check_contexts":[],
  "approvals_whitelist_teams":[]
}'
edit_protection='{
  "required_approvals":2,
  "apply_to_admins":true,
  "enable_approvals_whitelist":true,
  "approvals_whitelist_username":["agent-code-reviewer","agent-security-auditor"],
  "enable_merge_whitelist":true,"merge_whitelist_usernames":["agent-orchestrator"],
  "merge_whitelist_teams":[],
  "enable_push":false,"enable_push_whitelist":false,
  "push_whitelist_usernames":[],"push_whitelist_teams":[],
  "push_whitelist_deploy_keys":false,
  "block_on_rejected_reviews":true,"block_on_official_review_requests":true,
  "block_on_outdated_branch":true,
  "dismiss_stale_approvals":true,"ignore_stale_approvals":true,
  "require_signed_commits":false,
  "protected_file_patterns":"","unprotected_file_patterns":"",
  "enable_status_check":false,"status_check_contexts":[],
  "approvals_whitelist_teams":[]
}'
admin_request "$API/repos/$ORG/$NAME/branch_protections/main"
case "$HTTP_CODE" in
  200)
    admin_request -X PATCH "$API/repos/$ORG/$NAME/branch_protections/main" \
      -H 'Content-Type: application/json' --data-binary "$edit_protection"
    protection_write_code="$HTTP_CODE"
    ;;
  404)
    admin_request -X POST "$API/repos/$ORG/$NAME/branch_protections" \
      -H 'Content-Type: application/json' --data-binary "$create_protection"
    protection_write_code="$HTTP_CODE"
    ;;
  *) die "branch protection pre-read failed (HTTP $HTTP_CODE)" ;;
esac
admin_request "$API/repos/$ORG/$NAME/branch_protections/main"
[[ "$HTTP_CODE" == "200" ]] \
  || die "branch protection did not persist (write HTTP $protection_write_code, read HTTP $HTTP_CODE)"
printf '%s' "$HTTP_BODY" | python3 -c '
import json, sys
b = json.load(sys.stdin)
expected = {
    "rule_name": "main",
    "required_approvals": 2,
    "apply_to_admins": True,
    "enable_approvals_whitelist": True,
    "approvals_whitelist_username": ["agent-code-reviewer", "agent-security-auditor"],
    "enable_merge_whitelist": True,
    "merge_whitelist_usernames": ["agent-orchestrator"],
    "merge_whitelist_teams": [],
    "enable_push": False,
    "enable_push_whitelist": False,
    "push_whitelist_usernames": [],
    "push_whitelist_teams": [],
    "push_whitelist_deploy_keys": False,
    "block_on_rejected_reviews": True,
    "block_on_official_review_requests": True,
    "block_on_outdated_branch": True,
    "dismiss_stale_approvals": True,
    "ignore_stale_approvals": True,
    "require_signed_commits": False,
    "protected_file_patterns": "",
    "unprotected_file_patterns": "",
    "enable_status_check": False,
    "status_check_contexts": [],
    "approvals_whitelist_teams": [],
}
bad = {key: (b.get(key), value) for key, value in expected.items() if b.get(key) != value}
if bad:
    print(f"branch protection read-back mismatch: {bad}", file=sys.stderr)
    raise SystemExit(1)
' || die "branch protection does not match the requested state"
say "   main protection verified (write HTTP $protection_write_code)"

step "8. reconcile role collaborators"
for pair in "${COLLABORATORS[@]}"; do
  user="${pair%%:*}"
  wanted="${pair##*:}"
  collaborator_payload="$(python3 -c 'import json,sys; print(json.dumps({"permission": sys.argv[1]}))' "$wanted")"
  admin_request -X PUT "$API/repos/$ORG/$NAME/collaborators/$user" \
    -H 'Content-Type: application/json' --data-binary "$collaborator_payload"
  write_code="$HTTP_CODE"
  [[ "$write_code" == "204" ]] || die "collaborator update failed for $user (HTTP $write_code)"

  admin_request "$API/repos/$ORG/$NAME/collaborators/$user"
  [[ "$HTTP_CODE" == "204" ]] \
    || die "direct collaborator read-back failed for $user (write HTTP $write_code, read HTTP $HTTP_CODE)"

  admin_request "$API/repos/$ORG/$NAME/collaborators/$user/permission"
  [[ "$HTTP_CODE" == "200" ]] \
    || die "permission read-back failed for $user (write HTTP $write_code, read HTTP $HTTP_CODE)"
  actual="$(printf '%s' "$HTTP_BODY" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("permission", ""))' 2>/dev/null)" \
    || die "permission response for $user is not valid JSON"
  printf '   %-24s want=%-6s got=%s\n' "$user" "$wanted" "${actual:-<none>}"
  [[ "$actual" == "$wanted" ]] || die "permission read-back failed for $user"
done

GIT_URL="$FORGEJO_URL/$ORG/$NAME.git"

# Only a complete, unambiguous lookup may return "not found" (3) and allow
# creation. Keep legacy unpaged requests and pin v1 continuations to one revision.
find_taskboard_id() {
  local field="$1" label="$2" project="${3:-}" path url state
  local offset=0 total=-1 revision=- match=0 last=0
  path="$TASKBOARD_BASE/api/$field"
  [[ -z "$project" ]] || path+="?project_id=$project"
  while :; do
    url="$path"
    if [[ "$revision" != "-" ]]; then
      if [[ -n "$project" ]]; then url+="&"; else url+="?"; fi
      url+="limit=100&offset=$offset&revision=$revision"
    fi
    taskboard_request "$url" || return 1
    [[ "$HTTP_CODE" == "200" ]] || return 1
    state="$(printf '%s' "$HTTP_BODY" | python3 -c '
import json, re, sys
field, label, project, rev = sys.argv[1:5]
offset, total, match, last = map(int, sys.argv[5:])
data = json.load(sys.stdin)
meta = data if isinstance(data, dict) else {}
rows = meta.get(field, data)
def require(ok):
    if not ok:
        raise SystemExit(1)
require(isinstance(rows, list))
require(not any(meta.get(k) for k in ("partial", "truncated", "error", "next", "next_cursor", "nextCursor", "hasMore")))
require(meta.get("ok", True) is True and meta.get("complete", True) is True)
require(meta.get("next_offset") is None and meta.get("nextOffset") is None)
require(meta.get("offset", 0) == offset)
if "inventory_version" in meta:
    require(meta["inventory_version"] == 1 and meta.get("limit") == 100 and "offset" in meta)
    require(type(meta.get("total")) is int and 0 <= meta["total"] <= 25000)
    require(re.fullmatch("[a-f0-9]{32}", meta.get("revision", "")))
    require(rev == "-" or (rev == meta["revision"] and total == meta["total"]))
    rev, total = meta["revision"], meta["total"]
    require(len(rows) == min(100, total - offset))
    require(meta.get("has_more") is (offset + len(rows) < total))
else:
    require(rev == "-" and "revision" not in meta and not meta.get("has_more"))
    require(meta.get("total", len(rows)) == len(rows))
for row in rows:
    key = "title" if project else "name"
    require(isinstance(row, dict) and isinstance(row.get(key), str) and row[key].strip())
    if rev != "-":
        require(type(row.get("id")) is int and row["id"] > last)
        require(not project or row.get("project_id") == int(project))
        last = row["id"]
    if project:
        found = row["title"].strip() == label
        if found:
            require(type(row.get("project_id")) is int and row["project_id"] == int(project))
    else:
        found = row["name"].strip().casefold() == label.casefold()
    if found:
        require(not match and re.fullmatch("[1-9][0-9]*", str(row.get("id"))))
        match = int(row["id"])
print(offset + len(rows) if meta.get("has_more") else 0, total, rev, match, last)
' "$field" "$label" "$project" "$revision" "$offset" "$total" "$match" "$last")" || return 1
    read -r offset total revision match last <<< "$state" || return 1
    [[ "$offset" == 0 ]] && break
  done
  [[ "$match" != 0 ]] || return 3
  printf '%s\n' "$match"
}

step "9. create or verify the taskboard project"
if pid="$(find_taskboard_id projects "$NAME")"; then
  [[ -n "$pid" ]] || die "the existing taskboard project has no id"
  say "   project $pid already exists — create will be skipped"
else
  find_code=$?
  [[ "$find_code" == "3" ]] || die "taskboard project lookup was incomplete or ambiguous"
  project_payload="$(python3 -c '
import json, sys
print(json.dumps({"name": sys.argv[1], "git_url": sys.argv[2], "git_branch": "main", "description": sys.argv[3]}))
' "$NAME" "$GIT_URL" "$DESCRIPTION")"
  taskboard_request -X POST "$TASKBOARD_BASE/api/projects" \
    -H 'Content-Type: application/json' --data-binary "$project_payload"
  project_write_code="$HTTP_CODE"

  if ! pid="$(find_taskboard_id projects "$NAME")"; then
    die "taskboard project creation did not persist (write HTTP $project_write_code)"
  fi
  [[ -n "$pid" ]] || die "the created taskboard project has no id"
  say "   project create read-back succeeded (write HTTP $project_write_code)"
fi
[[ "$pid" =~ ^[0-9]+$ ]] || die "the taskboard project id is invalid"
taskboard_request "$TASKBOARD_BASE/api/projects/$pid"
[[ "$HTTP_CODE" == "200" ]] || die "taskboard project $pid is not readable"
printf '%s' "$HTTP_BODY" | python3 -c '
import json, sys
p = json.load(sys.stdin)
expected = {"id": int(sys.argv[1]), "name": sys.argv[2], "git_url": sys.argv[3], "git_branch": "main", "description": sys.argv[4]}
bad = {key: (p.get(key), value) for key, value in expected.items() if p.get(key) != value}
if bad:
    print(f"taskboard project read-back mismatch: {bad}", file=sys.stderr)
    raise SystemExit(1)
' "$pid" "$NAME" "$GIT_URL" "$DESCRIPTION" || die "taskboard project does not match the requested state"
say "   project id: $pid   git_url: $GIT_URL"

EPIC_BODY="Spec-first, per binding SDLC rules. **No implementation code under this epic.**

Output: \`docs/SPEC-v1.0.md\`, \`AGENTS.md\`, and repo scaffolding (.gitignore, README, CI that builds and runs unit tests on PR) in \`$ORG/$NAME\`.

## Acceptance criteria
1. \`docs/SPEC-v1.0.md\` states DECISIONS with rationale, not a menu of options.
2. Prior art checked and cited. Reuse over reinvention is binding — state what is reused and why anything new is necessary.
3. \`AGENTS.md\` covers build/test/run for agents working this repo.
4. CI builds and runs unit tests on PR. Only then add status-check contexts to branch protection.
5. Full SoD: code-reviewer + security-auditor bound to the exact head; agent-orchestrator merges.
6. If the spec makes an architecture or auth decision, run a fusion panel review BEFORE implementation."

step "10. create or verify the M0 specification epic"
if eid="$(find_taskboard_id epics "$EPIC_TITLE" "$pid")"; then
  [[ -n "$eid" ]] || die "the existing M0 epic has no id"
  say "   epic $eid already exists — create will be skipped"
else
  find_code=$?
  [[ "$find_code" == "3" ]] || die "M0 epic lookup was incomplete or ambiguous in project $pid"
  epic_payload="$(python3 -c '
import json, sys
print(json.dumps({"title": sys.argv[1], "description": sys.argv[2], "priority": "High", "status": "Open", "project_id": int(sys.argv[3])}))
' "$EPIC_TITLE" "$EPIC_BODY" "$pid")"
  taskboard_request -X POST "$TASKBOARD_BASE/api/epics" \
    -H 'Content-Type: application/json' --data-binary "$epic_payload"
  epic_write_code="$HTTP_CODE"

  if ! eid="$(find_taskboard_id epics "$EPIC_TITLE" "$pid")"; then
    die "M0 epic creation did not persist (write HTTP $epic_write_code)"
  fi
  [[ -n "$eid" ]] || die "the created M0 epic has no id"
  say "   epic create read-back succeeded (write HTTP $epic_write_code)"
fi
[[ "$eid" =~ ^[0-9]+$ ]] || die "the M0 epic id is invalid"
taskboard_request "$TASKBOARD_BASE/api/epics/$eid"
[[ "$HTTP_CODE" == "200" ]] || die "M0 epic $eid is not readable"
printf '%s' "$HTTP_BODY" | python3 -c '
import json, sys
e = json.load(sys.stdin)
if isinstance(e.get("title"), str):
    e["title"] = e["title"].strip()
expected = {
    "id": int(sys.argv[1]),
    "project_id": int(sys.argv[2]),
    "title": sys.argv[3],
    "description": sys.argv[4],
    "priority": "High",
    "status": "Open",
}
bad = {key: (e.get(key), value) for key, value in expected.items() if e.get(key) != value}
if bad:
    print(f"M0 epic read-back mismatch: {bad}", file=sys.stderr)
    raise SystemExit(1)
' "$eid" "$pid" "$EPIC_TITLE" "$EPIC_BODY" || die "M0 epic does not match the requested state"
say "   epic id: $eid (project $pid)"

ADMIN_TOKEN=""
TASKBOARD_TOKEN=""

step "DONE"
say "   repo     $FORGEJO_URL/$ORG/$NAME"
say "   project  $pid"
say "   epic     $eid"
say "   next     write the spec under the M0 epic. Do not implement before review and merge."
