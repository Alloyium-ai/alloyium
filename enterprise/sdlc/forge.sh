#!/bin/bash
set -euo pipefail
umask 077
cli() { /usr/local/bin/gitea -c "$GITEA_APP_INI" "$@"; }
if [[ -f /var/lib/gitea/.enrolled ]]; then
  test -s /var/lib/gitea/data/forgejo.db
  test -s /state/app/reader
  if [[ ${ALLOYIUM_EVENTS:-} == 1 ]]; then
    test -s /bridge/reader && test -s /review/token || exit 1
  fi
  echo "Using existing Forgejo installation."
  exit 0
fi

mkdir -p /var/lib/gitea/data
cli migrate
has_name() { awk -v name="$1" '$2 == name {found = 1} END {exit !found}'; }
if ! cli admin user list | has_name forge-owner; then
  cli admin user create --username forge-owner --email owner@example.test \
    --admin --password "$(cat /bootstrap/admin)" --must-change-password=false
fi
if ! cli admin user list | has_name alloyium-reader; then
  cli admin user create --username alloyium-reader --email reader@example.test \
    --random-password --random-password-length 48 --must-change-password=false >/dev/null
fi
if ! cli admin auth list | has_name authentik; then
  cli admin auth add-oauth --name authentik --provider openidConnect \
    --key forgejo --secret "$(cat /bootstrap/oidc)" \
    --auto-discover-url http://authentik.localhost:9000/application/o/forgejo/.well-known/openid-configuration \
    --scopes email --scopes profile --group-claim-name groups \
    --group-team-map '{"alloyium-engineering":{"alloyium":["Developers"]}}' \
    --group-team-map-removal
fi
if ! test -s /state/app/reader; then
  cli admin user generate-access-token --username alloyium-reader \
    --token-name "sdlc-$(date +%s)" --scopes read:repository,read:issue --raw > /state/app/reader.tmp
  test -s /state/app/reader.tmp
  mv /state/app/reader.tmp /state/app/reader
fi
if [[ ${ALLOYIUM_EVENTS:-} == 1 ]]; then
  if ! cli admin user list | has_name alloyium-review; then
    cli admin user create --username alloyium-review --email review@example.test \
      --random-password --random-password-length 48 --must-change-password=false >/dev/null
  fi
  if ! test -s /review/token; then
    cli admin user generate-access-token --username alloyium-review \
      --token-name "review-$(date +%s)" --scopes read:repository,write:issue --raw > /review/token.tmp
    test -s /review/token.tmp
    mv /review/token.tmp /review/token
  fi
  cp /state/app/reader /bridge/reader
fi
touch /var/lib/gitea/.enrolled
