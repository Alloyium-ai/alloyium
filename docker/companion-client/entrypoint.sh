#!/bin/sh
set -eu
umask 077
exec "$COMPANION_PACKAGE_DIR/bin/companion" container-client "${COMPANION_SERVICE_BOOTSTRAP:?private service bootstrap is required}"
