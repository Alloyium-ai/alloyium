#!/bin/sh
# Print the SHA-256 of one regular file.
set -eu
[ "$#" -eq 1 ] && [ -f "$1" ] || exit 2
sha256sum -- "$1"
