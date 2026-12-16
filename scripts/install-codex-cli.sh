#!/bin/sh
# Install the Codex CLI in the codex-gw image (ticket 12624). There is no version gate.
#
# CODEX_CLI_VERSION is the only input: the image build argument. It must be a literal version
# (for example 0.162.1 or 0.163.0-alpha.5). Empty: the newest stable release (the CI selector).
# The npm package and registry come only from config/codex-cli.json, validated (ticket 12692).
# A build argument must never carry a credential: Docker records build arguments in the image
# history, and this script prints what it installs.
#
# `codex-cli-version.ts install-args` validates the config and the version, resolves a missing
# version from the configured package and registry, and prints the three values. npm installs
# exactly those, so the registry lookup and npm use one source. An invalid input or a failed
# lookup stops the build with a reason code that names the field and never the value. No build
# installs a dist-tag such as `latest`, a URL, an alias or a file (tickets 12624, 12685).
set -eu

here="$(cd "$(dirname "$0")" && pwd -P)"
args="$(bun "$here/codex-cli-version.ts" install-args --version "${CODEX_CLI_VERSION:-}")"
arg() { printf '%s\n' "$args" | sed -n "s/^$1=//p"; }
version="$(arg CODEX_CLI_VERSION)"
package="$(arg CODEX_CLI_PACKAGE)"
registry="$(arg CODEX_CLI_REGISTRY)"
if [ -z "$version" ] || [ -z "$package" ] || [ -z "$registry" ]; then
  echo 'ERROR: codex_cli_install_args_incomplete' >&2
  exit 1
fi

# The build log names what npm installs. `--loglevel http` makes npm log each registry request.
printf 'codex-cli install: package=%s version=%s registry=%s\n' "$package" "$version" "$registry"
exec npm install -g --loglevel http --registry "$registry" "$package@$version"
