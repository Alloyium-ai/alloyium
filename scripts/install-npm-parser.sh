#!/bin/sh
# Pin the npm that installs the Codex CLI and parses CODEX_CLI_VERSION (SA review 6469, tickets
# 12624 and 12685). It runs in the codex-gw image build after the base packages and before
# scripts/install-codex-cli.sh.
#
# config/codex-cli.json `npm_parser` is the ONE source: an npm release and the npm-package-arg and
# semver releases that it bundles. src/codex/codex_cli_version.ts and tests/helpers/npm_spec_type.ts copy their
# version rules from these releases, and a unit test checks that every citation agrees with the field.
# This script installs that npm from the configured registry with the bootstrap npm from the base
# packages (npm checks the tarball integrity from the registry metadata), then checks the npm on PATH
# and the parser it bundles. Any difference stops the build with codex_cli_npm_parser_mismatch.
set -eu

here="$(cd "$(dirname "$0")" && pwd -P)"
args="$(bun "$here/codex-cli-version.ts" npm-parser-args)"
arg() { printf '%s\n' "$args" | sed -n "s/^$1=//p"; }
version="$(arg NPM_VERSION)"
registry="$(arg NPM_REGISTRY)"
if [ -z "$version" ] || [ -z "$registry" ]; then
  echo 'ERROR: codex_cli_npm_parser_args_incomplete' >&2
  exit 1
fi

printf 'npm parser install: npm=%s registry=%s\n' "$version" "$registry"
npm install -g --loglevel http --registry "$registry" "npm@$version"

# The check reads the npm that the next script runs: the first npm on PATH, followed to its package.
hash -r
npm_dir="$(dirname "$(dirname "$(readlink -f "$(command -v npm)")")")"
exec bun "$here/codex-cli-version.ts" check-npm-parser --npm-version "$(npm --version)" --npm-dir "$npm_dir"
