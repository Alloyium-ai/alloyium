#!/usr/bin/env bash
# Run after npm ci in pi-agent-a2a. Only local fixtures are used.
set -euo pipefail
cd "$(dirname "$0")/../media-workflows"
for tool in bun libreoffice pdfinfo pdftotext pdftoppm unzip; do
  command -v "$tool" >/dev/null || { echo "Required renderer or runtime missing: $tool" >&2; exit 1; }
done
bun install --frozen-lockfile --ignore-scripts
bun run typecheck
bun test tests/unit
MEDIA_REQUIRE_RENDERER=1 bun test --timeout 120000 tests/integration
node ../tests/loader.mjs
