# Versioned learning profiles

Use a clean, trusted checkout with Bun 1.3.14 and `bun install --frozen-lockfile --ignore-scripts`. The host launcher can deliver the same reviewed learning block to Claude or Codex. This feature is opt-in. It leaves existing tool authorization, role policies and the integrated workspace unchanged.

## Compare the public profiles

```sh
bin/alloyium harness inventory
bin/alloyium harness inspect --provider codex --profile portable-v1
bin/alloyium harness diff --provider claude --baseline catalog-v1 --candidate portable-v1
```

* **catalog-v1** pins the short [bundled guide](../knowledge/docs/self-learning.md).
* **portable-v1** pins the [standalone candidate](fleet-prompts/self-learning/portable/learn-v1.md). It needs no external base prompt. It asks for verified reuse, distinguishes incomplete retrieval from empty results and requires separate authorization before saving.
* **portable-report-v1** appends one newline and the [four-field report instructions](fleet-prompts/self-learning/portable/report-v1.md) to the exact bytes of portable-v1. Inventory lists the source file digest and base ID. Inspect shows the combined digest. Use the two profiles together to isolate the change in report format.
* **Reference files** include the historical Claude, Codex and Pi examples and installation helpers. Inventory verifies these files by content. They are unavailable as automatic profiles. Some depend on missing layers or would modify explicit tool lists if installed manually. The legacy Codex c3 example assumes prior c2 rules. Entries ending in `-public-r2` revise public examples to remove site assumptions. For a historical comparison use the immutable source revision actually tested.

The [manifest](fleet-prompts/self-learning/manifest.json) records SHA-256 over exact bytes. The registry pins the entire manifest, including which blocks may be selected. A reviewed change needs a new ID, the new source, manifest and registry pin, tests, and refreshed source checksums. Preserve old IDs for rollback. Review commits on a trusted branch. Checksums alone cannot establish authorship.

A launch plan includes the provider, transport, attachment point, source and lockfile digests. A profile label is metadata. The control digest covers the adapter inputs, and the plan digest also covers the selected bytes. Inspect the unknown fields before comparing trials. Host layers, effective permissions and the model revision need independent observation. Never use a launch plan as proof of an individual execution.

## Prepare a peer offline

Run in a disposable directory. This example prepares the same profile on both routes. It makes no Redis or provider connection and does not start an agent. The generated scripts are executable. Keep them private.

```sh
work=$(mktemp -d)
for provider in claude codex; do
  AGENTS_ROOT="$work" ALLOYIUM_WORKSPACE_DIR="$work" A2A_DRY_WIRING=1 \
    ALLOYIUM_LEARNING_PROFILE=portable-v1 ./a2a-launch.sh "check-$provider" "$provider" --shim
  ALLOYIUM_DOCTOR_LAUNCH_DIR="$work/check-$provider" \
    ALLOYIUM_LEARNING_PROFILE=portable-v1 bin/alloyium doctor learning
done
```

To use a profile with an authorized peer, set `ALLOYIUM_LEARNING_PROFILE` for the [native host launch](../GETTING_STARTED.md) only. Start a fresh session and use a distinct peer ID per concurrent preparation. Reprepare on a profile, transport or adapter change. For rollback, select the previously reviewed ID and use a fresh session.

| Selection | Claude | Codex |
| --- | --- | --- |
| Unset or empty | Existing verified host catalog guide, when present | Existing gateway instructions. The host catalog file is materialized separately. |
| `off` | Skip the guide | Skip the guide. Native instructions remain active. |
| Any of the three explicit IDs | Pin an append file, verify it and the MCP configuration before launch | Request the pinned block in native developer instructions and include the combined bytes in the existing thread revision. |

A live Codex gateway also requires an enrolled peer with a signed budget ceiling. Check the peer's configuration with `bun codex_gateway.ts --check-budget-config` in its authorized runtime environment before launch. Offline preparation checks the plan only. With an explicit Codex profile the launcher sets `CHANNELS` to the verified checkout so the gateway uses its adapter and bundled role directory.

An explicit selection uses the bundled registry instead of the host catalog. Unknown IDs and changed source files fail closed. Selection does not disable any operator-installed memory or hook. The gateway preserves operator instructions and skips each already present layer, tools-off jobs, research-only workers and restricted research roles. Existing conditional guidance and job constraints remain in force. The separate Claude channel wrapper, Pi, external queues, containers and other launchers do not inherit this opt-in automatically.

Each peer directory contains the last prepared `learning-receipt.json`. It identifies the script, selected block, launch plan and relevant MCP file. Claude's `attached` describes the generated file argument. A Codex `requested` entry is conditional on the worker profile. A `resolved` guide exists without attachment. `disabled` and `unavailable` are distinct. The record never confirms provider delivery. A local writer can replace both script and receipt. Doctor detects drift and cannot authenticate the writer.

## Check a private deployment without copying prompts

Use the launcher's actual host, an approved source directory and an independently reviewed digest. Check the local file in place. Keep private lock files and results outside source control. Use absolute paths because the CLI runs from the checkout root.

```sh
bin/alloyium harness verify --file "$REVIEWED_FILE" --sha256 "$EXPECTED_SHA256"
bin/alloyium harness verify --root "$APPROVED_DIRECTORY" --lock "$PRIVATE_LOCK"
```

A lock is a bounded ordered list of relative paths and expected SHA-256 values. Here the example checks the exact bytes of the public candidate with the repository as the root.

```json
{
  "schema": "alloyium.local-lock.v1",
  "sources": [
    {
      "file": "docs/fleet-prompts/self-learning/portable/learn-v1.md",
      "sha256": "cbc9dc6593e3131f2edfe6e20908b281d38004a8dfa9abd19bd0756c0ed6f89c"
    }
  ]
}
```

An entry may supply both `start` (zero-based byte offset) and `length` (byte count) to verify a specific embedded block. Whitespace, newlines and separators count. The checker reads at most 4 MiB per file and rejects links, traversal and nonregular files. Review the lock before use. It reports each index and status, without copying sources or emitting paths, observed hashes or text. Exit 0 means every comparison matched, 1 indicates changed or unavailable sources, and 2 indicates malformed input.

For historical analysis, keep the original label, date range, immutable source revision and scoring method alongside the lock. Include approved role text, hook code, enabled-tool policy and the rendered append in separate checks when available. A file present today cannot establish exposure in an earlier session. When historical input is missing, mark the cohort unattributed.

Use the [paired evaluation guide](harness-evaluation.md) for a controlled comparison. Preserve eligibility and missing counts. Keep end-report compliance, actual retrieval, verified reuse and correct task completion as separate measures. Obtain independent receipts before treating imported observations as verified.
