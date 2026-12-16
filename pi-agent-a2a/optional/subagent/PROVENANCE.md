# Provenance — `extensions/subagent`

The following historical record accompanies the MIT-licensed extension. This distribution uses Pi 1.8.0 and loads it by explicit path. The Alloyium adaptation drops inherited A2A variables before spawning a child. See [LICENSE](LICENSE).

Snapshot of the pi `subagent` extension as installed and running on this fleet.
This directory is the **maintained source** for the extension. The installed copy at
`~/.pi/agent/extensions/subagent/` is a deployment target, not the source of truth.

## Upstream

| Field | Value |
|---|---|
| Project | `@earendil-works/pi-coding-agent` |
| Version | `0.84.2` |
| Repository | `git+https://github.com/earendil-works/pi.git` |
| License | MIT |
| Upstream example path | `examples/extensions/subagent` |

**Upstream file hashes (0.84.2 example, unmodified):**

| File | SHA-256 |
|---|---|
| `index.ts` | `a40c373c2defaaceddd158c7eb7c4b0d0922456a69e1427e3f2bed38a525757d` |
| `agents.ts` | `cc85ecd33b89aa575bea3d2a9a9da7654a6305da4de02e5041aa5342a1de29b4` |
| `README.md` | `20c0d5fe631e375aca562d1c835bf76fb79b8c068f4ce31ffa64865179e80932` |

## Snapshot baseline (this commit)

Captured from the live installed copy on 2026-09-19. These are the files the fleet
actually runs.

| File | SHA-256 | vs upstream |
|---|---|---|
| `index.ts` | `477913c6e4f4f978cc5a4eefc8f17af385da7d41528495b9087e02930d39946a` | **modified** |
| `agents.ts` | `cc85ecd33b89aa575bea3d2a9a9da7654a6305da4de02e5041aa5342a1de29b4` | **identical** |
| `README.md` | `c4d85bd34ce5679452352d5a0f69e0313b969605eab2cc24923cfe626a4245fe` | **modified** |

**`agents.ts` is byte-identical to upstream. Only `index.ts` and `README.md` carry local work.**

**Size delta: upstream `index.ts` 1033 lines → installed 1535 lines. 1344 changed lines.
Upstream contains zero `background` references; the installed copy contains 28.**

## Local delta over upstream

The installed copy adds, on top of the upstream example:

1. **Background job mode** — `background: true` returns a job id immediately instead of blocking.
2. **Three job-management tools** — `subagent_status`, `subagent_wait`, `subagent_cancel`.
3. **Job state tracking** — running / completed / cancelled, with result retention.

Everything upstream still works unchanged: single, parallel, and chain modes; streaming
tool-call display; usage stats; abort on Esc; project-agent confirmation.

## Why this snapshot was needed

Before this commit the extension existed **only** as an untracked installed file.
`~/.pi/agent/extensions/subagent/` was not under version control, and no maintained
repository for it could be found on any host in the fleet. Roughly 500 lines of
fleet-critical behaviour had no history, no review path, and no diff against upstream.

This directory ends that. Changes to the extension are made here, reviewed here, and
deployed from here as a pinned artifact.

## Runtime core note (added 2026-09-19T22:06Z, increment 3)

The table above is the **historical snapshot** and is unchanged. This note records
what later work found about the core the extension runs on.

**The behaviour of the mixed-batch guard depends on the `pi-agent-core` build, and
the fleet's builds were not the same.**

| Core | Where it was found | `agent-loop.js` md5 | Blocked tool call | Blocked batch ends the turn |
|---|---|---|---|---|
| `0.84.2` | `~/.npm-global/lib/node_modules/@earendil-works/pi-coding-agent` (the runtime) | `a21f0b91e9ef18c770823fda2278a8b0` | copies `terminate` onto the error result (`agent-loop.js:419-428`) | **yes** |
| `0.81.1` | `~/git/pi-agent-a2a/node_modules` (primary checkout, symlink target) | `6844f938d1d50a35e7b70506b668717b` | drops `terminate` (`agent-loop.js:419-424`) | **no** |

Increment 2 read the `0.81.1` tree and concluded a blocked batch cannot terminate a
turn. That reading was correct for `0.81.1` and wrong for the runtime. The
harness resolved `pi-agent-core` through worktree symlinks into the primary
checkout, so it tested the stale core.

Increment 3 pins the harness to the runtime build and asserts the version and the
`agent-loop.js` md5 before the first scenario. See `tests/subagent-wait/runtime.mjs`
and scenario `runtime_core_version`. The harness derives the expected version from
the root lockfile pin, so a run that cannot name that pinned core fails instead of
going green. The lockfile now pins `pi-agent-core@1.8.0`
(`agent-loop.js` md5 `a5ba1127f8fb313406ef2988e039612b`); the earlier `0.84.2`
(`a21f0b91e9ef18c770823fda2278a8b0`) stays recorded in `KNOWN_CORE_AGENT_LOOP_MD5`
for history.

**Files touched by increment 3, relative to the snapshot above:** `index.ts` —
comment block only, no behaviour change; `README.md` — the guard section now names
both cores and the behavioural difference. The baseline hashes above are kept as
the snapshot record and were not rewritten.

## License and attribution

Upstream code in these files is MIT licensed by the `pi` project authors.
The local additions are distributed under the same MIT terms, consistent with upstream.
**Retain this file and the upstream attribution in all copies and derived artifacts.**

## Deployment rule

**Do not hand-edit `~/.pi/agent/extensions/subagent/`.**
Deploy from a reviewed, pinned commit in this repository.
A fresh-session canary runs against an explicit extension path before any wider rollout.
