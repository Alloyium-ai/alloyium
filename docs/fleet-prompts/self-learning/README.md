# Optional self-learning blocks

Use the versioned Markdown blocks in the Claude, Codex and Pi folders as agent instructions only after reviewing them for the intended role. Each deployment supplies its own Brain service and reviewed script catalog. No prompt is automatically installed.

For a Claude profile, run `python3 claude/apply-self-learning.py --check PROFILE` in this directory. A stale profile exits 1. Remove `--check` to apply after review. The script backs up the original. The corresponding tool for subagents is `claude-subagent/apply-subagent-blocks.py`. Test changes on a disposable profile before installing them. Set authorization separately in the runtime policy.

The Pi examples include a [developer profile](pi/self-learning-i4.md), an [operator profile](pi/self-learning-operator-pi-i1.md) and [shared tool guidance](pi/shared-tools.md). Select one role and review its source names, trust rules and limits before enabling it.

## Portable profile for evaluation

[Learn from verified work v1](portable/learn-v1.md) is a complete, optional profile. It assumes no previous prompt, named operator, site-specific Brain source or privileged role. The historical [Codex c3](codex/self-learning-c3.md) is a delta that refers to an earlier c2 profile. Do not install c3 on its own. Review tool names, scope, visibility and the existing role instructions before testing either profile.

For an enrolled Claude host peer, the optional host wrapper accepts a path via `CLAUDE_APPEND_SYSTEM_PROMPT_FILE`. Choose the reviewed file for that one invocation. An explicitly empty value opts out. The [native portable launcher](../../harness.md) can select this block explicitly with `ALLOYIUM_LEARNING_PROFILE=portable-v1`. For Codex, test the block in an isolated developer-instructions layer and inspect the composed instruction revision on a fresh thread. For Pi, preserve the original role text and test a reviewed composite in a temporary profile. Never replace a persona with a learning block.

Check that a read-only assignment cannot write, an unavailable recall stays distinct from an empty result, and a stale skill cannot authorize execution. Record the exact prompt, role and tool-policy digests for the run. This file does not change any default, enable a tool or authorize an action.
