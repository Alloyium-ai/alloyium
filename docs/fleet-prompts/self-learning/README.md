# Optional self-learning blocks

Use the versioned Markdown blocks in the Claude, Codex and Pi folders as agent instructions only after reviewing them for the intended role. Each deployment supplies its own Brain service and reviewed script catalog. No prompt is automatically installed.

For a Claude profile, run `python3 claude/apply-self-learning.py --check PROFILE` in this directory. A stale profile exits 1. Remove `--check` to apply after review. The script backs up the original. The corresponding tool for subagents is `claude-subagent/apply-subagent-blocks.py`. Test changes on a disposable profile before installing them. Set authorization separately in the runtime policy.

The Pi examples include a [developer profile](pi/self-learning-i4.md), an [operator profile](pi/self-learning-operator-pi-i1.md) and [shared tool guidance](pi/shared-tools.md). Select one role and review its source names, trust rules and limits before enabling it.
