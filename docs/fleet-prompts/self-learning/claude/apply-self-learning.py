#!/usr/bin/env python3
"""Append or refresh the self-learning block in each Claude sub-agent definition.

Idempotent: the block sits between BEGIN/END markers and is replaced in place.
Adds the a2a brain MCP tools to an explicit `tools:` line under both server names:
`webhook` (the alloyium repo .mcp.json) and `alloyium` (host peers launched by
scripts/run-claude-a2a.sh). A name that the session lacks is ignored. Writes a
timestamped .bak first.

Usage: apply-self-learning.py [--check] [--block PATH] [--begin MARKER] FILE...
"""
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

BLOCK = Path(__file__).with_name("self-learning-claude-i2.md")
BEGIN_PREFIX = "<!-- BEGIN self-learning block"
BEGIN = BEGIN_PREFIX + " (generated; edit ~/.claude/agent-blocks/self-learning-claude-i2.md) -->"
END = "<!-- END self-learning block -->"
BRAIN_TOOLS = [
    f"mcp__{server}__a2a_{name}"
    for server in ("alloyium", "webhook")
    for name in ("recall", "skill_get", "skill_save", "remember", "brain_get")
]


def with_tools(text: str) -> str:
    """Return text whose frontmatter tools line (if any) lists the brain tools."""
    m = re.search(r"^tools:[ \t]*(.*)$", text, flags=re.M)
    if not m:
        return text  # no allowlist: the agent already has every tool
    tools = [t.strip() for t in m.group(1).split(",") if t.strip()]
    tools += [t for t in BRAIN_TOOLS if t not in tools]
    return text[: m.start()] + "tools: " + ", ".join(tools) + text[m.end():]


def with_block(text: str, block: str, begin: str = BEGIN) -> str:
    """Return text with exactly one current self-learning block at the end."""
    section = f"{begin}\n{block.strip()}\n{END}\n"
    pat = re.compile(re.escape(BEGIN_PREFIX) + r".*?" + re.escape(END) + r"\n?", flags=re.S)
    if pat.search(text):
        return pat.sub(lambda _: section, text)
    return text.rstrip("\n") + "\n\n" + section


def main(argv: list[str]) -> int:
    check = "--check" in argv
    args = [a for a in argv if a != "--check"]
    block_path, begin = BLOCK, BEGIN
    if "--begin" in args:
        i = args.index("--begin")
        begin = args[i + 1]
        del args[i : i + 2]
    if "--block" in args:
        i = args.index("--block")
        block_path = Path(args[i + 1])
        del args[i : i + 2]
    files = [Path(a) for a in args]
    block = block_path.read_text()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%MZ")
    changed = 0
    for f in files:
        old = f.read_text()
        new = with_block(with_tools(old), block, begin)
        if new == old:
            print(f"ok      {f}")
            continue
        changed += 1
        if check:
            print(f"stale   {f}")
            continue
        shutil.copy2(f, f.with_name(f"{f.name}.bak-selflearn-{stamp}"))
        f.write_text(new)
        print(f"updated {f}")
    return 1 if (check and changed) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
