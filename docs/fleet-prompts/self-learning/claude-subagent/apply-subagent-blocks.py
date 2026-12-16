#!/usr/bin/env python3
"""Apply the self-learning, shared-tools and taskboard blocks to Claude sub-agent defs.

Idempotent. Each block sits between its own BEGIN/END markers and is replaced in place.
Adds brain + taskboard MCP tools to an explicit `tools:` line (names a session lacks are
ignored). Writes a timestamped .bak before any change. Reuses apply-self-learning.py.

Usage: apply-subagent-blocks.py [--check] FILE...
"""
import importlib.util
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("asl", HERE.parent / "claude" / "apply-self-learning.py")
asl = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(asl)

TASKBOARD_TOOLS = [
    f"mcp__alloyium__a2a_{n}"
    for n in (
        "taskboard_get_task", "taskboard_comment_task", "taskboard_update_task",
        "taskboard_create_task", "taskboard_bind_pr", "taskboard_submit_for_review",
        "taskboard_epic_tasks", "taskboard_get_task_dependencies",
        "taskboard_list_projects", "issue_scoped_token",
    )
]
BLOCKS = [  # (marker name, block file)
    ("shared-tools", "shared-tools-block.md"),
    ("taskboard", "taskboard-block.md"),
]


def with_extra_tools(text: str) -> str:
    """Return text whose tools line also lists the taskboard tools."""
    m = re.search(r"^tools:[ \t]*(.*)$", text, flags=re.M)
    if not m:
        return text
    tools = [t.strip() for t in m.group(1).split(",") if t.strip()]
    tools += [t for t in TASKBOARD_TOOLS if t not in tools]
    return text[: m.start()] + "tools: " + ", ".join(tools) + text[m.end():]


def with_named_block(text: str, name: str, body: str) -> str:
    """Return text with one current <name> block (replaced in place or appended)."""
    begin_prefix = f"<!-- BEGIN {name} block"
    begin = f"{begin_prefix} (generated; edit ~/.claude/agent-blocks/{name}-block.md) -->"
    end = f"<!-- END {name} block -->"
    section = f"{begin}\n{body.strip()}\n{end}\n"
    pat = re.compile(re.escape(begin_prefix) + r".*?" + re.escape(end) + r"\n?", flags=re.S)
    if pat.search(text):
        return pat.sub(lambda _: section, text)
    return text.rstrip("\n") + "\n\n" + section


def transform(text: str) -> str:
    """Return text with tools, self-learning i2 and the named blocks applied."""
    out = asl.with_block(asl.with_tools(text), (HERE / "self-learning-claude-subagent-i2.md").read_text(), "<!-- BEGIN self-learning block (subagent) -->")
    out = with_extra_tools(out)
    for name, fname in BLOCKS:
        out = with_named_block(out, name, (HERE / fname).read_text())
    return out


def main(argv: list[str]) -> int:
    check = "--check" in argv
    files = [Path(a) for a in argv if a != "--check"]
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%MZ")
    stale = 0
    for f in files:
        old = f.read_text()
        new = transform(old)
        if new == old:
            print(f"ok      {f}")
            continue
        stale += 1
        if check:
            print(f"stale   {f}")
            continue
        shutil.copy2(f, f.with_name(f"{f.name}.bak-blocks-{stamp}"))
        f.write_text(new)
        print(f"updated {f}")
    return 1 if (check and stale) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
