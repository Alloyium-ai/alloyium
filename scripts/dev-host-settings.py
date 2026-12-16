"""Shared settings of the dev-fleet Python materializers (ticket 13331).

The brain values equal the host materializer (scripts/materialize-dev-host-config.sh) and
compose.yaml. tests/dev_host_settings_test.py fails when they drift apart.
"""
import pathlib
import re

# Operator decision 2026-11-21: every dev core reads and writes every brain source.
BRAIN_READ_SOURCES = '*'
BRAIN_WRITE_SOURCES = '*'
BRAIN_ENVIRONMENTS = 'dev,shared'
AGENT_ID = re.compile(r'[a-z0-9-]{1,64}')


def physical_inbox_root(home):
    """Return the physical core inbox root, like `$(cd "$HOME" && pwd -P)/.local/state/alloyium`.

    A core refuses an agent directory whose real path differs from its name, so a HOME
    through a symlink (/home -> /var/home) must be written as its physical path.
    """
    return (pathlib.Path(home).resolve() / '.local/state/alloyium').resolve()


def agent_inbox_db(home, agent_id):
    """Return `<physical inbox root>/<agent id>/a2a-inbox.sqlite3`, the path the core maps the agent to."""
    if not AGENT_ID.fullmatch(agent_id):
        raise ValueError('agent id is not a valid inbox name')
    return physical_inbox_root(home) / agent_id / 'a2a-inbox.sqlite3'
