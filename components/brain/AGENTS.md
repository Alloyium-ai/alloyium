# Agent Notes

Agent Brain Notepad is a local-first memory brain for humans and agents. It
stores durable project knowledge as markdown, indexes it in SQLite, exposes a
FastAPI surface for agents, and includes a compact web UI for operators.

When working in this repository:

- Keep markdown files as the human-readable source of record.
- Preserve `source_id + slug` identity throughout API and storage changes.
- Do not commit local brain content, SQLite databases, logs, `.env` files, or
  credentials.
- Run `pytest` before handing off changes.
