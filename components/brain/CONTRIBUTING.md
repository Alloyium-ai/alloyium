# Contributing

Agent Brain Notepad is a Python/FastAPI service in the Alloyium stack. Keep
changes small, tested, and compatible with local-first operation.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[test,agent-kai]"
pytest
```

## Development Guidelines

- Keep raw markdown files as the human-readable source of record and SQLite as
  the derived index.
- Preserve `source_id + slug` identity. Do not introduce global slug semantics.
- Prefer explicit API contracts and tests over hidden behavior.
- Do not add dependencies for simple parsing or storage tasks when the standard
  library already fits.
- Do not commit local brain content, SQLite files, logs, `.env` files, or
  credentials.

## Tests

Run the full test suite before opening a pull request:

```bash
pytest
```

For embedding-related changes, include tests for both the remote HTTP path and
the local hash fallback.

## License

By contributing, you agree that your contribution is licensed under
AGPL-3.0-or-later, the same license as this project.
