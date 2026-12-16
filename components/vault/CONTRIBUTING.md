# Contributing

Alloyium Vault is a security-sensitive FastAPI service. Keep changes small,
tested, and explicit.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[test]"
pytest
```

## Guidelines

- Never commit KDBX files, keyfiles, token configs, `.tokens`, audit logs, or
  local environment files.
- Keep the API localhost-first and token-gated for every secret-bearing route.
- Preserve scoped token semantics and path validation.
- Do not print generated tokens to stdout except through intentional one-time
  API responses.
- Add or update tests for every auth, path validation, audit, or write-path
  change.

## License

By contributing, you agree that your contribution is licensed under
AGPL-3.0-or-later.
