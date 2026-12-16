# Agent Notes

Alloyium Vault is the credential storage component for Alloyium agents. It
wraps an encrypted KeePass/KDBX database with a localhost-first FastAPI API,
scoped bearer tokens, audit logging, and small CLI/Python client helpers.

When working in this repository:

- Do not commit KDBX databases, keyfiles, token configs, `.tokens`, audit logs,
  `.env` files, or real credentials.
- Preserve path validation and scoped-token authorization behavior.
- Treat auth, audit, and write-path changes as high risk and test them.
- Run `pytest` before handoff.
