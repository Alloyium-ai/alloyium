# Security Policy

Alloyium Vault stores live credentials. Treat authentication bypass, path
traversal, unintended secret disclosure, unsafe default exposure, audit
tampering, and denial-of-service issues as security vulnerabilities.

## Reporting Vulnerabilities

Report suspected vulnerabilities privately to the Alloyium maintainers. Do not
open a public issue with live credentials, token values, vault contents, KDBX
files, keyfiles, or secret-bearing logs.

## Deployment Notes

- Bind to `127.0.0.1` unless the service is behind a trusted network boundary.
- Set a strong `VAULT_BOOTSTRAP_TOKEN`; startup rejects missing, weak, or short
  values.
- Keep `ALLOYIUM_VAULT_HOME`, KDBX files, keyfiles, token config, `.tokens`,
  and audit logs outside source control.
- Scope agent tokens to the smallest path prefixes they need.
- Back up KDBX and keyfile together; either alone is insufficient.
