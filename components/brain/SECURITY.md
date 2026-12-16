# Security Policy

Agent Brain Notepad stores durable project memory for humans and agents. Treat
any authentication bypass, data disclosure, path traversal, arbitrary file
read/write, prompt-injection persistence flaw, or denial-of-service issue as a
security bug.

## Reporting Vulnerabilities

Please report suspected vulnerabilities privately through GitHub private
vulnerability reporting for this repository when available. If private reporting
is not available, contact the Alloyium maintainers privately before opening a
public issue.

Do not include live API tokens, private brain contents, or secret-bearing logs
in reports. A minimal reproduction against synthetic data is preferred.

## Deployment Notes

- The API binds to `127.0.0.1` by default. Only bind to `0.0.0.0` behind a
  trusted network boundary or reverse proxy.
- Set `BRAIN_API_TOKEN` for any deployment reachable by agents outside the
  operator's local machine.
- Keep `brain-notepad-content/`, SQLite database files, logs, and `.env` files
  out of source control.
- Do not store credentials, raw secret-bearing logs, or hidden reasoning traces
  in brain pages.
- Use `--require-remote` in production when semantic search must never degrade
  from a configured embedding service to local hash embeddings.
