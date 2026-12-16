# Alloyium Vault

Alloyium Vault is the open-source credential vault for the Alloyium agent OS
stack. It provides a localhost-first FastAPI service backed by an encrypted
KeePass/KDBX database, with scoped bearer tokens, audit logging, and small
agent-friendly CLI and Python client surfaces.

## Architecture

```text
Agents -> vault-get/vault-set -> Vault API (:8484) -> pykeepass -> .kdbx
        VaultClient (Python SDK)  /
```

- Single-process API serializes writes to avoid KDBX corruption.
- Token-based auth uses per-agent scopes and path-level read/write checks.
- Audit logs record read/write/admin access with agent identity.
- Secret material is encrypted at rest in a KDBX 4 database.
- The default bind address is `127.0.0.1`; expose it only behind a trusted
  boundary.

## Quick Start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[test]"

python scripts/init_vault.py
export VAULT_BOOTSTRAP_TOKEN="$(python3 -c "import json, pathlib; print(json.loads(pathlib.Path('~/.alloyium/vault/.tokens').expanduser().read_text())['bootstrap_master'])")"
uvicorn vault_api:app --host 127.0.0.1 --port 8484 --workers 1
```

Verify:

```bash
curl http://127.0.0.1:8484/v1/health
```

## Configuration

All runtime paths can be overridden with environment variables:

```text
ALLOYIUM_VAULT_HOME=~/.alloyium/vault
VAULT_DB_PATH=$ALLOYIUM_VAULT_HOME/alloyium-vault.kdbx
VAULT_KEYFILE_PATH=$ALLOYIUM_VAULT_HOME/.keyfile
VAULT_TOKEN_CONFIG=$ALLOYIUM_VAULT_HOME/token-config.json
VAULT_AUDIT_LOG=$ALLOYIUM_VAULT_HOME/vault-api.log
VAULT_BOOTSTRAP_TOKEN=<strong-token>
```

`VAULT_BOOTSTRAP_TOKEN` is required at service startup, must be at least 32
characters, and must not be a known weak/default value.

## Docker

```bash
docker build --target test -t alloyium-vault-test .
docker run --rm alloyium-vault-test

docker build --target production -t alloyium-vault .
```

Initialize data:

```bash
docker run --rm -v "$HOME/.alloyium/vault:/data/vault" \
  -e VAULT_DB_PATH=/data/vault/alloyium-vault.kdbx \
  -e VAULT_KEYFILE_PATH=/data/vault/.keyfile \
  alloyium-vault python3 scripts/init_vault.py --vault-dir /data/vault
```

Then run with Docker Compose after exporting `VAULT_BOOTSTRAP_TOKEN`.

## API

| Method | Path | Auth | Description |
| --- | --- | --- | --- |
| GET | `/v1/health` | No | Minimal health check |
| GET | `/v1/secrets/` | Yes | Search/list with `search`, `group`, and `tag` filters |
| GET | `/v1/secrets/{path}` | Yes | Get full entry |
| GET | `/v1/secrets/{path}/field/{name}` | Yes | Get one field as raw text |
| PUT | `/v1/secrets/{path}` | Yes + write | Create or update entry |
| DELETE | `/v1/secrets/{path}` | Yes + write | Soft/permanent delete |
| POST | `/v1/backup` | Admin | Trigger vault backup |
| GET | `/v1/audit` | Admin | Query audit log |
| POST | `/v1/tokens` | Admin | Create scoped token |
| GET | `/v1/tokens` | Admin | List token metadata |
| DELETE | `/v1/tokens/{name}` | Admin | Revoke token by name |

## CLI

```bash
export VAULT_URL="http://127.0.0.1:8484"
export VAULT_TOKEN="<scoped-token>"

scripts/vault-set api-keys/example/token --password "abc123" --username "agent"
scripts/vault-get api-keys/example/token
scripts/vault-list --group api-keys
```

## Python Client

```python
from vault_client import VaultClient

with VaultClient(token="<scoped-token>") as vault:
    vault.set("api-keys/example/token", password="abc123", tags=["api"])
    token = vault.get("api-keys/example/token")
```

## License

Alloyium Vault is part of Alloyium core and is licensed under
AGPL-3.0-or-later. See [LICENSE](LICENSE).
