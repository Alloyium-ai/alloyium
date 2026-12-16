"""Start one local Vault without a shell, host credentials, or default agent grants."""

import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import sys
import tempfile

from vault_auth import TokenAuth
from vault_engine import VaultEngine


def prepare(root: Path) -> str:
    """Atomically create the database and credential set once. Reject partial restores."""
    if not root.is_absolute() or root.is_symlink():
        raise ValueError("Use an absolute Vault data directory")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    live = root / "current"
    if not live.exists():
        if any(root.iterdir()):
            raise RuntimeError("Non-empty Vault volume without a complete installation")
        with tempfile.TemporaryDirectory(dir=root) as temp:
            stage = Path(temp)
            token = secrets.token_hex(32)
            (stage / "bootstrap").write_text(token, encoding="ascii")
            (stage / "bootstrap").chmod(0o400)
            VaultEngine.create_vault(str(stage / "alloyium-vault.kdbx"), str(stage / ".keyfile"))
            TokenAuth(str(stage / "token-config.json"), bootstrap_token=token)
            stage.rename(live)
    if not live.is_dir() or live.is_symlink():
        raise RuntimeError("Invalid Vault storage")
    for name in ("alloyium-vault.kdbx", ".keyfile", "bootstrap", "token-config.json"):
        path = live / name
        if path.is_symlink() or not path.is_file() or not path.stat().st_size or path.stat().st_mode & 0o077:
            raise RuntimeError("Incomplete or insecure Vault storage. Restore the volume as a unit.")
    token = (live / "bootstrap").read_text(encoding="ascii")
    if not re.fullmatch("[a-f0-9]{64}", token):
        raise RuntimeError("Invalid Vault credential")
    config = json.loads((live / "token-config.json").read_text())
    record = config["tokens"].get(hashlib.sha256(token.encode()).hexdigest(), {})
    if not record.get("is_bootstrap") or not record.get("admin"):
        raise RuntimeError("Vault credential and database configuration disagree")
    return token


if __name__ == "__main__":
    os.umask(0o077)
    root = Path(os.environ.get("ALLOYIUM_VAULT_DATA_DIR", "/data/vault"))
    os.environ["VAULT_BOOTSTRAP_TOKEN"] = prepare(root)
    os.environ["ALLOYIUM_VAULT_HOME"] = str(root / "current")
    os.execv(sys.executable, [sys.executable, "-m", "uvicorn", "vault_api:app",
                              "--host", "0.0.0.0", "--port", os.getenv("VAULT_PORT", "8484"),
                              "--workers", "1", "--no-access-log"])
