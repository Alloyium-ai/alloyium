#!/usr/bin/env python3
"""
Initialize the Alloyium Vault.

Creates the vault database, keyfile, directory structure,
generates a bootstrap master token, and outputs the systemd
service configuration.

Usage:
    python3 init_vault.py [--vault-dir /path/to/vault]

This script is idempotent - it won't overwrite an existing vault.
"""

import argparse
import json
import os
import secrets
import stat
import sys
from pathlib import Path

# Add parent dir to path so we can import vault modules
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from vault_engine import VaultEngine
from vault_auth import TokenAuth


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize Alloyium Vault")
    default_vault_dir = Path(os.environ.get("ALLOYIUM_VAULT_HOME", "~/.alloyium/vault")).expanduser()
    parser.add_argument(
        "--vault-dir",
        default=str(default_vault_dir),
        help="Vault directory (default: ~/.alloyium/vault or ALLOYIUM_VAULT_HOME)",
    )
    parser.add_argument(
        "--service-user",
        default=os.environ.get("USER", "vault"),
        help="User for the generated systemd service file.",
    )
    parser.add_argument(
        "--service-group",
        default=os.environ.get("USER", "vault"),
        help="Group for the generated systemd service file.",
    )
    args = parser.parse_args()

    vault_dir = Path(args.vault_dir)
    db_path = vault_dir / "alloyium-vault.kdbx"
    keyfile_path = vault_dir / ".keyfile"
    token_config_path = vault_dir / "token-config.json"
    token_output_path = vault_dir / ".tokens"  # Restricted file for generated tokens

    print("=== Alloyium Vault Initialization ===")
    print(f"Vault directory: {vault_dir}")
    print()

    # 1. Create directory structure
    print("[1/5] Creating directory structure...")
    vault_dir.mkdir(parents=True, exist_ok=True)
    (vault_dir / "backups").mkdir(exist_ok=True)
    (vault_dir / "snapshots").mkdir(exist_ok=True)
    os.chmod(str(vault_dir), 0o700)
    print(f"  [ok] {vault_dir}")
    print(f"  [ok] {vault_dir / 'backups'}")
    print(f"  [ok] {vault_dir / 'snapshots'}")

    # 2. Check if vault already exists
    if db_path.exists():
        print(f"\n[2/5] Vault already exists at {db_path}")
        print("  [warn] Skipping vault creation (idempotent)")
    else:
        print("\n[2/5] Creating vault database...")
        VaultEngine.create_vault(str(db_path), str(keyfile_path))
        print(f"  [ok] Database: {db_path}")
        print(f"  [ok] Keyfile: {keyfile_path}")

    # 3. Generate bootstrap token (idempotent - reuse existing tokens if present)
    print("\n[3/5] Setting up authentication...")

    existing_tokens = None
    if token_output_path.exists():
        try:
            existing_tokens = json.loads(token_output_path.read_text())
            print("  [warn] Existing tokens found - reusing (idempotent)")
        except (json.JSONDecodeError, OSError):
            print("  [warn] Existing tokens file is corrupt, regenerating")

    if existing_tokens and "bootstrap_master" in existing_tokens:
        bootstrap_token = existing_tokens["bootstrap_master"]
    else:
        bootstrap_token = secrets.token_hex(32)

    auth = TokenAuth(str(token_config_path), bootstrap_token=bootstrap_token)

    # Only create agent tokens if they don't already exist
    existing_names = {t["name"] for t in auth.list_tokens()}

    agent_ro_token = None
    if "alloyium-agent-readonly" not in existing_names:
        agent_ro_token = auth.create_token(
            name="alloyium-agent-readonly",
            scopes=["api-keys", "passwords", "tokens", "infrastructure"],
            write=False,
        )
    else:
        print("  [warn] alloyium-agent-readonly token already exists, skipping")

    agent_rw_token = None
    if "alloyium-agent-readwrite" not in existing_names:
        agent_rw_token = auth.create_token(
            name="alloyium-agent-readwrite",
            scopes=["api-keys", "passwords", "tokens", "infrastructure"],
            write=True,
        )
    else:
        print("  [warn] alloyium-agent-readwrite token already exists, skipping")

    print(f"  [ok] Token config: {token_config_path}")

    # 4. Write tokens to restricted file (NOT stdout)
    # Only write if new tokens were generated or file doesn't exist
    print("\n[4/5] Saving generated tokens...")
    if existing_tokens and agent_ro_token is None and agent_rw_token is None:
        print(f"  [warn] Tokens file already exists at: {token_output_path}, not overwriting")
    else:
        token_data = {
            "bootstrap_master": bootstrap_token,
        }
        if agent_ro_token:
            token_data["alloyium_agent_readonly"] = agent_ro_token
        elif existing_tokens and "alloyium_agent_readonly" in existing_tokens:
            token_data["alloyium_agent_readonly"] = existing_tokens["alloyium_agent_readonly"]
        if agent_rw_token:
            token_data["alloyium_agent_readwrite"] = agent_rw_token
        elif existing_tokens and "alloyium_agent_readwrite" in existing_tokens:
            token_data["alloyium_agent_readwrite"] = existing_tokens["alloyium_agent_readwrite"]

        # Write atomically with restricted permissions
        token_output_path.write_text(json.dumps(token_data, indent=2))
        os.chmod(str(token_output_path), 0o400)  # Read-only by owner
        print(f"  [ok] Tokens written to: {token_output_path} (mode 0400)")
        print("  [warn] IMPORTANT: Read tokens from that file. They are not printed to stdout.")

    # 5. Generate systemd service file with EnvironmentFile (not inline secrets)
    print("\n[5/5] Generating systemd service and env files...")
    vault_code_dir = Path(__file__).resolve().parent.parent

    # Create environment file with restricted permissions
    env_file_path = vault_dir / "vault.env"
    env_content = f"""# Alloyium Vault environment - RESTRICTED (0600)
# Do not commit this file or share it.
VAULT_DB_PATH={db_path}
VAULT_KEYFILE_PATH={keyfile_path}
VAULT_TOKEN_CONFIG={token_config_path}
VAULT_AUDIT_LOG={vault_dir / 'vault-api.log'}
VAULT_BOOTSTRAP_TOKEN={bootstrap_token}
"""
    env_file_path.write_text(env_content)
    os.chmod(str(env_file_path), 0o600)
    print(f"  [ok] Environment file: {env_file_path} (mode 0600)")

    # Service file references EnvironmentFile, not inline secrets
    service_content = f"""[Unit]
Description=Alloyium Vault API
After=network.target

[Service]
Type=simple
User={args.service_user}
Group={args.service_group}
WorkingDirectory={vault_code_dir}
ExecStart=/usr/bin/python3 -m uvicorn vault_api:app --host 127.0.0.1 --port 8484 --workers 1
Restart=always
RestartSec=5

# Load secrets from restricted file
EnvironmentFile={env_file_path}

# Security hardening
NoNewPrivileges=yes
ProtectSystem=strict
ReadWritePaths={vault_dir}
PrivateTmp=yes

[Install]
WantedBy=multi-user.target
"""
    service_path = vault_code_dir / "alloyium-vault.service"
    service_path.write_text(service_content)
    print(f"  [ok] Service file: {service_path}")

    # Summary
    print("\n=== Initialization Complete ===")
    print()
    print("Next steps:")
    print(f"  1. Read your tokens from: {token_output_path}")
    print(f"     cat {token_output_path}")
    print()
    print("  2. Install the systemd service:")
    print(f"     sudo cp {service_path} /etc/systemd/system/")
    print("     sudo systemctl daemon-reload")
    print("     sudo systemctl enable --now alloyium-vault")
    print()
    print("  3. Set VAULT_TOKEN environment variable:")
    print("     export VAULT_TOKEN=$(python3 -c \"import json; print(json.load(open('" +
          str(token_output_path) + "'))['bootstrap_master'])\")")
    print()
    print("  4. Verify the vault is running:")
    print("     curl http://localhost:8484/v1/health")
    print()
    print("  5. Install shell wrappers:")
    print(f"     sudo cp {vault_code_dir / 'scripts/vault-get'} /usr/local/bin/")
    print(f"     sudo cp {vault_code_dir / 'scripts/vault-set'} /usr/local/bin/")
    print(f"     sudo cp {vault_code_dir / 'scripts/vault-list'} /usr/local/bin/")
    print("     sudo chmod +x /usr/local/bin/vault-*")


if __name__ == "__main__":
    main()
