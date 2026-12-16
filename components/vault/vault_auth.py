"""
Vault Authentication - Token-based access control.

Tokens are scoped to specific path prefixes.
The bootstrap/master token has full access to all paths.
Agent tokens can be restricted to specific groups.

Token config is persisted atomically (write-to-temp-then-rename)
to prevent corruption on crash.
"""

import hashlib
import json
import logging
import os
import re
import secrets
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger("vault.auth")

MAX_SCOPE_LENGTH = 64
SCOPE_PATTERN = re.compile(r"^[a-z0-9][-a-z0-9_]*$")


class ScopeValidationError(ValueError):
    """Raised when a token scope is malformed or unsafe."""


def validate_scope_name(scope: str, allow_wildcard: bool = False) -> str:
    """Validate one token scope and return it unchanged."""
    if allow_wildcard and scope == "*":
        return scope
    if not isinstance(scope, str):
        raise ScopeValidationError(f"Invalid scope {scope!r}: scope must be a string")
    if not scope:
        raise ScopeValidationError("Invalid scope '': scope must not be empty")
    if scope != scope.strip():
        raise ScopeValidationError(
            f"Invalid scope {scope!r}: leading or trailing whitespace is not allowed"
        )
    if len(scope) > MAX_SCOPE_LENGTH:
        raise ScopeValidationError(
            f"Invalid scope {scope!r}: scope must be {MAX_SCOPE_LENGTH} characters or fewer"
        )
    if not SCOPE_PATTERN.fullmatch(scope):
        raise ScopeValidationError(
            f"Invalid scope {scope!r}: scope must match ^[a-z0-9][-a-z0-9_]*$"
        )
    return scope


def validate_scopes(scopes: list[str], allow_wildcard: bool = False) -> list[str]:
    """Validate token scopes and return a defensive copy."""
    return [validate_scope_name(scope, allow_wildcard=allow_wildcard) for scope in scopes]


class TokenAuth:
    """Token-based authentication and authorization for the vault API."""

    def __init__(self, config_path: str, bootstrap_token: Optional[str] = None) -> None:
        self.config_path = Path(config_path)
        self._tokens: dict[str, dict[str, Any]] = {}

        # Load existing config
        if self.config_path.exists():
            try:
                data = json.loads(self.config_path.read_text())
                self._tokens = data.get("tokens", {})
            except (json.JSONDecodeError, KeyError):
                logger.warning("Could not load token config, starting fresh")

        # Register bootstrap token if provided
        if bootstrap_token:
            token_hash = self._hash_token(bootstrap_token)
            changed = False

            # Remove any existing bootstrap-master entries (handles token rotation)
            stale_hashes = [
                h for h, m in self._tokens.items()
                if m.get("name") == "bootstrap-master" and h != token_hash
            ]
            for h in stale_hashes:
                del self._tokens[h]
                logger.info("Removed stale bootstrap-master token (rotation detected)")
                changed = True

            if token_hash not in self._tokens:
                self._tokens[token_hash] = {
                    "name": "bootstrap-master",
                    "scopes": ["*"],
                    "write": True,
                    "admin": True,
                    "is_bootstrap": True,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }
                logger.info("Bootstrap token registered")
                changed = True
            elif self._tokens[token_hash].get("is_bootstrap") is not True:
                self._tokens[token_hash]["is_bootstrap"] = True
                changed = True

            if changed:
                self._save()

    @staticmethod
    def _hash_token(token: str) -> str:
        """Hash a token for storage (SHA-256)."""
        return hashlib.sha256(token.encode()).hexdigest()

    @staticmethod
    def generate_token() -> str:
        """Generate a new random API token."""
        return secrets.token_hex(32)

    def authenticate(self, token: str) -> Optional[dict[str, Any]]:
        """Validate a token and return its metadata, or None if invalid."""
        token_hash = self._hash_token(token)
        meta = self._tokens.get(token_hash)
        if meta is None:
            return None
        # Return a copy with the hash for internal use
        result = dict(meta)
        result["_hash"] = token_hash
        return result

    def authorize(self, token_meta: dict[str, Any], path: str, write: bool = False) -> bool:
        """Check if a token is authorized for a given path and operation.

        Performs path normalization and validates against traversal attacks
        before checking scopes.

        Args:
            token_meta: Token metadata from authenticate().
            path: The secret path being accessed.
            write: Whether this is a write operation.

        Returns:
            True if authorized, False otherwise.
        """
        # Check write permission
        if write and not token_meta.get("write", False):
            return False

        scopes = token_meta.get("scopes", [])

        if token_meta.get("is_bootstrap") is True:
            return True

        valid_scopes = []
        for scope in scopes:
            try:
                valid_scopes.append(validate_scope_name(scope))
            except ScopeValidationError:
                logger.warning("Ignoring invalid persisted token scope: %r", scope)

        # Wildcard = full access. This runs only after non-bootstrap persisted
        # scopes are validated, so legacy unsafe "*" scopes are ignored above.
        scopes = valid_scopes
        if "*" in scopes:
            return True

        # Normalize path and check for traversal
        normalized_path = path.strip("/")

        # Reject path traversal attempts
        parts = normalized_path.split("/")
        for part in parts:
            if part == ".." or part == ".":
                return False

        normalized_path = normalized_path + "/"

        # Check if the path starts with any authorized scope
        for scope in scopes:
            scope = scope.strip("/") + "/"
            if normalized_path.startswith(scope):
                return True

        return False

    def create_token(
        self,
        name: str,
        scopes: list[str],
        write: bool = False,
        admin: bool = False,
    ) -> str:
        """Create a new scoped token.

        Args:
            name: Human-readable name for the token.
            scopes: List of path prefixes this token can access.
            write: Whether the token can write.
            admin: Whether the token has admin privileges.

        Returns:
            The raw token string (only shown once).

        Raises:
            ValueError: If a token with this name already exists.
        """
        scopes = validate_scopes(scopes)

        # Enforce unique token names
        for meta in self._tokens.values():
            if meta.get("name") == name:
                raise ValueError(f"Token with name '{name}' already exists. Revoke it first.")

        raw_token = self.generate_token()
        token_hash = self._hash_token(raw_token)

        self._tokens[token_hash] = {
            "name": name,
            "scopes": scopes,
            "write": write,
            "admin": admin,
            "is_bootstrap": False,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        self._save()

        logger.info("Created token: %s (scopes: %s, write: %s)", name, scopes, write)
        return raw_token

    def revoke_token(self, token: str) -> bool:
        """Revoke a token by raw value. Returns True if found and removed."""
        token_hash = self._hash_token(token)
        if token_hash in self._tokens:
            name = self._tokens[token_hash].get("name", "unknown")
            del self._tokens[token_hash]
            self._save()
            logger.info("Revoked token: %s", name)
            return True
        return False

    def revoke_token_by_name(self, name: str) -> bool:
        """Revoke a token by name. Returns True if found and removed."""
        to_remove = None
        for token_hash, meta in self._tokens.items():
            if meta.get("name") == name:
                to_remove = token_hash
                break

        if to_remove:
            del self._tokens[to_remove]
            self._save()
            logger.info("Revoked token by name: %s", name)
            return True
        return False

    def list_tokens(self) -> list[dict[str, Any]]:
        """List all tokens (metadata only, no hashes/raw values)."""
        return [self._public_metadata(meta) for meta in self._tokens.values()]

    def get_token_metadata_by_name(self, name: str) -> Optional[dict[str, Any]]:
        """Return public metadata for a named token, or None if missing."""
        for meta in self._tokens.values():
            if meta.get("name") == name:
                return self._public_metadata(meta)
        return None

    @staticmethod
    def _public_metadata(meta: dict[str, Any]) -> dict[str, Any]:
        """Return token metadata safe for API responses."""
        return {
            "name": meta["name"],
            "scopes": list(meta.get("scopes", [])),
            "write": meta.get("write", False),
            "admin": meta.get("admin", False),
            "created_at": meta.get("created_at"),
        }

    def _save(self) -> None:
        """Persist token config to disk atomically.

        Uses write-to-temp-then-rename to prevent corruption
        if the process crashes during write.
        """
        self.config_path.parent.mkdir(parents=True, exist_ok=True)

        # Write to temp file in same directory (same filesystem for atomic rename)
        fd, tmp_path = tempfile.mkstemp(
            dir=str(self.config_path.parent),
            prefix=".token-config-",
            suffix=".tmp",
        )
        try:
            with os.fdopen(fd, "w") as f:
                json.dump({"tokens": self._tokens}, f, indent=2)
            os.chmod(tmp_path, 0o600)
            os.replace(tmp_path, str(self.config_path))
        except Exception:
            # Clean up temp file on failure
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise
