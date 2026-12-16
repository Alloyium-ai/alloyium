"""
Vault Engine - KeePassXC .kdbx backend using pykeepass.

Single-process, asyncio-serialized read/write engine.
The .kdbx file is held open in memory for fast reads;
writes are serialized via an asyncio.Lock.
"""

import asyncio
import logging
import os
import re
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from pykeepass import PyKeePass, create_database
from pykeepass.entry import Entry
from pykeepass.group import Group

logger = logging.getLogger("vault.engine")

# Default group hierarchy
DEFAULT_GROUPS = [
    "api-keys",
    "passwords",
    "tokens",
    "ssh-keys",
    "infrastructure",
    "tenants",
    "system",
    "system/tokens",
]

# Maximum number of pre-write snapshots to keep
MAX_PREWRITE_SNAPSHOTS = 5

# Path validation constraints
MAX_PATH_LENGTH = 256
_INVALID_PATH_RE = re.compile(r"[\x00-\x1f\x7f]")  # control characters


class PathValidationError(ValueError):
    """Raised when a secret path fails validation."""
    pass


def validate_path(path: str) -> str:
    """Validate and normalize a secret path.

    Checks for:
    - Empty or whitespace-only paths
    - Excessive length
    - Null bytes and control characters
    - Path traversal (.. components)
    - Consecutive or trailing slashes

    Returns:
        The normalized path (stripped, no leading/trailing slashes).

    Raises:
        PathValidationError: If the path is invalid.
    """
    if not path or not path.strip():
        raise PathValidationError("Path must not be empty")

    path = path.strip("/").strip()

    if not path:
        raise PathValidationError("Path must not be empty")

    if len(path) > MAX_PATH_LENGTH:
        raise PathValidationError(
            f"Path exceeds maximum length of {MAX_PATH_LENGTH} characters"
        )

    if "\x00" in path:
        raise PathValidationError("Path must not contain null bytes")

    if _INVALID_PATH_RE.search(path):
        raise PathValidationError("Path must not contain control characters")

    # Check for path traversal
    parts = path.split("/")
    for part in parts:
        if part == "..":
            raise PathValidationError("Path must not contain '..' components")
        if part == "":
            raise PathValidationError("Path must not contain consecutive slashes")
        if part == ".":
            raise PathValidationError("Path must not contain '.' components")

    return path


class VaultEngine:
    """Core engine wrapping pykeepass for vault operations."""

    def __init__(self, db_path: str, keyfile_path: str) -> None:
        self.db_path = Path(db_path)
        self.keyfile_path = Path(keyfile_path)
        self._kp: Optional[PyKeePass] = None
        self._write_lock = asyncio.Lock()
        self._snapshot_dir = self.db_path.parent / "snapshots"

    async def initialize(self) -> None:
        """Open the vault database. Must be called before any operations."""
        if not self.db_path.exists():
            raise FileNotFoundError(f"Vault database not found: {self.db_path}")
        if not self.keyfile_path.exists():
            raise FileNotFoundError(f"Keyfile not found: {self.keyfile_path}")

        start = time.monotonic()
        self._kp = PyKeePass(
            str(self.db_path),
            keyfile=str(self.keyfile_path),
        )
        elapsed = time.monotonic() - start
        logger.info("Vault opened in %.2fs (%d entries)", elapsed, len(self._kp.entries or []))

    @staticmethod
    def create_vault(db_path: str, keyfile_path: str) -> "VaultEngine":
        """Create a new vault database with default group structure.

        Args:
            db_path: Path for the new .kdbx file.
            keyfile_path: Path for the keyfile (will be generated if missing).

        Returns:
            A VaultEngine instance (not yet opened - call initialize()).
        """
        db_path_obj = Path(db_path)
        keyfile_path_obj = Path(keyfile_path)

        # Ensure directories exist
        db_path_obj.parent.mkdir(parents=True, exist_ok=True)
        keyfile_path_obj.parent.mkdir(parents=True, exist_ok=True)

        # Generate keyfile if it doesn't exist
        if not keyfile_path_obj.exists():
            keyfile_path_obj.write_bytes(os.urandom(128))
            os.chmod(str(keyfile_path_obj), 0o400)
            logger.info("Generated keyfile: %s", keyfile_path_obj)

        # Create database with pykeepass (uses Argon2 KDF by default)
        kp = create_database(
            str(db_path_obj),
            keyfile=str(keyfile_path_obj),
        )

        # Create default groups
        root = kp.root_group
        for group_path in DEFAULT_GROUPS:
            parts = group_path.split("/")
            parent = root
            for part in parts:
                existing = next(
                    (g for g in (parent.subgroups or []) if g.name == part),
                    None,
                )
                if existing:
                    parent = existing
                else:
                    parent = kp.add_group(parent, part)

        kp.save()
        os.chmod(str(db_path_obj), 0o600)
        logger.info("Created vault: %s with %d groups", db_path_obj, len(DEFAULT_GROUPS))

        engine = VaultEngine(str(db_path_obj), str(keyfile_path_obj))
        return engine

    def _find_group(self, group_path: str) -> Optional[Group]:
        """Find a group by slash-separated path."""
        parts = group_path.strip("/").split("/")
        current = self._kp.root_group
        for part in parts:
            found = next(
                (g for g in (current.subgroups or []) if g.name == part),
                None,
            )
            if found is None:
                return None
            current = found
        return current

    def _ensure_group(self, group_path: str) -> Group:
        """Find or create a group by slash-separated path."""
        parts = group_path.strip("/").split("/")
        current = self._kp.root_group
        for part in parts:
            found = next(
                (g for g in (current.subgroups or []) if g.name == part),
                None,
            )
            if found is None:
                found = self._kp.add_group(current, part)
            current = found
        return current

    def _parse_path(self, path: str) -> tuple[str, str]:
        """Split a path into group_path and entry_title.

        E.g. 'api-keys/git-service/token' -> ('api-keys/git-service', 'token')
        """
        path = validate_path(path)
        parts = path.split("/")
        if len(parts) < 2:
            return ("", parts[0])
        return ("/".join(parts[:-1]), parts[-1])

    def _find_entry(self, path: str) -> Optional[Entry]:
        """Find an entry by its full path."""
        group_path, title = self._parse_path(path)
        if group_path:
            group = self._find_group(group_path)
            if group is None:
                return None
        else:
            group = self._kp.root_group

        for entry in group.entries or []:
            if entry.title == title:
                return entry
        return None

    def _is_in_recycle_bin(self, entry: Entry) -> bool:
        """Check if an entry is in the recycle bin."""
        recycle_bin = self._kp.recyclebin_group
        if recycle_bin is None:
            # Also check for manually created RecycleBin group
            recycle_bin = self._find_group("RecycleBin")

        if recycle_bin is None:
            return False

        # Walk up the group hierarchy to check if any parent is the recycle bin
        g = entry.group
        while g and g != self._kp.root_group:
            if g == recycle_bin:
                return True
            g = g.parentgroup
        return False

    def _serialize_entry(self, entry: Entry, include_password: bool = True) -> dict[str, Any]:
        """Convert a pykeepass Entry to a dict."""
        # Build path from group hierarchy
        parts: list[str] = []
        g = entry.group
        while g and g != self._kp.root_group:
            parts.insert(0, g.name)
            g = g.parentgroup
        parts.append(entry.title)
        path = "/".join(parts)

        result: dict[str, Any] = {
            "path": path,
            "title": entry.title,
            "username": entry.username or "",
            "url": entry.url or "",
            "notes": entry.notes or "",
            "tags": list(entry.tags) if entry.tags else [],
            "modified": (
                entry.mtime.isoformat() if entry.mtime else None
            ),
        }

        if include_password:
            result["password"] = entry.password or ""

        # Custom attributes
        attrs: dict[str, str] = {}
        if entry.custom_properties:
            for k, v in entry.custom_properties.items():
                attrs[k] = v
        if attrs:
            result["attributes"] = attrs

        return result

    async def get(self, path: str) -> Optional[dict[str, Any]]:
        """Read an entry by path. Returns None if not found."""
        entry = self._find_entry(path)
        if entry is None:
            return None
        if self._is_in_recycle_bin(entry):
            return None
        return self._serialize_entry(entry)

    async def get_field(self, path: str, field: str) -> Optional[str]:
        """Get a single field value from an entry."""
        entry = self._find_entry(path)
        if entry is None:
            return None
        if self._is_in_recycle_bin(entry):
            return None

        field_lower = field.lower()
        if field_lower == "password":
            return entry.password or ""
        elif field_lower == "username":
            return entry.username or ""
        elif field_lower == "url":
            return entry.url or ""
        elif field_lower == "notes":
            return entry.notes or ""
        elif field_lower == "title":
            return entry.title or ""
        else:
            # Check custom properties
            if entry.custom_properties and field in entry.custom_properties:
                return entry.custom_properties[field]
            return None

    async def put(
        self,
        path: str,
        password: Optional[str] = None,
        username: Optional[str] = None,
        url: Optional[str] = None,
        notes: Optional[str] = None,
        tags: Optional[list[str]] = None,
        attributes: Optional[dict[str, str]] = None,
    ) -> tuple[dict[str, Any], bool]:
        """Create or update an entry.

        Returns:
            Tuple of (serialized entry, created) where created is True if new.
        """
        async with self._write_lock:
            self._pre_write_snapshot()

            group_path, title = self._parse_path(path)
            entry = self._find_entry(path)
            created = entry is None

            if created:
                # Create
                group = self._ensure_group(group_path) if group_path else self._kp.root_group
                entry = self._kp.add_entry(
                    group,
                    title=title,
                    username=username or "",
                    password=password or "",
                    url=url or "",
                    notes=notes or "",
                    tags=tags,
                )
            else:
                # Update only provided fields
                if password is not None:
                    entry.password = password
                if username is not None:
                    entry.username = username
                if url is not None:
                    entry.url = url
                if notes is not None:
                    entry.notes = notes
                if tags is not None:
                    entry.tags = tags

            # Set custom attributes
            if attributes:
                for k, v in attributes.items():
                    entry.set_custom_property(k, v)

            self._kp.save()
            logger.info("Saved entry: %s (created=%s)", path, created)
            return self._serialize_entry(entry), created

    async def delete(self, path: str, permanent: bool = False) -> bool:
        """Delete an entry. Returns True if found and deleted."""
        async with self._write_lock:
            entry = self._find_entry(path)
            if entry is None:
                return False

            self._pre_write_snapshot()

            if permanent:
                self._kp.delete_entry(entry)
            else:
                self._kp.move_entry(entry, self._kp.recyclebin_group or self._ensure_group("RecycleBin"))

            self._kp.save()
            logger.info("Deleted entry: %s (permanent=%s)", path, permanent)
            return True

    async def search(
        self,
        query: Optional[str] = None,
        group: Optional[str] = None,
        tag: Optional[str] = None,
        include_secrets: bool = False,
    ) -> list[dict[str, Any]]:
        """Search/list entries. Returns metadata (no passwords unless requested)."""
        results: list[dict[str, Any]] = []

        entries = self._kp.entries or []

        for entry in entries:
            # Skip entries in recycle bin
            if self._is_in_recycle_bin(entry):
                continue

            # Skip system entries
            entry_path = self._entry_path(entry)
            if entry_path.startswith("system/"):
                continue

            # Group filter
            if group:
                if not entry_path.startswith(group.strip("/") + "/"):
                    continue

            # Tag filter
            if tag:
                entry_tags = list(entry.tags) if entry.tags else []
                if tag not in entry_tags:
                    continue

            # Text search
            if query:
                searchable = " ".join(
                    filter(None, [entry_path, entry.username, entry.url, entry.notes])
                ).lower()
                if query.lower() not in searchable:
                    continue

            results.append(self._serialize_entry(entry, include_password=include_secrets))

        return results

    def _entry_path(self, entry: Entry) -> str:
        """Get the full path of an entry."""
        parts: list[str] = []
        g = entry.group
        while g and g != self._kp.root_group:
            parts.insert(0, g.name)
            g = g.parentgroup
        parts.append(entry.title)
        return "/".join(parts)

    def _pre_write_snapshot(self) -> None:
        """Create a snapshot of the vault before writing."""
        if not self.db_path.exists():
            return

        self._snapshot_dir.mkdir(parents=True, exist_ok=True)
        ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        dest = self._snapshot_dir / f"alloyium-vault.{ts}.kdbx"

        try:
            shutil.copy2(str(self.db_path), str(dest))
        except Exception:
            logger.exception("Failed to create pre-write snapshot")
            return

        # Prune old snapshots
        snapshots = sorted(self._snapshot_dir.glob("alloyium-vault.*.kdbx"))
        while len(snapshots) > MAX_PREWRITE_SNAPSHOTS:
            try:
                snapshots[0].unlink()
                snapshots.pop(0)
            except Exception:
                break

    async def create_backup(self, backup_dir: Optional[str] = None) -> str:
        """Create a timestamped backup of the vault. Returns the backup path.

        Uses second-precision timestamps to avoid same-day overwrites.
        """
        bdir = Path(backup_dir) if backup_dir else (self.db_path.parent / "backups")
        bdir.mkdir(parents=True, exist_ok=True)

        ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        dest = bdir / f"alloyium-vault.{ts}.kdbx"
        shutil.copy2(str(self.db_path), str(dest))
        logger.info("Backup created: %s", dest)
        return str(dest)

    @property
    def entry_count(self) -> int:
        """Return number of entries in the vault."""
        return len(self._kp.entries or []) if self._kp else 0

    @property
    def is_open(self) -> bool:
        """Return whether the vault is open."""
        return self._kp is not None
