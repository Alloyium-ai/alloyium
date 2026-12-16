"""
Audit Logger - Structured JSON logging for vault operations.

Every read/write is logged with agent identity, timestamp, path, and status.
Logs are written to an append-only file for security auditing.

Includes automatic log rotation to prevent unbounded growth.
"""

import json
import logging
import os
import sqlite3
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger("vault.audit")

# Default log rotation settings
MAX_LOG_BYTES = 10 * 1024 * 1024  # 10 MB per file
MAX_LOG_BACKUPS = 5  # Keep 5 rotated files


class AuditLogger:
    """JSON-structured audit logger for vault access.

    Uses RotatingFileHandler to prevent unbounded log growth.
    Rotated files: vault-api.log, vault-api.log.1, ..., vault-api.log.5
    """

    def __init__(
        self,
        log_path: str,
        max_bytes: int = MAX_LOG_BYTES,
        backup_count: int = MAX_LOG_BACKUPS,
    ) -> None:
        self.log_path = Path(log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

        # Set up a dedicated rotating file handler for audit logs
        self._handler = RotatingFileHandler(
            str(self.log_path),
            maxBytes=max_bytes,
            backupCount=backup_count,
        )
        self._handler.setFormatter(logging.Formatter("%(message)s"))
        self._audit_logger = logging.getLogger("vault.audit.file")
        self._audit_logger.addHandler(self._handler)
        self._audit_logger.setLevel(logging.INFO)
        self._audit_logger.propagate = False

    def log(
        self,
        agent: str,
        action: str,
        path: str,
        status: int,
        fields_accessed: Optional[list[str]] = None,
        fields_modified: Optional[list[str]] = None,
        operation: Optional[str] = None,
        ip: Optional[str] = None,
        extra: Optional[dict[str, Any]] = None,
    ) -> None:
        """Write a structured audit log entry."""
        entry: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "agent": agent,
            "action": action,
            "path": path,
            "status": status,
        }

        if fields_accessed:
            entry["fields_accessed"] = fields_accessed
        if fields_modified:
            entry["fields_modified"] = fields_modified
        if operation:
            entry["operation"] = operation
        if ip:
            entry["ip"] = ip
        if extra:
            entry.update(extra)

        self._audit_logger.info(json.dumps(entry, default=str))

    def query(
        self,
        since: Optional[str] = None,
        agent: Optional[str] = None,
        action: Optional[str] = None,
        path: Optional[str] = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Query audit log entries from the current log file.

        Reads only the tail of the current log file (up to limit * 2 lines)
        to avoid loading the entire file into memory.

        Args:
            since: ISO timestamp - return entries after this time.
            agent: Filter by agent name.
            action: Filter by action type (read/write/delete).
            path: Filter by path prefix.
            limit: Maximum entries to return (most recent first).

        Returns:
            List of audit log entries as dicts.
        """
        if not self.log_path.exists():
            return []

        results: list[dict[str, Any]] = []

        # Read from the end of the file to avoid loading everything
        # We read more lines than limit to account for filtered entries
        lines = self._tail_lines(self.log_path, max_lines=limit * 10)

        for line in reversed(lines):
            if len(results) >= limit:
                break

            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue

            # Apply filters
            if since and entry.get("timestamp", "") < since:
                continue
            if agent and entry.get("agent") != agent:
                continue
            if action and entry.get("action") != action:
                continue
            if path and not entry.get("path", "").startswith(path):
                continue

            results.append(entry)

        return results

    @staticmethod
    def _tail_lines(filepath: Path, max_lines: int = 1000) -> list[str]:
        """Read the last N lines from a file efficiently."""
        try:
            with open(filepath, "rb") as f:
                # Seek to end
                f.seek(0, 2)
                file_size = f.tell()

                if file_size == 0:
                    return []

                # Read in chunks from the end
                lines: list[bytes] = []
                chunk_size = 8192
                remaining = file_size

                while remaining > 0 and len(lines) < max_lines + 1:
                    read_size = min(chunk_size, remaining)
                    remaining -= read_size
                    f.seek(remaining)
                    chunk = f.read(read_size)

                    # Split into lines and prepend to our collection
                    chunk_lines = chunk.split(b"\n")

                    if lines:
                        # Merge the last partial line from previous chunk
                        lines[0] = chunk_lines[-1] + lines[0]
                        lines = chunk_lines[:-1] + lines
                    else:
                        lines = chunk_lines

                # Decode and return last max_lines
                decoded = [line.decode("utf-8", errors="replace") for line in lines]
                return decoded[-max_lines:]

        except Exception:
            return []


class AuditFailureStore:
    """Persistent append-only fallback for primary audit logging failures."""

    def __init__(self, db_path: str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(str(self.db_path))

    def _initialize(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS audit_failures (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    source_request_id TEXT,
                    original_audit_event TEXT NOT NULL,
                    primary_audit_error TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TRIGGER IF NOT EXISTS audit_failures_no_update
                BEFORE UPDATE ON audit_failures
                BEGIN
                    SELECT RAISE(ABORT, 'audit_failures is append-only');
                END
                """
            )
            conn.execute(
                """
                CREATE TRIGGER IF NOT EXISTS audit_failures_no_delete
                BEFORE DELETE ON audit_failures
                BEGIN
                    SELECT RAISE(ABORT, 'audit_failures is append-only');
                END
                """
            )
        os.chmod(self.db_path, 0o600)

    def append(
        self,
        original_audit_event: dict[str, Any],
        primary_audit_error: str,
        source_request_id: Optional[str],
    ) -> int:
        """Append one fallback audit failure row and return its id."""
        timestamp = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT INTO audit_failures (
                    timestamp,
                    source_request_id,
                    original_audit_event,
                    primary_audit_error
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    timestamp,
                    source_request_id,
                    json.dumps(original_audit_event, sort_keys=True, default=str),
                    primary_audit_error,
                ),
            )
            return int(cursor.lastrowid)

    def query(self, limit: int = 100) -> list[dict[str, Any]]:
        """Return fallback audit failures, newest first."""
        with self._connect() as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT
                    id,
                    timestamp,
                    source_request_id,
                    original_audit_event,
                    primary_audit_error
                FROM audit_failures
                ORDER BY id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()

        return [
            {
                "id": row["id"],
                "timestamp": row["timestamp"],
                "source_request_id": row["source_request_id"],
                "original_audit_event": json.loads(row["original_audit_event"]),
                "primary_audit_error": row["primary_audit_error"],
            }
            for row in rows
        ]
