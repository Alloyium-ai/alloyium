"""SQLite-backed brain store."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import sqlite3
from collections import deque
from dataclasses import is_dataclass, asdict, replace
from datetime import date
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Iterable, Literal

from brain_notepad.embeddings import (
    EmbeddingResult,
    configured_embedding_model,
    content_hash,
    cosine_similarity,
    embed_text_result,
    embed_texts_result,
)


log = logging.getLogger("brain_notepad.store")

# Reciprocal Rank Fusion constant. 60 is the value from the original RRF paper
# and is the de-facto default; it damps the influence of any single ranker.
_RRF_K = 60

# Per-ranker RRF weights. On this paraphrase-heavy corpus FTS is weak and was
# demoting strong semantic hits under equal weighting (hybrid MRR < semantic
# MRR), so semantic is weighted higher while FTS still contributes lexical/exact
# matches the embedding can miss. Tunable via BRAIN_HYBRID_SEMANTIC_WEIGHT.
_RRF_WEIGHTS = {"fts": 1.0, "semantic": 2.0}

# Upper bound on rows a store query returns. The agent API validates user limits
# to <=50; this higher internal cap lets hybrid fuse deep (over ~100 candidates
# per ranker) before truncating to the requested limit.
_MAX_RESULTS = 200

_FTS_TOKEN_RE = re.compile(r"[A-Za-z0-9]+")
_PAGE_RECORD_COLUMNS = (
    "id, source_id, slug, type, title, body, body_sha256, body_etag, body_bytes, "
    "frontmatter_json, created_at, updated_at"
)


def build_fts_match(query: str) -> str | None:
    """Build a safe FTS5 MATCH expression from free-form text.

    Each alphanumeric token is quoted so FTS5 operators in the raw query
    (notably ``-`` in words like ``cross-model``, which otherwise triggers a
    syntax error and a degraded LIKE fallback) are treated as literal terms.
    Returns ``None`` when the query has no usable tokens.
    """

    tokens = _FTS_TOKEN_RE.findall(query)
    if not tokens:
        return None
    return " ".join(f'"{token}"' for token in tokens)
from brain_notepad.extract import (
    FRONTMATTER_LINK_MAP,
    coerce_frontmatter_values,
    extract_markdown_refs,
    infer_title,
    normalize_slug,
    slugify,
    split_frontmatter,
)
from brain_notepad.models import (
    Direction,
    GraphEdge,
    LinkCandidate,
    LinkRecord,
    PageRecord,
    SearchResult,
    UpsertResult,
)


def utc_now() -> str:
    """Return an ISO-8601 UTC timestamp suitable for persisted rows."""

    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def page_body_metadata(body: str) -> tuple[str, str, int]:
    """Return canonical persisted metadata for an exact markdown body."""

    encoded = body.encode("utf-8")
    body_sha256 = hashlib.sha256(encoded).hexdigest()
    return body_sha256, f'"sha256:{body_sha256}"', len(encoded)


def json_safe(value: Any) -> Any:
    """Convert common structured values into JSON-serializable data.

    YAML frontmatter can produce Python ``date`` and ``datetime`` objects.
    Agent payloads may also contain nested values that the standard JSON
    encoder cannot handle directly. Store frontmatter as plain JSON so the API
    never fails with a serializer-only 500.
    """

    if isinstance(value, datetime):
        return value.replace(microsecond=0).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [json_safe(v) for v in value]
    if isinstance(value, tuple):
        return [json_safe(v) for v in value]
    if is_dataclass(value):
        return json_safe(asdict(value))
    return value


class BrainStore:
    """Durable source-scoped note store with a derived knowledge graph."""

    def __init__(
        self,
        db_path: str | Path = "brain-notepad.sqlite3",
        *,
        content_root: str | Path | None = None,
    ) -> None:
        """Open a SQLite-backed brain store and initialize schema if needed."""

        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        # Preserve the conventional layout. Custom names keep their file
        # extension so that different indexes can never select the same default.
        if content_root is not None:
            self.content_root = Path(content_root)
        elif self.db_path.name == "brain-notepad.sqlite3":
            self.content_root = self.db_path.with_name("brain-notepad-content")
        else:
            self.content_root = self.db_path.with_name(f"{self.db_path.name}.brain-content")
        self.content_root.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30)
        self.search_scope = None
        self.conn.create_function("recall_allowed", 1, lambda page_id: self.search_scope is None or page_id in self.search_scope)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.conn.execute("PRAGMA journal_mode = WAL")
        self.init_db()
        self.ensure_markdown_files()
        self.sync_all_sources_from_disk()

    def close(self) -> None:
        """Close the underlying SQLite connection."""

        self.conn.close()

    def init_db(self) -> None:
        """Create all tables and indexes required by the current schema."""

        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS sources (
              id TEXT PRIMARY KEY,
              name TEXT NOT NULL,
              local_path TEXT,
              federated INTEGER NOT NULL DEFAULT 1,
              created_at TEXT NOT NULL
            );

            INSERT OR IGNORE INTO sources (id, name, federated, created_at)
            VALUES ('default', 'default', 1, strftime('%Y-%m-%dT%H:%M:%SZ','now'));

            CREATE TABLE IF NOT EXISTS pages (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              source_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
              slug TEXT NOT NULL,
              type TEXT NOT NULL,
              title TEXT NOT NULL,
              body TEXT NOT NULL,
              body_sha256 TEXT NOT NULL DEFAULT '',
              body_etag TEXT NOT NULL DEFAULT '',
              body_bytes INTEGER NOT NULL DEFAULT 0,
              frontmatter_json TEXT NOT NULL DEFAULT '{}',
              created_at TEXT NOT NULL,
              updated_at TEXT NOT NULL,
              deleted_at TEXT,
              UNIQUE(source_id, slug)
            );

            CREATE TABLE IF NOT EXISTS links (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              from_page_id INTEGER NOT NULL REFERENCES pages(id) ON DELETE CASCADE,
              to_page_id INTEGER NOT NULL REFERENCES pages(id) ON DELETE CASCADE,
              origin_page_id INTEGER REFERENCES pages(id) ON DELETE CASCADE,
              link_type TEXT NOT NULL DEFAULT 'mentions',
              context TEXT NOT NULL DEFAULT '',
              link_source TEXT NOT NULL DEFAULT 'markdown',
              origin_field TEXT NOT NULL DEFAULT '',
              created_at TEXT NOT NULL,
              UNIQUE(from_page_id, to_page_id, origin_page_id, link_type, link_source, origin_field)
            );

            CREATE TABLE IF NOT EXISTS facts (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              page_id INTEGER NOT NULL REFERENCES pages(id) ON DELETE CASCADE,
              claim TEXT NOT NULL,
              kind TEXT NOT NULL DEFAULT 'fact',
              visibility TEXT NOT NULL DEFAULT 'private',
              confidence REAL NOT NULL DEFAULT 1.0,
              valid_from TEXT,
              valid_until TEXT,
              source TEXT,
              created_at TEXT NOT NULL
            );

            CREATE VIRTUAL TABLE IF NOT EXISTS page_fts
            USING fts5(page_id UNINDEXED, source_id UNINDEXED, slug UNINDEXED, title, body);

            CREATE TABLE IF NOT EXISTS page_embeddings (
              page_id INTEGER PRIMARY KEY REFERENCES pages(id) ON DELETE CASCADE,
              model TEXT NOT NULL,
              dimensions INTEGER NOT NULL,
              content_hash TEXT NOT NULL,
              vector_json TEXT NOT NULL,
              updated_at TEXT NOT NULL
            );
            """
        )
        self._ensure_page_body_metadata_columns()
        self._backfill_page_body_metadata()
        self.conn.commit()

    def _ensure_page_body_metadata_columns(self) -> None:
        """Add page body metadata columns to databases created by older versions."""

        existing = {str(row["name"]) for row in self.conn.execute("PRAGMA table_info(pages)").fetchall()}
        columns = {
            "body_sha256": "TEXT NOT NULL DEFAULT ''",
            "body_etag": "TEXT NOT NULL DEFAULT ''",
            "body_bytes": "INTEGER NOT NULL DEFAULT 0",
        }
        for name, definition in columns.items():
            if name not in existing:
                self.conn.execute(f"ALTER TABLE pages ADD COLUMN {name} {definition}")

    def _backfill_page_body_metadata(self) -> None:
        """Refresh persisted body metadata from the stored markdown body."""

        rows = self.conn.execute(
            "SELECT id, body, body_sha256, body_etag, body_bytes FROM pages"
        ).fetchall()
        for row in rows:
            body_sha256, body_etag, body_bytes = page_body_metadata(str(row["body"]))
            if (
                str(row["body_sha256"] or "") == body_sha256
                and str(row["body_etag"] or "") == body_etag
                and int(row["body_bytes"] or 0) == body_bytes
            ):
                continue
            self.conn.execute(
                """
                UPDATE pages
                   SET body_sha256 = ?, body_etag = ?, body_bytes = ?
                 WHERE id = ?
                """,
                (body_sha256, body_etag, body_bytes, int(row["id"])),
            )

    def ensure_source(
        self,
        source_id: str = "default",
        *,
        name: str | None = None,
        local_path: str | None = None,
        federated: bool = True,
    ) -> None:
        """Create or update a source namespace.

        A source is a repo/project/content stream inside one brain database.
        Pages are uniquely identified by ``(source_id, slug)``.
        """

        self.conn.execute(
            """
            INSERT INTO sources (id, name, local_path, federated, created_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              name = excluded.name,
              local_path = COALESCE(excluded.local_path, sources.local_path),
              federated = excluded.federated
            """,
            (source_id, name or source_id, local_path, 1 if federated else 0, utc_now()),
        )
        self.conn.commit()

    def list_sources(self) -> list[dict[str, Any]]:
        """Return all configured source namespaces ordered by id."""

        rows = self.conn.execute(
            "SELECT id, name, local_path, federated, created_at FROM sources ORDER BY id"
        ).fetchall()
        return [dict(row) for row in rows]

    def _safe_source_dir_name(self, source_id: str) -> str:
        """Return a safe fallback directory name for a source id."""

        return re.sub(r"[^A-Za-z0-9_.-]+", "_", source_id).strip("._") or "default"

    def _source_dir(self, source_id: str) -> Path:
        """Return the raw markdown directory for one source.

        A source may carry a host-absolute ``local_path`` that was recorded on
        another machine (the corpus is portable). When that path cannot be used
        here, fall back to the content root instead of crashing store init.
        """

        row = self.conn.execute("SELECT local_path FROM sources WHERE id = ?", (source_id,)).fetchone()
        configured = str(row["local_path"]).strip() if row and row["local_path"] else ""
        if configured:
            path = Path(configured).expanduser()
            if not path.is_absolute():
                return self.content_root / path
            if self._dir_usable(path):
                return path
            log.warning(
                "source %s local_path %s is not usable on this host; using content root",
                source_id,
                path,
            )
        return self.content_root / self._safe_source_dir_name(source_id)

    @staticmethod
    def _dir_usable(path: Path) -> bool:
        """Return True when ``path`` exists or can be created on this host."""

        try:
            path.mkdir(parents=True, exist_ok=True)
            return True
        except OSError:
            return False

    def page_file_path(self, source_id: str, slug: str) -> Path:
        """Return the safe raw markdown path for a source-scoped slug."""

        normalized = normalize_slug(slug)
        if normalized is None:
            raise ValueError(f"invalid slug: {slug!r}; expected namespace/name")
        base = self._source_dir(source_id).resolve()
        path = (base / f"{normalized}.md").resolve()
        try:
            path.relative_to(base)
        except ValueError as exc:
            raise ValueError(f"invalid markdown path for slug: {slug!r}") from exc
        return path

    def _write_markdown_file(self, source_id: str, slug: str, body: str, *, overwrite: bool = True) -> Path:
        """Write one raw markdown file and return its path."""

        path = self.page_file_path(source_id, slug)
        path.parent.mkdir(parents=True, exist_ok=True)
        if overwrite or not path.exists():
            path.write_text(body, encoding="utf-8")
        return path

    def read_markdown_file(self, source_id: str, slug: str) -> str:
        """Read raw markdown from disk for a page."""

        path = self.page_file_path(source_id, slug)
        if not path.exists():
            raise FileNotFoundError(str(path))
        return path.read_text(encoding="utf-8")

    def ensure_markdown_files(self) -> int:
        """Export existing indexed pages to missing markdown files.

        Existing files are never overwritten. This keeps old DB-only pages
        visible on disk while preserving manual edits.
        """

        rows = self.conn.execute(
            "SELECT source_id, slug, body FROM pages WHERE deleted_at IS NULL ORDER BY source_id, slug"
        ).fetchall()
        written = 0
        for row in rows:
            path = self.page_file_path(str(row["source_id"]), str(row["slug"]))
            existed = path.exists()
            path = self._write_markdown_file(str(row["source_id"]), str(row["slug"]), str(row["body"]), overwrite=False)
            if not existed and path.exists():
                written += 1
        return written

    def discover_source_ids_from_disk(self) -> list[str]:
        """Return source ids represented by directories under content root."""

        source_ids = {str(row["id"]) for row in self.list_sources()}
        if self.content_root.exists():
            for path in self.content_root.iterdir():
                if not path.is_dir() or path.name.startswith("."):
                    continue
                if re.fullmatch(r"[A-Za-z0-9_.-]+", path.name):
                    source_ids.add(path.name)
        return sorted(source_ids)

    def upsert_page(
        self,
        *,
        slug: str,
        body: str,
        source_id: str = "default",
        title: str | None = None,
        type: str | None = None,
        frontmatter: dict[str, Any] | None = None,
        auto_link: bool = True,
        persist_file: bool = True,
    ) -> UpsertResult:
        """Create or update a source-scoped page.

        The body is indexed in FTS immediately. When ``auto_link`` is true,
        markdown and frontmatter-derived graph links are reconciled after the
        page write. Manual links are preserved.
        """

        normalized = normalize_slug(slug)
        if normalized is None:
            raise ValueError(f"invalid slug: {slug!r}; expected namespace/name")
        self.ensure_source(source_id)
        parsed_frontmatter, body_without_frontmatter = split_frontmatter(body)
        merged_frontmatter = json_safe({**parsed_frontmatter, **(frontmatter or {})})
        page_type = type or str(merged_frontmatter.get("type") or "note")
        page_title = title or infer_title(normalized, body_without_frontmatter, merged_frontmatter)
        body_sha256, body_etag, body_bytes = page_body_metadata(body)
        now = utc_now()
        with self.conn:
            existing = self.conn.execute(
                "SELECT id, created_at FROM pages WHERE source_id = ? AND slug = ?",
                (source_id, normalized),
            ).fetchone()
            if existing:
                page_id = int(existing["id"])
                self.conn.execute(
                    """
                    UPDATE pages
                       SET type = ?, title = ?, body = ?,
                           body_sha256 = ?, body_etag = ?, body_bytes = ?,
                           frontmatter_json = ?, updated_at = ?, deleted_at = NULL
                     WHERE id = ?
                    """,
                    (
                        page_type,
                        page_title,
                        body,
                        body_sha256,
                        body_etag,
                        body_bytes,
                        json.dumps(merged_frontmatter, sort_keys=True),
                        now,
                        page_id,
                    ),
                )
            else:
                cur = self.conn.execute(
                    """
                    INSERT INTO pages
                      (source_id, slug, type, title, body, body_sha256, body_etag,
                       body_bytes, frontmatter_json, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        source_id,
                        normalized,
                        page_type,
                        page_title,
                        body,
                        body_sha256,
                        body_etag,
                        body_bytes,
                        json.dumps(merged_frontmatter, sort_keys=True),
                        now,
                        now,
                    ),
                )
                page_id = int(cur.lastrowid)
            self._replace_fts(page_id, source_id, normalized, page_title, body)
            self._replace_embedding(page_id, page_title, body)

        if persist_file:
            self._write_markdown_file(source_id, normalized, body)

        if not auto_link:
            return UpsertResult(
                page=self.get_page(source_id, normalized, refresh_from_disk=False),
                links_created=0,
                links_removed=0,
            )
        created, removed, unresolved = self.reconcile_links(source_id, normalized)
        return UpsertResult(
            page=self.get_page(source_id, normalized, refresh_from_disk=False),
            links_created=created,
            links_removed=removed,
            unresolved=unresolved,
        )

    def _replace_fts(self, page_id: int, source_id: str, slug: str, title: str, body: str) -> None:
        """Replace one page's full-text-search row."""

        self.conn.execute("DELETE FROM page_fts WHERE page_id = ?", (page_id,))
        self.conn.execute(
            "INSERT INTO page_fts (page_id, source_id, slug, title, body) VALUES (?, ?, ?, ?, ?)",
            (page_id, source_id, slug, title, body),
        )

    def _embedding_text(self, title: str, body: str) -> str:
        """Return the text payload embedded for a page."""

        return f"{title}\n\n{body}"

    def _store_embedding_row(
        self, page_id: int, text: str, embedding: EmbeddingResult, now: str | None = None
    ) -> None:
        """Upsert one page-level embedding row from an already-computed vector."""

        self.conn.execute(
            """
            INSERT INTO page_embeddings (page_id, model, dimensions, content_hash, vector_json, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(page_id) DO UPDATE SET
              model = excluded.model,
              dimensions = excluded.dimensions,
              content_hash = excluded.content_hash,
              vector_json = excluded.vector_json,
              updated_at = excluded.updated_at
            """,
            (
                page_id,
                embedding.model,
                len(embedding.vector),
                content_hash(text),
                json.dumps(embedding.vector),
                now or utc_now(),
            ),
        )

    def _replace_embedding(self, page_id: int, title: str, body: str) -> None:
        """Embed one page and replace its embedding row."""

        text = self._embedding_text(title, body)
        self._store_embedding_row(page_id, text, embed_text_result(text))

    def ensure_embeddings(
        self, *, source_id: str | None = None, force: bool = False, batch_size: int = 32
    ) -> int:
        """Create or refresh page embeddings.

        Re-embeds pages whose vector is missing, stale (body changed), or was
        produced by a different model than the active backend. ``force=True``
        re-embeds every page regardless — used to migrate an index to a single
        homogeneous model (so cosine comparisons are always same-space).
        Embedding calls are batched for throughput.
        """

        params: list[Any] = []
        source_filter = ""
        if source_id:
            source_filter = "AND p.source_id = ?"
            params.append(source_id)
        rows = self.conn.execute(
            f"""
            SELECT p.id, p.title, p.body, e.model, e.content_hash
              FROM pages p
              LEFT JOIN page_embeddings e ON e.page_id = p.id
             WHERE p.deleted_at IS NULL
               {source_filter}
             ORDER BY p.id
            """,
            params,
        ).fetchall()
        target_model = configured_embedding_model()
        pending: list[tuple[int, str]] = []
        for row in rows:
            text = self._embedding_text(str(row["title"]), str(row["body"]))
            if not force and row["content_hash"] == content_hash(text) and row["model"] == target_model:
                continue
            pending.append((int(row["id"]), text))

        refreshed = 0
        skipped_degraded = 0
        batch_size = max(1, batch_size)
        for start in range(0, len(pending), batch_size):
            batch = pending[start : start + batch_size]
            results = embed_texts_result([text for _, text in batch])
            now = utc_now()
            with self.conn:
                for (page_id, text), embedding in zip(batch, results):
                    # Never poison the index during migration: if the backend
                    # degraded (service unreachable -> hash fallback, or a
                    # truncation ladder that still failed) the result model will
                    # not match the target. Keep the existing vector instead of
                    # writing a wrong-space one.
                    if embedding.model != target_model:
                        skipped_degraded += 1
                        continue
                    self._store_embedding_row(page_id, text, embedding, now)
                    refreshed += 1
        if skipped_degraded:
            log.warning(
                "ensure_embeddings: %d page(s) NOT re-embedded — backend returned a "
                "non-target model (target '%s'); embedding service degraded? old vectors kept",
                skipped_degraded,
                target_model,
            )
        return refreshed

    def get_page(self, source_id: str, slug: str, *, refresh_from_disk: bool = True) -> PageRecord:
        """Return one non-deleted page or raise ``KeyError``."""

        if refresh_from_disk:
            self.sync_page_from_disk(source_id, slug)

        row = self.conn.execute(
            f"""
            SELECT {_PAGE_RECORD_COLUMNS}
              FROM pages
             WHERE source_id = ? AND slug = ? AND deleted_at IS NULL
            """,
            (source_id, slug),
        ).fetchone()
        if row is None:
            raise KeyError(f"page not found: {source_id}:{slug}")
        return self._row_to_page(row)

    def sync_page_from_disk(self, source_id: str, slug: str) -> bool:
        """Refresh one DB index row from its raw markdown file when needed."""

        normalized = normalize_slug(slug)
        if normalized is None:
            return False
        path = self.page_file_path(source_id, normalized)
        if not path.exists():
            return False
        body = path.read_text(encoding="utf-8")
        row = self.conn.execute(
            "SELECT body FROM pages WHERE source_id = ? AND slug = ? AND deleted_at IS NULL",
            (source_id, normalized),
        ).fetchone()
        if row and str(row["body"]) == body:
            return False
        parsed_frontmatter, body_without_frontmatter = split_frontmatter(body)
        safe_frontmatter = json_safe(parsed_frontmatter)
        self.upsert_page(
            source_id=source_id,
            slug=normalized,
            body=body,
            title=infer_title(normalized, body_without_frontmatter, safe_frontmatter),
            type=str(safe_frontmatter.get("type") or "note"),
            auto_link=True,
            persist_file=False,
        )
        return True

    def sync_source_from_disk(self, source_id: str) -> dict[str, int]:
        """Scan one source directory and refresh the metadata/search indexes."""

        self.ensure_source(source_id)
        base = self._source_dir(source_id)
        base.mkdir(parents=True, exist_ok=True)
        scanned = indexed = skipped = invalid = 0
        for path in sorted(base.rglob("*.md")):
            if not path.is_file():
                continue
            scanned += 1
            rel = path.relative_to(base).with_suffix("")
            slug = normalize_slug(rel.as_posix())
            if slug is None:
                invalid += 1
                continue
            if self.sync_page_from_disk(source_id, slug):
                indexed += 1
            else:
                skipped += 1
        return {"scanned": scanned, "indexed": indexed, "skipped": skipped, "invalid": invalid}

    def sync_all_sources_from_disk(self) -> dict[str, dict[str, int]]:
        """Scan every known or content-root-discovered source directory."""

        return {source_id: self.sync_source_from_disk(source_id) for source_id in self.discover_source_ids_from_disk()}

    def maybe_page_id(self, source_id: str, slug: str) -> int | None:
        """Return a page id when the page exists, otherwise ``None``."""

        row = self.conn.execute(
            "SELECT id FROM pages WHERE source_id = ? AND slug = ? AND deleted_at IS NULL",
            (source_id, slug),
        ).fetchone()
        return int(row["id"]) if row else None

    def _row_to_page(self, row: sqlite3.Row) -> PageRecord:
        """Convert a SQLite row into the public ``PageRecord`` dataclass."""

        body = str(row["body"])
        row_keys = set(row.keys())
        if {"body_sha256", "body_etag", "body_bytes"}.issubset(row_keys):
            body_sha256 = str(row["body_sha256"] or "")
            body_etag = str(row["body_etag"] or "")
            body_bytes = int(row["body_bytes"] or 0)
        else:
            body_sha256, body_etag, body_bytes = page_body_metadata(body)
        return PageRecord(
            id=int(row["id"]),
            source_id=str(row["source_id"]),
            slug=str(row["slug"]),
            type=str(row["type"]),
            title=str(row["title"]),
            body=body,
            frontmatter=json.loads(row["frontmatter_json"] or "{}"),
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
            body_sha256=body_sha256,
            body_etag=body_etag,
            body_bytes=body_bytes,
        )

    def list_pages(
        self,
        *,
        source_id: str | None = None,
        page_type: str | None = None,
        limit: int = 100,
        offset: int = 0,
        sort_by: Literal["updated_at", "created_at", "title", "slug"] = "updated_at",
        order: Literal["asc", "desc"] = "desc",
    ) -> list[PageRecord]:
        """List non-deleted pages, optionally scoped and ordered."""

        sort_columns = {
            "updated_at": "updated_at",
            "created_at": "created_at",
            "title": "lower(title)",
            "slug": "slug",
        }
        if sort_by not in sort_columns:
            raise ValueError(f"invalid sort_by: {sort_by!r}")
        if order not in {"asc", "desc"}:
            raise ValueError(f"invalid order: {order!r}")

        params: list[Any] = []
        where = "WHERE deleted_at IS NULL"
        if source_id:
            where += " AND source_id = ?"
            params.append(source_id)
        if page_type:
            where += " AND type = ?"
            params.append(page_type)
        params.extend([max(1, min(limit, 500)), max(0, offset)])
        order_sql = order.upper()
        sort_column = sort_columns[sort_by]
        rows = self.conn.execute(
            f"""
            SELECT {_PAGE_RECORD_COLUMNS}
              FROM pages
              {where}
             ORDER BY {sort_column} {order_sql}, slug ASC
             LIMIT ? OFFSET ?
            """,
            params,
        ).fetchall()
        return [self._row_to_page(row) for row in rows]

    def search(self, query: str, *, source_id: str | None = None, limit: int = 10) -> list[SearchResult]:
        """Search pages with SQLite FTS5 and return ranked snippets.

        If FTS query parsing fails, the method falls back to a simple LIKE
        search so agent calls degrade gracefully instead of erroring.
        """

        match = build_fts_match(query)
        if match is None:
            return []
        cleaned = " ".join(_FTS_TOKEN_RE.findall(query))
        params: list[Any] = [match]
        source_filter = ""
        if source_id:
            source_filter = "AND p.source_id = ?"
            params.append(source_id)
        params.append(max(1, min(limit, _MAX_RESULTS)))
        try:
            rows = self.conn.execute(
                f"""
                SELECT p.source_id, p.slug, p.type, p.title, p.created_at, p.updated_at,
                       p.body_sha256, p.body_etag, p.body_bytes,
                       snippet(page_fts, 4, '[', ']', ' ... ', 16) AS snippet,
                       bm25(page_fts) AS rank
                  FROM page_fts
                  JOIN pages p ON p.id = page_fts.page_id
                 WHERE page_fts MATCH ? AND recall_allowed(p.id)
                   AND p.deleted_at IS NULL
                   {source_filter}
                 ORDER BY rank ASC
                 LIMIT ?
                """,
                params,
            ).fetchall()
        except sqlite3.OperationalError:
            like = f"%{cleaned}%"
            params = [like, like]
            source_filter = ""
            if source_id:
                source_filter = "AND source_id = ?"
                params.append(source_id)
            params.append(max(1, min(limit, _MAX_RESULTS)))
            rows = self.conn.execute(
                f"""
                SELECT source_id, slug, type, title, created_at, updated_at,
                       body_sha256, body_etag, body_bytes,
                       substr(body, 1, 220) AS snippet,
                       -1.0 AS rank
                  FROM pages
                 WHERE deleted_at IS NULL
                   AND recall_allowed(id) AND (title LIKE ? OR body LIKE ?)
                   {source_filter}
                 ORDER BY updated_at DESC
                 LIMIT ?
                """,
                params,
            ).fetchall()
        return [
            SearchResult(
                source_id=str(row["source_id"]),
                slug=str(row["slug"]),
                type=str(row["type"]),
                title=str(row["title"]),
                snippet=str(row["snippet"] or ""),
                score=float(-row["rank"]),
                created_at=str(row["created_at"]),
                updated_at=str(row["updated_at"]),
                body_sha256=str(row["body_sha256"] or ""),
                body_etag=str(row["body_etag"] or ""),
                body_bytes=int(row["body_bytes"] or 0),
            )
            for row in rows
        ]

    def _embedding_rows(self, source_id: str | None, *, model: str | None) -> list[sqlite3.Row]:
        """Fetch joined page+embedding rows, optionally restricted to one model."""

        params: list[Any] = []
        clauses = ["p.deleted_at IS NULL", "recall_allowed(p.id)"]
        if model is not None:
            clauses.append("e.model = ?")
            params.append(model)
        if source_id:
            clauses.append("p.source_id = ?")
            params.append(source_id)
        where = " AND ".join(clauses)
        return self.conn.execute(
            f"""
            SELECT p.source_id, p.slug, p.type, p.title, p.body, p.created_at, p.updated_at,
                   p.body_sha256, p.body_etag, p.body_bytes,
                   e.vector_json
              FROM page_embeddings e
              JOIN pages p ON p.id = e.page_id
             WHERE {where}
            """,
            params,
        ).fetchall()

    def semantic_search(self, query: str, *, source_id: str | None = None, limit: int = 10) -> list[SearchResult]:
        """Search pages by cosine similarity over the embedding index.

        Only vectors produced by the **same model** as the query are compared.
        Mixing models/dimensions (for example a 1024-dim bge-m3 query against a
        256-dim hash vector) silently truncates the dot product and produces
        garbage scores that drop real hits or float irrelevant pages to the top.
        If the index holds no vectors for the query model it likely needs a
        rebuild, so we widen to any same-dimension vector and warn.
        """

        cleaned = " ".join(query.split())
        if not cleaned:
            return []
        embedded = embed_text_result(cleaned)
        query_vector = embedded.vector
        query_dim = len(query_vector)

        rows = self._embedding_rows(source_id, model=embedded.model)
        if not rows:
            log.warning(
                "semantic_search: no '%s' embeddings indexed; comparing by dimension "
                "only — run an embeddings rebuild to migrate the index",
                embedded.model,
            )
            rows = self._embedding_rows(source_id, model=None)

        ranked: list[SearchResult] = []
        skipped = 0
        for row in rows:
            try:
                vector = json.loads(str(row["vector_json"]))
            except (TypeError, ValueError):
                skipped += 1
                continue
            if not isinstance(vector, list) or len(vector) != query_dim:
                skipped += 1
                continue
            try:
                candidate = [float(value) for value in vector]
            except (TypeError, ValueError):
                skipped += 1
                continue
            # Reject NaN/inf/zero-norm rows before scoring: a NaN score is not
            # dropped by ``score <= 0`` and makes the final sort undefined.
            if not all(math.isfinite(value) for value in candidate):
                skipped += 1
                continue
            score = cosine_similarity(query_vector, candidate)
            if not math.isfinite(score) or score <= 0:
                continue
            ranked.append(
                SearchResult(
                    source_id=str(row["source_id"]),
                    slug=str(row["slug"]),
                    type=str(row["type"]),
                    title=str(row["title"]),
                    snippet=str(row["body"])[:220],
                    score=float(score),
                    created_at=str(row["created_at"]),
                    updated_at=str(row["updated_at"]),
                    body_sha256=str(row["body_sha256"] or ""),
                    body_etag=str(row["body_etag"] or ""),
                    body_bytes=int(row["body_bytes"] or 0),
                )
            )
        if skipped:
            log.debug("semantic_search skipped %d dimension-mismatched vectors", skipped)
        ranked.sort(key=lambda result: result.score, reverse=True)
        return ranked[: max(1, min(limit, _MAX_RESULTS))]

    def hybrid_search(self, query: str, *, source_id: str | None = None, limit: int = 10) -> list[SearchResult]:
        """Fuse full-text and semantic rankings with Reciprocal Rank Fusion.

        FTS bm25 scores and cosine similarities live on different, incomparable
        scales, so a direct max-merge is meaningless (it let one scale dominate).
        RRF combines the two by rank only — score = sum of weight/(k+rank)
        across rankers — which is scale-free and robust. Semantic is weighted
        higher (FTS is weak on paraphrases and was demoting strong semantic hits
        under equal weighting), and fusion runs over a deep candidate pool
        (~100 per ranker) so a relevant page ranked low by one ranker can still
        be rescued by the other before truncation to ``limit``.
        """

        fetch = min(max(limit * 10, 100), _MAX_RESULTS)
        try:
            semantic_weight = float(
                os.getenv("BRAIN_HYBRID_SEMANTIC_WEIGHT", str(_RRF_WEIGHTS["semantic"]))
            )
        except ValueError:
            semantic_weight = _RRF_WEIGHTS["semantic"]
        weights = {"fts": _RRF_WEIGHTS["fts"], "semantic": semantic_weight}

        fused: dict[tuple[str, str], float] = {}
        representative: dict[tuple[str, str], SearchResult] = {}
        for label, results in (
            ("fts", self.search(query, source_id=source_id, limit=fetch)),
            ("semantic", self.semantic_search(query, source_id=source_id, limit=fetch)),
        ):
            weight = weights[label]
            for rank, result in enumerate(results, start=1):
                key = (result.source_id, result.slug)
                fused[key] = fused.get(key, 0.0) + weight / (_RRF_K + rank)
                representative.setdefault(key, result)
        ranked = [replace(representative[key], score=score) for key, score in fused.items()]
        ranked.sort(key=lambda result: result.score, reverse=True)
        return ranked[: max(1, min(limit, _MAX_RESULTS))]

    def resolve_slug(
        self,
        source_id: str,
        raw: str,
        hints: Iterable[str] = (),
    ) -> str | None:
        """Resolve free-form frontmatter values into existing page slugs.

        Resolution tries exact slug, hint-prefixed slugify, exact title, then
        title LIKE search constrained by optional directory hints.
        """

        direct = normalize_slug(raw)
        if direct and self.maybe_page_id(source_id, direct):
            return direct
        token = slugify(raw)
        for hint in hints:
            if not hint:
                continue
            candidate = f"{hint}/{token}"
            if self.maybe_page_id(source_id, candidate):
                return candidate
        row = self.conn.execute(
            """
            SELECT slug FROM pages
             WHERE source_id = ?
               AND deleted_at IS NULL
               AND lower(title) = lower(?)
             ORDER BY slug
             LIMIT 1
            """,
            (source_id, raw.strip()),
        ).fetchone()
        if row:
            return str(row["slug"])
        like = f"%{raw.strip()}%"
        hint_clauses = ""
        params: list[Any] = [source_id, like]
        hints = tuple(hints)
        if hints:
            hint_clauses = "AND (" + " OR ".join("slug LIKE ?" for _ in hints) + ")"
            params.extend(f"{hint}/%" for hint in hints)
        row = self.conn.execute(
            f"""
            SELECT slug FROM pages
             WHERE source_id = ?
               AND deleted_at IS NULL
               AND title LIKE ?
               {hint_clauses}
             ORDER BY length(title), slug
             LIMIT 1
            """,
            params,
        ).fetchone()
        return str(row["slug"]) if row else None

    def reconcile_links(self, source_id: str, slug: str) -> tuple[int, int, list[str]]:
        """Rebuild derived graph links for one page.

        Derived links come from markdown references and mapped frontmatter
        fields. The reconciliation is idempotent: new desired edges are
        inserted, stale derived edges from this page are removed, and manual
        edges are left untouched.
        """

        page = self.get_page(source_id, slug)
        candidates: list[LinkCandidate] = []
        unresolved: list[str] = []

        for ref in extract_markdown_refs(page.body, source_id):
            candidates.append(
                LinkCandidate(
                    from_source_id=source_id,
                    from_slug=slug,
                    to_source_id=ref["source_id"],
                    to_slug=ref["slug"],
                    link_type="mentions",
                    context=ref.get("label", ""),
                    link_source="markdown",
                )
            )

        for mapping in FRONTMATTER_LINK_MAP:
            page_type = mapping.get("page_type")
            if page_type and page_type != page.type:
                continue
            for field in mapping["fields"]:
                for raw in coerce_frontmatter_values(page.frontmatter.get(field)):
                    resolved = self.resolve_slug(source_id, raw, mapping.get("hints", ()))
                    if not resolved:
                        unresolved.append(f"{field}:{raw}")
                        continue
                    if mapping["direction"] == "in":
                        candidates.append(
                            LinkCandidate(
                                from_source_id=source_id,
                                from_slug=resolved,
                                to_source_id=source_id,
                                to_slug=slug,
                                link_type=mapping["link_type"],
                                context=field,
                                link_source="frontmatter",
                                origin_field=field,
                            )
                        )
                    else:
                        candidates.append(
                            LinkCandidate(
                                from_source_id=source_id,
                                from_slug=slug,
                                to_source_id=source_id,
                                to_slug=resolved,
                                link_type=mapping["link_type"],
                                context=field,
                                link_source="frontmatter",
                                origin_field=field,
                            )
                        )

        origin_page_id = page.id
        existing_keys = self._origin_link_keys(origin_page_id)
        desired: dict[tuple[int, int, str, str, str], LinkCandidate] = {}
        for candidate in candidates:
            from_id = self.maybe_page_id(candidate.from_source_id, candidate.from_slug)
            to_id = self.maybe_page_id(candidate.to_source_id, candidate.to_slug)
            if from_id is None or to_id is None:
                unresolved.append(f"{candidate.to_source_id}:{candidate.to_slug}")
                continue
            key = (from_id, to_id, candidate.link_type, candidate.link_source, candidate.origin_field or "")
            desired[key] = candidate

        created = 0
        removed = 0
        with self.conn:
            for key in existing_keys - set(desired):
                self.conn.execute(
                    """
                    DELETE FROM links
                     WHERE from_page_id = ?
                       AND to_page_id = ?
                       AND link_type = ?
                       AND link_source = ?
                       AND origin_field = ?
                       AND origin_page_id = ?
                    """,
                    (*key, origin_page_id),
                )
                removed += 1
            for key, candidate in desired.items():
                if key not in existing_keys:
                    created += 1
                self.conn.execute(
                    """
                    INSERT INTO links
                      (from_page_id, to_page_id, origin_page_id, link_type, context,
                       link_source, origin_field, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(from_page_id, to_page_id, origin_page_id, link_type, link_source, origin_field)
                    DO UPDATE SET context = excluded.context
                    """,
                    (
                        key[0],
                        key[1],
                        origin_page_id,
                        candidate.link_type,
                        candidate.context,
                        candidate.link_source,
                        candidate.origin_field or "",
                        utc_now(),
                    ),
                )
        return created, removed, sorted(set(unresolved))

    def _origin_link_keys(self, origin_page_id: int) -> set[tuple[int, int, str, str, str]]:
        """Return derived edge keys currently authored by one origin page."""

        rows = self.conn.execute(
            """
            SELECT from_page_id, to_page_id, link_type, link_source, origin_field
              FROM links
             WHERE origin_page_id = ?
               AND link_source IN ('markdown', 'frontmatter')
            """,
            (origin_page_id,),
        ).fetchall()
        return {
            (
                int(row["from_page_id"]),
                int(row["to_page_id"]),
                str(row["link_type"]),
                str(row["link_source"]),
                str(row["origin_field"] or ""),
            )
            for row in rows
        }

    def add_manual_link(
        self,
        *,
        from_source_id: str,
        from_slug: str,
        to_source_id: str,
        to_slug: str,
        link_type: str = "related_to",
        context: str = "",
    ) -> None:
        """Add or update a manual graph edge between two existing pages."""

        from_id = self.maybe_page_id(from_source_id, from_slug)
        to_id = self.maybe_page_id(to_source_id, to_slug)
        if from_id is None:
            raise KeyError(f"from page not found: {from_source_id}:{from_slug}")
        if to_id is None:
            raise KeyError(f"to page not found: {to_source_id}:{to_slug}")
        with self.conn:
            self.conn.execute(
                """
                DELETE FROM links
                 WHERE from_page_id = ?
                   AND to_page_id = ?
                   AND origin_page_id IS NULL
                   AND link_type = ?
                   AND link_source = 'manual'
                   AND origin_field = ''
                """,
                (from_id, to_id, link_type),
            )
            self.conn.execute(
                """
                  INSERT INTO links
                    (from_page_id, to_page_id, origin_page_id, link_type, context, link_source, created_at)
                  VALUES (?, ?, NULL, ?, ?, 'manual', ?)
                ON CONFLICT(from_page_id, to_page_id, origin_page_id, link_type, link_source, origin_field)
                DO UPDATE SET context = excluded.context
                """,
                (from_id, to_id, link_type, context, utc_now()),
            )

    def list_links(self, source_id: str, slug: str, *, incoming: bool = False) -> list[LinkRecord]:
        """List outgoing links or incoming backlinks for one page."""

        predicate = "tp.source_id = ? AND tp.slug = ?" if incoming else "fp.source_id = ? AND fp.slug = ?"
        rows = self.conn.execute(
            f"""
            SELECT fp.source_id AS from_source_id, fp.slug AS from_slug,
                   tp.source_id AS to_source_id, tp.slug AS to_slug,
                   l.link_type, l.context, l.link_source, l.origin_field
              FROM links l
              JOIN pages fp ON fp.id = l.from_page_id
              JOIN pages tp ON tp.id = l.to_page_id
             WHERE {predicate}
             ORDER BY l.link_type, tp.slug, fp.slug
            """,
            (source_id, slug),
        ).fetchall()
        return [
            LinkRecord(
                from_source_id=str(row["from_source_id"]),
                from_slug=str(row["from_slug"]),
                to_source_id=str(row["to_source_id"]),
                to_slug=str(row["to_slug"]),
                link_type=str(row["link_type"]),
                context=str(row["context"]),
                link_source=str(row["link_source"]),
                origin_field=row["origin_field"] or None,
            )
            for row in rows
        ]

    def traverse_graph(
        self,
        source_id: str,
        slug: str,
        *,
        depth: int = 2,
        direction: Direction = "out",
        link_type: str | None = None,
        include_foreign: bool = False,
    ) -> list[GraphEdge]:
        """Traverse typed graph edges around a starting page.

        Traversal is breadth-first, cycle-safe, capped at 10 hops, and scoped
        to the starting source unless ``include_foreign`` is true.
        """

        depth = max(1, min(int(depth), 10))
        start_id = self.maybe_page_id(source_id, slug)
        if start_id is None:
            raise KeyError(f"page not found: {source_id}:{slug}")

        seen_nodes = {start_id}
        queued: deque[tuple[int, int]] = deque([(start_id, 0)])
        edges: list[GraphEdge] = []
        seen_edges: set[tuple[int, int, str]] = set()
        while queued:
            page_id, current_depth = queued.popleft()
            if current_depth >= depth:
                continue
            for row in self._neighbor_rows(page_id, direction, link_type):
                from_id = int(row["from_page_id"])
                to_id = int(row["to_page_id"])
                next_id = to_id if from_id == page_id else from_id
                if not include_foreign and str(row["next_source_id"]) != source_id:
                    continue
                edge_key = (from_id, to_id, str(row["link_type"]))
                if edge_key not in seen_edges:
                    seen_edges.add(edge_key)
                    edges.append(
                        GraphEdge(
                            from_source_id=str(row["from_source_id"]),
                            from_slug=str(row["from_slug"]),
                            to_source_id=str(row["to_source_id"]),
                            to_slug=str(row["to_slug"]),
                            link_type=str(row["link_type"]),
                            context=str(row["context"]),
                            depth=current_depth + 1,
                        )
                    )
                if next_id not in seen_nodes:
                    seen_nodes.add(next_id)
                    queued.append((next_id, current_depth + 1))
        return edges

    def _neighbor_rows(self, page_id: int, direction: Direction, link_type: str | None) -> list[sqlite3.Row]:
        """Return adjacent edge rows for one page according to traversal options."""

        clauses: list[str] = []
        params: list[Any] = []
        if direction in ("out", "both"):
            clauses.append("l.from_page_id = ?")
            params.append(page_id)
        if direction in ("in", "both"):
            clauses.append("l.to_page_id = ?")
            params.append(page_id)
        type_filter = ""
        if link_type:
            type_filter = "AND l.link_type = ?"
            params.append(link_type)
        rows = self.conn.execute(
            f"""
            SELECT l.from_page_id, l.to_page_id, l.link_type, l.context,
                   fp.source_id AS from_source_id, fp.slug AS from_slug,
                   tp.source_id AS to_source_id, tp.slug AS to_slug,
                   CASE WHEN l.from_page_id = ? THEN tp.source_id ELSE fp.source_id END AS next_source_id
              FROM links l
              JOIN pages fp ON fp.id = l.from_page_id
              JOIN pages tp ON tp.id = l.to_page_id
             WHERE ({" OR ".join(clauses)})
               {type_filter}
             ORDER BY l.link_type, fp.slug, tp.slug
            """,
            [page_id, *params],
        ).fetchall()
        return list(rows)
