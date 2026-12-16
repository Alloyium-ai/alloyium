"""Shared dataclasses for the brain store."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal


Direction = Literal["in", "out", "both"]


@dataclass(frozen=True)
class PageRecord:
    id: int
    source_id: str
    slug: str
    type: str
    title: str
    body: str
    frontmatter: dict[str, Any]
    created_at: str
    updated_at: str
    body_sha256: str = ""
    body_etag: str = ""
    body_bytes: int = 0


@dataclass(frozen=True)
class LinkCandidate:
    from_source_id: str
    from_slug: str
    to_source_id: str
    to_slug: str
    link_type: str = "mentions"
    context: str = ""
    link_source: str = "markdown"
    origin_field: str | None = None


@dataclass(frozen=True)
class LinkRecord:
    from_source_id: str
    from_slug: str
    to_source_id: str
    to_slug: str
    link_type: str
    context: str
    link_source: str
    origin_field: str | None = None


@dataclass(frozen=True)
class SearchResult:
    source_id: str
    slug: str
    type: str
    title: str
    snippet: str
    score: float
    created_at: str
    updated_at: str
    body_sha256: str = ""
    body_etag: str = ""
    body_bytes: int = 0


@dataclass(frozen=True)
class GraphEdge:
    from_source_id: str
    from_slug: str
    to_source_id: str
    to_slug: str
    link_type: str
    context: str
    depth: int


@dataclass(frozen=True)
class UpsertResult:
    page: PageRecord
    links_created: int
    links_removed: int
    unresolved: list[str] = field(default_factory=list)
