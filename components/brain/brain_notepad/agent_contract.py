"""Scoped recall and lifecycle metadata for the authenticated agent API."""

from __future__ import annotations

import json
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from typing import Literal
from pydantic import AwareDatetime, BaseModel, Field

RANK = {"unverified": 0, "advisory": 1, "verified": 2, "authoritative": 3}
COLUMNS = {"status": "brain_status", "authority": "brain_authority", "environment": "brain_environment"}
DEFAULT = {"status": "active", "authority": "unverified", "environment": "shared",
           "supersedes": [], "superseded_by": [], "valid_from": None, "valid_until": None, "fresh_until": None}


class Attributes(BaseModel):
    status: Literal["active", "archived", "draft", "superseded"] | None = None
    authority: Literal["unverified", "advisory", "verified", "authoritative"] | None = None
    environment: str | None = Field(None, min_length=1)
    supersedes: list[str] | None = None
    superseded_by: list[str] | None = None
    valid_from: AwareDatetime | None = None
    valid_until: AwareDatetime | None = None
    fresh_until: AwareDatetime | None = None


class Scope(BaseModel):
    source_ids: list[str] | None = Field(None, min_length=1)
    statuses: list[str] | None = None
    environments: list[str] | None = None
    authorities: list[str] | None = None
    include_superseded: bool = False
    include_stale: bool = False
    max_age_days: float | None = Field(None, gt=0, le=365000)
    as_of: AwareDatetime | None = None


def fields(frontmatter):
    """Only project defined lifecycle fields, never page identity or content."""
    result = {}
    for name, default in DEFAULT.items():
        value = frontmatter.get(COLUMNS.get(name, name))
        if isinstance(default, list):
            value = [v for v in value if isinstance(v, str)] if isinstance(value, list) else []
        result[name] = value if value is not None else default
    return result


def page_input(payload, current):
    data = payload.model_dump(exclude=set(DEFAULT))
    meta = dict(data.get("frontmatter") or {})
    explicit = payload.model_dump(mode="json", exclude_unset=True, include=set(DEFAULT))
    for name, default in DEFAULT.items():
        key = COLUMNS.get(name, name)
        if name in explicit:
            value = explicit[name]
            meta[key] = default if value is None else value
        elif current and key in current.frontmatter:
            meta[key] = current.frontmatter[key]
    data["frontmatter"] = meta
    return data


def instant(value):
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def eligible(meta, updated, scope, at):
    for key, choices in (("status", scope.statuses), ("authority", scope.authorities),
                         ("environment", scope.environments)):
        if choices is not None and meta[key] not in choices:
            return False
    try:
        if meta["valid_from"] and at < instant(meta["valid_from"]):
            return False
        if meta["valid_until"] and at >= instant(meta["valid_until"]):
            return False
        stale = bool(meta["fresh_until"] and at >= instant(meta["fresh_until"]))
        if scope.max_age_days and at - instant(updated) > timedelta(days=scope.max_age_days):
            stale = True
    except (ValueError, OverflowError):
        return False
    meta["is_stale"] = stale
    return scope.include_stale or not stale


def scoped_search(store, scope):
    """Filter before ranking, including for hybrid and vector searches."""
    search = {"fts": store.search, "semantic": store.semantic_search, "hybrid": store.hybrid_search}[scope.mode]
    if not set(Scope.model_fields).intersection(scope.model_fields_set):
        return [asdict(hit) for hit in search(scope.q, source_id=scope.source_id, limit=scope.limit)]
    at = scope.as_of or datetime.now(timezone.utc)
    rows = {}
    by_ref = {}
    hidden = set()
    for row in store.conn.execute(
        "SELECT id,source_id,slug,frontmatter_json,updated_at FROM pages WHERE deleted_at IS NULL"
    ):
        source = row["source_id"]
        if scope.source_id is not None and source != scope.source_id:
            continue
        if scope.source_ids is not None and source not in scope.source_ids:
            continue
        front = json.loads(row["frontmatter_json"] or "{}")
        meta = fields(front)
        if not eligible(meta, row["updated_at"], scope, at):
            continue
        ref = source + ":" + row["slug"]
        rows[row["id"]] = ref
        by_ref[ref] = {**meta, "frontmatter": front}
        if meta["superseded_by"] or meta["status"] == "superseded":
            hidden.add(ref)
    for ref, meta in by_ref.items():
        if meta["status"] != "active":
            continue
        for target in meta["supersedes"]:
            other = by_ref.get(target)
            if other and target != ref and RANK.get(meta["authority"], 0) >= RANK.get(other["authority"], 0):
                hidden.add(target)
    allowed = {i for i, ref in rows.items() if scope.include_superseded or ref not in hidden}
    if not allowed:
        return []
    store.search_scope = allowed
    try:
        matches = search(scope.q, source_id=scope.source_id, limit=scope.limit)
    finally:
        store.search_scope = None
    hits = []
    for match in matches:
        ref = match.source_id + ":" + match.slug
        if ref in by_ref and (scope.include_superseded or ref not in hidden):
            hits.append({**asdict(match), **by_ref[ref], "is_superseded": ref in hidden})
    return hits
