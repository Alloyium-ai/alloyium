"""Pure markdown/frontmatter extraction helpers.

This module provides graph extraction helpers for wikilinks, markdown links,
frontmatter relationship mapping, and stable slug normalization. It
intentionally has no database dependency.
"""

from __future__ import annotations

import re
from typing import Any

try:
    import yaml
except Exception:  # pragma: no cover - dependency is optional for core parsing
    yaml = None


CODE_FENCE_RE = re.compile(r"```.*?```", re.DOTALL)
INLINE_CODE_RE = re.compile(r"`[^`\n]+`")
WIKILINK_RE = re.compile(
    r"\[\[(?:(?P<source>[a-z0-9][a-z0-9_-]{0,63}):)?(?P<slug>[A-Za-z0-9_./-]+)(?:#[^\]|]+)?(?:\|(?P<label>[^\]]+))?\]\]"
)
MARKDOWN_LINK_RE = re.compile(r"\[([^\]]+)\]\(([^)\s]+)\)")
SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*(?:/[a-z0-9][a-z0-9_-]*)+$")
FRONTMATTER_RE = re.compile(r"\A---\s*\n(.*?)\n---\s*(?:\n|\Z)", re.DOTALL)


def slugify(value: str) -> str:
    """Turn a display label into a conservative slug segment."""

    text = value.strip().lower()
    text = re.sub(r"['\u2019]", "", text)
    text = re.sub(r"[^a-z0-9]+", "-", text)
    return text.strip("-") or "untitled"


def normalize_slug(value: str) -> str | None:
    """Normalize a candidate path-like link into a brain slug."""

    raw = value.strip()
    if not raw:
        return None
    if re.match(r"^[a-z][a-z0-9+.-]*://", raw, re.I):
        return None
    raw = raw.split("#", 1)[0].strip()
    raw = raw.split("?", 1)[0].strip()
    while raw.startswith("../"):
        raw = raw[3:]
    raw = raw.removeprefix("./")
    if raw.endswith(".md"):
        raw = raw[:-3]
    raw = raw.strip("/")
    raw = raw.lower()
    raw = re.sub(r"/+", "/", raw)
    if not SLUG_RE.fullmatch(raw):
        return None
    return raw


def strip_code(content: str) -> str:
    """Replace code spans/blocks with whitespace so examples do not become links."""

    without_fences = CODE_FENCE_RE.sub(lambda m: " " * len(m.group(0)), content)
    return INLINE_CODE_RE.sub(lambda m: " " * len(m.group(0)), without_fences)


def extract_markdown_refs(body: str, source_id: str) -> list[dict[str, str]]:
    """Extract explicit markdown graph references.

    Returns dictionaries instead of LinkCandidate because frontmatter references
    need DB-backed slug resolution. The store turns these into candidates.
    """

    text = strip_code(body)
    refs: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()

    for match in WIKILINK_RE.finditer(text):
        slug = normalize_slug(match.group("slug"))
        if not slug:
            continue
        target_source = match.group("source") or source_id
        key = (target_source, slug)
        if key in seen:
            continue
        seen.add(key)
        refs.append(
            {
                "source_id": target_source,
                "slug": slug,
                "label": match.group("label") or slug.rsplit("/", 1)[-1],
            }
        )

    for match in MARKDOWN_LINK_RE.finditer(text):
        slug = normalize_slug(match.group(2))
        if not slug:
            continue
        key = (source_id, slug)
        if key in seen:
            continue
        seen.add(key)
        refs.append({"source_id": source_id, "slug": slug, "label": match.group(1)})

    return refs


def split_frontmatter(body: str) -> tuple[dict[str, Any], str]:
    """Return parsed YAML frontmatter and markdown body without the header."""

    match = FRONTMATTER_RE.match(body)
    if not match:
        return {}, body
    raw = match.group(1)
    rest = body[match.end() :]
    if yaml is not None:
        try:
            parsed = yaml.safe_load(raw) or {}
        except yaml.YAMLError:
            parsed = None
        if isinstance(parsed, dict):
            return dict(parsed), rest
    parsed: dict[str, Any] = {}
    for line in raw.splitlines():
        if ":" not in line:
            continue
        key, _, value = line.partition(":")
        parsed[key.strip()] = value.strip().strip("'\"")
    return parsed, rest


def infer_title(slug: str, body: str, frontmatter: dict[str, Any] | None = None) -> str:
    """Infer a readable title from frontmatter, H1, or slug."""

    frontmatter = frontmatter or {}
    title = frontmatter.get("title")
    if isinstance(title, str) and title.strip():
        return title.strip()
    for line in body.splitlines():
        if line.startswith("# "):
            return line[2:].strip()
    return slug.rsplit("/", 1)[-1].replace("-", " ").title()


def coerce_frontmatter_values(value: Any) -> list[str]:
    """Flatten common frontmatter value shapes into labels/slugs."""

    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        for key in ("slug", "name", "title"):
            item = value.get(key)
            if isinstance(item, str) and item.strip():
                return [item]
        return []
    if isinstance(value, list):
        out: list[str] = []
        for item in value:
            out.extend(coerce_frontmatter_values(item))
        return out
    return []


FRONTMATTER_LINK_MAP: tuple[dict[str, Any], ...] = (
    {
        "fields": ("company", "companies"),
        "page_type": "person",
        "link_type": "works_at",
        "direction": "out",
        "hints": ("companies",),
    },
    {
        "fields": ("founded",),
        "page_type": "person",
        "link_type": "founded",
        "direction": "out",
        "hints": ("companies",),
    },
    {
        "fields": ("key_people",),
        "page_type": "company",
        "link_type": "works_at",
        "direction": "in",
        "hints": ("people",),
    },
    {
        "fields": ("investors",),
        "page_type": None,
        "link_type": "invested_in",
        "direction": "in",
        "hints": ("companies", "funds", "people"),
    },
    {
        "fields": ("attendees",),
        "page_type": "meeting",
        "link_type": "attended",
        "direction": "in",
        "hints": ("people",),
    },
    {
        "fields": ("related", "see_also"),
        "page_type": None,
        "link_type": "related_to",
        "direction": "out",
        "hints": (),
    },
)
