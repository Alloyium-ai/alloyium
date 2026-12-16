"""Optional Agent KAI LangChain tool adapter."""

from __future__ import annotations

import hashlib
import json
import os
import re
from typing import Any
from urllib.parse import quote

import requests


_SHA256_RE = re.compile(r"^(?:sha256[:=])?([a-fA-F0-9]{64})$")


def _client(base_url: str | None = None, token: str | None = None) -> tuple[str, dict[str, str]]:
    url = (base_url or os.getenv("BRAIN_NOTEPAD_URL") or "http://127.0.0.1:8787").rstrip("/")
    api_token = token or os.getenv("BRAIN_API_TOKEN")
    headers = {"Authorization": f"Bearer {api_token}"} if api_token else {}
    return url, headers


def _request_json(
    method: str,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
) -> Any:
    base_url, headers = _client()
    try:
        response = requests.request(
            method,
            f"{base_url}{path}",
            params=params,
            json=json_body,
            headers=headers,
            timeout=20,
        )
        response.raise_for_status()
        return response.json()
    except Exception as exc:  # noqa: BLE001 - tool response should be JSON, not an exception
        return {"success": False, "error": str(exc)}


def _request(method: str, path: str, *, params: dict[str, Any] | None = None, json_body: dict[str, Any] | None = None) -> str:
    return json.dumps(_request_json(method, path, params=params, json_body=json_body), ensure_ascii=False)


def _raw_request(method: str, path: str, *, params: dict[str, Any] | None = None) -> str:
    base_url, headers = _client()
    try:
        response = requests.request(
            method,
            f"{base_url}{path}",
            params=params,
            headers=headers,
            timeout=20,
        )
        response.raise_for_status()
        return response.text
    except Exception as exc:  # noqa: BLE001 - tool response should be text, not an exception
        return json.dumps({"success": False, "error": str(exc)})


def _page_path(prefix: str, source_id: str, slug: str) -> str:
    return f"{prefix}/{quote(source_id, safe='')}/{'/'.join(quote(part, safe='') for part in slug.split('/'))}"


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _normalize_sha256(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if text.startswith("W/"):
        text = text[2:].strip()
    match = _SHA256_RE.fullmatch(text.strip('"'))
    if not match:
        return None
    return match.group(1).lower()


def _sha256_from_digest_dict(value: Any, path: str) -> tuple[str, str] | None:
    if not isinstance(value, dict):
        return None
    algorithm = value.get("algorithm") or value.get("alg")
    if isinstance(algorithm, str) and algorithm.lower() not in {"sha256", "sha-256"}:
        return None
    for key in ("sha256", "value", "hex", "hash", "digest"):
        normalized = _normalize_sha256(value.get(key))
        if normalized:
            return normalized, f"{path}.{key}"
    return None


def _extract_server_sha256(payload: dict[str, Any]) -> tuple[str, str] | None:
    for scope_name, scope in (("", payload), ("page", payload.get("page"))):
        if not isinstance(scope, dict):
            continue
        prefix = f"{scope_name}." if scope_name else ""
        for key in ("body_sha256", "page_sha256", "content_sha256", "sha256", "digest_sha256", "body_etag", "etag"):
            normalized = _normalize_sha256(scope.get(key))
            if normalized:
                return normalized, f"{prefix}{key}"
        normalized = _normalize_sha256(scope.get("digest"))
        if normalized:
            return normalized, f"{prefix}digest"
        digest = _sha256_from_digest_dict(scope.get("digest"), f"{prefix}digest")
        if digest:
            return digest
    return None


def _add_write_verification(payload: Any, body: str) -> Any:
    if not isinstance(payload, dict):
        return payload

    local_sha256 = _sha256_text(body)
    server_digest = _extract_server_sha256(payload)
    source = None
    server_sha256 = None
    used_fallback = False

    if server_digest:
        server_sha256, source = server_digest
    else:
        page = payload.get("page")
        if isinstance(page, dict) and isinstance(page.get("body"), str):
            server_sha256 = _sha256_text(page["body"])
            source = "page.body"
            used_fallback = True

    verified = None if server_sha256 is None else server_sha256 == local_sha256
    payload["client_verification"] = {
        "algorithm": "sha256",
        "local_body_sha256": local_sha256,
        "server_body_sha256": server_sha256,
        "server_digest_field": source,
        "verified": verified,
        "fallback": "response_page_body" if used_fallback else None,
    }
    return payload


def brain_search(query: str, source_id: str = "default", limit: int = 8, mode: str = "hybrid") -> str:
    """Search the brain for pages relevant to a query."""

    return _request("GET", "/api/search", params={"q": query, "source_id": source_id, "limit": limit, "mode": mode})


def brain_list_pages(
    source_id: str = "default",
    page_type: str = "",
    sort_by: str = "updated_at",
    order: str = "desc",
    limit: int = 25,
) -> str:
    """List brain pages by update time, entry time, title, or slug."""

    params: dict[str, Any] = {
        "source_id": source_id,
        "sort_by": sort_by,
        "order": order,
        "limit": limit,
    }
    if page_type:
        params["type"] = page_type
    return _request("GET", "/api/pages", params=params)


def brain_get_page(slug: str, source_id: str = "default") -> str:
    """Read one page by source and slug."""

    return _request("GET", _page_path("/api/pages", source_id, slug))


def brain_get_markdown(slug: str, source_id: str = "default") -> str:
    """Read one page as raw markdown from filesystem-backed storage."""

    return _raw_request("GET", _page_path("/md", source_id, slug))


def brain_upsert_page(
    slug: str,
    body: str,
    source_id: str = "default",
    title: str = "",
    type: str = "note",
) -> str:
    """Create or update a brain page, reconcile graph links, and report digest verification."""

    payload = {
        "source_id": source_id,
        "slug": slug,
        "title": title or None,
        "type": type or None,
        "body": body,
        "auto_link": True,
    }
    result = _request_json("POST", "/api/pages", json_body=payload)
    return json.dumps(_add_write_verification(result, body), ensure_ascii=False)


def brain_graph(
    slug: str,
    source_id: str = "default",
    depth: int = 2,
    direction: str = "out",
    link_type: str = "",
) -> str:
    """Traverse graph edges around a page."""

    params: dict[str, Any] = {"depth": depth, "direction": direction}
    if link_type:
        params["link_type"] = link_type
    return _request("GET", _page_path("/api/graph", source_id, slug), params=params)


def create_brain_tools():
    """Return Agent KAI/LangChain StructuredTools.

    Import is intentionally local so the brain service itself does not require
    LangChain unless this adapter is used inside Agent KAI.
    """

    from langchain_core.tools import StructuredTool

    return [
        StructuredTool.from_function(
            func=brain_search,
            name="brain_search",
            description="Search the long-term memory brain. Inputs: query, source_id='default', limit=8, mode='hybrid|semantic|fts'.",
        ),
        StructuredTool.from_function(
            func=brain_list_pages,
            name="brain_list_pages",
            description=(
                "List memory pages. Inputs: source_id='default', page_type='', "
                "sort_by='updated_at|created_at|title|slug', order='desc|asc', limit=25."
            ),
        ),
        StructuredTool.from_function(
            func=brain_get_page,
            name="brain_get_page",
            description="Read a memory brain page. Inputs: slug, source_id='default'.",
        ),
        StructuredTool.from_function(
            func=brain_get_markdown,
            name="brain_get_markdown",
            description="Read a memory brain page as raw markdown from disk-backed storage. Inputs: slug, source_id='default'.",
        ),
        StructuredTool.from_function(
            func=brain_upsert_page,
            name="brain_upsert_page",
            description=(
                "Create or update a memory brain page and return client_verification "
                "with local/server sha256 status. Inputs: slug, body, source_id='default', title='', type='note'."
            ),
        ),
        StructuredTool.from_function(
            func=brain_graph,
            name="brain_graph",
            description="Traverse the memory brain graph. Inputs: slug, source_id='default', depth=2, direction='out', link_type=''.",
        ),
    ]
