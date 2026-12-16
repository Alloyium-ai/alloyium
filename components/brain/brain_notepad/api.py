"""FastAPI app for humans and agents.

The API is intentionally small and explicit:

* humans use the root HTML UI;
* agents use JSON endpoints under ``/api``;
* FastAPI publishes interactive Swagger UI at ``/docs`` and OpenAPI JSON at
  ``/openapi.json``.
"""

from __future__ import annotations

from threading import RLock
from . import agent_contract as contract
from .extract import normalize_slug

import hashlib
import logging
import os
import re
import time
from contextlib import suppress
from dataclasses import asdict
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, status
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from brain_notepad.embeddings import embedding_backend_info
from brain_notepad.store import BrainStore


DEFAULT_DB_PATH = Path(os.getenv("BRAIN_NOTEPAD_DB", "brain-notepad.sqlite3"))
STATIC_DIR = Path(__file__).resolve().parent / "static"
DOCS_DIR = Path(__file__).resolve().parent.parent / "docs"
LICENSE_PATHS = (
    Path(__file__).resolve().parent / "LICENSE",
    Path(__file__).resolve().parent.parent / "LICENSE",
)
DEFAULT_LOG_PATH = Path(os.getenv("BRAIN_NOTEPAD_LOG", "/tmp/agent-brain-notepad-app.log"))
SHA256_ETAG_RE = re.compile(r'^(?:W/\s*)?"?(?:sha256[:=])?([a-fA-F0-9]{64})"?$')


def configure_logger(log_path: str | Path = DEFAULT_LOG_PATH) -> logging.Logger:
    """Configure and return the application logger.

    Uvicorn logs request lines and uncaught tracebacks, but agents need a
    stable log with request ids and compact error records. This logger writes
    to ``BRAIN_NOTEPAD_LOG`` or ``/tmp/agent-brain-notepad-app.log``.
    """

    logger = logging.getLogger("brain_notepad")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    existing = [
        handler
        for handler in logger.handlers
        if isinstance(handler, logging.FileHandler) and Path(handler.baseFilename) == path
    ]
    if not existing:
        handler = logging.FileHandler(path, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        logger.addHandler(handler)
    return logger


class SourceIn(BaseModel):
    """Request body for creating or updating a content source."""

    id: str = Field(description="Stable source identifier, for example 'default' or 'agent-kai'.")
    name: str | None = Field(default=None, description="Human-readable source name. Defaults to id.")
    local_path: str | None = Field(default=None, description="Optional local path this source represents.")
    federated: bool = Field(default=True, description="Whether the source should be included in cross-source defaults.")


class PageIn(contract.Attributes):
    """Request body for creating or updating a brain page."""

    slug: str = Field(description="Namespace-qualified slug such as 'notes/idea' or 'people/alice'.")
    body: str = Field(description="Markdown body. YAML frontmatter may be embedded at the top.")
    source_id: str = Field(default="default", description="Source namespace that owns this page.")
    title: str | None = Field(default=None, description="Optional title. Inferred from frontmatter, H1, or slug when omitted.")
    type: str | None = Field(default=None, description="Page type such as note, project, person, company, or meeting.")
    frontmatter: dict[str, Any] | None = Field(default=None, description="Optional structured frontmatter merged over embedded YAML.")
    auto_link: bool = Field(default=True, description="When true, reconcile derived graph links after saving.")


class LinkIn(BaseModel):
    """Request body for adding a manual graph edge."""

    from_source_id: str = Field(default="default", description="Source id for the origin page.")
    from_slug: str = Field(description="Slug for the origin page.")
    to_source_id: str = Field(default="default", description="Source id for the target page.")
    to_slug: str = Field(description="Slug for the target page.")
    link_type: str = Field(default="related_to", description="Typed edge label, for example mentions, works_at, attended.")
    context: str = Field(default="", description="Optional short context stored on the edge.")


class SearchEnvelope(contract.Scope):
    """Request body for JSON POST search calls."""

    q: str = Field(min_length=1, description="Search query.")
    source_id: str | None = Field(default=None, description="Optional source filter.")
    limit: int = Field(default=10, ge=1, le=50, description="Maximum result count.")
    mode: Literal["fts", "semantic", "hybrid"] = Field(
        default="fts",
        description="Retrieval mode: full-text, embedding similarity, or merged hybrid.",
    )


def _store_from_app(request: Request) -> BrainStore:
    """Return the application-scoped store instance for a request."""

    return request.app.state.store


def _auth_dependency(
    authorization: str | None = Header(default=None),
    x_api_key: str | None = Header(default=None),
) -> None:
    """Validate optional bearer/API-key auth for agent-facing endpoints."""

    expected = os.getenv("BRAIN_API_TOKEN")
    if not expected:
        return
    bearer = None
    if authorization and authorization.lower().startswith("bearer "):
        bearer = authorization.split(" ", 1)[1].strip()
    if bearer == expected or x_api_key == expected:
        return
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="invalid API token")


def _body_digest_metadata(body: str) -> dict[str, Any]:
    """Return stable verification metadata for a page markdown body."""

    body_bytes = body.encode("utf-8")
    body_sha256 = hashlib.sha256(body_bytes).hexdigest()
    return {
        "body_sha256": body_sha256,
        "body_etag": f'"sha256:{body_sha256}"',
        "body_bytes": len(body_bytes),
    }


def _body_digest_headers(metadata: dict[str, Any]) -> dict[str, str]:
    """Return HTTP headers carrying page body verification metadata."""

    return {
        "ETag": str(metadata["body_etag"]),
        "X-Body-SHA256": str(metadata["body_sha256"]),
        "X-Body-Bytes": str(metadata["body_bytes"]),
        "X-Brain-Body-SHA256": str(metadata["body_sha256"]),
        "X-Brain-Body-Bytes": str(metadata["body_bytes"]),
    }


def _page_digest_metadata(payload: dict[str, Any]) -> dict[str, Any]:
    """Return page digest metadata, preferring persisted values when present."""

    body_sha256 = str(payload.get("body_sha256") or "")
    body_etag = str(payload.get("body_etag") or "")
    body_bytes = int(payload.get("body_bytes") or 0)
    if body_sha256 and body_etag and body_bytes:
        return {
            "body_sha256": body_sha256,
            "body_etag": body_etag,
            "body_bytes": body_bytes,
        }
    return _body_digest_metadata(str(payload["body"]))


def _page_payload(page: Any, *, include_body: bool = True) -> dict[str, Any]:
    """Serialize a page record with verification metadata."""

    payload = asdict(page)
    metadata = _page_digest_metadata(payload)
    payload.update(metadata)
    payload.update(contract.fields(page.frontmatter))
    if not include_body:
        payload.pop("body", None)
    return payload


def _normalize_sha256_etag(value: str | None) -> str | None:
    """Extract a lowercase sha256 digest from an HTTP ETag-style value."""

    if value is None:
        return None
    match = SHA256_ETAG_RE.fullmatch(value.strip())
    return match.group(1).lower() if match else None


def _precondition_failed(detail: str, page: Any | None = None) -> JSONResponse:
    """Return a bodyless-conflict response with current digest metadata when available."""

    content: dict[str, Any] = {"error": "precondition_failed", "detail": detail}
    if page is not None:
        content.update(_page_payload(page, include_body=False))
    return JSONResponse(status_code=status.HTTP_412_PRECONDITION_FAILED, content=content)


def create_app(
    db_path: str | Path = DEFAULT_DB_PATH,
    *,
    content_root: str | Path | None = None,
) -> FastAPI:
    """Build a FastAPI application bound to a SQLite brain database."""

    # One SQLite connection and Markdown tree per service process.
    # Keep precondition checks and persistence in the same critical section.
    store_lock = RLock()
    logger = configure_logger()
    app = FastAPI(
        title="Agent Brain Notepad",
        version="0.1.0",
        description=(
            "Local memory brain for humans and agents. Pages are source-scoped "
            "markdown nodes. Links are typed graph edges derived from markdown, "
            "frontmatter, or explicit manual API calls."
        ),
        openapi_tags=[
            {"name": "ui", "description": "Human operator interface."},
            {"name": "health", "description": "Service health and readiness."},
            {"name": "sources", "description": "Source namespaces inside the brain."},
            {"name": "pages", "description": "Markdown memory pages."},
            {"name": "markdown", "description": "Raw markdown file reads."},
            {"name": "search", "description": "Full-text retrieval over pages."},
            {"name": "embeddings", "description": "Embedding index maintenance."},
            {"name": "graph", "description": "Typed link graph reads and writes."},
        ],
    )
    if content_root is None:
        content_root = os.getenv("BRAIN_NOTEPAD_CONTENT_ROOT") or None
    app.state.store = BrainStore(db_path, content_root=content_root)
    app.state.logger = logger

    _embedding_info = embedding_backend_info()
    if _embedding_info["degraded"]:
        logger.warning(
            "embedding backend DEGRADED (hash) — semantic recall will be poor; "
            "set BRAIN_EMBEDDING_BASE_URL to the embedding service"
        )
    else:
        logger.info(
            "embedding backend=%s model=%s service=%s",
            _embedding_info["backend"],
            _embedding_info["model"],
            _embedding_info["service"],
        )

    @app.middleware("http")
    async def request_logger(request: Request, call_next):
        """Log every request and convert unexpected exceptions to JSON."""

        request_id = request.headers.get("x-request-id") or uuid4().hex[:12]
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception as exc:  # noqa: BLE001 - global API boundary
            duration_ms = (time.perf_counter() - started) * 1000
            logger.exception(
                "request_id=%s status=500 method=%s path=%s client=%s duration_ms=%.1f error=%s",
                request_id,
                request.method,
                request.url.path,
                request.client.host if request.client else "-",
                duration_ms,
                exc,
            )
            return JSONResponse(
                status_code=500,
                content={
                    "error": "internal_server_error",
                    "message": "unexpected server error",
                    "request_id": request_id,
                },
                headers={"X-Request-ID": request_id},
            )
        duration_ms = (time.perf_counter() - started) * 1000
        response.headers["X-Request-ID"] = request_id
        level = logging.WARNING if response.status_code >= 400 else logging.INFO
        with suppress(Exception):
            logger.log(
                level,
                "request_id=%s status=%s method=%s path=%s client=%s duration_ms=%.1f",
                request_id,
                response.status_code,
                request.method,
                request.url.path,
                request.client.host if request.client else "-",
                duration_ms,
            )
        return response

    @app.get("/", response_class=HTMLResponse, include_in_schema=False, tags=["ui"])
    def index() -> HTMLResponse:
        """Return the single-page operator UI."""

        html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
        return HTMLResponse(html)

    @app.get("/license", response_class=PlainTextResponse, tags=["ui"], summary="Read project license")
    @app.get("/LICENSE", response_class=PlainTextResponse, include_in_schema=False)
    def license_text() -> PlainTextResponse:
        """Return the AGPL license text shipped with the service."""

        for path in LICENSE_PATHS:
            if path.exists():
                return PlainTextResponse(path.read_text(encoding="utf-8"), media_type="text/plain")
        raise HTTPException(status_code=404, detail="license file not found")

    @app.get("/agent-operating-guide.md", response_class=PlainTextResponse, tags=["ui"], summary="Read agent operating guide")
    @app.get("/api/agent-operating-guide.md", response_class=PlainTextResponse, tags=["ui"], summary="Read agent operating guide")
    def agent_operating_guide() -> PlainTextResponse:
        """Return the shareable markdown operating guide for agents."""

        guide = (DOCS_DIR / "AGENT_OPERATING_GUIDE.md").read_text(encoding="utf-8")
        return PlainTextResponse(guide, media_type="text/markdown")

    @app.get("/md/{source_id}/{slug:path}", response_class=PlainTextResponse, tags=["markdown"], summary="Read raw markdown")
    def raw_markdown(
        source_id: str,
        slug: str,
        _: None = Depends(_auth_dependency),
        store: BrainStore = Depends(_store_from_app),
    ) -> PlainTextResponse:
        """Return the raw markdown file for one source-scoped page."""

        with store_lock:
            try:
                markdown = store.read_markdown_file(source_id, slug)
            except (FileNotFoundError, ValueError) as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            return PlainTextResponse(
                markdown,
                media_type="text/markdown",
                headers=_body_digest_headers(_body_digest_metadata(markdown)),
            )

    @app.get("/api/health", tags=["health"], summary="Check API health")
    def health(store: BrainStore = Depends(_store_from_app)) -> dict[str, Any]:
        """Return basic service health, source count, and embedding backend."""

        with store_lock:
            return {"ok": True, "sources": len(store.list_sources()), "embedding": embedding_backend_info()}

    @app.get("/api/sources", dependencies=[Depends(_auth_dependency)], tags=["sources"], summary="List sources")
    def list_sources(store: BrainStore = Depends(_store_from_app)) -> list[dict[str, Any]]:
        """List source namespaces configured in the brain."""

        with store_lock:
            return store.list_sources()

    @app.post("/api/sources", dependencies=[Depends(_auth_dependency)], tags=["sources"], summary="Create or update a source")
    def upsert_source(payload: SourceIn, store: BrainStore = Depends(_store_from_app)) -> dict[str, Any]:
        """Create a source namespace or update its display metadata."""

        with store_lock:
            store.ensure_source(
                payload.id,
                name=payload.name,
                local_path=payload.local_path,
                federated=payload.federated,
            )
            return {"ok": True}

    @app.post("/api/sources/{source_id}/sync", dependencies=[Depends(_auth_dependency)], tags=["sources"], summary="Sync source from markdown files")
    def sync_source(source_id: str, store: BrainStore = Depends(_store_from_app)) -> dict[str, Any]:
        """Re-index all raw markdown files for one source directory."""

        with store_lock:
            return {"source_id": source_id, **store.sync_source_from_disk(source_id)}

    @app.post("/api/sync", dependencies=[Depends(_auth_dependency)], tags=["sources"], summary="Sync all markdown files")
    def sync_all_sources(store: BrainStore = Depends(_store_from_app)) -> dict[str, Any]:
        """Re-index raw markdown files for every known source directory."""

        with store_lock:
            return {"sources": store.sync_all_sources_from_disk()}

    @app.get("/api/pages", dependencies=[Depends(_auth_dependency)], tags=["pages"], summary="List pages")
    def list_pages(
        source_id: str | None = Query(default=None, description="Optional source filter."),
        page_type: str | None = Query(default=None, alias="type", description="Optional page type filter, for example brief."),
        limit: int = Query(default=100, ge=1, le=500, description="Maximum page count."),
        offset: int = Query(default=0, ge=0, description="Pagination offset."),
        sort_by: Literal["updated_at", "created_at", "title", "slug"] = Query(
            default="updated_at",
            description="Field used for ordering the page list.",
        ),
        order: Literal["asc", "desc"] = Query(default="desc", description="Sort direction."),
        include_body: bool = Query(default=True, description="Include markdown bodies in returned page records."),
        store: BrainStore = Depends(_store_from_app),
    ) -> list[dict[str, Any]]:
        """Return pages ordered by update time, entry time, title, or slug."""

        with store_lock:
            return [
                _page_payload(page, include_body=include_body)
                for page in store.list_pages(
                    source_id=source_id,
                    page_type=page_type,
                    limit=limit,
                    offset=offset,
                    sort_by=sort_by,
                    order=order,
                )
            ]

    @app.post("/api/pages", dependencies=[Depends(_auth_dependency)], tags=["pages"], summary="Create or update a page")
    def upsert_page(
        payload: PageIn,
        include_body: bool = Query(default=True, description="Include the markdown body in the returned page record."),
        if_match: str | None = Header(default=None, alias="If-Match"),
        if_none_match: str | None = Header(default=None, alias="If-None-Match"),
        store: BrainStore = Depends(_store_from_app),
    ) -> Any:
        """Save a markdown page and optionally reconcile its derived graph links."""

        with store_lock:
            slug = normalize_slug(payload.slug)
            if not slug:
                raise HTTPException(status_code=400, detail="invalid slug")
            payload = payload.model_copy(update={"slug": slug})
            current_page = None
            try:
                current_page = store.get_page(payload.source_id, payload.slug)
            except KeyError:
                current_page = None

            if if_none_match and if_none_match.strip() == "*" and current_page is not None:
                return _precondition_failed("page already exists", current_page)

            expected_sha = _normalize_sha256_etag(if_match)
            if if_match and expected_sha is None:
                return _precondition_failed("invalid If-Match sha256 etag", current_page)
            if expected_sha and current_page is None:
                return _precondition_failed("page does not exist")
            if expected_sha and current_page and current_page.body_sha256 != expected_sha:
                return _precondition_failed("current body_sha256 does not match If-Match", current_page)

            try:
                result = store.upsert_page(**contract.page_input(payload, current_page))
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            page = _page_payload(result.page, include_body=include_body)
            return {
                "body_sha256": page["body_sha256"],
                "body_etag": page["body_etag"],
                "body_bytes": page["body_bytes"],
                "page": page,
                "links_created": result.links_created,
                "links_removed": result.links_removed,
                "unresolved": result.unresolved,
            }

    @app.get(
        "/api/pages/{source_id}/{slug:path}/metadata",
        dependencies=[Depends(_auth_dependency)],
        tags=["pages"],
        summary="Read page metadata",
    )
    def get_page_metadata(source_id: str, slug: str, store: BrainStore = Depends(_store_from_app)) -> dict[str, Any]:
        """Read one source-scoped page's metadata and body verification fields."""

        with store_lock:
            try:
                return _page_payload(store.get_page(source_id, slug), include_body=False)
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.head(
        "/api/pages/{source_id}/{slug:path}",
        dependencies=[Depends(_auth_dependency)],
        tags=["pages"],
        summary="Read page body verification headers",
    )
    def head_page(source_id: str, slug: str, store: BrainStore = Depends(_store_from_app)) -> Response:
        """Return body verification headers for one source-scoped page."""

        with store_lock:
            try:
                page = store.get_page(source_id, slug)
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            headers = _body_digest_headers(_page_digest_metadata(asdict(page)))
            headers["X-Brain-Updated-At"] = page.updated_at
            return Response(headers=headers)

    @app.get("/api/pages/{source_id}/{slug:path}", dependencies=[Depends(_auth_dependency)], tags=["pages"], summary="Read a page")
    def get_page(
        source_id: str,
        slug: str,
        include_body: bool = Query(default=True, description="Include the markdown body in the returned page record."),
        store: BrainStore = Depends(_store_from_app),
    ) -> dict[str, Any]:
        """Read one source-scoped page by ``source_id`` and ``slug``."""

        with store_lock:
            try:
                return _page_payload(store.get_page(source_id, slug), include_body=include_body)
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/api/search", dependencies=[Depends(_auth_dependency)], tags=["search"], summary="Search pages")
    def search(
        q: str = Query(min_length=1, description="Search query."),
        source_id: str | None = Query(default=None, description="Optional source filter."),
        limit: int = Query(default=10, ge=1, le=50, description="Maximum result count."),
        mode: Literal["fts", "semantic", "hybrid"] = Query(default="fts", description="Retrieval mode."),
        store: BrainStore = Depends(_store_from_app),
    ) -> list[dict[str, Any]]:
        """Search pages using full text, embedding similarity, or hybrid ranking."""

        with store_lock:
            if mode == "semantic":
                results = store.semantic_search(q, source_id=source_id, limit=limit)
            elif mode == "hybrid":
                results = store.hybrid_search(q, source_id=source_id, limit=limit)
            else:
                results = store.search(q, source_id=source_id, limit=limit)
            return [asdict(result) for result in results]

    @app.post("/api/search", dependencies=[Depends(_auth_dependency)], tags=["search"], summary="Search pages with JSON body")
    def search_post(payload: SearchEnvelope, store: BrainStore = Depends(_store_from_app)) -> list[dict[str, Any]]:
        """Search pages using a JSON request body for agent tool clients."""

        with store_lock:
            return contract.scoped_search(store, payload)

    @app.post("/api/embeddings/rebuild", dependencies=[Depends(_auth_dependency)], tags=["embeddings"], summary="Rebuild embeddings")
    def rebuild_embeddings(
        source_id: str | None = Query(default=None, description="Optional source filter."),
        force: bool = Query(default=False, description="Re-embed every page, not just stale/mismatched ones."),
        store: BrainStore = Depends(_store_from_app),
    ) -> dict[str, Any]:
        """Refresh missing, stale, or model-mismatched page embeddings."""

        with store_lock:
            return {
                "source_id": source_id,
                "force": force,
                "refreshed": store.ensure_embeddings(source_id=source_id, force=force),
            }

    @app.post("/api/links", dependencies=[Depends(_auth_dependency)], tags=["graph"], summary="Add a manual graph edge")
    def add_link(payload: LinkIn, store: BrainStore = Depends(_store_from_app)) -> dict[str, Any]:
        """Add or update a manual typed graph edge between two existing pages."""

        with store_lock:
            try:
                store.add_manual_link(**payload.model_dump())
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            return {"ok": True}

    @app.get("/api/pages/{source_id}/{slug:path}/links", dependencies=[Depends(_auth_dependency)], tags=["graph"], summary="List outgoing links")
    def links(source_id: str, slug: str, store: BrainStore = Depends(_store_from_app)) -> list[dict[str, Any]]:
        """List outgoing graph edges from one page."""

        with store_lock:
            return [asdict(link) for link in store.list_links(source_id, slug)]

    @app.get("/api/pages/{source_id}/{slug:path}/backlinks", dependencies=[Depends(_auth_dependency)], tags=["graph"], summary="List backlinks")
    def backlinks(source_id: str, slug: str, store: BrainStore = Depends(_store_from_app)) -> list[dict[str, Any]]:
        """List incoming graph edges into one page."""

        with store_lock:
            return [asdict(link) for link in store.list_links(source_id, slug, incoming=True)]

    @app.get("/api/graph/{source_id}/{slug:path}", dependencies=[Depends(_auth_dependency)], tags=["graph"], summary="Traverse graph")
    def graph(
        source_id: str,
        slug: str,
        depth: int = Query(default=2, ge=1, le=10, description="Traversal depth in hops."),
        direction: Literal["in", "out", "both"] = Query(default="out", description="Traversal direction."),
        link_type: str | None = Query(default=None, description="Optional typed-edge filter."),
        include_foreign: bool = Query(default=False, description="Include edges crossing into other source ids."),
        store: BrainStore = Depends(_store_from_app),
    ) -> list[dict[str, Any]]:
        """Breadth-first traversal around a page in the typed link graph."""

        with store_lock:
            try:
                edges = store.traverse_graph(
                    source_id,
                    slug,
                    depth=depth,
                    direction=direction,
                    link_type=link_type,
                    include_foreign=include_foreign,
                )
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            return [asdict(edge) for edge in edges]

    return app


def __getattr__(name: str) -> FastAPI:
    """Keep the ASGI entry point lazy so importing the factory opens no default store."""
    if name != "app":
        raise AttributeError(name)
    application = create_app()
    globals()["app"] = application
    return application
