"""
Alloyium Vault API - FastAPI service wrapping pykeepass.

Central vault service providing:
- GET/PUT/DELETE secret entries
- Field-level access
- Search/list with filters
- Audit logging
- Token-based auth with path-level ACLs
- Backup management
- Token management (create/list/revoke)

Bind: 127.0.0.1:8484 (localhost only)
"""

import logging
import os
import sys
import time
import uuid
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field, field_validator

from vault_auth import ScopeValidationError, TokenAuth, validate_scopes
from vault_engine import VaultEngine, PathValidationError, validate_path
from audit_logger import AuditFailureStore, AuditLogger

# ─── Configuration ──────────────────────────────────────────

DEFAULT_VAULT_HOME = os.path.expanduser(
    os.environ.get("ALLOYIUM_VAULT_HOME", "~/.alloyium/vault")
)
VAULT_DB_PATH = os.environ.get(
    "VAULT_DB_PATH", os.path.join(DEFAULT_VAULT_HOME, "alloyium-vault.kdbx")
)
VAULT_KEYFILE_PATH = os.environ.get(
    "VAULT_KEYFILE_PATH", os.path.join(DEFAULT_VAULT_HOME, ".keyfile")
)
VAULT_TOKEN_CONFIG = os.environ.get(
    "VAULT_TOKEN_CONFIG", os.path.join(DEFAULT_VAULT_HOME, "token-config.json")
)
VAULT_AUDIT_LOG = os.environ.get(
    "VAULT_AUDIT_LOG", os.path.join(DEFAULT_VAULT_HOME, "vault-api.log")
)
VAULT_AUDIT_FAILURE_DB = os.environ.get(
    "VAULT_AUDIT_FAILURE_DB",
    f"{os.path.splitext(VAULT_AUDIT_LOG)[0]}-audit-failures.sqlite3",
)
VAULT_BOOTSTRAP_TOKEN = os.environ.get("VAULT_BOOTSTRAP_TOKEN")

# Weak/default tokens that must not be used
_WEAK_TOKENS = frozenset({
    "change-me-in-production",
    "changeme",
    "password",
    "secret",
    "test",
    "default",
    "",
})


# ─── Rate Limiter ───────────────────────────────────────────

class RateLimiter:
    """Simple in-memory rate limiter using sliding window counters.

    Limits requests per IP address. Designed for a single-worker process.
    """

    def __init__(self, max_requests: int = 60, window_seconds: int = 60) -> None:
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        # IP -> list of timestamps
        self._requests: dict[str, list[float]] = defaultdict(list)
        # Track auth failures separately (stricter limit)
        self._auth_failures: dict[str, list[float]] = defaultdict(list)
        self.max_auth_failures = 10  # 10 failed auths per minute

    def _prune(self, timestamps: list[float], now: float) -> list[float]:
        """Remove timestamps outside the current window."""
        cutoff = now - self.window_seconds
        return [t for t in timestamps if t > cutoff]

    def check(self, ip: str) -> bool:
        """Check if a request from this IP is allowed. Returns True if allowed."""
        now = time.monotonic()
        self._requests[ip] = self._prune(self._requests[ip], now)
        if len(self._requests[ip]) >= self.max_requests:
            return False
        self._requests[ip].append(now)
        return True

    def record_auth_failure(self, ip: str) -> None:
        """Record a failed authentication attempt."""
        now = time.monotonic()
        self._auth_failures[ip] = self._prune(self._auth_failures[ip], now)
        self._auth_failures[ip].append(now)

    def is_auth_blocked(self, ip: str) -> bool:
        """Check if an IP is blocked due to too many auth failures."""
        now = time.monotonic()
        self._auth_failures[ip] = self._prune(self._auth_failures[ip], now)
        return len(self._auth_failures[ip]) >= self.max_auth_failures

# ─── Logging ────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("vault.api")

# ─── Globals ────────────────────────────────────────────────

engine: Optional[VaultEngine] = None
auth: Optional[TokenAuth] = None
audit: Optional[AuditLogger] = None
audit_failures: Optional[AuditFailureStore] = None
rate_limiter: Optional[RateLimiter] = None


# ─── Lifespan ───────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize vault engine, auth, and audit on startup."""
    global engine, auth, audit, audit_failures, rate_limiter

    logger.info("Starting Alloyium Vault API...")

    # Validate bootstrap token
    if not VAULT_BOOTSTRAP_TOKEN:
        logger.error("VAULT_BOOTSTRAP_TOKEN is not set. Refusing to start.")
        raise RuntimeError("VAULT_BOOTSTRAP_TOKEN environment variable must be set")

    if VAULT_BOOTSTRAP_TOKEN in _WEAK_TOKENS:
        logger.error("VAULT_BOOTSTRAP_TOKEN is a known weak value. Refusing to start.")
        raise RuntimeError(
            "VAULT_BOOTSTRAP_TOKEN must not be a weak/default value. "
            "Generate a strong token with: python3 -c 'import secrets; print(secrets.token_hex(32))'"
        )

    if len(VAULT_BOOTSTRAP_TOKEN) < 32:
        logger.error("VAULT_BOOTSTRAP_TOKEN is too short (minimum 32 chars). Refusing to start.")
        raise RuntimeError("VAULT_BOOTSTRAP_TOKEN must be at least 32 characters")

    # Initialize auth
    auth = TokenAuth(VAULT_TOKEN_CONFIG, bootstrap_token=VAULT_BOOTSTRAP_TOKEN)
    logger.info("Auth initialized (%d tokens loaded)", len(auth.list_tokens()))

    # Initialize audit
    audit = AuditLogger(VAULT_AUDIT_LOG)
    logger.info("Audit logger initialized: %s", VAULT_AUDIT_LOG)
    audit_failures = AuditFailureStore(VAULT_AUDIT_FAILURE_DB)
    logger.info("Audit failure fallback initialized: %s", VAULT_AUDIT_FAILURE_DB)

    # Initialize rate limiter (60 req/min general, 10 auth failures/min)
    rate_limiter = RateLimiter(max_requests=60, window_seconds=60)
    logger.info("Rate limiter initialized")

    # Initialize engine
    engine = VaultEngine(VAULT_DB_PATH, VAULT_KEYFILE_PATH)
    await engine.initialize()
    logger.info("Vault engine ready (%d entries)", engine.entry_count)

    yield

    logger.info("Vault API shutting down")


# ─── App ────────────────────────────────────────────────────

app = FastAPI(
    title="Alloyium Vault",
    version="1.1.0",
    docs_url=None,     # Disabled for security - no API docs in production
    redoc_url=None,
    openapi_url=None,
    lifespan=lifespan,
)


@app.exception_handler(RequestValidationError)
async def _validation_exception_handler(request: Request, exc: RequestValidationError):
    """Return HTTP 400 for unsafe token scope values; keep default 422 otherwise."""
    for error in exc.errors():
        message = str(error.get("msg", ""))
        if "Invalid scope" in message:
            detail = message.removeprefix("Value error, ")
            return JSONResponse(status_code=400, content={"detail": detail})
    return await request_validation_exception_handler(request, exc)


# ─── Models ─────────────────────────────────────────────────

class SecretPut(BaseModel):
    """Request body for creating/updating a secret."""
    password: Optional[str] = Field(None, max_length=65536)
    username: Optional[str] = Field(None, max_length=1024)
    url: Optional[str] = Field(None, max_length=2048)
    notes: Optional[str] = Field(None, max_length=65536)
    tags: Optional[list[str]] = Field(None, max_length=50)
    attributes: Optional[dict[str, str]] = Field(None, description="Custom key-value attributes (max 50 keys, 4096 chars/value)")

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, v: Optional[list[str]]) -> Optional[list[str]]:
        """Enforce per-item length limits on tags."""
        if v is None:
            return v
        for tag in v:
            if len(tag) > 128:
                raise ValueError(f"Tag too long (max 128 chars): {tag[:50]}...")
            if not tag.strip():
                raise ValueError("Tags must not be empty or whitespace-only")
        return v

    @field_validator("attributes")
    @classmethod
    def validate_attributes(cls, v: Optional[dict[str, str]]) -> Optional[dict[str, str]]:
        """Enforce size limits on custom attributes."""
        if v is None:
            return v
        if len(v) > 50:
            raise ValueError("Maximum 50 custom attributes allowed")
        for key, value in v.items():
            if len(key) > 256:
                raise ValueError(f"Attribute key too long (max 256 chars): {key[:50]}...")
            if len(value) > 4096:
                raise ValueError(f"Attribute value too long (max 4096 chars) for key: {key}")
        return v


class TokenCreate(BaseModel):
    """Request body for creating a new API token."""
    name: str = Field(..., min_length=1, max_length=128)
    scopes: list[str] = Field(..., min_length=1, max_length=20)
    write: bool = False
    admin: bool = False

    @field_validator("scopes")
    @classmethod
    def validate_token_scopes(cls, v: list[str]) -> list[str]:
        """Reject unsafe token scopes at the request boundary."""
        return validate_scopes(v)


class TokenCreateResponse(BaseModel):
    """Response body for a newly-created API token."""
    name: str
    value: str
    token: str
    scopes: list[str]
    write: bool
    admin: bool
    is_bootstrap: bool
    created_at: str
    warning: str


# ─── Auth Helper ────────────────────────────────────────────

def _authenticate(authorization: Optional[str], request: Optional[Request] = None) -> dict[str, Any]:
    """Extract and validate the bearer token with rate limiting."""
    client_ip = request.client.host if request and request.client else "unknown"

    # Check if IP is blocked due to auth failures
    if rate_limiter and rate_limiter.is_auth_blocked(client_ip):
        raise HTTPException(
            status_code=429,
            detail="Too many failed authentication attempts. Try again later.",
        )

    # Check general rate limit
    if rate_limiter and not rate_limiter.check(client_ip):
        raise HTTPException(
            status_code=429,
            detail="Rate limit exceeded. Maximum 60 requests per minute.",
        )

    if not authorization or not authorization.startswith("Bearer "):
        if rate_limiter:
            rate_limiter.record_auth_failure(client_ip)
        raise HTTPException(status_code=401, detail="Missing or invalid Authorization header")

    token = authorization[7:]  # Strip "Bearer "
    meta = auth.authenticate(token)
    if meta is None:
        if rate_limiter:
            rate_limiter.record_auth_failure(client_ip)
        raise HTTPException(status_code=401, detail="Invalid token")

    return meta


def _authorize(meta: dict[str, Any], path: str, write: bool = False) -> None:
    """Check authorization for the given path."""
    if not auth.authorize(meta, path, write=write):
        raise HTTPException(
            status_code=403,
            detail=f"Token '{meta.get('name')}' not authorized for path: {path}",
        )


def _validate_path(path: str) -> str:
    """Validate and normalize a path, raising HTTPException on failure."""
    try:
        return validate_path(path)
    except PathValidationError as e:
        raise HTTPException(status_code=400, detail=str(e))


def _agent_name(meta: dict[str, Any]) -> str:
    """Get agent name from token metadata."""
    return meta.get("name", "unknown")


def _source_request_id(request: Request) -> str:
    """Return the caller's request id or generate one for fallback audit linkage."""
    return (
        request.headers.get("x-request-id")
        or request.headers.get("x-correlation-id")
        or str(uuid.uuid4())
    )


def _audit_event(
    agent: str,
    action: str,
    path: str,
    status: int,
    **kwargs: Any,
) -> dict[str, Any]:
    """Build the structured audit event attempted against the primary audit sink."""
    event: dict[str, Any] = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "agent": agent,
        "action": action,
        "path": path,
        "status": status,
    }

    for key in ("fields_accessed", "fields_modified", "operation", "ip"):
        value = kwargs.get(key)
        if value:
            event[key] = value

    extra = kwargs.get("extra")
    if extra:
        event.update(extra)

    return event


def _log_committed_audit(
    agent: str,
    action: str,
    path: str,
    status: int,
    source_request_id: Optional[str] = None,
    **kwargs: Any,
) -> bool:
    """Log audit for an operation that has already committed durable state."""
    original_event = _audit_event(agent, action, path, status, **kwargs)
    try:
        audit.log(agent, action, path, status, **kwargs)
        return True
    except Exception as primary_error:
        try:
            if audit_failures is None:
                raise RuntimeError("audit failure fallback is not initialized")
            audit_failures.append(
                original_audit_event=original_event,
                primary_audit_error=str(primary_error),
                source_request_id=source_request_id,
            )
            return True
        except Exception:
            logger.exception(
                "Audit logging failed after committed operation and fallback failed: "
                "action=%s path=%s status=%s primary_error=%s",
                action,
                path,
                status,
                primary_error,
            )
            return False


def _validate_token_scopes_for_api(scopes: list[str]) -> list[str]:
    """Validate token scopes and convert malformed input to HTTP 400."""
    try:
        return validate_scopes(scopes)
    except ScopeValidationError as e:
        raise HTTPException(status_code=400, detail=str(e))


# ─── Health ─────────────────────────────────────────────────

@app.get("/v1/health")
async def health():
    """Health check - returns minimal status without authentication.

    Does NOT leak vault internals (entry count, open state, etc.).
    """
    return {"status": "ok"}


# ─── Secret Read ────────────────────────────────────────────

@app.get("/v1/secrets/")
async def search_secrets(
    request: Request,
    search: Optional[str] = Query(None, max_length=256),
    group: Optional[str] = Query(None, max_length=256),
    tag: Optional[str] = Query(None, max_length=128),
    include_secrets: bool = Query(False),
    authorization: Optional[str] = Header(None),
):
    """Search/list secrets with optional filters."""
    meta = _authenticate(authorization, request)

    results = await engine.search(
        query=search,
        group=group,
        tag=tag,
        include_secrets=include_secrets,
    )

    # Filter results by token authorization
    authorized_results = []
    for entry in results:
        entry_path = entry.get("path", "")
        if auth.authorize(meta, entry_path):
            authorized_results.append(entry)

    audit.log(_agent_name(meta), "search", f"search:{search or '*'}", 200,
              extra={"results_count": len(authorized_results)},
              ip=request.client.host if request.client else None)

    return authorized_results


@app.get("/v1/secrets/{path:path}/field/{field_name}")
async def get_secret_field(
    path: str,
    field_name: str,
    request: Request,
    authorization: Optional[str] = Header(None),
):
    """Get a single field from a secret (returns raw text)."""
    meta = _authenticate(authorization, request)
    path = _validate_path(path)
    _authorize(meta, path)

    value = await engine.get_field(path, field_name)
    if value is None:
        audit.log(_agent_name(meta), "read", path, 404, fields_accessed=[field_name],
                  ip=request.client.host if request.client else None)
        raise HTTPException(status_code=404, detail=f"Entry or field not found: {path}/{field_name}")

    audit.log(_agent_name(meta), "read", path, 200, fields_accessed=[field_name],
              ip=request.client.host if request.client else None)

    return PlainTextResponse(value)


@app.get("/v1/secrets/{path:path}")
async def get_secret(
    path: str,
    request: Request,
    authorization: Optional[str] = Header(None),
):
    """Get a full secret entry with all fields."""
    meta = _authenticate(authorization, request)
    path = _validate_path(path)
    _authorize(meta, path)

    entry = await engine.get(path)
    if entry is None:
        audit.log(_agent_name(meta), "read", path, 404,
                  ip=request.client.host if request.client else None)
        raise HTTPException(status_code=404, detail=f"Entry not found: {path}")

    audit.log(_agent_name(meta), "read", path, 200,
              fields_accessed=list(entry.keys()),
              ip=request.client.host if request.client else None)

    return entry


# ─── Secret Write ───────────────────────────────────────────

@app.put("/v1/secrets/{path:path}")
async def put_secret(
    path: str,
    body: SecretPut,
    request: Request,
    authorization: Optional[str] = Header(None),
):
    """Create or update a secret entry.

    Returns 201 for new entries, 200 for updates.
    """
    meta = _authenticate(authorization, request)
    path = _validate_path(path)
    _authorize(meta, path, write=True)

    result, created = await engine.put(
        path,
        password=body.password,
        username=body.username,
        url=body.url,
        notes=body.notes,
        tags=body.tags,
        attributes=body.attributes,
    )

    operation = "create" if created else "update"
    status_code = 201 if created else 200

    # Determine which fields were modified
    modified_fields = [k for k, v in body.model_dump(exclude_none=True).items()]

    audit.log(_agent_name(meta), "write", path,
              status_code,
              fields_modified=modified_fields,
              operation=operation,
              ip=request.client.host if request.client else None)

    return JSONResponse(content=result, status_code=status_code)


# ─── Secret Delete ──────────────────────────────────────────

@app.delete("/v1/secrets/{path:path}")
async def delete_secret(
    path: str,
    request: Request,
    permanent: bool = Query(False),
    authorization: Optional[str] = Header(None),
):
    """Delete a secret (soft delete by default)."""
    meta = _authenticate(authorization, request)
    path = _validate_path(path)
    _authorize(meta, path, write=True)

    deleted = await engine.delete(path, permanent=permanent)
    if not deleted:
        audit.log(_agent_name(meta), "delete", path, 404,
                  ip=request.client.host if request.client else None)
        raise HTTPException(status_code=404, detail=f"Entry not found: {path}")

    audit.log(_agent_name(meta), "delete", path, 200,
              operation="permanent" if permanent else "recycle",
              ip=request.client.host if request.client else None)

    return {"status": "deleted", "path": path, "permanent": permanent}


# ─── Backup ─────────────────────────────────────────────────

@app.post("/v1/backup")
async def create_backup(
    request: Request,
    authorization: Optional[str] = Header(None),
):
    """Trigger an immediate backup of the vault."""
    meta = _authenticate(authorization, request)
    if not meta.get("admin", False):
        raise HTTPException(status_code=403, detail="Admin token required for backups")

    backup_path = await engine.create_backup()
    # Only return the filename, not the full filesystem path
    backup_filename = os.path.basename(backup_path)

    audit.log(_agent_name(meta), "backup", "vault", 200,
              extra={"backup_file": backup_filename},
              ip=request.client.host if request.client else None)

    return {"status": "ok", "backup_file": backup_filename}


# ─── Audit ──────────────────────────────────────────────────

@app.get("/v1/audit")
async def query_audit(
    request: Request,
    since: Optional[str] = Query(None),
    agent: Optional[str] = Query(None),
    action: Optional[str] = Query(None),
    path: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    authorization: Optional[str] = Header(None),
):
    """Query audit log entries."""
    meta = _authenticate(authorization, request)
    if not meta.get("admin", False):
        raise HTTPException(status_code=403, detail="Admin token required for audit queries")

    entries = audit.query(since=since, agent=agent, action=action, path=path, limit=limit)

    return {"entries": entries, "count": len(entries)}


# ─── Token Management ──────────────────────────────────────

@app.post("/v1/tokens", response_model=TokenCreateResponse)
async def create_token(
    body: TokenCreate,
    request: Request,
    authorization: Optional[str] = Header(None),
):
    """Create a new scoped API token (admin only)."""
    meta = _authenticate(authorization, request)
    if not meta.get("admin", False):
        raise HTTPException(status_code=403, detail="Admin token required")

    validated_scopes = _validate_token_scopes_for_api(body.scopes)

    try:
        raw_token = auth.create_token(
            name=body.name,
            scopes=validated_scopes,
            write=body.write,
            admin=body.admin,
        )
    except ScopeValidationError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))

    token_meta = auth.get_token_metadata_by_name(body.name) or {
        "name": body.name,
        "scopes": list(validated_scopes),
        "write": body.write,
        "admin": body.admin,
        "is_bootstrap": False,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    response = {
        "name": token_meta["name"],
        "value": raw_token,
        # Backward-compatible alias for existing callers/tests.
        "token": raw_token,
        "scopes": token_meta["scopes"],
        "write": token_meta["write"],
        "admin": token_meta["admin"],
        "is_bootstrap": token_meta.get("is_bootstrap", False),
        "created_at": token_meta["created_at"],
        "warning": "Save this token - it cannot be retrieved again.",
    }

    audit_ok = _log_committed_audit(
        _agent_name(meta),
        "admin",
        f"token:create:{body.name}",
        201,
        source_request_id=_source_request_id(request),
        ip=request.client.host if request.client else None,
    )
    if not audit_ok:
        response["warning"] = "audit chain compromised - see logs"

    return response


@app.get("/v1/tokens")
async def list_tokens(
    request: Request,
    authorization: Optional[str] = Header(None),
):
    """List all tokens (metadata only, admin only)."""
    meta = _authenticate(authorization, request)
    if not meta.get("admin", False):
        raise HTTPException(status_code=403, detail="Admin token required")

    return {"tokens": auth.list_tokens()}


@app.delete("/v1/tokens/{name}")
async def revoke_token(
    name: str,
    request: Request,
    authorization: Optional[str] = Header(None),
):
    """Revoke a token by name (admin only)."""
    meta = _authenticate(authorization, request)
    if not meta.get("admin", False):
        raise HTTPException(status_code=403, detail="Admin token required")

    # Prevent revoking the bootstrap token
    if name == "bootstrap-master":
        raise HTTPException(status_code=400, detail="Cannot revoke the bootstrap master token via API")

    revoked = auth.revoke_token_by_name(name)
    if not revoked:
        raise HTTPException(status_code=404, detail=f"Token '{name}' not found")

    audit.log(_agent_name(meta), "admin", f"token:revoke:{name}", 200,
              ip=request.client.host if request.client else None)

    return {"status": "revoked", "name": name}


# ─── Entry Point ────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "vault_api:app",
        host="127.0.0.1",
        port=8484,
        workers=1,
        log_level="info",
    )
