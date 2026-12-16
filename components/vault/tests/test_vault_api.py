"""Tests for the Vault API (FastAPI endpoints)."""

import asyncio
import os
import sqlite3
import tempfile
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

# Set test environment BEFORE importing the app
_test_dir = tempfile.mkdtemp()
os.environ["VAULT_DB_PATH"] = os.path.join(_test_dir, "test-vault.kdbx")
os.environ["VAULT_KEYFILE_PATH"] = os.path.join(_test_dir, ".keyfile")
os.environ["VAULT_TOKEN_CONFIG"] = os.path.join(_test_dir, "token-config.json")
os.environ["VAULT_AUDIT_LOG"] = os.path.join(_test_dir, "vault-api.log")
# Token must be >= 32 chars and not a weak value
os.environ["VAULT_BOOTSTRAP_TOKEN"] = "test-bootstrap-token-abcdef1234567890abcdef1234567890"

# Create vault before importing app
from vault_engine import VaultEngine
from vault_auth import TokenAuth
from audit_logger import AuditFailureStore, AuditLogger

VaultEngine.create_vault(
    os.environ["VAULT_DB_PATH"],
    os.environ["VAULT_KEYFILE_PATH"],
)

import vault_api
from vault_api import app, RateLimiter

AUTH_HEADER = {"Authorization": "Bearer test-bootstrap-token-abcdef1234567890abcdef1234567890"}


@pytest.fixture(autouse=True)
def _init_vault_globals():
    """Initialize vault API globals since lifespan doesn't fire with ASGITransport."""
    vault_api.auth = TokenAuth(
        os.environ["VAULT_TOKEN_CONFIG"],
        bootstrap_token=os.environ["VAULT_BOOTSTRAP_TOKEN"],
    )
    vault_api.audit = AuditLogger(os.environ["VAULT_AUDIT_LOG"])
    vault_api.audit_failures = AuditFailureStore(vault_api.VAULT_AUDIT_FAILURE_DB)
    vault_api.rate_limiter = RateLimiter(max_requests=1000, window_seconds=60)
    vault_api.engine = VaultEngine(
        os.environ["VAULT_DB_PATH"],
        os.environ["VAULT_KEYFILE_PATH"],
    )
    loop = asyncio.new_event_loop()
    loop.run_until_complete(vault_api.engine.initialize())
    loop.close()


@pytest.fixture
def client():
    """Create an async test client."""
    transport = ASGITransport(app=app)
    return AsyncClient(transport=transport, base_url="http://test")


@pytest.mark.asyncio
async def test_health(client):
    """Health endpoint should return minimal status ok without auth."""
    async with client:
        r = await client.get("/v1/health")
        assert r.status_code == 200
        data = r.json()
        assert data["status"] == "ok"
        # Should NOT leak entry_count or vault_open
        assert "entry_count" not in data
        assert "vault_open" not in data


@pytest.mark.asyncio
async def test_auth_required(client):
    """Endpoints should require authentication."""
    async with client:
        r = await client.get("/v1/secrets/api-keys/test/key")
        assert r.status_code == 401


@pytest.mark.asyncio
async def test_invalid_token(client):
    """Invalid tokens should be rejected."""
    async with client:
        r = await client.get(
            "/v1/secrets/api-keys/test/key",
            headers={"Authorization": "Bearer invalid-token"},
        )
        assert r.status_code == 401


@pytest.mark.asyncio
async def test_put_and_get_secret(client):
    """Create and retrieve a secret via API."""
    async with client:
        # Create - should return 201
        r = await client.put(
            "/v1/secrets/api-keys/testservice/token",
            json={
                "password": "my-secret-token",
                "username": "testuser",
                "url": "https://example.com",
                "notes": "Test secret",
                "tags": ["test", "api"],
            },
            headers=AUTH_HEADER,
        )
        assert r.status_code == 201
        data = r.json()
        assert data["password"] == "my-secret-token"
        assert data["path"] == "api-keys/testservice/token"

        # Update - should return 200
        r = await client.put(
            "/v1/secrets/api-keys/testservice/token",
            json={"password": "updated-token"},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200

        # Read full entry
        r = await client.get(
            "/v1/secrets/api-keys/testservice/token",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200
        data = r.json()
        assert data["password"] == "updated-token"
        assert data["username"] == "testuser"


@pytest.mark.asyncio
async def test_get_field(client):
    """Get a single field from a secret."""
    async with client:
        await client.put(
            "/v1/secrets/api-keys/fieldtest/token",
            json={"password": "field-secret", "username": "fielduser"},
            headers=AUTH_HEADER,
        )

        r = await client.get(
            "/v1/secrets/api-keys/fieldtest/token/field/password",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200
        assert r.text == "field-secret"

        r = await client.get(
            "/v1/secrets/api-keys/fieldtest/token/field/username",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200
        assert r.text == "fielduser"


@pytest.mark.asyncio
async def test_get_nonexistent_returns_404(client):
    """Getting a non-existent secret should return 404."""
    async with client:
        r = await client.get(
            "/v1/secrets/nonexistent/path/here",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 404


@pytest.mark.asyncio
async def test_search_secrets(client):
    """Search/list secrets."""
    async with client:
        await client.put(
            "/v1/secrets/api-keys/search1/key",
            json={"password": "s1", "tags": ["critical"]},
            headers=AUTH_HEADER,
        )
        await client.put(
            "/v1/secrets/api-keys/search2/key",
            json={"password": "s2"},
            headers=AUTH_HEADER,
        )
        await client.put(
            "/v1/secrets/passwords/search3/admin",
            json={"password": "s3"},
            headers=AUTH_HEADER,
        )

        r = await client.get(
            "/v1/secrets/?group=api-keys",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200
        data = r.json()
        paths = [e["path"] for e in data]
        assert any("api-keys" in p for p in paths)
        assert "passwords/search3/admin" not in paths


@pytest.mark.asyncio
async def test_delete_secret(client):
    """Delete a secret (soft delete)."""
    async with client:
        await client.put(
            "/v1/secrets/api-keys/deleteme/key",
            json={"password": "todelete"},
            headers=AUTH_HEADER,
        )

        r = await client.delete(
            "/v1/secrets/api-keys/deleteme/key",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200

        # Should be gone
        r = await client.get(
            "/v1/secrets/api-keys/deleteme/key",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 404


@pytest.mark.asyncio
async def test_backup(client):
    """Trigger a backup."""
    async with client:
        r = await client.post("/v1/backup", headers=AUTH_HEADER)
        assert r.status_code == 200
        data = r.json()
        assert data["status"] == "ok"
        assert "backup_file" in data
        # Must not contain full filesystem path
        assert "/" not in data["backup_file"]


@pytest.mark.asyncio
async def test_audit_log(client):
    """Query audit log."""
    async with client:
        await client.put(
            "/v1/secrets/api-keys/auditme/key",
            json={"password": "audited"},
            headers=AUTH_HEADER,
        )
        await client.get(
            "/v1/secrets/api-keys/auditme/key",
            headers=AUTH_HEADER,
        )

        r = await client.get("/v1/audit", headers=AUTH_HEADER)
        assert r.status_code == 200
        data = r.json()
        assert data["count"] > 0


@pytest.mark.asyncio
async def test_token_management(client):
    """Create and list tokens."""
    async with client:
        r = await client.post(
            "/v1/tokens",
            json={
                "name": "test-agent",
                "scopes": ["api-keys"],
                "write": False,
            },
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200
        data = r.json()
        assert set(data) == {
            "admin",
            "created_at",
            "is_bootstrap",
            "name",
            "scopes",
            "token",
            "value",
            "warning",
            "write",
        }
        assert "token" in data
        assert data["value"] == data["token"]
        assert data["name"] == "test-agent"
        assert data["scopes"] == ["api-keys"]
        assert data["write"] is False
        assert data["admin"] is False
        assert data["is_bootstrap"] is False
        assert isinstance(data["created_at"], str)
        agent_token = data["token"]

        # List tokens
        r = await client.get("/v1/tokens", headers=AUTH_HEADER)
        assert r.status_code == 200
        names = [t["name"] for t in r.json()["tokens"]]
        assert "test-agent" in names

        # Use the scoped token
        agent_header = {"Authorization": f"Bearer {agent_token}"}
        await client.put(
            "/v1/secrets/api-keys/scopetest/key",
            json={"password": "scoped"},
            headers=AUTH_HEADER,
        )
        r = await client.get(
            "/v1/secrets/api-keys/scopetest/key",
            headers=agent_header,
        )
        assert r.status_code == 200

        # Should NOT work for passwords group
        await client.put(
            "/v1/secrets/passwords/scopetest/admin",
            json={"password": "noaccess"},
            headers=AUTH_HEADER,
        )
        r = await client.get(
            "/v1/secrets/passwords/scopetest/admin",
            headers=agent_header,
        )
        assert r.status_code == 403


@pytest.mark.asyncio
async def test_scoped_token_no_write(client):
    """Read-only tokens should not be able to write."""
    async with client:
        r = await client.post(
            "/v1/tokens",
            json={
                "name": "readonly-agent",
                "scopes": ["api-keys"],
                "write": False,
            },
            headers=AUTH_HEADER,
        )
        ro_token = r.json()["token"]

        r = await client.put(
            "/v1/secrets/api-keys/nowrite/key",
            json={"password": "should-fail"},
            headers={"Authorization": f"Bearer {ro_token}"},
        )
        assert r.status_code == 403


@pytest.mark.asyncio
async def test_token_revocation(client):
    """Token revocation via API."""
    async with client:
        # Create a token
        r = await client.post(
            "/v1/tokens",
            json={
                "name": "revoke-me",
                "scopes": ["api-keys"],
                "write": False,
            },
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200

        # Revoke it by name
        r = await client.delete(
            "/v1/tokens/revoke-me",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200
        assert r.json()["status"] == "revoked"

        # Revoke non-existent
        r = await client.delete(
            "/v1/tokens/nonexistent",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 404

        # Cannot revoke bootstrap
        r = await client.delete(
            "/v1/tokens/bootstrap-master",
            headers=AUTH_HEADER,
        )
        assert r.status_code == 400


@pytest.mark.asyncio
async def test_path_validation_api(client):
    """API should reject invalid paths with control characters."""
    async with client:
        # Path with control characters - use a path that won't be URL-normalized
        # Note: httpx normalizes ".." in URLs before sending, so we test
        # other validation vectors that survive HTTP transport

        # Empty path components (consecutive slashes) - FastAPI may normalize these
        # We test via engine-level validation in test_vault_engine.py

        # Path traversal is tested at the engine level (test_vault_engine.py)
        # because HTTP clients normalize ".." before sending.
        # Here we verify the auth layer blocks scope escapes:
        r = await client.post(
            "/v1/tokens",
            json={
                "name": "scoped-agent",
                "scopes": ["api-keys"],
                "write": True,
            },
            headers=AUTH_HEADER,
        )
        scoped_token = r.json()["token"]
        scoped_header = {"Authorization": f"Bearer {scoped_token}"}

        # Scoped token can access its scope
        await client.put(
            "/v1/secrets/api-keys/valid/key",
            json={"password": "ok"},
            headers=AUTH_HEADER,
        )
        r = await client.get(
            "/v1/secrets/api-keys/valid/key",
            headers=scoped_header,
        )
        assert r.status_code == 200

        # Scoped token CANNOT access outside its scope
        await client.put(
            "/v1/secrets/passwords/secret/key",
            json={"password": "forbidden"},
            headers=AUTH_HEADER,
        )
        r = await client.get(
            "/v1/secrets/passwords/secret/key",
            headers=scoped_header,
        )
        assert r.status_code == 403


@pytest.mark.asyncio
async def test_docs_disabled(client):
    """Swagger/OpenAPI docs should be disabled."""
    async with client:
        r = await client.get("/docs")
        assert r.status_code == 404

        r = await client.get("/redoc")
        assert r.status_code == 404

        r = await client.get("/openapi.json")
        assert r.status_code == 404


@pytest.mark.asyncio
async def test_backup_does_not_leak_path(client):
    """Backup response should not contain full filesystem path."""
    async with client:
        r = await client.post("/v1/backup", headers=AUTH_HEADER)
        assert r.status_code == 200
        data = r.json()
        assert "backup_file" in data
        # Must NOT contain directory separators (just a filename)
        assert "/" not in data["backup_file"]
        # Old key must not exist
        assert "backup_path" not in data


@pytest.mark.asyncio
async def test_duplicate_token_name_rejected(client):
    """Creating a token with a duplicate name should return 409."""
    async with client:
        r = await client.post(
            "/v1/tokens",
            json={"name": "dup-test", "scopes": ["api-keys"], "write": False},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200

        r = await client.post(
            "/v1/tokens",
            json={"name": "dup-test", "scopes": ["passwords"], "write": True},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 409


@pytest.mark.asyncio
async def test_token_create_returns_json_after_post_commit_audit_failure(client, monkeypatch):
    """A post-commit audit failure should persist in fallback and keep response shape."""

    class FailingAudit:
        def log(self, *args, **kwargs):
            raise RuntimeError("audit sink unavailable")

    monkeypatch.setattr(vault_api, "audit", FailingAudit())

    async with client:
        r = await client.post(
            "/v1/tokens",
            json={
                "name": "audit-fail-agent",
                "scopes": ["api-keys"],
                "write": True,
                "admin": False,
            },
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200
        data = r.json()
        assert data["name"] == "audit-fail-agent"
        assert data["value"] == data["token"]
        assert data["scopes"] == ["api-keys"]
        assert data["write"] is True
        assert data["admin"] is False
        assert data["is_bootstrap"] is False
        assert isinstance(data["created_at"], str)
        assert data["warning"] == "Save this token - it cannot be retrieved again."

        failures = vault_api.audit_failures.query(limit=1)
        assert len(failures) == 1
        failure = failures[0]
        assert failure["source_request_id"] is not None
        assert "audit sink unavailable" in failure["primary_audit_error"]
        assert failure["original_audit_event"]["agent"] == "bootstrap-master"
        assert failure["original_audit_event"]["action"] == "admin"
        assert failure["original_audit_event"]["path"] == "token:create:audit-fail-agent"
        assert failure["original_audit_event"]["status"] == 201

        r = await client.get("/v1/tokens", headers=AUTH_HEADER)
        assert r.status_code == 200
        names = [t["name"] for t in r.json()["tokens"]]
        assert "audit-fail-agent" in names


@pytest.mark.asyncio
async def test_token_create_warns_when_primary_and_fallback_audit_fail(
    client,
    monkeypatch,
    caplog,
):
    """If both audit channels fail, response should warn and process logger should record it."""

    class FailingAudit:
        def log(self, *args, **kwargs):
            raise RuntimeError("audit sink unavailable")

    class FailingAuditFailures:
        def append(self, *args, **kwargs):
            raise RuntimeError("fallback db unavailable")

    monkeypatch.setattr(vault_api, "audit", FailingAudit())
    monkeypatch.setattr(vault_api, "audit_failures", FailingAuditFailures())
    caplog.set_level("ERROR", logger="vault.api")

    async with client:
        r = await client.post(
            "/v1/tokens",
            json={
                "name": "audit-chain-fail-agent",
                "scopes": ["api-keys"],
                "write": True,
                "admin": False,
            },
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200
        data = r.json()
        assert data["name"] == "audit-chain-fail-agent"
        assert data["value"] == data["token"]
        assert data["warning"] == "audit chain compromised - see logs"
        assert "Audit logging failed after committed operation and fallback failed" in caplog.text


@pytest.mark.asyncio
async def test_attributes_size_validation(client):
    """Attributes should be validated for size constraints."""
    async with client:
        # Too many attributes (>50)
        big_attrs = {f"key{i}": f"val{i}" for i in range(51)}
        r = await client.put(
            "/v1/secrets/api-keys/bigattrs/key",
            json={"password": "test", "attributes": big_attrs},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 422  # Pydantic validation error

        # Key too long
        r = await client.put(
            "/v1/secrets/api-keys/longkey/key",
            json={"password": "test", "attributes": {"a" * 257: "val"}},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 422

        # Value too long
        r = await client.put(
            "/v1/secrets/api-keys/longval/key",
            json={"password": "test", "attributes": {"key": "v" * 4097}},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 422


@pytest.mark.asyncio
async def test_rate_limiting():
    """Rate limiter should block excessive requests."""
    from vault_api import RateLimiter

    rl = RateLimiter(max_requests=5, window_seconds=60)

    # First 5 should succeed
    for _ in range(5):
        assert rl.check("203.0.113.10") is True

    # 6th should fail
    assert rl.check("203.0.113.10") is False

    # Different IP should still work
    assert rl.check("203.0.113.11") is True


@pytest.mark.asyncio
async def test_auth_failure_rate_limiting():
    """Auth failure rate limiter should block after threshold."""
    from vault_api import RateLimiter

    rl = RateLimiter(max_requests=100, window_seconds=60)
    rl.max_auth_failures = 3

    assert rl.is_auth_blocked("203.0.113.10") is False

    for _ in range(3):
        rl.record_auth_failure("203.0.113.10")

    assert rl.is_auth_blocked("203.0.113.10") is True
    # Different IP not affected
    assert rl.is_auth_blocked("203.0.113.11") is False


@pytest.mark.asyncio
async def test_put_returns_correct_status_codes(client):
    """PUT should return 201 for create and 200 for update."""
    async with client:
        # Create - 201
        r = await client.put(
            "/v1/secrets/api-keys/statuscodes/key",
            json={"password": "initial"},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 201

        # Update - 200
        r = await client.put(
            "/v1/secrets/api-keys/statuscodes/key",
            json={"password": "updated"},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 200


@pytest.mark.asyncio
async def test_tags_per_item_length_validation(client):
    """Tags should reject individual items longer than 128 chars."""
    async with client:
        # Valid tags
        r = await client.put(
            "/v1/secrets/api-keys/tagvalid/key",
            json={"password": "test", "tags": ["short", "also-short"]},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 201

        # Tag too long (>128 chars)
        r = await client.put(
            "/v1/secrets/api-keys/tagtoolong/key",
            json={"password": "test", "tags": ["x" * 129]},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 422

        # Empty/whitespace tag
        r = await client.put(
            "/v1/secrets/api-keys/tagempty/key",
            json={"password": "test", "tags": ["valid", "  "]},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 422


@pytest.mark.asyncio
async def test_token_scopes_length_validation(client):
    """Token scopes should enforce per-item and list length limits."""
    async with client:
        # Too many scopes (>20)
        r = await client.post(
            "/v1/tokens",
            json={"name": "too-many-scopes", "scopes": [f"scope-{i}" for i in range(21)]},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scope", "name"),
    [
        ("..", "dot-dot-scope"),
        (";DROP TABLE", "sql-scope"),
        ("<script>", "script-scope"),
        ("", "empty-scope"),
        ("x" * 65, "long-scope"),
        ("café", "unicode-scope"),
        (" api-keys", "leading-whitespace-scope"),
        ("api-keys ", "trailing-whitespace-scope"),
    ],
)
async def test_token_create_rejects_invalid_scope_inputs_pre_create(client, scope, name):
    """Unsafe token scopes should return HTTP 400 and never create the token."""
    async with client:
        r = await client.post(
            "/v1/tokens",
            json={"name": name, "scopes": [scope], "write": False},
            headers=AUTH_HEADER,
        )
        assert r.status_code == 400
        assert "Invalid scope" in r.json()["detail"]
        assert repr(scope) in r.json()["detail"]

        r = await client.get("/v1/tokens", headers=AUTH_HEADER)
        assert r.status_code == 200
        names = [token["name"] for token in r.json()["tokens"]]
        assert name not in names


def test_audit_failures_table_is_append_only(tmp_path):
    """The fallback audit table should reject UPDATE and DELETE attempts."""
    db_path = tmp_path / "audit-failures.sqlite3"
    store = AuditFailureStore(str(db_path))
    row_id = store.append(
        original_audit_event={
            "timestamp": "2026-05-04T00:00:00+00:00",
            "agent": "bootstrap-master",
            "action": "admin",
            "path": "token:create:append-only",
            "status": 201,
        },
        primary_audit_error="primary audit failed",
        source_request_id="request-123",
    )

    with sqlite3.connect(str(db_path)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute(
                "UPDATE audit_failures SET primary_audit_error = ? WHERE id = ?",
                ("tampered", row_id),
            )

        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM audit_failures WHERE id = ?", (row_id,))

    rows = store.query(limit=10)
    assert len(rows) == 1
    assert rows[0]["id"] == row_id
