"""Tests for the Vault Auth module."""

import json
import os
import tempfile

import pytest

from vault_auth import ScopeValidationError, TokenAuth


@pytest.fixture
def auth_file():
    """Create a temporary auth config file."""
    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as f:
        yield f.name
    if os.path.exists(f.name):
        os.unlink(f.name)


@pytest.fixture
def auth(auth_file):
    """Create a TokenAuth instance with a bootstrap token."""
    return TokenAuth(auth_file, bootstrap_token="master-token-123-abcdef1234567890")


def persist_legacy_token(
    auth: TokenAuth,
    raw_token: str,
    name: str,
    scopes: list[str],
    write: bool = True,
    admin: bool = False,
    is_bootstrap: bool | None = None,
) -> None:
    """Insert a legacy persisted token record without request-time validation."""
    meta = {
        "name": name,
        "scopes": scopes,
        "write": write,
        "admin": admin,
        "created_at": "2026-05-04T00:00:00+00:00",
    }
    if is_bootstrap is not None:
        meta["is_bootstrap"] = is_bootstrap
    auth._tokens[auth._hash_token(raw_token)] = meta
    auth._save()


class TestTokenCreation:
    def test_bootstrap_token_registered(self, auth):
        meta = auth.authenticate("master-token-123-abcdef1234567890")
        assert meta is not None
        assert meta["name"] == "bootstrap-master"
        assert meta["admin"] is True
        assert meta["is_bootstrap"] is True

    def test_create_scoped_token(self, auth):
        raw = auth.create_token("test-agent", scopes=["api-keys"], write=False)
        meta = auth.authenticate(raw)
        assert meta is not None
        assert meta["name"] == "test-agent"
        assert meta["scopes"] == ["api-keys"]
        assert meta["write"] is False
        assert meta["is_bootstrap"] is False

    def test_token_has_created_at(self, auth):
        raw = auth.create_token("agent-ts", scopes=["api-keys"], write=False)
        meta = auth.authenticate(raw)
        assert "created_at" in meta

    def test_invalid_token_returns_none(self, auth):
        assert auth.authenticate("invalid-token") is None

    def test_generate_token_uniqueness(self):
        tokens = {TokenAuth.generate_token() for _ in range(100)}
        assert len(tokens) == 100  # All unique


class TestAuthorization:
    def test_wildcard_access(self, auth):
        meta = auth.authenticate("master-token-123-abcdef1234567890")
        assert meta["is_bootstrap"] is True
        assert auth.authorize(meta, "api-keys/git-service/token") is True
        assert auth.authorize(meta, "passwords/db/admin") is True
        assert auth.authorize(meta, "any/path/at/all") is True
        assert auth.authorize(meta, "any/path", write=True) is True

    def test_scoped_access(self, auth):
        raw = auth.create_token("scoped", scopes=["api-keys", "tokens"], write=False)
        meta = auth.authenticate(raw)

        assert auth.authorize(meta, "api-keys/git-service/token") is True
        assert auth.authorize(meta, "tokens/discord/bot") is True
        assert auth.authorize(meta, "passwords/db/admin") is False
        assert auth.authorize(meta, "infrastructure/vllm") is False

    def test_write_permission(self, auth):
        ro = auth.create_token("ro", scopes=["api-keys"], write=False)
        ro_meta = auth.authenticate(ro)
        assert auth.authorize(ro_meta, "api-keys/test", write=False) is True
        assert auth.authorize(ro_meta, "api-keys/test", write=True) is False

        rw = auth.create_token("rw", scopes=["api-keys"], write=True)
        rw_meta = auth.authenticate(rw)
        assert auth.authorize(rw_meta, "api-keys/test", write=True) is True

    def test_tenant_scope(self, auth):
        raw = auth.create_token("tenant-pclaw1", scopes=["tenants-pclaw1"], write=True)
        meta = auth.authenticate(raw)

        assert auth.authorize(meta, "tenants-pclaw1/encryption-key") is True
        assert auth.authorize(meta, "tenants-pclaw1/gateway-token") is True
        assert auth.authorize(meta, "tenants/other/secret") is False
        assert auth.authorize(meta, "api-keys/git-service/token") is False

    def test_path_traversal_blocked(self, auth):
        """Scope check should reject path traversal attempts."""
        raw = auth.create_token("scoped", scopes=["api-keys"], write=True)
        meta = auth.authenticate(raw)

        # Attempt to escape scope via ..
        assert auth.authorize(meta, "api-keys/../system/master") is False
        assert auth.authorize(meta, "api-keys/../../etc/passwd") is False

    def test_dot_path_blocked(self, auth):
        """Scope check should reject '.' components."""
        raw = auth.create_token("scoped", scopes=["api-keys"], write=True)
        meta = auth.authenticate(raw)

        assert auth.authorize(meta, "api-keys/./../../system/master") is False

    @pytest.mark.parametrize(
        "scope",
        [
            "..",
            ";DROP TABLE",
            "<script>",
            "",
            "x" * 65,
            "café",
            " api-keys",
            "api-keys ",
        ],
    )
    def test_create_token_rejects_invalid_scopes(self, auth, scope):
        """Internal token creation should reject unsafe scopes before persistence."""
        with pytest.raises(ScopeValidationError, match="Invalid scope"):
            auth.create_token("invalid-scope-agent", scopes=[scope], write=True)

        tokens = auth.list_tokens()
        assert "invalid-scope-agent" not in [token["name"] for token in tokens]

    def test_legacy_non_bootstrap_wildcard_scope_is_ignored(self, auth):
        """A persisted non-bootstrap '*' scope must not grant full vault access."""
        raw = "legacy-wildcard-token-abcdef1234567890"
        persist_legacy_token(auth, raw, "legacy-agent", ["*"], write=True)

        meta = auth.authenticate(raw)
        assert meta is not None
        assert meta.get("is_bootstrap") is not True
        assert auth.authorize(meta, "api-keys/git-service/token") is False
        assert auth.authorize(meta, "passwords/db/admin", write=True) is False

    def test_legacy_mixed_scopes_filter_before_wildcard_check(self, auth):
        """Only valid persisted scopes survive before wildcard authorization runs."""
        raw = "legacy-mixed-token-abcdef1234567890"
        persist_legacy_token(auth, raw, "legacy-mixed", ["git-service", "*", "../../etc"])

        meta = auth.authenticate(raw)
        assert meta is not None
        assert auth.authorize(meta, "git-service/token") is True
        assert auth.authorize(meta, "api-keys/git-service/token") is False
        assert auth.authorize(meta, "passwords/db/admin") is False
        assert auth.authorize(meta, "../../etc/passwd") is False

    def test_bootstrap_wildcard_scope_still_grants_full_access(self, auth):
        """The provisioned bootstrap token keeps full access through its explicit flag."""
        meta = auth.authenticate("master-token-123-abcdef1234567890")
        assert meta is not None
        assert meta["name"] == "bootstrap-master"
        assert meta["scopes"] == ["*"]
        assert meta["is_bootstrap"] is True
        assert auth.authorize(meta, "passwords/db/admin", write=True) is True

    def test_bootstrap_like_name_cannot_spoof_full_access(self, auth):
        """A bootstrap-looking token name must not bypass scope validation."""
        raw = "bootstrap-master-fake-token-abcdef1234567890"
        persist_legacy_token(
            auth,
            raw,
            "bootstrap-master-fake",
            ["*"],
            write=True,
            admin=True,
        )

        meta = auth.authenticate(raw)
        assert meta is not None
        assert meta["name"] == "bootstrap-master-fake"
        assert meta.get("is_bootstrap") is not True
        assert auth.authorize(meta, "api-keys/git-service/token", write=True) is False


class TestTokenRevocation:
    def test_revoke_token(self, auth):
        raw = auth.create_token("revokeme", scopes=["api-keys"], write=False)
        assert auth.authenticate(raw) is not None

        revoked = auth.revoke_token(raw)
        assert revoked is True
        assert auth.authenticate(raw) is None

    def test_revoke_nonexistent(self, auth):
        assert auth.revoke_token("nonexistent") is False

    def test_revoke_by_name(self, auth):
        raw = auth.create_token("named-token", scopes=["api-keys"], write=False)
        assert auth.authenticate(raw) is not None

        revoked = auth.revoke_token_by_name("named-token")
        assert revoked is True
        assert auth.authenticate(raw) is None

    def test_revoke_by_name_nonexistent(self, auth):
        assert auth.revoke_token_by_name("no-such-token") is False


class TestTokenListing:
    def test_list_tokens(self, auth):
        auth.create_token("agent1", scopes=["api-keys"], write=False)
        auth.create_token("agent2", scopes=["passwords"], write=True)

        tokens = auth.list_tokens()
        names = [t["name"] for t in tokens]
        assert "bootstrap-master" in names
        assert "agent1" in names
        assert "agent2" in names


class TestDuplicateTokenNames:
    """Test that duplicate token names are rejected."""

    def test_duplicate_name_rejected(self, auth):
        auth.create_token("unique-agent", scopes=["api-keys"], write=False)
        with pytest.raises(ValueError, match="already exists"):
            auth.create_token("unique-agent", scopes=["passwords"], write=True)

    def test_can_recreate_after_revocation(self, auth):
        raw = auth.create_token("recyclable", scopes=["api-keys"], write=False)
        auth.revoke_token(raw)
        # Should succeed now
        raw2 = auth.create_token("recyclable", scopes=["passwords"], write=True)
        meta = auth.authenticate(raw2)
        assert meta["scopes"] == ["passwords"]


class TestBootstrapTokenRotation:
    """Test that rotating the bootstrap token cleans up old hash."""

    def test_rotation_removes_old_hash(self, auth_file):
        old_token = "old-bootstrap-token-abcdef1234567890"
        new_token = "new-bootstrap-token-abcdef1234567890"

        auth1 = TokenAuth(auth_file, bootstrap_token=old_token)
        assert auth1.authenticate(old_token) is not None

        # Rotate to new token
        auth2 = TokenAuth(auth_file, bootstrap_token=new_token)
        assert auth2.authenticate(new_token) is not None
        # Old token should no longer work
        assert auth2.authenticate(old_token) is None

    def test_rotation_preserves_other_tokens(self, auth_file):
        old_token = "old-bootstrap-token-abcdef1234567890"
        new_token = "new-bootstrap-token-abcdef1234567890"

        auth1 = TokenAuth(auth_file, bootstrap_token=old_token)
        agent_raw = auth1.create_token("my-agent", scopes=["api-keys"], write=False)

        # Rotate bootstrap
        auth2 = TokenAuth(auth_file, bootstrap_token=new_token)
        # Agent token should still work
        meta = auth2.authenticate(agent_raw)
        assert meta is not None
        assert meta["name"] == "my-agent"


class TestPersistence:
    def test_tokens_persist_to_file(self, auth_file):
        auth1 = TokenAuth(auth_file, bootstrap_token="persist-test-abcdef1234567890")
        raw = auth1.create_token("persist-agent", scopes=["api-keys"], write=False)

        # Create new instance from same file
        auth2 = TokenAuth(auth_file)
        meta = auth2.authenticate(raw)
        assert meta is not None
        assert meta["name"] == "persist-agent"

    def test_atomic_save(self, auth_file):
        """Verify that save creates a valid JSON file."""
        auth1 = TokenAuth(auth_file, bootstrap_token="atomic-test-abcdef1234567890")
        auth1.create_token("test", scopes=["api-keys"], write=False)

        # Read file and verify it's valid JSON
        with open(auth_file, "r") as f:
            data = json.load(f)
        assert "tokens" in data
        assert len(data["tokens"]) >= 2  # bootstrap + test

        # Verify permissions
        stat = os.stat(auth_file)
        assert oct(stat.st_mode)[-3:] == "600"
