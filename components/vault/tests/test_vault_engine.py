"""Tests for the Vault Engine (pykeepass backend)."""

import asyncio
import os
import tempfile
from pathlib import Path

import pytest

from vault_engine import VaultEngine, DEFAULT_GROUPS, PathValidationError, validate_path


@pytest.fixture
def vault_dir():
    """Create a temporary vault directory."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield tmpdir


@pytest.fixture
def vault(vault_dir):
    """Create and initialize a test vault."""
    db_path = os.path.join(vault_dir, "test-vault.kdbx")
    keyfile_path = os.path.join(vault_dir, ".keyfile")

    engine = VaultEngine.create_vault(db_path, keyfile_path)
    loop = asyncio.new_event_loop()
    loop.run_until_complete(engine.initialize())
    yield engine
    loop.close()


class TestVaultCreation:
    """Test vault database creation."""

    def test_create_vault(self, vault_dir):
        db_path = os.path.join(vault_dir, "test.kdbx")
        keyfile_path = os.path.join(vault_dir, ".keyfile")

        engine = VaultEngine.create_vault(db_path, keyfile_path)
        assert Path(db_path).exists()
        assert Path(keyfile_path).exists()

    def test_keyfile_permissions(self, vault_dir):
        db_path = os.path.join(vault_dir, "test.kdbx")
        keyfile_path = os.path.join(vault_dir, ".keyfile")

        VaultEngine.create_vault(db_path, keyfile_path)
        stat = os.stat(keyfile_path)
        assert oct(stat.st_mode)[-3:] == "400"

    def test_keyfile_is_128_bytes(self, vault_dir):
        db_path = os.path.join(vault_dir, "test.kdbx")
        keyfile_path = os.path.join(vault_dir, ".keyfile")

        VaultEngine.create_vault(db_path, keyfile_path)
        assert len(Path(keyfile_path).read_bytes()) == 128

    def test_default_groups_created(self, vault):
        """Verify all default groups were created."""
        for group_path in ["api-keys", "passwords", "tokens", "ssh-keys", "infrastructure", "tenants"]:
            assert vault._find_group(group_path) is not None, f"Group '{group_path}' not found"


class TestSecretCRUD:
    """Test create, read, update, delete operations."""

    def test_put_and_get(self, vault):
        loop = asyncio.new_event_loop()
        try:
            # Create
            result, created = loop.run_until_complete(vault.put(
                "api-keys/git-service/token",
                password="test-token-123",
                username="agent-user",
                url="https://git.example.invalid",
                notes="Test Git service token",
            ))

            assert created is True
            assert result["path"] == "api-keys/git-service/token"
            assert result["password"] == "test-token-123"
            assert result["username"] == "agent-user"

            # Read
            entry = loop.run_until_complete(vault.get("api-keys/git-service/token"))
            assert entry is not None
            assert entry["password"] == "test-token-123"
            assert entry["username"] == "agent-user"
            assert entry["url"] == "https://git.example.invalid"
        finally:
            loop.close()

    def test_get_nonexistent(self, vault):
        loop = asyncio.new_event_loop()
        try:
            result = loop.run_until_complete(vault.get("nonexistent/path"))
            assert result is None
        finally:
            loop.close()

    def test_get_field(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put(
                "api-keys/test/key",
                password="secret123",
                username="testuser",
            ))

            pwd = loop.run_until_complete(vault.get_field("api-keys/test/key", "password"))
            assert pwd == "secret123"

            user = loop.run_until_complete(vault.get_field("api-keys/test/key", "username"))
            assert user == "testuser"
        finally:
            loop.close()

    def test_get_field_nonexistent(self, vault):
        loop = asyncio.new_event_loop()
        try:
            result = loop.run_until_complete(vault.get_field("nonexistent/path", "password"))
            assert result is None
        finally:
            loop.close()

    def test_update_entry(self, vault):
        loop = asyncio.new_event_loop()
        try:
            # Create
            _, created = loop.run_until_complete(vault.put(
                "api-keys/test/key",
                password="original",
                username="user1",
            ))
            assert created is True

            # Update password only
            _, created = loop.run_until_complete(vault.put(
                "api-keys/test/key",
                password="updated",
            ))
            assert created is False

            entry = loop.run_until_complete(vault.get("api-keys/test/key"))
            assert entry["password"] == "updated"
            assert entry["username"] == "user1"  # Unchanged
        finally:
            loop.close()

    def test_delete_soft(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put(
                "api-keys/test/delete-me",
                password="todelete",
            ))

            deleted = loop.run_until_complete(vault.delete("api-keys/test/delete-me"))
            assert deleted is True

            # Should not be findable anymore
            entry = loop.run_until_complete(vault.get("api-keys/test/delete-me"))
            assert entry is None
        finally:
            loop.close()

    def test_delete_nonexistent(self, vault):
        loop = asyncio.new_event_loop()
        try:
            deleted = loop.run_until_complete(vault.delete("nonexistent/path"))
            assert deleted is False
        finally:
            loop.close()

    def test_custom_attributes(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put(
                "api-keys/test/attrs",
                password="secret",
                attributes={"environment": "production", "rotation_date": "2026-02-22"},
            ))

            entry = loop.run_until_complete(vault.get("api-keys/test/attrs"))
            assert entry["attributes"]["environment"] == "production"
            assert entry["attributes"]["rotation_date"] == "2026-02-22"
        finally:
            loop.close()

    def test_tags(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put(
                "api-keys/test/tagged",
                password="secret",
                tags=["critical", "api", "git"],
            ))

            entry = loop.run_until_complete(vault.get("api-keys/test/tagged"))
            assert "critical" in entry["tags"]
            assert "api" in entry["tags"]
        finally:
            loop.close()


class TestSearch:
    """Test search/list functionality."""

    def test_search_by_group(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put("api-keys/svc1/token", password="t1"))
            loop.run_until_complete(vault.put("api-keys/svc2/token", password="t2"))
            loop.run_until_complete(vault.put("passwords/db/admin", password="p1"))

            results = loop.run_until_complete(vault.search(group="api-keys"))
            assert len(results) == 2
            paths = [r["path"] for r in results]
            assert "api-keys/svc1/token" in paths
            assert "api-keys/svc2/token" in paths
        finally:
            loop.close()

    def test_search_by_text(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put(
                "api-keys/git-service/token",
                password="t1",
                username="agent-user",
            ))
            loop.run_until_complete(vault.put(
                "api-keys/openai/key",
                password="t2",
                username="myaccount",
            ))

            results = loop.run_until_complete(vault.search(query="git-service"))
            assert len(results) == 1
            assert results[0]["path"] == "api-keys/git-service/token"
        finally:
            loop.close()

    def test_search_by_tag(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put(
                "api-keys/svc1/token",
                password="t1",
                tags=["critical"],
            ))
            loop.run_until_complete(vault.put(
                "api-keys/svc2/token",
                password="t2",
                tags=["low-priority"],
            ))

            results = loop.run_until_complete(vault.search(tag="critical"))
            assert len(results) == 1
            assert results[0]["path"] == "api-keys/svc1/token"
        finally:
            loop.close()

    def test_search_excludes_system_entries(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put("system/tokens/master", password="sys"))
            loop.run_until_complete(vault.put("api-keys/test/key", password="usr"))

            results = loop.run_until_complete(vault.search())
            paths = [r["path"] for r in results]
            assert "api-keys/test/key" in paths
            assert "system/tokens/master" not in paths
        finally:
            loop.close()

    def test_search_excludes_recycled_entries(self, vault):
        """Soft-deleted entries must not appear in search results."""
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put("api-keys/keep/token", password="k1"))
            loop.run_until_complete(vault.put("api-keys/remove/token", password="r1"))

            # Soft delete one entry
            loop.run_until_complete(vault.delete("api-keys/remove/token"))

            results = loop.run_until_complete(vault.search())
            paths = [r["path"] for r in results]
            assert "api-keys/keep/token" in paths
            assert "api-keys/remove/token" not in paths
        finally:
            loop.close()


class TestBackup:
    """Test backup functionality."""

    def test_create_backup(self, vault, vault_dir):
        loop = asyncio.new_event_loop()
        try:
            backup_dir = os.path.join(vault_dir, "backups")
            path = loop.run_until_complete(vault.create_backup(backup_dir))
            assert Path(path).exists()
        finally:
            loop.close()

    def test_pre_write_snapshot(self, vault, vault_dir):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put("api-keys/test/snap", password="s1"))

            snapshot_dir = Path(vault_dir) / "snapshots"
            snapshots = list(snapshot_dir.glob("*.kdbx"))
            assert len(snapshots) >= 1
        finally:
            loop.close()


class TestEntryCount:
    """Test entry count property."""

    def test_empty_vault(self, vault):
        assert vault.entry_count == 0

    def test_after_adding_entries(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put("api-keys/a/b", password="1"))
            loop.run_until_complete(vault.put("api-keys/c/d", password="2"))
            assert vault.entry_count == 2
        finally:
            loop.close()


class TestAutoGroupCreation:
    """Test that groups are created automatically for new paths."""

    def test_nested_group_creation(self, vault):
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(vault.put(
                "custom/deeply/nested/secret",
                password="deep",
            ))

            entry = loop.run_until_complete(vault.get("custom/deeply/nested/secret"))
            assert entry is not None
            assert entry["password"] == "deep"
        finally:
            loop.close()


class TestPathValidation:
    """Test path validation and sanitization."""

    def test_valid_paths(self):
        assert validate_path("api-keys/git-service/token") == "api-keys/git-service/token"
        assert validate_path("  api-keys/test  ") == "api-keys/test"
        assert validate_path("/api-keys/test/") == "api-keys/test"

    def test_empty_path(self):
        with pytest.raises(PathValidationError, match="empty"):
            validate_path("")

    def test_whitespace_only(self):
        with pytest.raises(PathValidationError, match="empty"):
            validate_path("   ")

    def test_null_bytes(self):
        with pytest.raises(PathValidationError, match="null"):
            validate_path("api-keys/test\x00/token")

    def test_control_characters(self):
        with pytest.raises(PathValidationError, match="control"):
            validate_path("api-keys/test\x01/token")

    def test_path_traversal(self):
        with pytest.raises(PathValidationError, match="\\.\\."):
            validate_path("api-keys/../system/master")

    def test_dot_component(self):
        with pytest.raises(PathValidationError, match="\\."):
            validate_path("api-keys/./test")

    def test_consecutive_slashes(self):
        with pytest.raises(PathValidationError, match="consecutive"):
            validate_path("api-keys//test")

    def test_too_long_path(self):
        long_path = "a" * 257
        with pytest.raises(PathValidationError, match="maximum length"):
            validate_path(long_path)

    def test_adversarial_traversal_attack(self, vault):
        """Attempting path traversal should fail at the engine level."""
        loop = asyncio.new_event_loop()
        try:
            with pytest.raises(PathValidationError):
                loop.run_until_complete(vault.put(
                    "api-keys/../system/master",
                    password="hacked",
                ))
        finally:
            loop.close()
