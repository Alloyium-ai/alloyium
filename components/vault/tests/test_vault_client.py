"""Tests for the Vault Client (Python SDK)."""

import os
import unittest.mock

import pytest

from vault_client import VaultClient, VaultError, VaultConnectionError


class TestVaultClientInit:
    """Test client initialization."""

    def test_requires_token(self):
        """Client should raise if no token provided."""
        os.environ.pop("VAULT_TOKEN", None)
        with pytest.raises(VaultError, match="No vault token"):
            VaultClient(token="")

    def test_accepts_explicit_token(self):
        """Client should accept explicit token."""
        client = VaultClient(url="http://localhost:9999", token="test-token")
        assert client.token == "test-token"
        assert client.url == "http://localhost:9999"

    def test_reads_env_vars(self):
        """Client should read URL and token from environment."""
        os.environ["VAULT_URL"] = "http://vault:8484"
        os.environ["VAULT_TOKEN"] = "env-token"
        try:
            client = VaultClient()
            assert client.url == "http://vault:8484"
            assert client.token == "env-token"
        finally:
            del os.environ["VAULT_URL"]
            del os.environ["VAULT_TOKEN"]

    def test_strips_trailing_slash(self):
        """URL should not have trailing slash."""
        client = VaultClient(url="http://localhost:8484/", token="t")
        assert client.url == "http://localhost:8484"

    def test_timeout_applied_to_requests(self):
        """Verify timeout is passed to each request."""
        import requests
        client = VaultClient(url="http://localhost:9999", token="test-token", timeout=5)

        # Mock the session.request to verify timeout is passed
        with unittest.mock.patch.object(client._session, "request") as mock_req:
            mock_resp = unittest.mock.Mock()
            mock_resp.status_code = 200
            mock_resp.json.return_value = {"status": "ok"}
            mock_req.return_value = mock_resp

            client.health()
            mock_req.assert_called_once()
            _, kwargs = mock_req.call_args
            assert kwargs.get("timeout") == 5

    def test_connection_error_handled(self):
        """Connection errors should raise VaultConnectionError."""
        import requests
        client = VaultClient(url="http://localhost:9999", token="test-token", timeout=1)

        with unittest.mock.patch.object(
            client._session, "request", side_effect=requests.ConnectionError("refused")
        ):
            with pytest.raises(VaultConnectionError, match="Cannot connect"):
                client.health()

    def test_timeout_error_handled(self):
        """Timeout errors should raise VaultConnectionError."""
        import requests
        client = VaultClient(url="http://localhost:9999", token="test-token", timeout=1)

        with unittest.mock.patch.object(
            client._session, "request", side_effect=requests.Timeout("timed out")
        ):
            with pytest.raises(VaultConnectionError, match="timed out"):
                client.health()


class TestVaultClientContextManager:
    """Test client context manager and cleanup."""

    def test_context_manager(self):
        """Client should support use as a context manager."""
        with VaultClient(url="http://localhost:9999", token="test-token") as client:
            assert client.url == "http://localhost:9999"
        # After exit, session should be closed (no assertion needed,
        # just verify no exception is raised)

    def test_close_method(self):
        """Client should have a close() method."""
        client = VaultClient(url="http://localhost:9999", token="test-token")
        client.close()
        # Calling close again should be safe
        client.close()

    def test_context_manager_on_exception(self):
        """Session should be closed even if an exception occurs."""
        import requests
        try:
            with VaultClient(url="http://localhost:9999", token="test-token") as client:
                with unittest.mock.patch.object(
                    client._session, "request", side_effect=requests.ConnectionError("refused")
                ):
                    client.health()
        except VaultConnectionError:
            pass
        # Session close was called by __exit__


class TestConvenienceFunctions:
    """Test the module-level convenience functions."""

    def test_import(self):
        """Convenience functions should be importable."""
        from vault_client import get_secret, set_secret, list_secrets
        assert callable(get_secret)
        assert callable(set_secret)
        assert callable(list_secrets)
