"""
Alloyium Vault Client - Python SDK for agent access.

Provides get_secret(), set_secret(), list_secrets() functions
that agents can use to interact with the vault API.

Usage:
    from vault_client import VaultClient

    vault = VaultClient()  # reads VAULT_TOKEN from env
    token = vault.get("api-keys/git-service/token")
    vault.set("api-keys/newservice/token", password="abc123")
    results = vault.list(group="api-keys")
"""

import os
from typing import Any, Optional

import requests


class VaultError(Exception):
    """Base exception for vault client errors."""

    def __init__(self, message: str, status_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class VaultConnectionError(VaultError):
    """Raised when the vault API is unreachable."""
    pass


class VaultAuthError(VaultError):
    """Raised on 401/403 responses."""
    pass


class VaultNotFoundError(VaultError):
    """Raised when a secret is not found (404)."""
    pass


class VaultClient:
    """Client for the Alloyium Vault API.

    Args:
        url: Vault API URL. Defaults to VAULT_URL env var or http://localhost:8484.
        token: API token. Defaults to VAULT_TOKEN env var.
        timeout: Request timeout in seconds.
    """

    def __init__(
        self,
        url: Optional[str] = None,
        token: Optional[str] = None,
        timeout: int = 10,
    ) -> None:
        self.url = (url or os.environ.get("VAULT_URL", "http://localhost:8484")).rstrip("/")
        self.token = token or os.environ.get("VAULT_TOKEN", "")
        self.timeout = timeout

        if not self.token:
            raise VaultError("No vault token provided. Set VAULT_TOKEN env var or pass token= argument.")

        self._session = requests.Session()
        self._session.headers["Authorization"] = f"Bearer {self.token}"

    def close(self) -> None:
        """Close the underlying HTTP session and release connection pools."""
        if self._session:
            self._session.close()

    def __enter__(self) -> "VaultClient":
        """Support use as a context manager."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close session on context manager exit."""
        self.close()

    def __del__(self) -> None:
        """Best-effort cleanup on garbage collection."""
        try:
            self.close()
        except Exception:
            pass

    def _request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        """Make an HTTP request with timeout applied.

        All requests go through this method to ensure timeout is always set.
        """
        kwargs.setdefault("timeout", self.timeout)
        try:
            return self._session.request(method, url, **kwargs)
        except requests.ConnectionError:
            raise VaultConnectionError(
                f"Cannot connect to vault at {self.url}. Is the vault API running?"
            )
        except requests.Timeout:
            raise VaultConnectionError(
                f"Request to vault at {self.url} timed out after {self.timeout}s"
            )

    def _handle_response(self, response: requests.Response) -> None:
        """Handle HTTP error responses."""
        if response.status_code == 401:
            raise VaultAuthError("Invalid or expired vault token", 401)
        elif response.status_code == 403:
            raise VaultAuthError(
                f"Token not authorized for this operation: {response.text}",
                403,
            )
        elif response.status_code == 404:
            raise VaultNotFoundError(response.text, 404)
        elif response.status_code >= 400:
            raise VaultError(
                f"Vault API error ({response.status_code}): {response.text}",
                response.status_code,
            )

    def get(self, path: str, field: str = "password") -> str:
        """Get a single field value from a secret (default: password).

        Args:
            path: Secret path (e.g., 'api-keys/git-service/token').
            field: Field name to retrieve (default: 'password').

        Returns:
            The field value as a string.

        Raises:
            VaultNotFoundError: If the secret or field doesn't exist.
            VaultAuthError: If the token doesn't have access.
        """
        r = self._request("GET", f"{self.url}/v1/secrets/{path}/field/{field}")
        self._handle_response(r)
        return r.text

    def get_entry(self, path: str) -> dict[str, Any]:
        """Get a full secret entry with all fields.

        Args:
            path: Secret path.

        Returns:
            Dict with all entry fields (path, username, password, url, notes, etc.).
        """
        r = self._request("GET", f"{self.url}/v1/secrets/{path}")
        self._handle_response(r)
        return r.json()

    def set(
        self,
        path: str,
        password: Optional[str] = None,
        username: Optional[str] = None,
        url: Optional[str] = None,
        notes: Optional[str] = None,
        tags: Optional[list[str]] = None,
        attributes: Optional[dict[str, str]] = None,
    ) -> dict[str, Any]:
        """Create or update a secret entry.

        Args:
            path: Secret path (e.g., 'api-keys/newservice/token').
            password: The secret value.
            username: Username/account name.
            url: Service URL.
            notes: Description or usage notes.
            tags: List of tags for categorization.
            attributes: Custom key-value attributes.

        Returns:
            Dict with the created/updated entry.
        """
        data: dict[str, Any] = {}
        if password is not None:
            data["password"] = password
        if username is not None:
            data["username"] = username
        if url is not None:
            data["url"] = url
        if notes is not None:
            data["notes"] = notes
        if tags is not None:
            data["tags"] = tags
        if attributes is not None:
            data["attributes"] = attributes

        r = self._request("PUT", f"{self.url}/v1/secrets/{path}", json=data)
        self._handle_response(r)
        return r.json()

    def delete(self, path: str, permanent: bool = False) -> dict[str, Any]:
        """Delete a secret entry.

        Args:
            path: Secret path.
            permanent: If True, permanently delete. Otherwise, move to recycle bin.

        Returns:
            Confirmation dict.
        """
        params = {"permanent": str(permanent).lower()} if permanent else {}
        r = self._request("DELETE", f"{self.url}/v1/secrets/{path}", params=params)
        self._handle_response(r)
        return r.json()

    def list(
        self,
        search: Optional[str] = None,
        group: Optional[str] = None,
        tag: Optional[str] = None,
        include_secrets: bool = False,
    ) -> list[dict[str, Any]]:
        """Search/list secrets.

        Args:
            search: Text search query.
            group: Filter by group path prefix.
            tag: Filter by tag.
            include_secrets: Include password values in results.

        Returns:
            List of matching entries.
        """
        params: dict[str, str] = {}
        if search:
            params["search"] = search
        if group:
            params["group"] = group
        if tag:
            params["tag"] = tag
        if include_secrets:
            params["include_secrets"] = "true"

        r = self._request("GET", f"{self.url}/v1/secrets/", params=params)
        self._handle_response(r)
        return r.json()

    def health(self) -> dict[str, Any]:
        """Check vault API health.

        Returns:
            Dict with status.
        """
        r = self._request("GET", f"{self.url}/v1/health")
        self._handle_response(r)
        return r.json()

    def backup(self) -> dict[str, Any]:
        """Trigger an immediate vault backup (admin only).

        Returns:
            Dict with backup path.
        """
        r = self._request("POST", f"{self.url}/v1/backup")
        self._handle_response(r)
        return r.json()


# ─── Convenience functions ──────────────────────────────────

_default_client: Optional[VaultClient] = None


def _get_client() -> VaultClient:
    """Get or create the default vault client singleton."""
    global _default_client
    if _default_client is None:
        _default_client = VaultClient()
    return _default_client


def get_secret(path: str, field: str = "password") -> str:
    """Get a secret value. Convenience wrapper around VaultClient.get().

    Usage:
        from vault_client import get_secret
        token = get_secret("api-keys/git-service/token")
    """
    return _get_client().get(path, field)


def set_secret(path: str, password: str, **kwargs: Any) -> dict[str, Any]:
    """Set a secret value. Convenience wrapper around VaultClient.set().

    Usage:
        from vault_client import set_secret
        set_secret("api-keys/newservice/token", "abc123", notes="My new token")
    """
    return _get_client().set(path, password=password, **kwargs)


def list_secrets(
    search: Optional[str] = None,
    group: Optional[str] = None,
    tag: Optional[str] = None,
) -> list[dict[str, Any]]:
    """List secrets. Convenience wrapper around VaultClient.list().

    Usage:
        from vault_client import list_secrets
        entries = list_secrets(group="api-keys")
    """
    return _get_client().list(search=search, group=group, tag=tag)
