"""Shared test configuration.

Tests must be hermetic and never touch a real embedding service, so force the
deterministic hash backend and clear any service env the host might have set.
Individual tests that exercise the HTTP backend re-set these via monkeypatch.
"""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _hermetic_embeddings(monkeypatch):
    monkeypatch.setenv("BRAIN_EMBEDDING_BACKEND", "hash")
    monkeypatch.delenv("BRAIN_EMBEDDING_BASE_URL", raising=False)
    monkeypatch.delenv("BRAIN_EMBEDDING_ENDPOINT", raising=False)
    monkeypatch.delenv("BRAIN_EMBEDDING_REQUIRE_REMOTE", raising=False)
    monkeypatch.delenv("BRAIN_EMBEDDING_FALLBACK_LOCAL", raising=False)
    yield
