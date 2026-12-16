"""Tests for the pluggable embedding backend and its safety nets."""

from __future__ import annotations

import math

import pytest
import requests

from brain_notepad import embeddings as emb


class FakeResp:
    def __init__(self, status: int, payload=None, text: str = ""):
        self.status_code = status
        self._payload = payload
        self.text = text

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(response=self)


def _use_http(monkeypatch, *, max_chars: int | None = None):
    monkeypatch.setenv("BRAIN_EMBEDDING_BACKEND", "http")
    monkeypatch.setenv("BRAIN_EMBEDDING_BASE_URL", "http://embed.test:8001")
    monkeypatch.setenv("BRAIN_EMBEDDING_MODEL", "BAAI/bge-m3")
    if max_chars is not None:
        monkeypatch.setenv("BRAIN_EMBEDDING_MAX_CHARS", str(max_chars))


def test_resolve_backend(monkeypatch):
    monkeypatch.setenv("BRAIN_EMBEDDING_BACKEND", "hash")
    assert emb.resolve_backend() == "hash"
    monkeypatch.setenv("BRAIN_EMBEDDING_BACKEND", "auto")
    monkeypatch.delenv("BRAIN_EMBEDDING_BASE_URL", raising=False)
    assert emb.resolve_backend() == "hash"
    monkeypatch.setenv("BRAIN_EMBEDDING_BASE_URL", "http://x:8001")
    assert emb.resolve_backend() == "http"


def test_extract_embedding_shapes():
    assert emb._extract_embedding({"data": [{"embedding": [1.0, 2.0]}]}) == [1.0, 2.0]
    assert emb._extract_embedding({"embedding": [3.0]}) == [3.0]
    assert emb._extract_embedding({"embeddings": [[4.0, 5.0]]}) == [4.0, 5.0]
    assert emb._extract_embedding([[6.0, 7.0]]) == [6.0, 7.0]
    with pytest.raises(ValueError):
        emb._extract_embedding({"nope": 1})


def test_http_openai_shape_normalized(monkeypatch):
    _use_http(monkeypatch)

    def fake_post(url, json=None, timeout=None):
        assert url.endswith("/v1/embeddings")
        assert json["model"] == "BAAI/bge-m3"
        return FakeResp(200, {"data": [{"embedding": [3.0, 4.0]}], "model": "BAAI/bge-m3"})

    monkeypatch.setattr(emb.requests, "post", fake_post)
    result = emb.embed_text_result("hello")
    assert result.model == "BAAI/bge-m3"
    assert math.isclose(sum(v * v for v in result.vector), 1.0, rel_tol=1e-6)
    assert math.isclose(result.vector[0], 0.6, rel_tol=1e-6)


def test_http_shrink_retry_on_context_length(monkeypatch):
    _use_http(monkeypatch, max_chars=1000)
    calls = {"n": 0, "lens": []}

    def fake_post(url, json=None, timeout=None):
        calls["n"] += 1
        length = len(json["input"])
        calls["lens"].append(length)
        if length > 300:
            return FakeResp(
                400,
                {"object": "error", "message": "maximum context length is 8192 tokens"},
                text="This model's maximum context length is 8192 tokens.",
            )
        return FakeResp(200, {"data": [{"embedding": [1.0, 0.0]}]})

    monkeypatch.setattr(emb.requests, "post", fake_post)
    result = emb.embed_text_result("x" * 1000)
    # It must have retried with progressively shorter inputs and then succeeded
    # with a REAL vector — never silently degrading to a hash vector.
    assert result.model == "BAAI/bge-m3"
    assert calls["n"] >= 2
    assert calls["lens"] == sorted(calls["lens"], reverse=True)
    assert calls["lens"][-1] <= 300


def test_require_remote_raises_instead_of_hash(monkeypatch):
    _use_http(monkeypatch)
    monkeypatch.setenv("BRAIN_EMBEDDING_REQUIRE_REMOTE", "1")

    def fake_post(url, json=None, timeout=None):
        raise requests.ConnectionError("service down")

    monkeypatch.setattr(emb.requests, "post", fake_post)
    with pytest.raises(Exception):
        emb.embed_text_result("hello")


def test_fallback_to_hash_when_allowed(monkeypatch):
    _use_http(monkeypatch)

    def fake_post(url, json=None, timeout=None):
        raise requests.ConnectionError("service down")

    monkeypatch.setattr(emb.requests, "post", fake_post)
    result = emb.embed_text_result("hello")
    assert result.model == emb.DEFAULT_EMBEDDING_MODEL  # degraded to hash


def test_batch_preserves_input_order(monkeypatch):
    _use_http(monkeypatch)

    def fake_post(url, json=None, timeout=None):
        assert isinstance(json["input"], list)
        # Return out-of-order to prove we sort by index.
        return FakeResp(
            200,
            {"data": [{"index": 1, "embedding": [1.0, 0.0]}, {"index": 0, "embedding": [0.0, 2.0]}]},
        )

    monkeypatch.setattr(emb.requests, "post", fake_post)
    results = emb.embed_texts_result(["first", "second"])
    assert results[0].vector == [0.0, 1.0]  # index 0, normalized
    assert results[1].vector == [1.0, 0.0]  # index 1


def test_cosine_length_safe():
    assert emb.cosine_similarity([1.0, 0.0, 0.0], [1.0, 0.0]) == 0.0
    assert math.isclose(emb.cosine_similarity([0.6, 0.8], [0.6, 0.8]), 1.0, rel_tol=1e-9)
