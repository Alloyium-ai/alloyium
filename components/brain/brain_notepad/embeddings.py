"""Embedding helpers for the brain store.

Backends are pluggable and selected with ``BRAIN_EMBEDDING_BACKEND``:

* ``http``  — real neural embeddings from an OpenAI-compatible / TEI HTTP
  service (e.g. a vLLM/TEI ``BAAI/bge-m3`` server). This is the production path
  when an embedding service is configured.
* ``hash``  — dependency-free deterministic hashing vector. It is **not** a
  real semantic model; it exists only as an offline / test / air-gapped
  fallback so the brain keeps working with no model service.
* ``auto`` (default) — ``http`` when a service is configured
  (``BRAIN_EMBEDDING_BASE_URL`` or ``BRAIN_EMBEDDING_ENDPOINT``), else ``hash``.

Environment variables:

==============================  ====================================================
``BRAIN_EMBEDDING_BACKEND``     ``auto`` | ``http`` | ``hash`` (default ``auto``)
``BRAIN_EMBEDDING_BASE_URL``    service base, e.g. ``http://127.0.0.1:8001``
``BRAIN_EMBEDDING_ENDPOINT``    full embeddings URL (overrides BASE_URL)
``BRAIN_EMBEDDING_MODEL``       model id, e.g. ``BAAI/bge-m3``
``BRAIN_EMBEDDING_TIMEOUT``     per-request seconds (default ``30``)
``BRAIN_EMBEDDING_MAX_CHARS``   input char cap before send (default ``16000``)
``BRAIN_EMBEDDING_FALLBACK_LOCAL``  ``1`` = hash fallback on remote failure (default ``1``)
``BRAIN_EMBEDDING_REQUIRE_REMOTE``  ``1`` = never silently fall back to hash; raise (default ``0``)
==============================  ====================================================

The previous behaviour (silent hash fallback when the remote 400'd on inputs
over the model's context window) is what poisoned a real index with a mix of
1024-dim neural vectors and 256-dim hash vectors. Two defenses live here now:
the HTTP path shrinks and retries over-long inputs instead of failing, and
``REQUIRE_REMOTE`` lets a deployment refuse to degrade silently.
"""

from __future__ import annotations

import hashlib
import logging
import math
import os
import re
from dataclasses import dataclass
from typing import Any

import requests


DEFAULT_EMBEDDING_MODEL = "local-hash-v1"
DEFAULT_REMOTE_EMBEDDING_MODEL = "BAAI/bge-m3"
DEFAULT_EMBEDDING_DIMENSIONS = 256
# Lowered from 24000: bge-m3 caps at 8192 tokens and vLLM hard-400s (no
# truncation) over that. 16000 chars is safely under the window even for
# token-dense content; the shrink-retry below is the final safety net.
DEFAULT_REMOTE_MAX_CHARS = 16000
TOKEN_RE = re.compile(r"[a-z0-9][a-z0-9_-]{1,}", re.I)

log = logging.getLogger("brain_notepad.embeddings")

_warned_fallback = False


@dataclass(frozen=True)
class EmbeddingResult:
    """One embedding vector plus the model/provider label that produced it."""

    vector: list[float]
    model: str


def content_hash(text: str) -> str:
    """Return a stable digest for embedding cache invalidation."""

    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _normalize_vector(values: list[float]) -> list[float]:
    """Return a unit-length vector unless the input is all zeros."""

    magnitude = math.sqrt(sum(value * value for value in values))
    if magnitude == 0:
        return values
    return [value / magnitude for value in values]


def embed_text_local(text: str, *, dimensions: int = DEFAULT_EMBEDDING_DIMENSIONS) -> EmbeddingResult:
    """Embed text into a normalized deterministic hashing vector."""

    vector = [0.0] * dimensions
    for token in TOKEN_RE.findall(text.lower()):
        digest = hashlib.blake2b(token.encode("utf-8"), digest_size=8).digest()
        bucket = int.from_bytes(digest[:4], "big") % dimensions
        sign = 1.0 if digest[4] & 1 else -1.0
        vector[bucket] += sign
    return EmbeddingResult(vector=_normalize_vector(vector), model=DEFAULT_EMBEDDING_MODEL)


def _extract_embedding(payload: Any) -> list[float]:
    """Extract an embedding vector from common local/OpenAI response shapes."""

    embedding: Any
    if isinstance(payload, dict) and isinstance(payload.get("data"), list):
        first = payload["data"][0] if payload["data"] else {}
        embedding = first.get("embedding") if isinstance(first, dict) else first
    elif isinstance(payload, dict) and "embedding" in payload:
        embedding = payload["embedding"]
    elif isinstance(payload, dict) and "embeddings" in payload:
        embeddings = payload["embeddings"]
        embedding = embeddings[0] if isinstance(embeddings, list) and embeddings else embeddings
    elif isinstance(payload, list) and payload and isinstance(payload[0], list):
        embedding = payload[0]
    else:
        embedding = payload
    if not isinstance(embedding, list) or not embedding:
        raise ValueError("embedding response did not contain a vector")
    return [float(value) for value in embedding]


def _extract_embeddings_batch(payload: Any) -> list[list[float]]:
    """Extract an ordered list of vectors from a batched OpenAI/TEI response."""

    if isinstance(payload, dict) and isinstance(payload.get("data"), list):
        items = payload["data"]
        ordered = sorted(items, key=lambda d: d.get("index", 0) if isinstance(d, dict) else 0)
        return [
            [float(v) for v in (item.get("embedding") if isinstance(item, dict) else item)]
            for item in ordered
        ]
    if isinstance(payload, dict) and isinstance(payload.get("embeddings"), list):
        return [[float(v) for v in vec] for vec in payload["embeddings"]]
    if isinstance(payload, list) and payload and isinstance(payload[0], list):
        return [[float(v) for v in vec] for vec in payload]
    raise ValueError("batch embedding response did not contain vectors")


def resolve_backend() -> str:
    """Return the active embedding backend: ``http`` or ``hash``."""

    backend = os.getenv("BRAIN_EMBEDDING_BACKEND", "auto").strip().lower()
    if backend in {"http", "hash"}:
        return backend
    if os.getenv("BRAIN_EMBEDDING_BASE_URL") or os.getenv("BRAIN_EMBEDDING_ENDPOINT"):
        return "http"
    return "hash"


def _remote_config() -> tuple[str, str, str, float, int]:
    """Return (base_url, endpoint, model, timeout, max_chars) for the service."""

    base_url = os.getenv("BRAIN_EMBEDDING_BASE_URL", "").strip().rstrip("/")
    endpoint = os.getenv("BRAIN_EMBEDDING_ENDPOINT", "").strip()
    if not base_url and not endpoint:
        raise RuntimeError("BRAIN_EMBEDDING_BASE_URL or BRAIN_EMBEDDING_ENDPOINT is required")
    model = os.getenv("BRAIN_EMBEDDING_MODEL", DEFAULT_REMOTE_EMBEDDING_MODEL)
    timeout = float(os.getenv("BRAIN_EMBEDDING_TIMEOUT", "30"))
    max_chars = max(1, int(os.getenv("BRAIN_EMBEDDING_MAX_CHARS", str(DEFAULT_REMOTE_MAX_CHARS))))
    return base_url, endpoint, model, timeout, max_chars


def _post_embedding(endpoint: str, payload: dict[str, Any], timeout: float) -> Any:
    """POST to an embedding endpoint and return the decoded JSON payload."""

    response = requests.post(endpoint, json=payload, timeout=timeout)
    response.raise_for_status()
    return response.json()


def _looks_like_context_length_error(exc: Exception) -> bool:
    """True when an HTTP error is the model rejecting an over-long input."""

    response = getattr(exc, "response", None)
    if response is None or getattr(response, "status_code", None) != 400:
        return False
    body = ""
    try:
        body = response.text or ""
    except Exception:  # pragma: no cover - defensive
        body = ""
    body = body.lower()
    return (
        "context length" in body
        or "maximum context" in body
        or "longer than the maximum" in body
        or "too long" in body
        or ("reduce" in body and "input" in body)
    )


def _shrink_caps(max_chars: int) -> list[int]:
    """Descending input-length caps used to retry over-long inputs."""

    caps: list[int] = []
    for factor in (1.0, 0.6, 0.35, 0.2, 0.1):
        cap = max(1, int(max_chars * factor))
        if cap not in caps:
            caps.append(cap)
    return caps


def _post_to_service(text: str, *, base_url: str, endpoint: str, model: str, timeout: float) -> list[float]:
    """POST one input to the OpenAI endpoint, falling back to the TEI route."""

    openai_endpoint = endpoint or f"{base_url}/v1/embeddings"
    try:
        return _extract_embedding(_post_embedding(openai_endpoint, {"model": model, "input": text}, timeout))
    except requests.HTTPError as exc:
        if endpoint or exc.response is None or exc.response.status_code not in {404, 405}:
            raise
        return _extract_embedding(_post_embedding(f"{base_url}/embed", {"inputs": text}, timeout))


def embed_text_http(text: str) -> EmbeddingResult:
    """Embed text through the configured HTTP embedding service.

    Over-long inputs (which the model rejects with a context-length 400) are
    truncated and retried instead of erroring, so a long page yields a real
    embedding of its head rather than silently degrading to a hash vector.
    """

    base_url, endpoint, model, timeout, max_chars = _remote_config()
    last_exc: Exception | None = None
    for cap in _shrink_caps(max_chars):
        try:
            vector = _post_to_service(text[:cap], base_url=base_url, endpoint=endpoint, model=model, timeout=timeout)
            return EmbeddingResult(vector=_normalize_vector(vector), model=model)
        except requests.HTTPError as exc:
            last_exc = exc
            if _looks_like_context_length_error(exc):
                continue  # input still too long: shrink and retry
            raise
    raise last_exc or RuntimeError("embedding service returned no vector")


def embed_texts_http_batch(texts: list[str]) -> list[EmbeddingResult]:
    """Embed many inputs in one OpenAI-style request (input as a list)."""

    base_url, endpoint, model, timeout, max_chars = _remote_config()
    chunks = [(text[:max_chars] or " ") for text in texts]
    openai_endpoint = endpoint or f"{base_url}/v1/embeddings"
    payload = _post_embedding(openai_endpoint, {"model": model, "input": chunks}, max(timeout, 60.0))
    vectors = _extract_embeddings_batch(payload)
    if len(vectors) != len(texts):
        raise ValueError(f"batch returned {len(vectors)} vectors for {len(texts)} inputs")
    return [EmbeddingResult(vector=_normalize_vector(vec), model=model) for vec in vectors]


def configured_embedding_model() -> str:
    """Return the active model label without making a network request."""

    if resolve_backend() == "http":
        return os.getenv("BRAIN_EMBEDDING_MODEL", DEFAULT_REMOTE_EMBEDDING_MODEL)
    return DEFAULT_EMBEDDING_MODEL


def embedding_backend_info() -> dict[str, Any]:
    """Return a small dict describing the active backend (for logs/health)."""

    backend = resolve_backend()
    return {
        "backend": backend,
        "model": configured_embedding_model(),
        "service": (os.getenv("BRAIN_EMBEDDING_ENDPOINT") or os.getenv("BRAIN_EMBEDDING_BASE_URL") or ""),
        "degraded": backend == "hash",
    }


def _warn_fallback(exc: Exception) -> None:
    """Warn once per process when a remote backend degrades to hash."""

    global _warned_fallback
    if not _warned_fallback:
        log.warning(
            "embedding service unavailable (%s); falling back to DEGRADED local hash "
            "vectors — semantic recall will be poor until the service returns and "
            "embeddings are rebuilt",
            exc,
        )
        _warned_fallback = True


def embed_text_result(text: str) -> EmbeddingResult:
    """Embed text with the active backend, honoring the fallback policy."""

    if resolve_backend() == "hash":
        return embed_text_local(text)
    try:
        return embed_text_http(text)
    except Exception as exc:
        if os.getenv("BRAIN_EMBEDDING_REQUIRE_REMOTE", "0") == "1":
            raise
        if os.getenv("BRAIN_EMBEDDING_FALLBACK_LOCAL", "1") != "1":
            raise
        _warn_fallback(exc)
        return embed_text_local(text)


def embed_texts_result(texts: list[str]) -> list[EmbeddingResult]:
    """Embed many texts, batching the HTTP backend where possible.

    Falls back to per-item embedding (which carries the shrink-retry and the
    fallback policy) if the batch request fails for any reason.
    """

    if not texts:
        return []
    if resolve_backend() == "hash":
        return [embed_text_local(text) for text in texts]
    try:
        return embed_texts_http_batch(texts)
    except Exception as exc:
        log.info("batch embedding failed (%s); retrying per-item", exc)
        return [embed_text_result(text) for text in texts]


def embed_text(text: str, *, dimensions: int = DEFAULT_EMBEDDING_DIMENSIONS) -> list[float]:
    """Return only the embedding vector for callers that do not need metadata."""

    if resolve_backend() == "http":
        return embed_text_result(text).vector
    return embed_text_local(text, dimensions=dimensions).vector


def cosine_similarity(left: list[float], right: list[float]) -> float:
    """Return cosine similarity for two already-normalized vectors.

    Vectors of different lengths come from different embedding models and are
    not comparable; returning 0.0 (rather than silently truncating to the
    shorter one) prevents cross-model garbage scores from polluting results.
    """

    if len(left) != len(right):
        return 0.0
    return sum(a * b for a, b in zip(left, right))
