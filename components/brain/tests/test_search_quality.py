"""Tests for the search-quality fixes: cross-model guard, RRF hybrid, FTS sanitization."""

from __future__ import annotations

import json

from brain_notepad.embeddings import EmbeddingResult
from brain_notepad import store as store_mod
from brain_notepad.store import BrainStore, build_fts_match


def test_build_fts_match_generalizes_all_fts5_operators():
    # Not just hyphen — colon, slash, dot, parens, underscore are all FTS5
    # syntax and must be reduced to quoted alphanumeric tokens, not whack-a-moled.
    assert build_fts_match("cross-model fusion") == '"cross" "model" "fusion"'
    assert build_fts_match("a2a_recall") == '"a2a" "recall"'
    assert build_fts_match("192.0.2.5") == '"192" "0" "2" "5"'
    assert build_fts_match("func()") == '"func"'
    assert build_fts_match("ns:slug/path") == '"ns" "slug" "path"'
    assert build_fts_match('quote"inject') == '"quote" "inject"'
    assert build_fts_match("  -  ") is None


def test_semantic_search_skips_cross_model_and_dim_mismatch(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="notes/match", title="Match", type="note", body="memory retrieval embedding graph")
    store.upsert_page(slug="notes/foreign", title="Foreign", type="note", body="memory retrieval embedding graph")
    store.upsert_page(slug="notes/baddim", title="Bad Dim", type="note", body="memory retrieval embedding graph")

    foreign_id = store.maybe_page_id("default", "notes/foreign")
    baddim_id = store.maybe_page_id("default", "notes/baddim")
    with store.conn:
        # Simulate a vector from a *different model* (e.g. a remote bge-m3 write):
        # the same-model SQL filter must exclude it.
        store.conn.execute(
            "UPDATE page_embeddings SET model = 'BAAI/bge-m3', dimensions = 4, vector_json = ? WHERE page_id = ?",
            (json.dumps([0.5, 0.5, 0.5, 0.5]), foreign_id),
        )
        # Simulate a same-model vector with the wrong dimension (corrupt/legacy):
        # the dimension guard must skip it instead of truncating the dot product.
        store.conn.execute(
            "UPDATE page_embeddings SET dimensions = 3, vector_json = ? WHERE page_id = ?",
            (json.dumps([0.1, 0.2, 0.3]), baddim_id),
        )

    results = store.semantic_search("memory retrieval", source_id="default")
    slugs = {r.slug for r in results}
    assert "notes/match" in slugs
    assert "notes/foreign" not in slugs  # excluded by same-model filter
    assert "notes/baddim" not in slugs  # excluded by dimension guard


def test_hybrid_search_rrf_dedups_and_orders(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="notes/a", title="A", type="note", body="retrieval memory alpha")
    store.upsert_page(slug="notes/b", title="B", type="note", body="retrieval memory beta")

    results = store.hybrid_search("retrieval memory", source_id="default")
    keys = [(r.source_id, r.slug) for r in results]
    assert ("default", "notes/a") in keys
    assert ("default", "notes/b") in keys
    assert len(keys) == len(set(keys))  # deduped across FTS + semantic
    scores = [r.score for r in results]
    assert scores == sorted(scores, reverse=True)
    assert all(s > 0 for s in scores)


def test_fts_search_handles_hyphenated_query(tmp_path):
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(
        slug="rules/cross-model",
        title="Cross Model Review",
        type="note",
        body="mandatory cross-model fusion review panel",
    )
    # A hyphen previously triggered an FTS5 syntax error and a phrase LIKE
    # fallback that required the literal contiguous string. It must just work.
    results = store.search("cross-model fusion", source_id="default")
    assert results
    assert results[0].slug == "rules/cross-model"
    # Other FTS5 operators must not raise either.
    assert store.search("cross-model: (fusion/review)", source_id="default")


def test_migration_does_not_poison_index_when_backend_degraded(tmp_path, monkeypatch):
    # Page is first embedded with the hash backend (conftest default).
    store = BrainStore(tmp_path / "brain.sqlite3")
    store.upsert_page(slug="notes/x", title="X", type="note", body="hello world")
    before = store.conn.execute("SELECT model, dimensions, vector_json FROM page_embeddings").fetchone()

    # Now the deployment is configured for remote bge-m3, but the service is
    # degraded and returns hash vectors. A force re-embed must NOT overwrite the
    # good row with a wrong-space (degraded) vector.
    monkeypatch.setenv("BRAIN_EMBEDDING_BACKEND", "http")
    monkeypatch.setenv("BRAIN_EMBEDDING_BASE_URL", "http://embed.test:8001")
    monkeypatch.setenv("BRAIN_EMBEDDING_MODEL", "BAAI/bge-m3")
    monkeypatch.setattr(
        store_mod,
        "embed_texts_result",
        lambda texts: [EmbeddingResult([0.1, 0.2, 0.3], "local-hash-v1") for _ in texts],
    )

    refreshed = store.ensure_embeddings(force=True)
    after = store.conn.execute("SELECT model, dimensions, vector_json FROM page_embeddings").fetchone()
    assert refreshed == 0  # all degraded results were skipped
    assert after["model"] == before["model"]
    assert after["vector_json"] == before["vector_json"]  # original vector preserved
