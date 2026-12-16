#!/usr/bin/env python3
"""Retrieval-quality harness for the brain store.

Runs a fixed set of real queries (with known-relevant target pages) through
``BrainStore.search`` / ``semantic_search`` / ``hybrid_search`` and reports the
rank of each target plus aggregate recall@k and MRR per mode.

This is a measurement tool, not part of the runtime. It is used to produce the
before/after numbers for the embedding-backend work. It never writes to the
database it is pointed at beyond the store's normal disk-sync bookkeeping, so
always run it against a *copy* of a corpus you care about.

Usage:
    python scripts/eval_search.py --db /path/to/brain.sqlite3 [--limit 10]

Configure the embedding backend via the standard env vars, e.g.:
    BRAIN_EMBEDDING_BASE_URL=http://127.0.0.1:8001 \
    BRAIN_EMBEDDING_MODEL=BAAI/bge-m3 \
    python scripts/eval_search.py --db copy.sqlite3
"""

from __future__ import annotations

import argparse
import tempfile
from dataclasses import dataclass

from brain_notepad.embeddings import configured_embedding_model
from brain_notepad.store import BrainStore


@dataclass(frozen=True)
class Query:
    text: str
    targets: tuple[str, ...]  # "source_id::slug" keys that are relevant
    note: str = ""


# Real queries against the test corpus. Targets are pages a human would expect
# back. Several are deliberate paraphrases (little/no lexical overlap with the
# title) so semantic retrieval is exercised, not just keyword match.
QUERIES: tuple[Query, ...] = (
    Query(
        "cross-service memory sync",
        (
            "alloyium::rules/cross-service-memory-sync",
            "alloyium::specs/brain-sync-contract",
            "docs::refs/notepad-bridge",
        ),
        "headline miss reported during retrieval evaluation",
    ),
    Query(
        "two agents reviewing each other's work before merge",
        (
            "alloyium::rules/peer-review-before-merge",
            "alloyium::rules/cross-agent-review",
        ),
        "paraphrase of the peer review rule",
    ),
    Query(
        "never restart running platform services during diagnostics",
        ("ops::rules/no-touch-running-services",),
        "paraphrase of the no-touch guardrail",
    ),
    Query(
        "agents should save reusable findings without being asked",
        ("ops::standards/autonomous-memory-capture",),
        "paraphrase of the self-learning standard",
    ),
    Query(
        "how to expose a retrieval tool through the message bus",
        ("skills::skillpacks/retrieval-tool-message-bus",),
        "paraphrase of the retrieval bridge skillpack",
    ),
    Query(
        "rank support tickets by customer impact not queue order",
        (
            "support::decisions/customer-impact-ranking",
            "support::decisions/escalation-priority-rules",
            "support::decisions/no-first-in-first-out-default",
        ),
        "paraphrase of priority ranking decisions",
    ),
    Query(
        "do not change model calibration without review",
        ("ml::decisions/calibration-review-required",),
        "paraphrase of the calibration-authorization decision",
    ),
    Query(
        "use git worktrees for isolated parallel work",
        ("hard-rules::hard-rules/use-worktrees",),
        "near-lexical hard rule",
    ),
    Query(
        "manage everything as infrastructure as code",
        ("hard-rules::hard-rules/everything-iac",),
        "near-lexical hard rule",
    ),
    Query(
        "the may 26 data migration incident",
        ("incidents::2026-05-26-data-migration-cascade",),
        "lexical incident lookup",
    ),
    # The next three target LONG pages that are currently hash-embedded (>8192
    # tokens, so they 400'd on the vLLM service and silently fell back to hash).
    # They are invisible to / corrupt bge-m3 semantic search until re-embedded.
    Query(
        "catalog of batter-vs-pitcher and simulator metrics",
        ("analytics::specs/2026-05-28-matchup-sim-metric-catalog",),
        "long hash page (recovered by migration)",
    ),
    Query(
        "implementation plan for integrating signals into the cockpit dashboard",
        ("ops-specs::specs/2026-06-15-cockpit-v2-signal-integration-impl-spec",),
        "long hash page (recovered by migration)",
    ),
    Query(
        "spec for broadcasting and discovering agent skills across the mesh",
        ("ops-specs::a2a/2026-06-14-skill-broadcast-discovery",),
        "long hash page (recovered by migration)",
    ),
)

MODES = ("fts", "semantic", "hybrid")


def _rank_of_targets(results, targets: tuple[str, ...]) -> int | None:
    """Return the best (lowest) 1-based rank at which any target appears."""

    keys = [f"{r.source_id}::{r.slug}" for r in results]
    best: int | None = None
    for target in targets:
        if target in keys:
            rank = keys.index(target) + 1
            best = rank if best is None else min(best, rank)
    return best


def run(db_path: str, limit: int) -> None:
    with tempfile.TemporaryDirectory(prefix="brain-eval-") as content_root:
        store = BrainStore(db_path, content_root=content_root)
        model = configured_embedding_model()
        print(f"DB: {db_path}")
        print(f"Active query-embedding model: {model}")
        print(f"Pages: {len(store.list_pages(limit=500)) } (showing search over full corpus)\n")

        agg = {mode: {"hit5": 0, "hit10": 0, "rr": 0.0} for mode in MODES}
        n = len(QUERIES)
        for q in QUERIES:
            print(f"Q: {q.text!r}  ({q.note})")
            for mode in MODES:
                if mode == "semantic":
                    results = store.semantic_search(q.text, limit=limit)
                elif mode == "hybrid":
                    results = store.hybrid_search(q.text, limit=limit)
                else:
                    results = store.search(q.text, limit=limit)
                rank = _rank_of_targets(results, q.targets)
                shown = f"rank {rank}" if rank else "MISS"
                top = results[0] if results else None
                top_s = f"{top.source_id}::{top.slug}" if top else "-"
                print(f"   {mode:<9} {shown:<8} top1={top_s}")
                if rank:
                    agg[mode]["rr"] += 1.0 / rank
                    if rank <= 5:
                        agg[mode]["hit5"] += 1
                    if rank <= 10:
                        agg[mode]["hit10"] += 1
            print()

        print("=" * 60)
        print(f"AGGREGATE over {n} queries (recall@k = query has a target in top k):")
        print(f"   {'mode':<9} {'recall@5':>9} {'recall@10':>10} {'MRR':>7}")
        for mode in MODES:
            a = agg[mode]
            print(
                f"   {mode:<9} {a['hit5']/n:>9.2f} {a['hit10']/n:>10.2f} {a['rr']/n:>7.3f}"
            )
        store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Brain retrieval-quality harness")
    parser.add_argument("--db", required=True, help="Path to a brain sqlite db (use a copy)")
    parser.add_argument("--limit", type=int, default=10, help="Results per query")
    args = parser.parse_args()
    run(args.db, args.limit)


if __name__ == "__main__":
    main()
