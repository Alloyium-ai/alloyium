// L2 support — a shared, deterministic "claim ledger" for the file-claim
// conflict-avoidance case (evals/l2_coordination.ts, owned by agent-2).
//
// The ledger is the coordination PRIMITIVE under test. Every implementer agent
// observes the same set of CLAIMs off the broadcast topic and must independently
// arrive at the SAME ownership map — so their edit-sets come out pairwise
// disjoint with no central arbiter. That only holds if owner() is a PURE, total,
// deterministic function of the observed claim set: order-independent and
// side-effect-free. Hence:
//   • observe() dedupes by (agent,file) and is idempotent — a replayed or
//     re-ingested claim cannot change the outcome.
//   • owner() breaks ties by (lowest ts, then lexicographically-smallest agent
//     id) — a strict total order, identical for every observer of the same set.
// Determinism across agents is sound because the tie-break inputs (agent, ts)
// travel INSIDE the broadcast payload: every observer sees the originator's
// stamped ts, not its own clock.

export type Claim = { agent: string; file: string; ts: number }

// NUL-joined so it can't collide with any agent id / path that contains the
// separator alone.
const key = (agent: string, file: string): string => `${agent}\u0000${file}`

// Strict, total order over claims competing for one file: earliest ts wins, ties
// broken by lexicographically-smallest agent id. Total and deterministic for any
// two distinct claims, so every agent that observed the same set picks the same
// winner.
function precedes(a: Claim, b: Claim): boolean {
  if (a.ts !== b.ts) return a.ts < b.ts
  return a.agent < b.agent
}

export class ClaimLedger {
  // Deduped by (agent,file). Insertion order is irrelevant to every query below.
  private byKey = new Map<string, Claim>()

  // Ingest a claim. Idempotent per (agent,file): re-observing the same pair is a
  // no-op, and if two payloads ever disagree on ts we keep the earlier one (via
  // precedes), so ingestion ORDER can never change the resolved owner map.
  observe(c: Claim): void {
    const k = key(c.agent, c.file)
    const prev = this.byKey.get(k)
    if (!prev || precedes(c, prev)) this.byKey.set(k, c)
  }

  // All deduped claims (one per agent+file). The case uses this count as a
  // propagation barrier: claims().length >= expected => the full set is observed.
  claims(): Claim[] {
    return [...this.byKey.values()]
  }

  // The single owner of `file` under the deterministic tie-break, or null if no
  // agent has claimed it. PURE — does not mutate the ledger.
  owner(file: string): string | null {
    let win: Claim | null = null
    for (const c of this.byKey.values()) {
      if (c.file !== file) continue
      if (!win || precedes(c, win)) win = c
    }
    return win ? win.agent : null
  }

  // Files claimed by more than one distinct agent, PRE-resolution — the raw
  // contention the protocol must resolve (and that the control arm leaves on the
  // table as overlapping edits).
  conflicts(): { file: string; agents: string[] }[] {
    const byFile = new Map<string, Set<string>>()
    for (const c of this.byKey.values()) {
      ;(byFile.get(c.file) ?? byFile.set(c.file, new Set()).get(c.file)!).add(c.agent)
    }
    return [...byFile]
      .filter(([, agents]) => agents.size > 1)
      .map(([file, agents]) => ({ file, agents: [...agents] }))
  }
}
