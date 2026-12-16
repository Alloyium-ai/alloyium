// L2 — multi-agent coordination evals. Where L1 exercised DYADIC handoff, L2
// exercises N-way coordination under CONTENTION: many implementer agents racing
// for the same files, and the protocol that keeps them from clobbering each
// other's work.
//
// L2.1 — "conflict-avoidance via file-claim". Each implementer announces the
// files it intends to edit on a shared broadcast topic (a CLAIM) and never edits
// a file a peer already owns. A shared, deterministic ClaimLedger (evals/
// l2_support.ts, owned by agent-3) resolves contention identically for every
// agent, so the committed edit-sets come out pairwise DISJOINT. A CONTROL arm
// runs the same overlap with NO protocol and shows the conflict it prevents —
// proving the test is live and the claim protocol is doing real work.
//
// Role behaviour is a SCRIPTED state machine (deterministic, runnable now) — the
// PLUG POINT. Swap a role body for "prompt a real Claude session" and the
// scoring (zero overlap + full coverage under contention) is behaviour-agnostic.
import { Lab, call, waitFor, nid, type CaseDef, type CaseResult } from './harness.ts'
import { ClaimLedger, type Claim } from './l2_support.ts'

const TOPIC = 'claims' // isolated per-fleet by the unique subject prefix

type AgentPlan = { id: string; candidates: string[] }

// N overlapping candidate sets over a shared file pool: agent i wants a `span`-
// wide window starting at i, so adjacent agents contend on their shared files.
// e.g. 4 agents / 6 files / span 3 → a0{f0,f1,f2} a1{f1,f2,f3} a2{f2,f3,f4}
// a3{f3,f4,f5}: f1..f4 are each contended by 2+ agents.
function buildPlans(ids: string[], pool: string[], span: number): AgentPlan[] {
  return ids.map((id, i) => ({
    id,
    candidates: Array.from({ length: span }, (_, k) => pool[(i + k) % pool.length]),
  }))
}

// files edited by more than one agent (the conflict the protocol must eliminate).
// Per-agent dedupe (Set) so a duplicated entry in one agent's own edit list can
// never be miscounted as cross-agent contention.
function overlaps(editsByAgent: Map<string, string[]>): { file: string; agents: string[] }[] {
  const owners = new Map<string, Set<string>>()
  for (const [agent, files] of editsByAgent) {
    for (const f of files) { (owners.get(f) ?? owners.set(f, new Set()).get(f)!).add(agent) }
  }
  return [...owners].filter(([, a]) => a.size > 1).map(([file, agents]) => ({ file, agents: [...agents] }))
}

type ArmResult = {
  editsByAgent: Map<string, string[]>
  overlapFiles: { file: string; agents: string[] }[]
  covered: number          // distinct files actually edited
  contended: number        // files claimed by >1 agent (pre-resolution contention)
  poolUnion: number        // distinct files any agent wanted
  expectedClaims: number   // total claims that should propagate (protocol arm)
  claimsObserved: number   // worst (min) claim-set any agent resolved over
  fullyPropagated: boolean // every agent saw the full claim set before resolving
}

async function runArm(lab: Lab, protocol: boolean): Promise<ArmResult> {
  const f = lab.newFleet()
  const ids = ['c0', 'c1', 'c2', 'c3'].map(nid)
  const pool = ['f0', 'f1', 'f2', 'f3', 'f4', 'f5']
  // span <= pool.length is required: otherwise an agent's window wraps onto a
  // file twice, its candidates contain a dup, and expectedClaims (a raw count)
  // overshoots the DEDUPED claims().length so the propagation barrier never trips.
  const span = 3
  const plans = buildPlans(ids, pool, span)
  const expectedClaims = plans.reduce((n, p) => n + p.candidates.length, 0)
  const poolUnion = new Set(plans.flatMap((p) => p.candidates)).size
  const observedCounts: number[] = [] // per-agent size of the claim set it resolved over

  const agents = await Promise.all(
    plans.map((p) => lab.startAgent(p.id, { ratePerMin: 100000, ratePerPeerPerMin: 100000 }, f)),
  )
  if (protocol) for (const a of agents) await call(a.ch, 'a2a_join_topic', { topic: TOPIC })
  await Bun.sleep(400) // let presence + topic subscriptions settle

  const editsByAgent = new Map<string, string[]>()

  const role = (idx: number) => async () => {
    const p = plans[idx]
    const { ch, rec } = agents[idx]

    if (!protocol) {
      // CONTROL: no coordination — just edit everything you wanted.
      editsByAgent.set(p.id, [...p.candidates])
      return
    }

    // PROTOCOL: announce every intended file as a claim on the topic. The bus
    // does NOT echo our own broadcast back, so we seed the ledger with our own
    // claims locally and ingest peers' claims off the wire.
    const ledger = new ClaimLedger()
    for (const file of p.candidates) {
      const c: Claim = { agent: p.id, file, ts: Date.now() }
      ledger.observe(c)
      await call(ch, 'a2a_send', { to: `topic:${TOPIC}`, body: JSON.stringify(c), thread: 'claim' })
    }
    // Barrier: ingest peer claims until the full claim set has propagated, so
    // every agent resolves ownership over the SAME observed set (determinism).
    const ingest = () => {
      for (const r of rec) {
        if (r.thread === 'claim' && r.content) { try { ledger.observe(JSON.parse(r.content) as Claim) } catch {} }
      }
      return ledger.claims().length >= expectedClaims
    }
    // Capture the barrier verdict: if propagation is INCOMPLETE we still resolve,
    // but we record the partial count so the gate can fail loudly with a clear
    // "propagation" signal instead of surfacing a confusing overlap that looks
    // like the ledger/protocol is broken (it isn't — a topic message was slow).
    await waitFor(ingest, 8000)
    ingest() // final sweep
    observedCounts.push(ledger.claims().length)

    // Edit ONLY the files the ledger says we own. owner() is a pure deterministic
    // tie-break, so no two agents conclude they own the same file.
    editsByAgent.set(p.id, p.candidates.filter((file) => ledger.owner(file) === p.id))
  }

  await Promise.all(plans.map((_, i) => role(i)()))

  // Reference ledger over ALL claims to report how much real contention existed.
  const ref = new ClaimLedger()
  for (const p of plans) for (const file of p.candidates) ref.observe({ agent: p.id, file, ts: 0 })
  const contended = ref.conflicts().length

  const covered = new Set([...editsByAgent.values()].flat()).size
  // Control arm sends no claims, so propagation is vacuously complete.
  const claimsObserved = protocol ? Math.min(...observedCounts) : expectedClaims
  return {
    editsByAgent, overlapFiles: overlaps(editsByAgent), covered, contended, poolUnion,
    expectedClaims, claimsObserved, fullyPropagated: claimsObserved >= expectedClaims,
  }
}

// L2.1 — claim protocol eliminates overlapping edits that the control arm shows.
async function fileClaim(lab: Lab): Promise<CaseResult> {
  const proto = await runArm(lab, true)
  const ctrl = await runArm(lab, false)

  const realContention = proto.contended > 0           // the scenario must actually contend
  const fullyPropagated = proto.fullyPropagated         // else a 0-overlap claim is unproven
  const zeroOverlap = proto.overlapFiles.length === 0
  const fullCoverage = proto.covered === proto.poolUnion // liveness: no starvation
  const controlConflicts = ctrl.overlapFiles.length > 0  // the test is live

  return {
    pass: realContention && fullyPropagated && zeroOverlap && fullCoverage && controlConflicts,
    metrics: {
      agents: proto.editsByAgent.size,
      files_contended: proto.contended,
      claims_observed: `${proto.claimsObserved}/${proto.expectedClaims}`,
      protocol_overlaps: proto.overlapFiles.length,
      protocol_files_covered: `${proto.covered}/${proto.poolUnion}`,
      control_overlaps: ctrl.overlapFiles.length,
      control_overlap_files: ctrl.overlapFiles.map((o) => o.file),
    },
    note: 'gate: under real contention (>0) with full claim propagation, protocol has 0 overlapping edits AND full coverage, while the no-protocol control shows >0 overlaps',
  }
}

export const cases: CaseDef[] = [
  { id: 'L2.1', name: 'conflict-avoidance via file-claim', run: fileClaim },
]
