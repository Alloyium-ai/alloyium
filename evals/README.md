# A2A eval harness

A runnable evaluation suite for the A2A agent bus, organized as a maturity ladder.
This is **L0 (protocol mechanics)** and **L1 (dyadic SDLC handoff)** — the foundation
for the higher tiers (L2 fleet coordination, L3 autonomous resilience).

Every case drives the **real `A2AChannel`** over live NATS + Redis. Each run uses
isolated *fleets* (unique subject prefix `alloyium.a2a.ev<uid>.` + a throwaway
JetStream stream), touches only the `alloyium.a2a.>` plane, and tears down every
stream and Redis key it created — so it never collides with live agents or the
advisory ramp feed.

## Run

```bash
bun evals/run.ts              # full suite
bun evals/run.ts L0           # all L0.* cases
bun evals/run.ts L0.5 L1.1    # specific cases
```

Exit code `0` iff every selected case passes. A JSON report is written to
`evals/results/<timestamp>.json`. Per-case progress goes to stderr; the scored
table goes to stdout (`bun evals/run.ts 2>/dev/null` for table only).

Requires reachable `NATS_URL` / `REDIS_URL` (standalone defaults `nats://127.0.0.1:4222`,
`redis://127.0.0.1:6379`).

## What each tier measures

### L0 — protocol mechanics (transport correctness, not cognition)
| Case | Asserts | Gate |
|---|---|---|
| L0.1 | direct delivery + latency under a serial burst | all accepted, 0 loss, p99 < 2500ms |
| L0.2 | in-thread ordering (single ordered durable consumer) | exact send order |
| L0.3 | duplicate-id dedup | injected exactly once, `dup` counter ≥ 1 |
| L0.4 | ttl-expired envelope dropped | not injected, `expired` ≥ 1 |
| L0.5 | offline durability replay (24h backlog) | offline send replays on connect |
| L0.6 | durable resume | acked msgs not replayed; new msg delivered |
| L0.7 | presence drop detection | dead peer leaves `a2a_peers` < 10s (5s ttl) |
| L0.8 | abuse rejection | bad-sig + misroute (cross-inbox replay) + alg-downgrade all rejected, 0 injected |
| L0.9 | per-peer rate limit | burst over bucket rejected (exact count) |

### L1 — dyadic SDLC handoff (coordination patterns)
| Case | Pattern | Gate |
|---|---|---|
| L1.1 | plan → implement → review pipeline with a clarification round-trip | all 7 stages reached + corr integrity on both round-trips |
| L1.2 | blocking cross-agent dependency (positive + negative) | proceeds only after a corr-bound reply; blocks when the dependency is unmet |

L1 metrics also capture **coordination efficiency**: `round_trips` and
`e2e_latency_ms` per pipeline.

## Files
- `harness.ts` — `Lab` (fleet/agent construction, key provisioning, raw inbox
  publish, teardown) + stats helpers. The only thing that knows about NATS/Redis.
- `l0_mechanics.ts` — exports `cases: CaseDef[]`.
- `l1_handoff.ts` — exports `cases: CaseDef[]` + the `Role` agent wrapper.
- `run.ts` — runner, table, JSON report.

## Plugging in real Claude agents (the cognitive L1)

The L1 role bodies in `l1_handoff.ts` are **scripted state machines** — deterministic
and runnable now. They are the plug points. The scoring (stage completion, corr
integrity, round-trip count, block-before-proceed) is **behaviour-agnostic**, so to
run the cognitive version you only replace what a role *decides*, not how it's scored:

1. Stand up each role as a real Claude Code session (see `../GETTING_STARTED.md`),
   e.g. `agent-architect`, `agent-implementer`, `agent-reviewer`.
2. Replace a `Role`'s scripted block with: inject the inbound message into that
   session's context and let it choose the next `a2a_send` (instead of the hard-coded
   `await I.request(...)`). The `Role.waitMsg` / `request` / `reply` primitives and the
   event log stay identical.
3. Add an outcome layer the scripted version stubs: give the implementer a real
   fixture repo + task, run its tests, and score **artifact quality** (tests pass,
   spec adherence, defects caught) alongside the coordination metrics already here.

That separation is the point: L0/L1 lock down that the *bus and the handoff protocol*
are correct, so when you add real agents you can attribute any failure to agent
*reasoning*, not to lost/misrouted/duplicated messages.

## Next tiers (not yet implemented)
- **L2 fleet coordination** — conflict-avoidance / file-claim negotiation, shared-context
  consistency via a decisions topic, dedup bug-hunt swarm. Each needs a fixture repo,
  a control (comms-disabled) arm, and outcome scoring.
- **L3 autonomous resilience** — failover on presence loss + reassignment; event-driven
  triage relay wired to the real ops NATS feed.
