// When a long-running peer must stop trying to heal its own bus connection and ask the service
// manager for a restart.
//
// A restart helps only when the fault lives in THIS process: a client that stays failed while a new
// connection to the same bus works, a closed NATS connection (nats.js never reopens one), or a
// presence key that another live instance holds. When the bus itself is down, a restart cannot help
// and would burn the unit's start limit, so the process stays up and keeps retrying.
//
// A restart also never interrupts work: with a job queued or running, the verdict defers until the
// job ends or the stale-job sweep resolves it.

export type BusHealthInput = {
  nowMs: number
  /** Last time a heartbeat proved bus access and presence ownership. */
  healthyAtMs: number
  /** First consecutive heartbeat at which another instance held this agent's presence. */
  conflictSinceMs?: number
  /** This process owns its NATS connection and that connection is closed. */
  natsClosed: boolean
  /** Continuous failure that justifies a restart (policy busUnrecoverableMs). */
  windowMs: number
  /** A job is queued or running in this process. */
  workOutstanding: boolean
}

export type BusHealthVerdict =
  /** Keep retrying. A `reason` is present when the failure window is already exceeded (worth a log). */
  | { action: 'wait'; reason?: string }
  | { action: 'probe' }
  | { action: 'restart'; reason: string }
  | { action: 'defer'; reason: string }

function restartUnlessBusy(input: BusHealthInput, reason: string): BusHealthVerdict {
  return input.workOutstanding ? { action: 'defer', reason } : { action: 'restart', reason }
}

/** First decision, from heartbeat facts only. `probe` asks the caller to try a fresh connection. */
export function busHealthVerdict(input: BusHealthInput): BusHealthVerdict {
  if (input.natsClosed) return restartUnlessBusy(input, 'nats-connection-closed')
  // A conflict proves the bus answers (it said "held by another token"), so no probe is needed:
  // wait out the window (the other holder may be a stale key about to expire), then yield.
  if (input.conflictSinceMs !== undefined) {
    return input.nowMs - input.conflictSinceMs >= input.windowMs
      ? restartUnlessBusy(input, 'presence-held-by-another-instance')
      : { action: 'wait' }
  }
  if (input.nowMs - input.healthyAtMs < input.windowMs) return { action: 'wait' }
  return { action: 'probe' }
}

/** Second decision after a fresh-connection probe: a working fresh connection means our client is wedged. */
export function busProbeVerdict(input: BusHealthInput, freshConnectionWorks: boolean): BusHealthVerdict {
  return freshConnectionWorks ? restartUnlessBusy(input, 'bus-client-wedged') : { action: 'wait', reason: 'bus-unreachable' }
}
