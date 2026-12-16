/**
 * In-flight realtime turn jobs of one gateway, keyed by the session instance that started them
 *.
 *
 * A session ID names a new instance after a context change, so every lookup also needs the exact
 * instance: a job of a replaced instance never matches the instance that took its ID.
 *
 * `take` removes a job and returns it exactly once. The first finisher (the turn's terminal event,
 * the deletion of its session instance, or a failed start) owns the terminal reply and the
 * lifecycle finish of that job. Every later finisher gets nothing, so a requester never receives two
 * terminals and a capacity slot is never finished twice.
 */
export type RealtimeJob<S, P> = {
  jobId: string
  /** The session instance (object identity) that started this job. */
  session: S
  /** The exact turn ID, once `turn/start` or the first event of the turn reports it. */
  turnId?: string
  /** The A2A requester that waits for the terminal; HTTP jobs have none. */
  pending?: P
}

export class RealtimeJobLedger<S extends object, P = unknown> {
  private readonly jobs = new Map<string, RealtimeJob<S, P>>()
  private readonly byTurn = new Map<string, RealtimeJob<S, P>>()

  get size(): number { return this.jobs.size }

  /** Track a reserved job of `session`. A job ID is tracked once; a second remember is a defect. */
  remember(jobId: string, session: S, pending?: P): RealtimeJob<S, P> {
    if (this.jobs.has(jobId)) throw new Error('realtime_job_already_tracked')
    const job: RealtimeJob<S, P> = { jobId, session, ...(pending === undefined ? {} : { pending }) }
    this.jobs.set(jobId, job)
    return job
  }

  has(jobId: string): boolean { return this.jobs.has(jobId) }

  get(jobId: string): RealtimeJob<S, P> | undefined { return this.jobs.get(jobId) }

  /** Bind the exact turn ID of a tracked job. False when the job already ended. */
  bindTurn(jobId: string, turnId: string): boolean {
    const job = this.jobs.get(jobId)
    if (!job || !turnId) return false
    if (job.turnId && job.turnId !== turnId) this.unindexTurn(job)
    job.turnId = turnId
    this.byTurn.set(turnId, job)
    return true
  }

  /**
   * The job that an event of `session` belongs to: the job bound to the event's exact turn, else
   * the newest job of the same instance. A job of another instance never matches.
   */
  forEvent(session: S, turnId?: string): RealtimeJob<S, P> | undefined {
    const exact = turnId ? this.byTurn.get(turnId) : undefined
    if (exact) return exact.session === session ? exact : undefined
    let newest: RealtimeJob<S, P> | undefined
    for (const job of this.jobs.values()) if (job.session === session) newest = job
    return newest
  }

  /** Remove one job; only the first caller gets it. */
  take(jobId: string): RealtimeJob<S, P> | undefined {
    const job = this.jobs.get(jobId)
    if (!job) return undefined
    this.jobs.delete(jobId)
    this.unindexTurn(job)
    return job
  }

  /** Remove every job of one session instance, in start order. */
  takeSession(session: S): RealtimeJob<S, P>[] {
    const owned = [...this.jobs.values()].filter(job => job.session === session)
    for (const job of owned) this.take(job.jobId)
    return owned
  }

  private unindexTurn(job: RealtimeJob<S, P>): void {
    if (job.turnId && this.byTurn.get(job.turnId) === job) this.byTurn.delete(job.turnId)
  }
}
