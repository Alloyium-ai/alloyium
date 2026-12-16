type TurnStop = {
  jobId: string
  threadId: string
  turnId?: string
  observed: Set<string>
  confirmed: boolean
  waiters: Set<(stopped: boolean) => void>
  onStopped?: () => Promise<void> | void
  /** The job left its owner: drop the record once its stop is proven (12677). */
  forgotten?: boolean
}

/** Interrupt acknowledgements never enter this registry. Only exact terminal IDs confirm stop. */
export class WorkerTurnStops {
  private jobs = new Map<string, TurnStop>()

  track(jobId: string, threadId: string, onStopped?: () => Promise<void> | void): void {
    if (this.jobs.get(jobId)?.confirmed === false) throw new Error('worker_turn_stop_unconfirmed')
    this.jobs.set(jobId, { jobId, threadId, observed: new Set(), confirmed: false, waiters: new Set(), onStopped })
  }

  bind(jobId: string, turnId: string): void {
    const stop = this.jobs.get(jobId)
    if (!stop || !turnId) return
    stop.turnId = turnId
    if (stop.observed.has(turnId)) this.confirm(stop)
    stop.observed.clear()
  }

  observe(threadId: string, turnId: string): void {
    if (!threadId || !turnId) return
    for (const stop of this.jobs.values()) {
      if (stop.threadId !== threadId || stop.confirmed) continue
      if (!stop.turnId) stop.observed.add(turnId)
      else if (stop.turnId === turnId) this.confirm(stop)
    }
  }

  private confirm(stop: TurnStop): void {
    if (stop.confirmed) return
    stop.confirmed = true
    for (const waiter of stop.waiters) waiter(true)
    stop.waiters.clear()
    void Promise.resolve().then(() => stop.onStopped?.()).catch(() => {})
    if (stop.forgotten) this.remove(stop)
  }

  private remove(stop: TurnStop): void {
    if (this.jobs.get(stop.jobId) === stop) this.jobs.delete(stop.jobId)
  }

  noSubmission(jobId: string): void {
    const stop = this.jobs.get(jobId)
    if (stop) this.confirm(stop)
  }

  confirmed(jobId: string): boolean { return this.jobs.get(jobId)?.confirmed === true }
  /**
   * The owner of the job is done with it. A proven stop drops the record now. An unproven stop keeps
   * the record, so the exact terminal still confirms it and runs its stop callback; the record then
   * goes (12677: a job that ends before its terminal must not leave a record behind).
   */
  forget(jobId: string): void {
    const stop = this.jobs.get(jobId)
    if (!stop) return
    if (stop.confirmed) this.remove(stop)
    else stop.forgotten = true
  }
  get size(): number { return this.jobs.size }
  hasUnconfirmed(): boolean { return [...this.jobs.values()].some(stop => !stop.confirmed) }

  wait(jobId: string, timeoutMs: number): Promise<boolean> {
    const stop = this.jobs.get(jobId)
    if (!stop) return Promise.resolve(false)
    if (stop.confirmed) return Promise.resolve(true)
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > 2 ** 31 - 1) return Promise.resolve(false)
    return new Promise(resolve => {
      const timer = setTimeout(() => { stop.waiters.delete(waiter); resolve(false) }, timeoutMs)
      const waiter = (stopped: boolean) => { clearTimeout(timer); resolve(stopped) }
      stop.waiters.add(waiter)
    })
  }
}
