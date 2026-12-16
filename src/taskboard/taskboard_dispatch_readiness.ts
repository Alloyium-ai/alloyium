export function taskboardResultsProgressReady(value: unknown, now = Date.now()): boolean {
  const p = value as any
  return p?.schema === 'oneshot.results.progress.v1' && Number.isSafeInteger(p.pending) && p.pending >= 0
    && Number.isFinite(p.last_polled_at) && now - p.last_polled_at >= 0 && now - p.last_polled_at < 120_000
    && p.progressing === true
}

export async function taskboardDispatcherReady(input: {
  redis: { get(key: string): Promise<string | null> }; env: Record<string, string | undefined>
  queueRedis?: { get(key: string): Promise<string | null> }
  bridgeReady: () => Promise<boolean>; now?: number
}): Promise<boolean> {
  const { redis, env } = input
  const presence = await redis.get((env.A2A_PRESENCE_KEY_PREFIX ?? 'alloyium:a2a:presence:') + (env.A2A_AGENT_ID ?? 'taskboard-dispatcher'))
  if (!presence || !await input.bridgeReady()) return false
  if (env.TASKBOARD_DISPATCH_DELIVERY !== 'oneshot-queue') return true
  const queue = input.queueRedis ?? redis
  const [raw, controller] = await Promise.all([
    queue.get('oneshot:results:progress:v1:taskboard-dispatcher'), queue.get('oneshot:dispatcher:lock')])
  if (!raw || !controller) return false
  try { return taskboardResultsProgressReady(JSON.parse(raw), input.now) } catch { return false }
}
