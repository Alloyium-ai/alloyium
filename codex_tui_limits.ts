/** Read once, before opening the socket or claiming the peer identity. */
export function readCodexTuiLimits(env: Readonly<Record<string, unknown>> = process.env) {
  const timerMax = 2_147_483_647 // Node and Bun timers use a signed 32-bit delay.
  const websocketMax = 256 * 1024 * 1024
  function integer(key: string, fallback: number, max: number): number {
    const raw = env[key]
    if (raw === undefined) return fallback
    if (typeof raw !== 'string' || raw.length > String(max).length || !/^[1-9][0-9]*$/.test(raw) || Number(raw) > max) {
      throw new Error(`${key} must be a decimal integer from 1 through ${max}`)
    }
    return Number(raw)
  }
  return {
    rpcTimeoutMs: integer('CODEX_TUI_RPC_TIMEOUT_MS', 30_000, timerMax),
    peerInitTimeoutMs: integer('CODEX_TUI_PEER_INIT_TIMEOUT_MS', 25_000, timerMax),
    shutdownGraceMs: integer('CODEX_TUI_SHUTDOWN_GRACE_MS', 1_500, timerMax),
    queueCapacity: integer('CODEX_TUI_QUEUE_CAPACITY', 64, 4_096),
    seenCapacity: integer('CODEX_TUI_SEEN_CAPACITY', 4_096, 65_536),
    wsMaxPayloadBytes: integer('CODEX_TUI_WS_MAX_PAYLOAD_BYTES', 64 * 1024 * 1024, websocketMax),
    wsBackpressureBytes: integer('CODEX_TUI_WS_BACKPRESSURE_BYTES', 64 * 1024 * 1024, websocketMax),
  }
}

export type CodexTuiLimits = ReturnType<typeof readCodexTuiLimits>
