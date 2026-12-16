/** Keep caller cancellation distinct from the guard's own dispatch deadline. */
export function throwIfTunnelAborted(signal?: AbortSignal): void {
  if (!signal?.aborted) return
  throw new Error(signal.reason instanceof Error && signal.reason.message === 'tunnel_call_timeout'
    ? 'tunnel_call_timeout' : 'tunnel_call_cancelled')
}
