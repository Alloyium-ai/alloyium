import { privateText, VoiceError } from './policy.ts'

/** Refuse redirects, bound the response body, and join caller cancellation with a finite deadline. */
export async function boundedFetch(url: string, options: RequestInit, timeoutMs: number, maxBytes: number, fetcher: typeof fetch = fetch): Promise<{ response: Response; body: Uint8Array }> {
  const signal = options.signal ? AbortSignal.any([options.signal, AbortSignal.timeout(timeoutMs)]) : AbortSignal.timeout(timeoutMs)
  const response = await fetcher(url, { ...options, signal, redirect: 'error' })
  if (!response.ok) { await response.body?.cancel(); throw new VoiceError('voice_upstream_' + response.status) }
  const length = response.headers.get('content-length')
  if (length && Number(length) > maxBytes) { await response.body?.cancel(); throw new VoiceError('voice_response_too_large') }
  const reader = response.body?.getReader()
  const chunks: Uint8Array[] = []
  let size = 0
  if (reader) {
    try {
      for (;;) {
        const next = await reader.read()
        if (next.done) break
        size += next.value.length
        if (size > maxBytes) throw new VoiceError('voice_response_too_large')
        chunks.push(next.value)
      }
    } finally { await reader.cancel() }
  }
  return { response, body: new Uint8Array(Buffer.concat(chunks)) }
}

export async function bearer(file: string | null): Promise<Record<string, string>> {
  return file ? { Authorization: 'Bearer ' + await privateText(file) } : {}
}
