import { readFileSync, statSync } from 'node:fs'
import { validateSnapshot } from './quant_research_contract.ts'

/** This read plane loads normalized documents only, outside all HTTP request paths. */
export class ResearchSnapshotReader {
  private body: string | null = null
  private digest: string | null = null
  constructor(private readonly maxBytes: number) {}

  loadDocument(path: string): void {
    try {
      if (statSync(path).size > this.maxBytes) throw new Error('snapshot_too_large')
      const body = readFileSync(path, 'utf8')
      const snapshot = validateSnapshot(body, this.maxBytes)
      this.body = body
      this.digest = snapshot.contentSha256
    } catch {
      // Keep the last verified view. Its original source/freshness timestamps stay visible.
    }
  }

  fetch(request: Request): Response {
    const url = new URL(request.url)
    if (request.method !== 'GET' || url.pathname !== '/snapshot' || url.search) return new Response('Not found', { status: 404 })
    if (this.body === null) return Response.json({ ok: false, error: 'snapshot_unavailable' }, { status: 503 })
    return new Response(this.body, { headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store',
      ETag: '"' + this.digest + '"', 'X-Content-Type-Options': 'nosniff' } })
  }
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  const option = (name: string) => args.includes(name) ? args[args.indexOf(name) + 1] : undefined
  const bootstrap = option('--bootstrap')
  if (bootstrap) {
    const { startManagedResearchReader } = await import('./quant_research_service.ts')
    const service = await startManagedResearchReader(bootstrap)
    process.once('SIGTERM', () => service.stop())
    process.once('SIGINT', () => service.stop())
  } else {
    const document = option('--document'), hostname = option('--bind'), port = Number(option('--port'))
    const maxBytes = Number(option('--max-bytes')), refreshMs = Number(option('--refresh-ms'))
    if (!document || !hostname || !Number.isInteger(port) || port < 1 || port > 65535
      || !Number.isInteger(maxBytes) || maxBytes < 1024 || maxBytes > 2 * 1024 * 1024
      || !Number.isInteger(refreshMs) || refreshMs < 1000 || refreshMs > 3600_000) throw new Error('reader_arguments_required')
    const reader = new ResearchSnapshotReader(maxBytes)
    reader.loadDocument(document)
    const server = Bun.serve({ hostname, port, fetch: request => reader.fetch(request) })
    const timer = setInterval(() => reader.loadDocument(document), refreshMs)
    const stop = () => { clearInterval(timer); server.stop() }
    process.once('SIGTERM', stop)
    process.once('SIGINT', stop)
  }
}
