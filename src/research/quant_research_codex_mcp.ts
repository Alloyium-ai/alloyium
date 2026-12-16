import { RESEARCH_CODEX_PEER_ID } from './research_reviewer_peers.ts'

/** The existing native shim keeps signing and inbound verification in the shared core. */
export class ResearchCodexMcp {
  private readonly process: ReturnType<typeof Bun.spawn>
  private stopping = false
  private next = 1
  private pending = new Map<number, { resolve: (value: any) => void; reject: (error: Error) => void; timer: ReturnType<typeof setTimeout> }>()
  constructor(private readonly timeoutMs: number, private readonly notify: () => void) {
    this.process = Bun.spawn(['/usr/local/bin/a2a-shim'], { stdin: 'pipe', stdout: 'pipe', stderr: 'inherit',
      env: { ...process.env, A2A_TOOL_ONLY: '0', A2A_SHIM_TOOL_ONLY: '0' } })
    void this.read().catch(() => { this.process.kill() })
    void this.process.exited.then(() => { this.fail(); if (!this.stopping) process.exit(1) })
  }
  private fail() {
    for (const pending of this.pending.values()) { clearTimeout(pending.timer); pending.reject(new Error('research_shim_closed')) }
    this.pending.clear()
  }
  private async read() {
    const decoder = new TextDecoder(); let buffer = ''
    try {
      for await (const bytes of this.process.stdout!) {
        buffer += decoder.decode(bytes, { stream: true })
        if (buffer.length > 1048576) throw new Error('research_shim_frame_too_large')
        let end: number
        while ((end = buffer.indexOf('\n')) >= 0) {
          const line = buffer.slice(0, end); buffer = buffer.slice(end + 1)
          const frame = JSON.parse(line)
          if (frame.id !== undefined) {
            const pending = this.pending.get(frame.id)
            if (pending) { this.pending.delete(frame.id); clearTimeout(pending.timer)
              frame.error ? pending.reject(new Error('research_shim_rpc_rejected')) : pending.resolve(frame.result) }
          } else if (frame.method === 'notifications/claude/channel') this.notify()
        }
      }
    } finally { this.fail() }
  }
  private write(value: unknown) { (this.process.stdin as any).write(JSON.stringify(value) + '\n'); (this.process.stdin as any).flush() }
  async request(method: string, params: unknown): Promise<any> {
    const id = this.next++
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error('research_shim_rpc_timeout')) }, this.timeoutMs)
      this.pending.set(id, { resolve, reject, timer }); this.write({ jsonrpc: '2.0', id, method, params })
    })
  }
  async start() {
    await this.request('initialize', { protocolVersion: '2024-11-05', clientInfo: { name: RESEARCH_CODEX_PEER_ID, version: '1' }, capabilities: {} })
    this.write({ jsonrpc: '2.0', method: 'notifications/initialized' })
  }
  async tool(name: string, args: Record<string, unknown> = {}): Promise<any> {
    const result = await this.request('tools/call', { name, arguments: args })
    if (result.isError) throw new Error('research_tool_rejected')
    return JSON.parse(result.content?.find((item: any) => item.type === 'text')?.text ?? '{}')
  }
  stop() { this.stopping = true; this.process.kill(); this.fail() }
}
