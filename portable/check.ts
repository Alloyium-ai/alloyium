import { BrainTools } from '../src/knowledge/brain_tools.ts'
import { strict as assert } from 'node:assert'
import { runtimePaths } from '../runtime_paths.ts'
import { accessSync, constants } from 'node:fs'

const tools = new BrainTools({ timeoutMs: 12000 })
const invoke = async (tool: string, args: Record<string, unknown>) => {
  const result = await tools.callTool(tool, args, {agentId:'portable-check'})
  if (result.isError) throw new Error('Failed ' + tool + ': ' + JSON.parse(result.content[0].text).error)
  return JSON.parse(result.content[0].text)
}
const brain = process.env.BRAIN_URL!
const vault = process.env.VAULT_URL!
const portal = process.env.CHECK_PORTAL_URL || 'http://a2a-portal:8900'
const status = async (url: string) => (await fetch(url, { signal: AbortSignal.timeout(5000) })).status
assert.equal(await status(brain + '/api/health'), 200)
assert.equal(await status(brain + '/api/pages'), 401)
assert.equal(await status(vault + '/v1/health'), 200)
assert.ok([401, 403].includes(await status(vault + '/v1/secrets/')))
assert.equal(await status(portal + '/api/channels'), 200)
assert.equal(((await (await fetch(portal + '/api/send-status')).json()) as any).send.enabled, true)
if (!process.env.CHECK_PORTAL_URL) {
  const bridge = 'http://forge-events:8090'
  assert.equal(await status(bridge + '/health'), 200)
  for (const target of [bridge, 'http://sdlc-review:8091']) {
    const res = await fetch(target + '/ready', { signal: AbortSignal.timeout(5000) })
    const data = (await res.json()) as any
    assert.ok(
      res.ok && data.ready,
      'SDLC not ready: ' + target + ' pending=' + data.pending + ' parked=' + data.parked,
    )
    if (data.webhook) console.log('Hook delivery since last start:', data.webhook)
  }
  const denied = await fetch(bridge + '/hooks/forgejo', {
    method: 'POST',
    body: '{}',
    signal: AbortSignal.timeout(5000),
  })
  assert.equal(denied.status, 401)
  const js = await (await import('nats')).connect({ servers: process.env.NATS_URL })
  try {
    const manager = await js.jetstreamManager()
    const info = await manager.consumers.info('FORGEJO_EVENTS', 'alloyium-code-review')
    assert.equal(info.config.filter_subject, 'forgejo.v1.>')
    console.log('Forgejo intake blocked unsigned requests and the durable review consumer is configured')
  } finally {
    await js.close()
  }
}
const paths = runtimePaths()
accessSync(paths.workspace, constants.W_OK)
for (const { kind, name } of (await invoke('a2a_shared_list', {})).entries)
  assert.ok((await invoke('a2a_shared_get', { kind, name })).content)
console.log('Portal signing, Brain authentication, Vault access controls and shared catalog passed')
if (process.argv.includes('--write-test') || process.argv.includes('--read-test')) {
  const name = 'portable-check'
  const body = 'Local persistence check for the reviewed source distribution.'
  if (process.argv.includes('--write-test')) {
    await invoke('a2a_skill_save', { name, body })
    await invoke('a2a_concept_save', { name, body })
  }
  assert.ok((await invoke('a2a_skill_get', { name })).body.includes(body))
  assert.ok((await invoke('a2a_concept_get', { name })).markdown.includes(body))
  console.log('Skill and concept retrieval passed')
}
