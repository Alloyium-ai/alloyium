// Exercise the pinned Pi loader and an actual subprocess through its MCP tools.
import assert from 'node:assert/strict'
import { dirname, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { setTimeout as sleep } from 'node:timers/promises'

const dist = dirname(fileURLToPath(import.meta.resolve('@earendil-works/pi-coding-agent')))
const { loadExtensions } = await import(pathToFileURL(resolve(dist, 'core/extensions/loader.js')))
const entry = fileURLToPath(new URL('../../extensions/a2a-shim-bridge.ts', import.meta.url))
const loaded = await loadExtensions([entry], process.env.HOME)
try {
  assert.deepEqual(loaded.errors, [])
  assert.equal(loaded.extensions.length, 1)
  const tools = loaded.extensions[0].tools
  const readStatus = tools.get('a2a_shim_status').definition
  const deadline = Date.now() + 18000
  let status
  do {
    await sleep(75)
    status = (await readStatus.execute('status', {}, undefined)).details
  } while (!status.connected && Date.now() < deadline)
  assert.ok(status.connected, status.last_error || 'Pi shim disconnected')
  assert.equal(status.agent_id, process.argv[2])
  assert.ok(tools.has('a2a_send'))
  const response = await tools.get('a2a_peers').definition.execute('peers', {}, undefined)
  assert.equal(response.isError, false)
  assert.ok(response.content[0].text.length)
  console.log('Pi extension loaded, signed session connected and peers tool succeeded')
} finally {
  for (const ext of loaded.extensions) {
    for (const handler of ext.handlers.get('session_shutdown') || []) {
      await handler({type: 'session_shutdown', reason: 'quit'}, {})
    }
  }
}
