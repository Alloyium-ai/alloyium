import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, writeFile, readFile, stat, rm, chmod } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawnSync } from 'node:child_process'
import { markers, nativeRows, encodeAll } from './test-fixtures.mjs'
const command = fileURLToPath(new URL('./scan-probe.mjs', import.meta.url))

async function fixture(text, run) {
  assert(process.env.AGENTGATE_TEST_SCRATCH, 'An owned test scratch path is required')
  const root = await mkdtemp(join(process.env.AGENTGATE_TEST_SCRATCH, 'scan-probe-'))
  try {
    await writeFile(join(root, 'owned-markers.private.json'), JSON.stringify({ markers }), { mode: 0o600 })
    await writeFile(join(root, 'native-runtime.private.jsonl'), text, { mode: 0o600 })
    await run(root, () => spawnSync(process.execPath, [command, root], { encoding: 'utf8' }))
  } finally { await rm(root, { recursive: true, force: true }) }
}

test('the actual scanner command denies empty objects, null and incomplete native coverage', async () => {
  for (const text of ['{}', 'null', JSON.stringify(nativeRows()[0])]) await fixture(text, async (root, run) => {
    const result = run()
    assert.equal(result.status, 1)
    assert.equal(JSON.parse(result.stdout).status, 'FAIL_NATIVE_COVERAGE')
    assert.equal(JSON.parse(await readFile(join(root, 'privacy-report.json'), 'utf8')).status, 'FAIL_NATIVE_COVERAGE')
  })
})

test('the actual scanner command keeps metadata and key markers out of stdout and reports', async () => {
  const rows = nativeRows()
  rows.push({ logger: markers.state, request: { host: encodeAll(markers.nonce, 2) }, [markers.nonce]: markers.state })
  await fixture(rows.map(row => JSON.stringify(row)).join('\n'), async (root, run) => {
    await writeFile(join(root, 'privacy-report.json'), 'old report', { mode: 0o644 })
    await chmod(join(root, 'privacy-report.json'), 0o644)
    const result = run(), report = await readFile(join(root, 'privacy-report.json'), 'utf8')
    assert.equal(result.status, 1)
    assert.equal(JSON.parse(result.stdout).status, 'FAIL_RETAINED_MARKERS')
    for (const value of [result.stdout, result.stderr, report]) {
      for (const marker of Object.values(markers)) assert(!value.includes(marker))
      assert(!value.includes(encodeAll(markers.nonce, 2)))
    }
    assert.equal((await stat(join(root, 'privacy-report.json'))).mode & 0o777, 0o600)
  })
})

test('the actual scanner command accepts complete redacted coverage and suppresses parse errors', async () => {
  await fixture(nativeRows().map(row => JSON.stringify(row)).join('\n'), async (root, run) => {
    assert.equal(run().status, 0)
    await writeFile(join(root, 'owned-markers.private.json'), '{"markers":"' + markers.state)
    const result = run()
    assert.equal(result.status, 1)
    assert.equal(result.stdout, '')
    assert.equal(result.stderr.trim(), 'NATIVE_PRIVACY_SCAN_FAILED')
  })
})
