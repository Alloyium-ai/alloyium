import { readFile } from 'node:fs/promises'
import { scanRuntime } from './log-scan.mjs'
import { writePrivateFile } from './private-output.mjs'

async function run(output) {
  const owned = JSON.parse(await readFile(output + '/owned-markers.private.json', 'utf8'))
  const result = scanRuntime(await readFile(output + '/native-runtime.private.jsonl', 'utf8'), owned.markers)
  const status = !result.coverage_complete ? 'FAIL_NATIVE_COVERAGE' : result.retained_fields ? 'FAIL_RETAINED_MARKERS' : 'PASS'
  const report = { status, checked_records: result.records, coverage: result.coverage,
    retained_fields: result.retained_fields, hits: result.hits, password_entered: false, public_browser: true }
  await writePrivateFile(output + '/privacy-report.json', JSON.stringify(report, null, 2))
  console.log(JSON.stringify(report))
  if (status !== 'PASS') process.exitCode = 1
}

await run(process.argv[2]).catch(() => {
  console.error('NATIVE_PRIVACY_SCAN_FAILED')
  process.exitCode = 1
})
