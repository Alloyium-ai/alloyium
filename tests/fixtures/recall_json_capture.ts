// Capture the legacy JSON contract only when intentionally re-baselining fixtures.
import { BrainTools } from '../../src/knowledge/brain_tools.ts'
import { RECALL_JSON_CASES, runRecallJsonCase } from './recall_json_cases.ts'

const out: Record<string, unknown> = {}
for (const c of RECALL_JSON_CASES) out[c.name] = await runRecallJsonCase(c, (opts) => new BrainTools(opts))
process.stdout.write(`${JSON.stringify(out, null, 2)}\n`)
