import { openLiveConfig } from '../src/runtime/live_config_bootstrap.ts'
import { researchCodexDeployment, researchCodexCompose } from '../src/research/quant_research_codex_deployment.ts'
const args = process.argv.slice(2)
if (args.length !== 2 || args[0] !== '--bootstrap') throw new Error('research_codex_export_bootstrap_required')
const consumer = openLiveConfig(args[1]!, { requireLiveSourceObservation: true })
try {
  const projection = await researchCodexDeployment(consumer.resolver, consumer.requesterId)
  console.log(JSON.stringify({ projection, compose: researchCodexCompose(projection) }))
} finally { consumer.close() }
