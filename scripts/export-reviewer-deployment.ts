import { openLiveConfig } from '../src/runtime/live_config_bootstrap.ts'
import { readReviewerDeployment } from '../src/research/quant_reviewer_deployment.ts'
const args = process.argv.slice(2)
if (args.length !== 2 || args[0] !== '--bootstrap') throw new Error('reviewer_deployment_bootstrap_required')
const consumer = openLiveConfig(args[1]!, { requireLiveSourceObservation: true })
try { console.log(JSON.stringify(await readReviewerDeployment(consumer.resolver, consumer.requesterId))) }
catch { console.error('reviewer_deployment_export_failed'); process.exitCode = 1 }
finally { consumer.close() }
