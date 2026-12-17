import { basename, dirname, resolve } from 'node:path'
import { inventory, type Provider } from './registry.ts'
import { diffPlans, harnessPlan } from './plan.ts'
import { verifyLock, verifySources } from './verify.ts'
import { metrics } from './metrics.ts'
import { runEvaluation } from './eval.ts'

const help = `Usage: bin/alloyium harness COMMAND
  inventory
  metrics --input FILE
  verify --file FILE --sha256 HEX
  verify --root DIR --lock FILE
  inspect --provider claude|codex --profile catalog-v1|portable-v1|portable-report-v1 [--mode shim|webhook]
  diff --provider claude|codex --baseline PROFILE --candidate PROFILE [--mode shim|webhook]
  eval plan|template|compare [FILE] --baseline DIGEST --candidate DIGEST
Use absolute paths outside the checkout. See docs/harness.md and docs/harness-evaluation.md.`

function parse(args: string[], required: string[], optional: string[] = []) {
  const flags: Record<string, string> = Object.create(null)
  for (let i = 0; i < args.length; i += 2) {
    const flag = args[i].slice(2)
    if (!args[i].startsWith('--') || ![...required, ...optional].includes(flag) ||
        flag in flags || !args[i+1] || args[i+1].startsWith('--')) throw new Error('Invalid arguments')
    flags[flag] = args[i+1]
  }
  if (!required.every(key => key in flags)) throw new Error('Missing argument')
  return flags
}

function run([command, ...args]: string[]): number {
  const emit = (result: unknown) => console.log(JSON.stringify(result, null, 2))
  if (command === 'metrics') {
    emit(metrics(parse(args, ['input']).input))
    return 0
  }
  if (command === 'eval') return runEvaluation(args)
  if (command === 'inventory' && !args.length) {
    emit(inventory())
  } else if (command === 'verify') {
    if (args.includes('--lock')) {
      const opts = parse(args, ['root', 'lock'])
      const result = verifyLock(opts.root, opts.lock)
      emit(result)
      return result.ok ? 0 : 1
    }
    const opts = parse(args, ['file', 'sha256'])
    const path = resolve(opts.file)
    const result = verifySources(dirname(path), { schema: 'alloyium.local-lock.v1',
      sources: [{ file: basename(path), sha256: opts.sha256 }] })
    emit(result)
    return result.ok ? 0 : 1
  } else if (command === 'inspect' || command === 'diff') {
    const required = command === 'inspect' ? ['profile'] : ['baseline', 'candidate']
    const opts = parse(args, ['provider', ...required], ['mode'])
    const provider = opts.provider as Provider
    const mode = opts.mode ?? 'shim'
    emit(command === 'inspect' ? harnessPlan(provider, opts.profile, mode).plan :
      diffPlans(provider, opts.baseline, opts.candidate, mode))
  } else {
    console.log(help)
    return !command || command === '--help' || command === 'help' ? 0 : 2
  }
  return 0
}

if (import.meta.main) {
  try { process.exitCode = run(Bun.argv.slice(2)) }
  catch {
    // Do not echo potentially sensitive local paths, arguments, or provider data.
    console.error('Invalid harness invocation or unverified source. See bin/alloyium harness --help.')
    process.exitCode = 2
  }
}
