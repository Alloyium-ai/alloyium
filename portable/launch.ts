import { RedisClient } from 'bun'
import { mkdirSync, realpathSync, writeFileSync, rmSync, renameSync, existsSync } from 'node:fs'
import { resolve, join, relative, isAbsolute } from 'node:path'
import { randomUUID } from 'node:crypto'
import { runtimePaths } from '../runtime_paths.ts'
import { onboard } from '../onboard.ts'
import { catalog } from './catalog.ts'
import { harnessPlan } from '../src/harness/plan.ts'
import { sha, type Provider } from '../src/harness/registry.ts'

const token = /^[a-z0-9-]{1,64}$/
const joinTopics = `
local v=redis.call("GET",KEYS[1])
local topics={}
if v then
  local ok,d=pcall(cjson.decode,v)
  if not ok or type(d)~="table" or not string.match(v, "^%s*%[") then
    return redis.error_reply("bad_json")
  end
  topics=d
end
for _,topic in ipairs(ARGV) do
  local found=false
  for _,old in ipairs(topics) do if topic==old then found=true end end
  if not found then table.insert(topics,topic) end
end
redis.call("SET",KEYS[1],cjson.encode(topics))
return #topics`

function write(dir:string, name:string, content:string, mode=0o600) {
  const tmp = join(dir, '.' + randomUUID())
  writeFileSync(tmp, content, { mode, flag:'wx' })
  renameSync(tmp, join(dir,name))
}
function quote(s:string) { return "'" + s.replaceAll("'", "'\\''") + "'" }

export async function prepare(id: string, kind: string, args: string[], env = process.env) {
  if (!token.test(id) || !['claude','codex'].includes(kind)) throw new Error('Expected a peer ID and claude or codex')
  const paths = runtimePaths(env)
  const dry = env.A2A_DRY_WIRING === '1'
  const dir = join(env.AGENTS_ROOT || join(paths.state,'agents'), id)
  const mode = args[0]?.startsWith('--') && args[0] !== '--worktree' ? args.shift()!.slice(2) : env.A2A_MODE || 'shim'
  if (!['shim','webhook'].includes(mode)) throw new Error('Expected --shim or --webhook')
  const profile = env.ALLOYIUM_LEARNING_PROFILE || ''
  const selected = profile && profile !== 'off' ? harnessPlan(kind as Provider, profile, mode) : null
  const root = paths.workspace
  let cwd = root
  if (args.length) {
    if (args.length !== 2 || args[0] !== '--worktree') throw new Error('Expected --worktree <directory>')
    cwd = realpathSync(resolve(root,args[1]))
    const sub = relative(realpathSync(root),cwd)
    if (sub.startsWith('..') || isAbsolute(sub)) throw new Error('Worktree outside workspace')
  }
  mkdirSync(dir,{recursive:true,mode:0o700})
  if (realpathSync(dir) !== resolve(dir)) throw new Error('Invalid launch directory')
  const redis = dry ? null : new RedisClient(env.REDIS_URL || 'redis://127.0.0.1:6379', { autoReconnect:false, connectionTimeout:1500 })
  const natsUrl = env.NATS_URL || 'nats://127.0.0.1:4222'
  const topics = (env.A2A_DEFAULT_TOPICS ?? 'skills-global').split(/\s+/).filter(t => token.test(t))
  const summaries: string[] = []
  try {
    if (redis) {
      mkdirSync(cwd,{recursive:true,mode:0o700})
      const seed = join(paths.identities,id+'.seed')
      if (existsSync(seed) !== existsSync(join(paths.identities,id+'.pub'))) throw new Error('Restore incomplete peer identity')
      const peer = await onboard({id,dir:paths.identities,redis,transport:'none'})
      if (!peer.verified) throw new Error('Unable to verify identity')
    }
    if (redis) try {
      if (topics.length) await redis.send('EVAL',[joinTopics,'1',(env.A2A_TOPICS_KEY_PREFIX || 'alloyium:a2a:topics:') + id,...topics])
      const entries = await redis.send('HGETALL',[env.A2A_SKILLS_GLOBAL_KEY || 'alloyium:a2a:skills:global']) as Record<string,string>
      for (const [name,raw] of Object.entries(entries)) {
        if (summaries.length >= 25) break
        if (!token.test(name)) continue
        try {
          const {summary} = JSON.parse(raw)
          if (typeof summary === 'string') summaries.push(JSON.stringify({ name, summary:summary.slice(0,180) }))
        } catch {}
      }
    } catch { console.warn('Optional topic subscription or registry lookup unavailable') }
  } finally { redis?.close() }
  // Registry metadata is for the operator. A peer's system prompt receives only reviewed catalog data.
  const metadata = join(dir,'global-skills.md')
  if (summaries.length) write(dir,'global-skills.md',summaries.join('\n')+'\n')
  else if (!dry) rmSync(metadata,{force:true})
  let guide = selected?.text ?? ''
  if (!profile && existsSync(join(paths.knowledge,'verified.json'))) {
    guide = catalog({kind:'docs',name:'self-learning.md'},paths).content || ''
  }
  // Use a content-addressed file for opt-in Claude launches. Codex reads the pinned
  // public source at startup. Legacy catalog behavior remains available by default.
  const file = selected ? 'learning-' + selected.plan.block_digest.slice(7) + '.md' : 'learning.md'
  if (guide && (!selected || kind === 'claude')) write(dir, file, guide)
  const runner = mode === 'shim' ? {command:env.A2A_SHIM_BIN || 'a2a-shim',args:[]}
    : {command:process.execPath,args:[resolve(import.meta.dir,'../webhook.ts')]}
  const mcp = JSON.stringify({mcpServers:{alloyium:runner}})
  write(dir,'.mcp.json',mcp)
  const preflight = selected ? [[process.execPath, '--no-env-file', '--no-install',
    resolve(import.meta.dir, '../src/harness/plan.ts'), kind, profile, mode,
    selected.plan.harness_digest, join(dir, file), join(dir, '.mcp.json'), sha(mcp)].map(quote).join(' ')] : []
  const command = kind === 'claude' ? ['claude','--mcp-config',join(dir,'.mcp.json'),
    ...(guide ? ['--append-system-prompt-file',join(dir,file)] : [])] :
    [process.execPath,resolve(import.meta.dir,'../codex_gateway.ts')]
  const settings = { A2A_AGENT_ID:id,A2A_ENABLED:'1',A2A_SIGNING_KEY:join(paths.identities,id+'.seed'),
    A2A_SIG_ALG:'ed25519',A2A_CORE_SOCK:paths.socket,A2A_TRANSPORT_AUTH:'none',HTTP_PORT:'0',
    CODEX_GW_A2A_TOOLS_MODE:mode,
    // The gateway resolves the webhook adapter relative to CHANNELS.
    ...(kind === 'codex' && selected ? { CHANNELS:resolve(import.meta.dir, '..') } : {}),
    ALLOYIUM_CODEX_PROFILE:kind === 'codex' && selected ? profile : '',
    ALLOYIUM_CODEX_PROFILE_DIGEST:kind === 'codex' && selected ? selected.plan.block_digest : '' }
  const launch = ['#!/usr/bin/env bash','set -eu', ...preflight, 'cd '+quote(cwd),
    ...Object.entries(settings).map(([k,v]) => 'export '+k+'='+quote(v)), 'exec '+command.map(quote).join(' ')]
  write(dir,'launch.sh',launch.join('\n')+'\n',0o700)
  const delivery = !guide ? (profile === 'off' ? 'disabled' : 'unavailable')
    : kind === 'claude' ? 'attached' : selected ? 'requested' : 'resolved'
  write(dir,'learning-receipt.json',JSON.stringify({
    schema: 'alloyium.launch-receipt.v1', provider: kind, mode, dry_run: dry,
    profile: profile || 'host-catalog', harness_digest: selected?.plan.harness_digest ?? null,
    block_digest: guide ? sha(guide) : null, scope: 'launch-plan', provider_confirmed: false,
    delivery,
    mcp_digest: kind === 'claude' ? sha(mcp) : null,
    script_digest: sha(launch.join('\n') + '\n'),
  }, null, 2) + '\n')
  if (dry) return
  const child = Bun.spawn(['bash',join(dir,'launch.sh')],{env:{...env,NATS_URL:natsUrl,REDIS_URL:env.REDIS_URL || 'redis://127.0.0.1:6379'},
    stdin:'inherit',stdout:'inherit',stderr:'inherit'})
  process.exitCode = await child.exited
}

if (import.meta.main) await prepare(Bun.argv[2] || '',Bun.argv[3] || '',Bun.argv.slice(4))
