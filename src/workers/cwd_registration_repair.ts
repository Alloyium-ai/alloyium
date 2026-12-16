import { canonicalizeCwd, defaultCwdRefForAgent, inspectTargetDefaultCwdSelector, inspectCwdRegistration, registerCwd, type BuildAuthzRedis } from '../codex/codex_build_authz.ts'

/** Local operator repair of the already-owned signed default. No selector creation,
 * lifecycle alteration, identity connection, or raw registry write is permitted. */
export async function repairSignedDefaultCwd(args: {
  redis: BuildAuthzRedis; agentId: string; signedCwd: string; expectedCwd: string;
  roots: string[]; ttlS: number; apply: boolean
}) {
  if (args.signedCwd !== args.expectedCwd || !Number.isInteger(args.ttlS) || args.ttlS < 30 || args.ttlS > 86400) throw new Error('cwd_repair_contract_mismatch')
  const canonical = canonicalizeCwd(args.signedCwd, args.roots)
  if (!canonical.ok) throw new Error('cwd_repair_outside_immutable_roots')
  const selected = await inspectTargetDefaultCwdSelector(args.redis, args.agentId)
  if (!selected.ready || selected.cwdRef !== defaultCwdRefForAgent(args.agentId) || selected.realpath !== canonical.realpath) throw new Error('cwd_repair_target_selector_mismatch')
  const before = await inspectCwdRegistration(args.redis, canonical.realpath)
  if (args.apply && !before.ready && !await registerCwd(args.redis, canonical.realpath, { ttlS: args.ttlS })) throw new Error('cwd_repair_registration_failed')
  const after = await inspectCwdRegistration(args.redis, canonical.realpath)
  if (args.apply && !after.ready) throw new Error('cwd_repair_registration_unverified')
  return { agent_id: args.agentId, cwd: canonical.realpath, cwd_ref: selected.cwdRef,
    applied: args.apply, before: before.reason, after: after.reason, lease_ttl_s: args.ttlS }
}
