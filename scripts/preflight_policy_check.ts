#!/usr/bin/env bun
// ============================================================================
// fleet-preflight CHECK 1 helper — policy semantic-equality + identity reachability.
//
// Invoked by scripts/fleet-preflight.sh. Given three access-policy JSON files:
//     argv[2] = repo policy      (config/a2a-access-policy.dev.json — source of truth)
//     argv[3] = nodeb policy     (the on-disk NODEB_POLICY_FILE)
//     argv[4] = nodea inline    (the live A2A_ACCESS_POLICY_JSON from the core .env)
// it asserts:
//   (a) nodeb and nodea-inline are SEMANTICALLY equal to the repo policy (no drift),
//   (b) every live fleet identity reaches a representative capability through the REAL
//       issuer decision (await evaluatePolicy against the LIVE enforced policy), and
//   (c) pr:merge is DENIED to every identity, and
//   (d) the policy keeps config/reviewer-repo-access-contract.dev.json (ticket 12743): no role,
//       agents entry, agent_roles binding or launcher scope reaches a denied verb on a contract
//       repository, only reviewer roles, reviewer identities and the launcher reach a permitted
//       verb, and the issuer denies every denied verb to every reviewer identity.
// Prints machine-parseable `PASS <detail>` / `FAIL <detail>` lines; exit 1 on any FAIL.
// ============================================================================
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { pmParityProbes } from './pm-access-parity.ts'
import pmParity from '../config/pm-access-parity.dev.json'
import { evaluatePolicy, type AccessPolicy } from '../src/access/access_token_issuer.ts'
import {
  loadReviewerRepoContract, reviewerIdentityDecisionViolations, reviewerRepoViolations, verbScope, type ReviewerRepoContract,
} from './reviewer_repo_access.ts'

const [, , repoPath, nodebPath, nodeaPath] = process.argv
if (!repoPath || !nodebPath || !nodeaPath) {
  console.log('FAIL policy_check_usage need <repo> <nodeb> <nodea-inline> policy paths')
  process.exit(1)
}

let failed = 0
const pass = (d: string) => console.log(`PASS ${d}`)
const fail = (d: string) => {
  failed++
  console.log(`FAIL ${d}`)
}

function canon(o: unknown): unknown {
  if (Array.isArray(o)) return o.map(canon)
  if (o && typeof o === 'object') {
    const r: Record<string, unknown> = {}
    for (const k of Object.keys(o as Record<string, unknown>).sort()) r[k] = canon((o as Record<string, unknown>)[k])
    return r
  }
  return o
}
function load(p: string): { obj: unknown; hash: string } {
  const obj = JSON.parse(readFileSync(p, 'utf8'))
  return { obj, hash: createHash('sha256').update(JSON.stringify(canon(obj))).digest('hex').slice(0, 16) }
}

// ---- (a) semantic equality: nodeb == repo, nodea-inline == repo -----------
let livePolicy: AccessPolicy
let contract: ReviewerRepoContract
try {
  contract = loadReviewerRepoContract()
  const repo = load(repoPath)
  const nodeb = load(nodebPath)
  const nodea = load(nodeaPath)
  livePolicy = nodea.obj as AccessPolicy // reachability runs against the LIVE enforced policy
  if (nodeb.hash === repo.hash) pass(`policy_nodeb_matches_repo hash=${repo.hash}`)
  else fail(`policy_nodeb_DRIFT nodeb=${nodeb.hash} repo=${repo.hash}`)
  if (nodea.hash === repo.hash) pass(`policy_nodea_inline_matches_repo hash=${repo.hash}`)
  else fail(`policy_nodea_inline_DRIFT nodea=${nodea.hash} repo=${repo.hash}`)
} catch (e) {
  fail(`policy_load_error ${(e as Error).message}`)
  process.exit(1)
}

// ---- (b)+(c) identity reachability manifest --------------------------------
// Each live fleet identity -> a representative capability it MUST reach. pr:merge is
// asserted DENIED for all. Mirrors the committed access_policy_canary manifest.
const REPO = 'sample-owner/alloyium'
const ML_REPO = 'example-team/example-analysis'
const REVIEWER_CAP = `forgejo:repo:${REPO}:pr:review`
const ML_READ = `forgejo:repo:${ML_REPO}:read`
const ML_REVIEW = `forgejo:repo:${ML_REPO}:pr:review`
// Ticket 12743: the permitted verbs on the contract repositories, which both reviewer identities must reach.
const REVIEWER_CAPS = contract.repositories.flatMap((repo) => contract.permitted_verbs.map((verb) => verbScope(repo, verb)))
const MANIFEST: Record<string, string[]> = {
  'operator-pi': [
    'taskboard:projects:create',
    'taskboard:task:1:update',
    'taskboard:review-request:1:verdict',
    `forgejo:repo:${REPO}:pr:create`,
    ML_READ,
  ],
  'agent-1': [`forgejo:repo:${REPO}:pr:create`, ML_READ],
  'agent-1-pm-1': ['taskboard:projects:create', 'taskboard:project:15:read', 'taskboard:task:10879:read', ML_READ],
  'codex-operator-nodeb': [
    'taskboard:projects:create',
    'taskboard:task:1:update',
    'taskboard:review-request:1:verdict',
    ML_READ,
  ],
  'agent-code-reviewer': [REVIEWER_CAP, ML_REVIEW, ...REVIEWER_CAPS],
  'agent-security-auditor': [REVIEWER_CAP, ML_REVIEW, ...REVIEWER_CAPS],
  'agent-qa': [REVIEWER_CAP, ML_REVIEW],
  'claude-host-shim-nodeb-1': [
    'taskboard:project:13:read',
    'taskboard:project:13:epic:create',
    'taskboard:project:13:task:create',
    'taskboard:task:10775:comment',
    'taskboard:task:10775:move',
    ML_READ,
  ],
  'codex-rt-host-gw-e2e-nodea': [`forgejo:repo:${REPO}:read`, ML_READ],
  'codex-rt-host-gw-e2e-nodec': [`forgejo:repo:${REPO}:read`, ML_READ],
  // task 11674 (nodeb live-policy carryover): pm-only identity.
  'agent-orchestrator': ['taskboard:projects:create', 'taskboard:task:1:update', `forgejo:repo:${REPO}:read`, ML_READ, 'vault:path:team/x:read'],
  // task 11674: architect-only identity (was unpinned in this manifest).
  'agent-architect': [`forgejo:repo:${REPO}:read`, ML_READ, `forgejo:repo:${REPO}:pr:create`, 'vault:path:team/x:read'],
}
// operator-pi-* consoles: exact-match siblings of operator-pi (agent_roles has no prefix
// matching), so every sibling is enumerated by hand in the policy and probed here.
for (const peer of [
  'operator-pi-deepseek',
  'operator-pi-fugu',
  'operator-pi-glm-flash-west',
  'operator-pi-halo',
  'operator-pi-halo-west',
  'operator-pi-junior',
  'operator-pi-ops',
  'operator-pi-qwenbrain',
  // task 11674 (nodeb live-policy carryover) — pm+developer siblings.
  'operator-pi-apo1',
  'operator-pi-apo2',
  'operator-pi-apo3',
  'operator-pi-apo4',
  'operator-pi-apo5',
  'operator-pi-apo6',
  'operator-pi-apo7',
  'operator-pi-deepseek-2',
  'operator-pi-deepseek-3',
  'operator-pi-deepseek-4',
  'operator-pi-deepseek-5',
  // claude-host-shim-nodeb-2 has no agents{} entry, so its reach is exactly the pm+developer
  // role union — the operator-pi domain.
  'claude-host-shim-nodeb-2',
]) {
  MANIFEST[peer] = MANIFEST['operator-pi']
}

for (const identity of pmParity.agent_ids) {
  for (const probe of pmParityProbes()) {
    const allowed = (await evaluatePolicy(livePolicy, identity, probe.scope, 600)).ok
    if (allowed === (probe.expect === 'allow')) pass(`pm_parity ${identity} ${probe.klass}`)
    else fail(`pm_parity ${identity} ${probe.klass} ${probe.scope}`)
  }
}

const reaches = async (id: string, scope: string) => (await evaluatePolicy(livePolicy, id, scope, 600)).ok === true

// Ticket 12743: one rule over every policy entry (reviews 6592, 6593, 6594). A declared pattern
// counts when the issuer wildcard grammar reaches the verb scope or any scope below it, so every
// branch push and every repository or verb wildcard is covered without a sample value.
const entryLabel = (kind: string, subject: string) => (kind === 'launcher' ? 'launcher' : `${kind} ${subject}`)
for (const { kind, subject, pattern, scope, denied } of reviewerRepoViolations(livePolicy, contract)) {
  fail(`${entryLabel(kind, subject)} declares ${denied ? 'forbidden' : 'reviewer-only'} scope '${scope}' via '${pattern}'`)
}
for (const { identity, scope } of await reviewerIdentityDecisionViolations(livePolicy, contract)) {
  fail(`identity ${identity} was GRANTED '${scope}' (must be denied)`)
}

for (const [id, caps] of Object.entries(MANIFEST)) {
  const missing: string[] = []
  for (const cap of caps) {
    if (!(await reaches(id, cap))) missing.push(cap)
  }
  const mergeDenied = !(await reaches(id, `forgejo:repo:${REPO}:pr:merge`))
  if (!missing.length && mergeDenied) pass(`identity ${id} reaches ${caps.length} representative capability(s) + pr:merge denied`)
  else if (missing.length) fail(`identity ${id} CANNOT reach representative capability '${missing[0]}'`)
  else fail(`identity ${id} was GRANTED forgejo:repo:${REPO}:pr:merge (must be denied)`)
}

process.exit(failed ? 1 : 0)
