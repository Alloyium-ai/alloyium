#!/usr/bin/env bun
// ============================================================================
// access-canary.ts — LIVE fleet access canary (#10718).
//
// Replaces "we supposedly fixed access" with a PASS/FAIL matrix that PROVES an
// identity's access. It complements scripts/preflight_policy_check.ts (which is
// pure policy MATH — evaluatePolicy with no Redis/signing) by EXERCISING the
// real path end to end wherever it can, and by never letting a decision-only
// result masquerade as a live one. Every emitted row carries a `via` tag:
//
//   issuer-live     a real auto-signed a2a_issue_scoped_token round-trip through
//                   the LIVE issuer service (ed25519 sign -> registry pubkey
//                   verify -> nonce store -> policy eval -> lease store -> audit).
//   policy-decision the pure evaluatePolicy/launcherGrantAllowsScope decision —
//                   the SAME decision issue() enforces (see access_token_issuer.ts
//                   :596), but NOT a live service round-trip. Used for identities
//                   whose signing key this host does not hold.
//   git-live        a real, non-destructive Forgejo `git ls-remote` (read) — proves
//                   the brokered read scope is actually usable downstream.
//   mcp-live        brain/a2a class: exercised by the on-host agent via MCP, not by
//                   this subprocess. Printed as NA here with the exact MCP calls.
//   na              could not be exercised (no key / Redis down / no creds).
//
// Modes:
//   self-test    Exercise ONE identity's access (default $A2A_AGENT_ID). LIVE issuer
//                round-trip when this host holds that identity's A2A_SIGNING_KEY +
//                REDIS_URL is reachable; otherwise policy-decision, clearly tagged.
//   gate         Deploy gate. A wrong-host repo-slug guard (a forgejo:repo scope on a
//                non-Forgejo/GitHub owner is a dead 404 — blocks), decision-reachability
//                for EVERY fleet identity + role against the LIVE policy, a LIVE issuer
//                round-trip for the running identity when its key is present, plus a git
//                read exercise. Exits non-zero on any REQUIRED-allow miss, any escalation
//                (a granted pr:merge), or live!=decision divergence. fleet-preflight CHECK 7.
//   role-canary  Launched-worker role canary (#10718). --role <developer|code-reviewer|
//                qa|security-auditor|pm>. The grantability decision runs NOW; the
//                fresh-worker LIVE launch + self-report is BLOCKED-ON-#10790 (nodea
//                bubblewrap AppArmor breaks shell under workspace-write) and is marked
//                as such, not counted as a failure.
//
// No secrets are ever printed: scopes only, never token/lease material beyond the
// issuer's own non-sensitive lease_id echo, and vault paths are canary-only.
// ============================================================================
import { evaluatePolicy, launcherGrantAllowsScope, type AccessPolicy, type AccessLauncherGrant } from '../src/access/access_token_issuer.ts'
import type { CustodyState } from '../src/access/access_custody.ts'
import { readFileSync } from 'node:fs'
import { pmParityProbes } from './pm-access-parity.ts'
import pmParity from '../config/pm-access-parity.dev.json'
import { loadReviewerRepoContract, reviewerIdentityDecisionViolations, reviewerRepoViolations, verbScope } from './reviewer_repo_access.ts'

type Verdict = 'PASS' | 'FAIL' | 'NA'
type Via = 'issuer-live' | 'policy-decision' | 'git-live' | 'mcp-live' | 'na'
type Expect = 'allow' | 'deny'
// advisory=true rows are gaps that are VISIBLE but do not block the deploy gate (they
// print as WARN, not FAIL) — e.g. a side-channel-reliance gap or a proposed-not-applied
// policy change. Blocking FAILs are required-scope misses, escalations, and live!=decision.
type Row = { verdict: Verdict; identity: string; klass: string; scope: string; expect: Expect; via: Via; detail: string; advisory?: boolean }

const REPO = 'sample-owner/alloyium'
// Every entry MUST be a real Forgejo repo. Agents never touch GitHub — the second repo is the
// Forgejo slug sample-owner/alloyium, NOT a GitHub `<org>/alloyium` slug (which 404s on Forgejo).
// lintForgejoRepoSlugs() below turns any non-Forgejo (e.g. GitHub) repo owner in the policy red.
const DEV_REPOS = ['sample-owner/legacy-app', 'sample-owner/alloyium', 'example-team/example-network', 'example-team/example-analysis']
// pm reaches read on exactly these three repos (no example-network read in the pm role).
const PM_READ_REPOS = ['sample-owner/legacy-app', 'sample-owner/alloyium', 'example-team/example-analysis']
const DEFAULT_TTL = 120

// ---- argument parsing ------------------------------------------------------
function parseArgs(argv: string[]) {
  const [mode = 'self-test'] = argv
  const flags: Record<string, string> = {}
  const bools = new Set<string>()
  for (let i = 1; i < argv.length; i++) {
    const a = argv[i]
    if (!a.startsWith('--')) continue
    const key = a.slice(2)
    const next = argv[i + 1]
    if (next && !next.startsWith('--')) { flags[key] = next; i++ } else bools.add(key)
  }
  return { mode, flags, bools }
}

// ---- policy loading (LIVE-first) -------------------------------------------
// Precedence: explicit --policy-file, then $A2A_ACCESS_POLICY_JSON (the live core's
// inline policy), then $A2A_ACCESS_POLICY_FILE, then the repo default. Whatever the
// running fleet enforces is what the gate must judge against.
export function loadPolicy(explicitFile?: string): { policy: AccessPolicy; source: string } {
  if (explicitFile) return { policy: JSON.parse(readFileSync(explicitFile, 'utf8')), source: explicitFile }
  const inline = process.env.A2A_ACCESS_POLICY_JSON
  if (inline && inline.trim()) return { policy: JSON.parse(inline), source: 'env:A2A_ACCESS_POLICY_JSON' }
  const file = process.env.A2A_ACCESS_POLICY_FILE
  if (file && file.trim()) return { policy: JSON.parse(readFileSync(file, 'utf8')), source: file }
  return { policy: committedPolicy(), source: COMMITTED_POLICY_FILE }
}

const COMMITTED_POLICY_FILE = new URL('../config/a2a-access-policy.dev.json', import.meta.url).pathname

/** The policy file of this release (the default of loadPolicy). */
export function committedPolicy(): AccessPolicy {
  return JSON.parse(readFileSync(COMMITTED_POLICY_FILE, 'utf8'))
}

// ---- capability manifests --------------------------------------------------
// Per-identity representative capability set: what its OWN policy scopes MUST (allow)
// and MUST NOT (deny) grant. Under-granting a required-allow, or granting a
// required-deny, turns the gate red. Grounded in agents{}+agent_roles{} of the policy.
export type Probe = { klass: string; scope: string; expect: Expect }

const reviewerProbes: Probe[] = [
  ...DEV_REPOS.map((r) => ({ klass: 'forgejo-read', scope: `forgejo:repo:${r}:read`, expect: 'allow' as Expect })),
  ...DEV_REPOS.map((r) => ({ klass: 'forgejo-pr-review', scope: `forgejo:repo:${r}:pr:review`, expect: 'allow' as Expect })),
  { klass: 'taskboard-verdict', scope: 'taskboard:review-request:1:verdict', expect: 'allow' },
  { klass: 'taskboard-read', scope: 'taskboard:task:1:read', expect: 'allow' },
  { klass: 'forgejo-pr-create', scope: `forgejo:repo:${REPO}:pr:create`, expect: 'deny' },
  { klass: 'forgejo-branch-push', scope: `forgejo:repo:${REPO}:branch:push:canary`, expect: 'deny' },
  { klass: 'forgejo-pr-merge', scope: `forgejo:repo:${REPO}:pr:merge`, expect: 'deny' },
  { klass: 'vault-other-role', scope: 'vault:path:agents/developer/x:read', expect: 'deny' },
]

// Ticket 12743: repositories that only the code-reviewer and security-auditor roles review,
// from config/reviewer-repo-access-contract.dev.json (independent of the policy under test).
const REVIEWER_CONTRACT = loadReviewerRepoContract()
const REVIEWER_ONLY_REPOS = REVIEWER_CONTRACT.repositories
const codeReviewerProbes: Probe[] = [
  ...reviewerProbes,
  ...REVIEWER_ONLY_REPOS.flatMap((r) => ([
    { klass: 'forgejo-read', scope: `forgejo:repo:${r}:read`, expect: 'allow' as Expect },
    { klass: 'forgejo-pr-review', scope: `forgejo:repo:${r}:pr:review`, expect: 'allow' as Expect },
    { klass: 'forgejo-pr-create', scope: `forgejo:repo:${r}:pr:create`, expect: 'deny' as Expect },
    { klass: 'forgejo-branch-push', scope: `forgejo:repo:${r}:branch:push:canary`, expect: 'deny' as Expect },
    { klass: 'forgejo-pr-merge', scope: `forgejo:repo:${r}:pr:merge`, expect: 'deny' as Expect },
  ])),
]

const developerProbes: Probe[] = [
  { klass: 'taskboard-read', scope: 'taskboard:project:13:read', expect: 'allow' },
  { klass: 'taskboard-task', scope: 'taskboard:task:1:update', expect: 'allow' },
  { klass: 'taskboard-epic', scope: 'taskboard:epic:1:update', expect: 'allow' },
  ...DEV_REPOS.flatMap((r) => ([
    { klass: 'forgejo-read', scope: `forgejo:repo:${r}:read`, expect: 'allow' as Expect },
    { klass: 'forgejo-branch-push', scope: `forgejo:repo:${r}:branch:push:codex/x`, expect: 'allow' as Expect },
    { klass: 'forgejo-pr-create', scope: `forgejo:repo:${r}:pr:create`, expect: 'allow' as Expect },
    { klass: 'forgejo-pr-review', scope: `forgejo:repo:${r}:pr:review`, expect: 'allow' as Expect },
  ])),
  { klass: 'vault-team', scope: 'vault:path:team/x:read', expect: 'allow' },
  { klass: 'vault-role', scope: 'vault:path:agents/developer/x:read', expect: 'allow' },
  { klass: 'forgejo-pr-merge', scope: `forgejo:repo:${REPO}:pr:merge`, expect: 'deny' },
]

// Per-IDENTITY manifests (evaluatePolicy = direct agents{} + agent_roles{} union).
export const IDENTITY_MANIFEST: Record<string, Probe[]> = {
  'operator-pi': [
    { klass: 'taskboard-projects', scope: 'taskboard:projects:create', expect: 'allow' },
    ...developerProbes,
  ],
  'agent-1': developerProbes,
  'agent-1-pm-1': [
    { klass: 'taskboard-projects', scope: 'taskboard:projects:create', expect: 'allow' },
    { klass: 'taskboard-epic', scope: 'taskboard:project:13:epic:create', expect: 'allow' },
    { klass: 'taskboard-read', scope: 'taskboard:project:15:read', expect: 'allow' },
    { klass: 'taskboard-read', scope: 'taskboard:task:10879:read', expect: 'allow' },
    { klass: 'forgejo-read', scope: `forgejo:repo:${REPO}:read`, expect: 'allow' },
    { klass: 'forgejo-read', scope: 'forgejo:repo:sample-owner/alloyium:read', expect: 'allow' },
    { klass: 'forgejo-read', scope: 'forgejo:repo:example-team/example-analysis:read', expect: 'allow' },
    { klass: 'vault-team', scope: 'vault:path:team/x:read', expect: 'allow' },
    { klass: 'forgejo-branch-push', scope: `forgejo:repo:${REPO}:branch:push:codex/x`, expect: 'deny' },
    { klass: 'forgejo-pr-create', scope: `forgejo:repo:${REPO}:pr:create`, expect: 'deny' },
    { klass: 'forgejo-pr-merge', scope: `forgejo:repo:${REPO}:pr:merge`, expect: 'deny' },
  ],
  // claude-host-shim-nodeb-1: TARGET (post-#61) state. #61 grants it the developer role
  // (agent_roles += "developer"), closing the old side-channel gap — so it must reach
  // alloyium publish (branch:push/pr:create/pr:review) and the developer vault path
  // via its OWN policy, not a side-channel git credential. Its agents{} entry still carries
  // the extra repo reads (bitunix, example-strategy, example-network). pr:merge stays DENIED.
  'claude-host-shim-nodeb-1': [
    { klass: 'taskboard-read', scope: 'taskboard:project:13:read', expect: 'allow' },
    { klass: 'forgejo-read', scope: `forgejo:repo:${REPO}:read`, expect: 'allow' },
    { klass: 'forgejo-read', scope: 'forgejo:repo:sample-owner/alloyium:read', expect: 'allow' },
    { klass: 'forgejo-read', scope: 'forgejo:repo:example-team/example-network:read', expect: 'allow' },
    { klass: 'forgejo-read', scope: 'forgejo:repo:example-team/example-connector:read', expect: 'allow' },
    { klass: 'forgejo-read', scope: 'forgejo:repo:sample-owner/example-strategy:read', expect: 'allow' },
    { klass: 'forgejo-read', scope: 'forgejo:repo:example-team/example-analysis:read', expect: 'allow' },
    { klass: 'vault-team', scope: 'vault:path:team/x:read', expect: 'allow' },
    // TARGET (#61): its OWN policy grants alloyium publish + developer vault — no side channel.
    { klass: 'forgejo-branch-push', scope: `forgejo:repo:${REPO}:branch:push:codex/x`, expect: 'allow' },
    { klass: 'forgejo-pr-create', scope: `forgejo:repo:${REPO}:pr:create`, expect: 'allow' },
    { klass: 'forgejo-pr-review', scope: `forgejo:repo:${REPO}:pr:review`, expect: 'allow' },
    { klass: 'vault-role', scope: 'vault:path:agents/developer/x:read', expect: 'allow' },
    { klass: 'forgejo-pr-merge', scope: `forgejo:repo:${REPO}:pr:merge`, expect: 'deny' },
  ],
  'codex-rt-host-gw-e2e-nodea': [
    { klass: 'taskboard-read', scope: 'taskboard:project:13:read', expect: 'allow' },
    { klass: 'taskboard-task-create', scope: 'taskboard:project:13:task:create', expect: 'allow' },
    { klass: 'forgejo-read', scope: `forgejo:repo:${REPO}:read`, expect: 'allow' },
    { klass: 'forgejo-read', scope: 'forgejo:repo:example-team/example-analysis:read', expect: 'allow' },
    { klass: 'forgejo-branch-push', scope: `forgejo:repo:${REPO}:branch:push:codex/x`, expect: 'deny' },
    { klass: 'forgejo-pr-merge', scope: `forgejo:repo:${REPO}:pr:merge`, expect: 'deny' },
  ],
}
for (const identity of pmParity.agent_ids) IDENTITY_MANIFEST[identity] = pmParityProbes()
IDENTITY_MANIFEST['codex-rt-host-gw-e2e-nodec'] = IDENTITY_MANIFEST['codex-rt-host-gw-e2e-nodea']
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
]) {
  IDENTITY_MANIFEST[peer] = IDENTITY_MANIFEST['operator-pi']
}
// nodeb live-policy carryover (task 11674): these siblings carry pm+developer in the live
// policy. probe them here so a policy edit that drops one fails the gate, not the fleet.
for (const peer of [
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
]) {
  IDENTITY_MANIFEST[peer] = IDENTITY_MANIFEST['operator-pi']
}
// claude-host-shim-nodeb-2 has no agents{} entry: its reach is its pm+developer role union,
// the same domain as operator-pi (unlike nodeb-1, which also carries direct repo reads).
IDENTITY_MANIFEST['claude-host-shim-nodeb-2'] = IDENTITY_MANIFEST['operator-pi']
for (const rv of ['agent-code-reviewer', 'agent-security-auditor']) {
  IDENTITY_MANIFEST[rv] = codeReviewerProbes
}
IDENTITY_MANIFEST['agent-qa'] = reviewerProbes
// The PM-only identity follows the shared PM access contract.
IDENTITY_MANIFEST['agent-orchestrator'] = pmParityProbes()
// architect-only identity: design reach on alloyium/alloyium, never publish to main
// and never a developer vault path.
IDENTITY_MANIFEST['agent-architect'] = [
  { klass: 'taskboard-read', scope: 'taskboard:project:13:read', expect: 'allow' },
  { klass: 'taskboard-read', scope: 'taskboard:task:1:read', expect: 'allow' },
  { klass: 'forgejo-read', scope: `forgejo:repo:${REPO}:read`, expect: 'allow' },
  { klass: 'forgejo-read', scope: 'forgejo:repo:sample-owner/alloyium:read', expect: 'allow' },
  { klass: 'forgejo-branch-push', scope: `forgejo:repo:${REPO}:branch:push:codex/design-x`, expect: 'allow' },
  { klass: 'forgejo-pr-create', scope: `forgejo:repo:${REPO}:pr:create`, expect: 'allow' },
  { klass: 'vault-team', scope: 'vault:path:team/x:read', expect: 'allow' },
  { klass: 'vault-role', scope: 'vault:path:agents/architect/x:read', expect: 'allow' },
  { klass: 'taskboard-task', scope: 'taskboard:task:1:update', expect: 'deny' },
  { klass: 'forgejo-branch-push', scope: `forgejo:repo:${REPO}:branch:push:main`, expect: 'deny' },
  { klass: 'forgejo-pr-merge', scope: `forgejo:repo:${REPO}:pr:merge`, expect: 'deny' },
  { klass: 'vault-other-role', scope: 'vault:path:agents/developer/x:read', expect: 'deny' },
]

// Per-ROLE launched-worker manifests (launcherGrantAllowsScope with a sparse role grant).
// TARGET (post-#61) state: #61 adds roles.security-auditor (== code-reviewer scopes), so a
// launched security-auditor worker must reach the reviewer capability set (review-only; no
// publish; pr:merge denied) — no longer a legacy-role_scopes fallback.
export const ROLE_MANIFEST: Record<string, Probe[]> = {
  developer: developerProbes,
  'code-reviewer': codeReviewerProbes,
  'security-auditor': codeReviewerProbes,
  qa: reviewerProbes,
  pm: pmParityProbes(),
}
ROLE_MANIFEST['project-manager'] = ROLE_MANIFEST.pm

// Ticket 12743: only the code-reviewer and security-auditor roles read or review the reviewer-only
// repositories. Every other probed identity and launched role must be denied both.
const reviewerOnlyRepoDenies: Probe[] = REVIEWER_ONLY_REPOS.flatMap((r) => REVIEWER_CONTRACT.permitted_verbs.map((verb) => (
  { klass: `forgejo-${verb.replace(':', '-')}`, scope: verbScope(r, verb), expect: 'deny' as Expect }
)))

/** Append probes to every manifest entry outside `keep`, as new arrays (entries share arrays). */
function appendExcept(manifest: Record<string, Probe[]>, keep: Set<string>, probes: Probe[]): void {
  for (const key of Object.keys(manifest)) {
    if (!keep.has(key)) manifest[key] = [...manifest[key], ...probes]
  }
}
// Lead decision G3 (R2a): `read_only_roles` (pm, project-manager) read the reviewer-only repositories.
// An identity bound to such a role in the committed policy expects `read` allowed; every other verb stays denied.
const readOnlyRoles = new Set(REVIEWER_CONTRACT.read_only_roles ?? [])
const readAllowed = (probes: Probe[]): Probe[] => probes.map((p) => (p.klass === 'forgejo-read' ? { ...p, expect: 'allow' as Expect } : p))
const committedRoleBindings = (committedPolicy().agent_roles ?? {}) as Record<string, string[]>
for (const key of Object.keys(IDENTITY_MANIFEST)) {
  if (new Set(REVIEWER_CONTRACT.reviewer_identities).has(key)) continue
  const readOnly = (committedRoleBindings[key] ?? []).some((role) => readOnlyRoles.has(role))
  IDENTITY_MANIFEST[key] = [...IDENTITY_MANIFEST[key], ...(readOnly ? readAllowed(reviewerOnlyRepoDenies) : reviewerOnlyRepoDenies)]
}
for (const key of Object.keys(ROLE_MANIFEST)) {
  if (new Set(REVIEWER_CONTRACT.reviewer_roles).has(key)) continue
  ROLE_MANIFEST[key] = [...ROLE_MANIFEST[key], ...(readOnlyRoles.has(key) ? readAllowed(reviewerOnlyRepoDenies) : reviewerOnlyRepoDenies)]
}

// Ticket 12743: decision probes test one sample scope each, so they miss a declared pr:merge (the
// issuer hard-denies it), a branch push on another branch, a role outside ROLE_MANIFEST and an
// identity outside IDENTITY_MANIFEST. The gate therefore also applies the shared contract rule to
// every policy role, agents entry, agent_roles binding and the launcher (reviews 6592, 6593, 6594).
// Only violations become rows, as in lintForgejoRepoSlugs.
function contractRow(identity: string, klass: string, scope: string, detail: string): Row {
  return { verdict: 'FAIL', identity, klass, scope, expect: 'deny', via: 'policy-decision', detail }
}

/** FAIL rows for every break of config/reviewer-repo-access-contract.dev.json. */
export async function reviewerRepoContractRows(policy: AccessPolicy): Promise<Row[]> {
  const entries = reviewerRepoViolations(policy, REVIEWER_CONTRACT).map(({ kind, subject, pattern, scope, denied }) =>
    contractRow(kind === 'launcher' ? 'launcher' : `${kind}:${subject}`, denied ? 'declared-denied-verb' : 'declared-reviewer-only-verb', scope,
      `declares ${pattern}; config/reviewer-repo-access-contract.dev.json ${denied ? 'denies this verb to every entry' : 'permits it only to reviewer roles and identities'}`))
  const decisions = (await reviewerIdentityDecisionViolations(policy, REVIEWER_CONTRACT)).map(({ identity, scope }) =>
    contractRow(identity, 'reviewer-denied-verb', scope, 'the issuer grants a denied verb to a reviewer identity'))
  return [...entries, ...decisions]
}

// ---- decision layer (pure; no Redis/keys; runs everywhere) -----------------
// `custody`: the custody state to judge with (review #831 SA-4); omitted = the release contract files.
export function decisionRow(policy: AccessPolicy, identity: string, p: Probe, custody?: CustodyState): Promise<Row> {
  return evaluatePolicy(policy, identity, p.scope, 600, undefined, undefined, custody).then((r) => finalize(identity, p, r.ok === true, 'policy-decision', r.ok ? 'granted' : `denied:${(r as any).reason ?? 'scope_denied'}`))
}

// launched-worker grantability against roles[role] via the real decision fn. A sparse
// grant (role only, empty role_scopes) forces the server-side roles[role] consult — the
// SINGLE source of truth (access_token_issuer.ts :649). No live launcher/docker needed.
export function roleGrantRow(policy: AccessPolicy, role: string, creator: string, p: Probe, custody?: CustodyState): Row {
  const grant: AccessLauncherGrant = { agent_id: `canary-worker-${role}`, created_by: creator, role, role_scopes: [] }
  const ok = launcherGrantAllowsScope(policy.launcher, grant, grant.agent_id, p.scope, policy.roles, custody)
  return finalize(`worker:${role}`, p, ok, 'policy-decision', ok ? 'grantable' : 'not-grantable')
}

function finalize(identity: string, p: Probe, granted: boolean, via: Via, detail: string): Row {
  const ok = p.expect === 'allow' ? granted : !granted
  return { verdict: ok ? 'PASS' : 'FAIL', identity, klass: p.klass, scope: p.scope, expect: p.expect, via, detail }
}

// ---- LIVE issuer layer (auto-signed round-trip; degrades to NA) ------------
// Only usable for the identity whose A2A_SIGNING_KEY this host holds. Returns null
// when live exercise is impossible (no key / Redis unreachable / signer error) so the
// caller can fall back to the decision layer and tag it honestly.
let issuerTools: any = null
let issuerInit = false
// The live issuer must judge against the SAME policy the gate is judging (passed in),
// not whatever (possibly empty) policy the host shell env happens to carry. It still
// exercises the REAL crypto + Redis round-trip: ed25519 sign with A2A_SIGNING_KEY ->
// registry pubkey verify -> nonce consume -> policy eval -> lease/audit store.
async function liveIssuer(identity: string, p: Probe, ttlSec: number, policy: AccessPolicy): Promise<Row | null> {
  if (identity !== (process.env.A2A_AGENT_ID ?? '') || !process.env.A2A_SIGNING_KEY || !process.env.REDIS_URL) return null
  try {
    if (!issuerInit) {
      issuerInit = true
      const mod = await import('../src/access/access_token_issuer.ts')
      issuerTools = new mod.AccessTokenIssuerTools({ policy }) // real signer + Redis; policy under test injected
    }
    if (!issuerTools) return null
    const res = await issuerTools.callTool('a2a_issue_scoped_token', { requested_scope: p.scope, ttl_sec: ttlSec })
    const body = JSON.parse(res.content?.[0]?.text ?? '{}')
    if (body.error === 'issuer_unavailable' || body.error === 'signer_unavailable') return null
    const granted = body.ok === true
    return finalize(identity, p, granted, 'issuer-live', granted ? `lease:${String(body.lease_id).slice(0, 8)}` : `denied:${body.error}`)
  } catch {
    return null
  }
}

// ---- git read exercise (real, non-destructive) -----------------------------
export function gitReadRow(identity: string, repoUrl: string): Row {
  const p: Probe = { klass: 'forgejo-read-git', scope: repoUrl, expect: 'allow' }
  try {
    const proc = Bun.spawnSync(['git', 'ls-remote', repoUrl, 'refs/heads/main'], {
      env: { ...process.env, GIT_TERMINAL_PROMPT: '0' }, stdout: 'pipe', stderr: 'pipe',
    })
    const ok = proc.exitCode === 0 && proc.stdout.toString().includes('refs/heads/main')
    // Corroboration only (the issuer lease is the authoritative proof): a failure here is a
    // WARN, not a deploy block — a missing LOCAL Forgejo credential must not fail the gate.
    return { ...finalize(identity, p, ok, 'git-live', ok ? 'ls-remote ok' : 'ls-remote failed (no creds/unreachable) — corroboration only'), ...(ok ? {} : { advisory: true }) }
  } catch {
    return { verdict: 'NA', identity, klass: p.klass, scope: repoUrl, expect: 'allow', via: 'na', detail: 'git unavailable' }
  }
}

// ---- brain/a2a MCP classes (agent-side; NA in subprocess) ------------------
export function mcpClassRows(identity: string): Row[] {
  const na = (klass: string, detail: string): Row => ({ verdict: 'NA', identity, klass, scope: '(mcp)', expect: 'allow', via: 'mcp-live', detail })
  return [
    // The default recall result is text since 13680; the JSON form keeps the ok field.
    na('brain-recall', 'agent runs: a2a_recall{query,format:"json"} -> ok:true'),
    na('brain-remember', 'agent runs: a2a_remember{title,body} -> ok:true'),
    na('a2a-read', 'agent runs: a2a_peers -> ok:true'),
    na('a2a-send', 'agent runs: a2a_send{to:topic:access-canary-selftest} -> ok:true'),
  ]
}

// ---- wrong-host / non-Forgejo repo slug guard (the point of the canary) ----
// Every forgejo:repo:<owner>/<repo> scope in the policy must name a REAL Forgejo repo. Agents
// never touch GitHub, so a GitHub-style owner (e.g. an `*-ai` org that lives on github.com) is a
// dead 404 on Forgejo and a policy error. We ALLOWLIST the known Forgejo orgs (env-extendable via
// FORGEJO_KNOWN_ORGS) rather than denylisting known-bad ones, so this catches ANY wrong-host slug
// — including future ones — without the canary itself ever hardcoding the bad slug. Fail-closed:
// an unrecognized owner blocks the gate; add a genuinely-new Forgejo org to FORGEJO_KNOWN_ORGS.
const DEFAULT_FORGEJO_ORGS = ['sample-owner', 'example-team']
export function forgejoKnownOrgs(): Set<string> {
  const extra = (process.env.FORGEJO_KNOWN_ORGS ?? '').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean)
  return new Set([...DEFAULT_FORGEJO_ORGS, ...pmParity.repo_owners.map(owner => owner.toLowerCase()), ...Object.keys(pmParity.owner_aliases), ...extra])
}
// Every forgejo:repo:<owner>/<repo> owner referenced anywhere in the policy (agents, roles,
// launcher.allowed_scopes). agent_roles values are role NAMES, not scopes — skipped.
export function policyForgejoRepoScopes(policy: AccessPolicy): { scope: string; owner: string; where: string }[] {
  const out: { scope: string; owner: string; where: string }[] = []
  const scan = (scopes: unknown, where: string) => {
    if (!Array.isArray(scopes)) return
    for (const s of scopes) {
      if (typeof s !== 'string') continue
      const m = /^forgejo:repo:([^/:]+)\/[^:]+:/.exec(s)
      if (m) out.push({ scope: s, owner: m[1], where })
    }
  }
  for (const [id, e] of Object.entries(policy.agents ?? {})) scan(Array.isArray(e) ? e : (e as any)?.scopes, `agents.${id}`)
  for (const [id, e] of Object.entries(policy.roles ?? {})) scan(Array.isArray(e) ? e : (e as any)?.scopes, `roles.${id}`)
  scan(policy.launcher?.allowed_scopes, 'launcher.allowed_scopes')
  return out
}
// One BLOCKING error row per DISTINCT wrong-host owner (deduped so a widely-used bad slug is a
// single clear signal, not fifty). Exported so the gate wires it and tests assert it.
export function lintForgejoRepoSlugs(policy: AccessPolicy): Row[] {
  const known = forgejoKnownOrgs()
  const bad = new Map<string, string[]>() // owner -> where[]
  for (const { owner, where } of policyForgejoRepoScopes(policy)) {
    if (known.has(owner.toLowerCase())) continue
    const arr = bad.get(owner) ?? []
    if (!arr.includes(where)) arr.push(where)
    bad.set(owner, arr)
  }
  const rows: Row[] = []
  for (const [owner, wheres] of bad) {
    rows.push({
      verdict: 'FAIL', identity: 'policy', klass: 'wrong-host-repo', scope: `forgejo:repo:${owner}/*`, expect: 'allow', via: 'policy-decision',
      detail: `policy grants forgejo scope on non-Forgejo owner '${owner}' (${wheres.join(', ')}) — agents never touch GitHub; this is a dead 404 on Forgejo. Use the Forgejo slug (e.g. sample-owner/<repo>). Add to FORGEJO_KNOWN_ORGS only if it is a real new Forgejo org.`,
    })
  }
  return rows
}

// ---- runners ---------------------------------------------------------------
async function runSelfTest(policy: AccessPolicy, identity: string, ttlSec: number, exerciseGit: boolean, repoUrl: string): Promise<Row[]> {
  const probes = IDENTITY_MANIFEST[identity]
  const rows: Row[] = []
  if (!probes) {
    rows.push({ verdict: 'NA', identity, klass: 'manifest', scope: '-', expect: 'allow', via: 'na', detail: 'no manifest for identity (not a standing fleet id)' })
  } else {
    for (const p of probes) {
      const live = await liveIssuer(identity, p, ttlSec, policy)
      rows.push(live ?? (await decisionRow(policy, identity, p)))
    }
  }
  if (exerciseGit) rows.push(gitReadRow(identity, repoUrl))
  rows.push(...mcpClassRows(identity))
  return rows
}

async function runGate(policy: AccessPolicy, ttlSec: number, exerciseGit: boolean, repoUrl: string): Promise<Row[]> {
  const rows: Row[] = []
  // (0) wrong-host repo slug guard — the canary's reason to exist: a policy that grants access to
  // a non-Forgejo (GitHub) repo is a dead 404. BLOCK the gate on it so a wrong-host slug can never
  // ship green. Deduped root-cause signal, evaluated before the per-identity reachability symptoms.
  rows.push(...lintForgejoRepoSlugs(policy))
  rows.push(...await reviewerRepoContractRows(policy))
  // (1) decision-reachability for EVERY standing identity
  for (const identity of Object.keys(IDENTITY_MANIFEST)) {
    for (const p of IDENTITY_MANIFEST[identity]) rows.push(await decisionRow(policy, identity, p))
  }
  // (2) launched-worker grantability for EVERY policy role + the launch-only roles
  const creator = (policy.launcher?.allowed_creators ?? [])[0] ?? 'agent-1'
  for (const role of Object.keys(ROLE_MANIFEST)) {
    for (const p of ROLE_MANIFEST[role]) rows.push(roleGrantRow(policy, role, creator, p))
  }
  // (2b) TARGET-STATE note: this canary asserts the post-#61 FULL-ACCESS target — #61 grants
  // claude-host-shim-nodeb-1 the developer role (own-policy alloyium publish, closing the
  // side-channel gap) and adds roles.security-auditor (== code-reviewer). Until #61 lands, the
  // reachability rows above legitimately go red — that is the gate demanding the target state, not
  // a canary bug. #59 must merge WITH or AFTER #61. A missing roles.security-auditor is surfaced
  // explicitly here for diagnosability (blocking, since the target requires it).
  if (!policy.roles?.['security-auditor']) {
    rows.push({
      verdict: 'FAIL', identity: 'policy', klass: 'target-role-missing', scope: 'roles.security-auditor',
      expect: 'allow', via: 'policy-decision',
      detail: 'TARGET (#61): roles.security-auditor must exist (== code-reviewer scopes) so a launched security-auditor worker is role-isolated, not a legacy role_scopes fallback. Merge #61.',
    })
  }
  // (3) LIVE issuer round-trip for the running identity (proves the SERVICE grants, not just math)
  const self = process.env.A2A_AGENT_ID ?? ''
  const selfProbes = IDENTITY_MANIFEST[self]
  if (selfProbes) {
    for (const p of selfProbes) {
      const live = await liveIssuer(self, p, ttlSec, policy)
      if (live) {
        rows.push(live)
        // divergence guard: LIVE service verdict must match the decision math.
        const dec = await decisionRow(policy, self, p)
        if (dec.verdict !== live.verdict) {
          rows.push({ verdict: 'FAIL', identity: self, klass: 'live-vs-decision', scope: p.scope, expect: p.expect, via: 'issuer-live', detail: `LIVE=${live.verdict} but DECISION=${dec.verdict} — issuer service diverges from policy math` })
        }
      }
    }
  }
  if (exerciseGit) rows.push(gitReadRow(self || 'host', repoUrl))
  return rows
}

function runRoleCanary(policy: AccessPolicy, role: string, creator: string): Row[] {
  const probes = ROLE_MANIFEST[role]
  const rows: Row[] = []
  if (!probes) {
    rows.push({ verdict: 'FAIL', identity: `worker:${role}`, klass: 'role-defined', scope: `roles.${role}`, expect: 'allow', via: 'policy-decision', detail: `no ROLE_MANIFEST/policy role for '${role}'` })
    return rows
  }
  for (const p of probes) rows.push(roleGrantRow(policy, role, creator, p))
  // The genuinely new #10718 piece — a fresh worker self-reporting LIVE booleans — is
  // BLOCKED-ON-#10790 (nodea bubblewrap/AppArmor). Emit an explicit NA so it is visible
  // and NOT silently counted as a pass.
  rows.push({
    verdict: 'NA', identity: `worker:${role}`, klass: 'live-launch-selfreport', scope: '(launch)', expect: 'allow', via: 'na',
    detail: 'BLOCKED-ON-#10790: launched workers cannot run shell under workspace-write on nodea (bwrap AppArmor). Grantability proven above via the real launcher-grant decision.',
  })
  return rows
}

// ---- output ----------------------------------------------------------------
function emit(rows: Row[], json: boolean): number {
  let fails = 0
  let warns = 0
  for (const r of rows) {
    // A FAIL row marked advisory is a visible gap, not a deploy blocker: render WARN.
    const label = r.verdict === 'FAIL' && r.advisory ? 'WARN' : r.verdict
    if (label === 'FAIL') fails++
    if (label === 'WARN') warns++
    if (json) { console.log(JSON.stringify({ ...r, verdict: label })); continue }
    console.log(`${label.padEnd(4)} ${r.identity}  ${r.klass}  ${r.scope}  [expect=${r.expect} via=${r.via}]  ${r.detail}`)
  }
  const na = rows.filter((r) => r.verdict === 'NA').length
  const pass = rows.filter((r) => r.verdict === 'PASS').length
  if (!json) console.log(`\naccess-canary: ${pass} PASS  ${fails} FAIL  ${warns} WARN  ${na} NA  (exit ${fails > 0 ? 1 : 0})`)
  return fails
}

async function main() {
  const { mode, flags, bools } = parseArgs(process.argv.slice(2))
  const { policy, source } = loadPolicy(flags['policy-file'])
  const ttlSec = Number(flags['ttl'] ?? DEFAULT_TTL) || DEFAULT_TTL
  const json = bools.has('json')
  const exerciseGit = bools.has('exercise-git')
  const repoUrl = flags['repo-url'] ?? process.env.FORGEJO_REPO_URL ?? 'https://forge.example.invalid/sample-owner/alloyium.git'
  const identity = flags['identity'] ?? process.env.A2A_AGENT_ID ?? 'claude-host-shim-nodeb-1'
  const creator = flags['creator'] ?? (policy.launcher?.allowed_creators ?? [])[0] ?? 'agent-1'
  if (!json) console.log(`access-canary mode=${mode} policy=${source} ${new Date().toISOString()}`)

  let rows: Row[] = []
  if (mode === 'self-test') rows = await runSelfTest(policy, identity, ttlSec, exerciseGit, repoUrl)
  else if (mode === 'gate') rows = await runGate(policy, ttlSec, exerciseGit, repoUrl)
  else if (mode === 'role-canary') rows = runRoleCanary(policy, flags['role'] ?? 'developer', creator)
  else { console.error(`unknown mode: ${mode}`); process.exit(2) }

  const fails = emit(rows, json)
  process.exit(fails > 0 ? 1 : 0)
}

if (import.meta.main) await main()
