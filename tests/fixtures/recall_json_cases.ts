// Compare the legacy JSON response and Brain requests byte for byte.
import type { BrainToolsOpts } from '../../src/knowledge/brain_tools.ts'

type Row = Record<string, unknown>
type Route = { notes?: unknown; notesStatus?: number; skills?: unknown; skillsStatus?: number; pages?: Record<string, string> }

export type RecallJsonCase = {
  name: string
  opts: Omit<BrainToolsOpts, 'fetchImpl'>
  args: Record<string, unknown>
  route: Route
}

export type RecallJsonRun = { text: string; isError: boolean; requests: string[] }

const BASE: Omit<BrainToolsOpts, 'fetchImpl'> = {
  brainUrl: 'http://brain.test', source: 'dev-agent', skillSource: 'dev-skills', environment: 'dev',
  environments: ['dev'], readSources: ['dev-agent', 'dev-shared', 'dev-skills'], writeSources: ['dev-agent'],
}

const FULL: Row = {
  source_id: 'dev-agent', slug: 'notes/full', type: 'note', title: 'Full row', snippet: 'full guidance',
  score: 0.5669693616181446, created_at: '2026-07-15T03:12:35Z', updated_at: '2026-07-15T03:12:35Z',
  environment: 'dev', status: 'active', authority: 'verified', freshness: 'undated',
  valid_from: null, valid_until: null, fresh_until: null, supersedes: [], superseded_by: [], is_superseded: false,
  body_sha256: 'a'.repeat(64), body_etag: `"sha256:${'a'.repeat(64)}"`, body_bytes: 2102, extra_field: 'dropped',
}
const LONG: Row = { ...FULL, slug: 'notes/long', title: 'Long snippet', snippet: `---\ntitle: "x"\n---\n${'y'.repeat(600)}`, score: 0.71 }
const SPARSE: Row = { source_id: 'dev-agent', slug: 'notes/sparse', title: 'Sparse', snippet: 42, score: 0.3 }

const skillRow = (slug: string, extra: Row = {}): Row => ({
  source_id: 'dev-skills', slug, type: 'skillpack', title: slug.split('/').pop(), snippet: 'skill', score: 0.66,
  created_at: '2026-09-01T00:00:00Z', updated_at: '2026-09-12T00:00:00Z', environment: 'shared', status: 'active',
  authority: 'unverified', supersedes: [], superseded_by: [], body_sha256: 'b'.repeat(64), body_etag: `"sha256:${'b'.repeat(64)}"`,
  body_bytes: 900, frontmatter: {}, ...extra,
})

export const RECALL_JSON_CASES: RecallJsonCase[] = [
  {
    name: 'explicit source and environment, default mode and limit',
    opts: { ...BASE, environments: ['dev', 'shared'] },
    args: { query: 'guidance', source: 'dev-agent', environment: 'dev', format: 'json' },
    route: { notes: [FULL, LONG, SPARSE] },
  },
  {
    name: 'sources list and every filter',
    opts: { ...BASE, environments: ['dev', 'shared'] },
    args: {
      query: 'guidance', sources: ['dev-agent', 'dev-shared'], environments: ['dev', 'shared'], mode: 'fts', limit: 7,
      statuses: ['active', 'draft'], authorities: ['verified'], include_stale: true, include_superseded: true,
      max_age_days: 30, as_of: '2026-11-01T00:00:00Z', format: 'json',
    },
    route: { notes: [FULL] },
  },
  {
    name: 'default recall with skills (one environment allowed)',
    opts: BASE,
    args: { query: 'merge a pull request', format: 'json' },
    route: {
      notes: [FULL],
      skills: [
        skillRow('skillpacks/fleet/forgejo-merge', { authority: 'verified', score: 0.71 }),
        skillRow('skillpacks/agent-b/forgejo-merge', { score: 0.69 }),
        skillRow('skillpacks/never-trust-merge-stdout', { supersedes: [] }),
        skillRow('skillpacks/agent-c/fix-merge', { supersedes: ['dev-skills:skillpacks/never-trust-merge-stdout'] }),
      ],
      pages: {
        'skillpacks/fleet/forgejo-merge': '## When to use\nMerge a pull request with the Forgejo API.\n\n## Steps\n1. Call the API.',
        'skillpacks/never-trust-merge-stdout': '# Never trust merge stdout\nCount the parents of the commit.',
      },
    },
  },
  {
    name: 'default recall, skills search fails',
    opts: BASE,
    args: { query: 'merge', format: 'json' },
    route: { notes: [FULL], skillsStatus: 500 },
  },
  {
    name: 'notes search returns no list',
    opts: BASE,
    args: { query: 'merge', source: 'dev-agent', format: 'json' },
    route: { notes: { detail: 'odd' } },
  },
  {
    name: 'notes search fails',
    opts: BASE,
    args: { query: 'merge', source: 'dev-agent', format: 'json' },
    route: { notesStatus: 503 },
  },
  {
    name: 'source not allowed',
    opts: BASE,
    args: { query: 'merge', source: 'prod-agent', format: 'json' },
    route: {},
  },
]

function respond(route: Route, url: URL, body: any): Response {
  const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status })
  if (url.pathname === '/api/search') {
    const skills = body?.source_ids?.length === 1 && body.source_ids[0] === 'dev-skills'
    if (skills) return route.skillsStatus ? json({ detail: 'down' }, route.skillsStatus) : json(route.skills ?? [])
    return route.notesStatus ? json({ detail: 'down' }, route.notesStatus) : json(route.notes ?? [])
  }
  const md = /^\/md\/dev-skills\/(.+)$/.exec(decodeURIComponent(url.pathname))
  if (md && route.pages?.[md[1]] !== undefined) return new Response(route.pages[md[1]], { status: 200 })
  return json({ detail: 'missing' }, 404)
}

/** Run one case with a recording fake brain. `make` builds the BrainTools of the code under test. */
export async function runRecallJsonCase(
  c: RecallJsonCase,
  make: (opts: BrainToolsOpts) => { callTool(name: string, args: Record<string, any>, caller?: { agentId: string }): Promise<{ content: { text: string }[]; isError?: boolean }> },
): Promise<RecallJsonRun> {
  const requests: string[] = []
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(String(input))
    const body = init?.body ? JSON.parse(String(init.body)) : undefined
    requests.push(JSON.stringify({ method: init?.method ?? 'GET', path: url.pathname, body }))
    return respond(c.route, url, body)
  }) as typeof fetch
  const bt = make({ ...c.opts, fetchImpl })
  const r = await bt.callTool('a2a_recall', c.args, { agentId: 'agent-a' })
  return { text: r.content[0].text, isError: r.isError === true, requests: requests.sort() }
}
