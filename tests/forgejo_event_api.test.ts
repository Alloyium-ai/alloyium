import { describe, expect, test } from 'bun:test'
import { ForgejoApiError, HttpForgejoReader, pathSegment } from '../src/forgejo/forgejo_event_api.ts'

type Served = { paths: string[]; fetchImpl: typeof fetch }

function server(handler: (url: URL) => Response): Served {
  const paths: string[] = []
  const fetchImpl = (async (input: string) => {
    const url = new URL(input)
    paths.push(`${url.pathname}${url.search}`)
    return handler(url)
  }) as unknown as typeof fetch
  return { paths, fetchImpl }
}

function reader(s: Served, pageLimit = 50, maxPages = 20): HttpForgejoReader {
  return new HttpForgejoReader({ baseUrl: 'http://forgejo.test', token: () => 'token', timeoutMs: 1_000, pageLimit, maxPages, fetchImpl: s.fetchImpl })
}

describe('API path segments', () => {
  test('a dot segment, an empty segment or a slash is refused before any request', async () => {
    for (const bad of ['', '.', '..', 'a/b']) expect(() => pathSegment(bad)).toThrow('forgejo_api_bad_path')
    expect(pathSegment('a b%')).toBe('a%20b%25')
    const s = server(() => Response.json(null, { status: 404 }))
    const r = reader(s)
    for (const call of [() => r.getPull('sample-owner', '..', 5), () => r.getRelease('..', 'x', 7), () => r.getBranchSha('sample-owner', 'x', 'a/../b'), () => r.getTagSha('sample-owner', '.', 'v1')]) {
      const err = await call().catch((e: unknown) => e)
      expect(err).toBeInstanceOf(ForgejoApiError)
      expect((err as ForgejoApiError).recoverable).toBe(false)
    }
    expect(s.paths).toEqual([])
  })

  test('a branch with slashes keeps them as separate encoded segments', async () => {
    const s = server(() => Response.json({ commit: { id: 'f'.repeat(40) } }))
    expect(await reader(s).getBranchSha('sample-owner', 'alloyium', 'feat/a b')).toBe('f'.repeat(40))
    expect(s.paths).toEqual(['/api/v1/repos/sample-owner/alloyium/branches/feat/a%20b'])
  })
})

describe('paging', () => {
  const TOTAL = 75
  const SERVER_CAP = 50

  function pagedReviews(withTotal: boolean): Served {
    return server((url) => {
      const page = Number(url.searchParams.get('page'))
      const size = Math.min(Number(url.searchParams.get('limit')), SERVER_CAP)
      const ids = Array.from({ length: TOTAL }, (_, i) => i + 1).slice((page - 1) * size, page * size)
      const headers: Record<string, string> = withTotal ? { 'x-total-count': String(TOTAL) } : {}
      return Response.json(ids.map((id) => ({ id, state: 'APPROVED', user: { login: 'r' }, commit_id: 'c' })), { headers })
    })
  }

  test('reads all 75 reviews when the server caps a page at 50 below the requested 100, using X-Total-Count', async () => {
    const s = pagedReviews(true)
    const reviews = await reader(s, 100).listReviews('sample-owner', 'alloyium', 1)
    expect(reviews.map((r) => r.id)).toEqual(Array.from({ length: TOTAL }, (_, i) => i + 1))
    expect(s.paths).toHaveLength(2)
  })

  test('without X-Total-Count it reads until an empty page', async () => {
    const s = pagedReviews(false)
    expect(await reader(s, 100).listReviews('sample-owner', 'alloyium', 1)).toHaveLength(TOTAL)
    expect(s.paths).toHaveLength(3)
  })

  test('more pages than sdlc.bridge.api_max_pages is a non-recoverable fault, not a silent cut', async () => {
    const err = await reader(pagedReviews(false), 10, 2).listReviews('sample-owner', 'alloyium', 1).catch((e: unknown) => e)
    expect(err).toMatchObject({ code: 'forgejo_api_review_pages_exceeded', recoverable: false })
  })
})
