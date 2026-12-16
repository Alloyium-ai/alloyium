// Browser-free guards for the sidebar group state (taskboard 11604 / T4 and 11605 / T5).
//
// The portal client is one template literal inside a2a_portal.ts, so there is no module to
// import. These tests slice the SHIPPED group-state functions out of that literal and execute
// them against an in-memory localStorage and an injected presence list, the way
// tests/a2a_portal_composer.test.ts drives the composer's sendType block. That keeps every
// collapse invariant load-bearing in the PR gate, where there is no browser. The layout-only
// acceptance criteria (>= 12 rows at 900px, no overflow at 390px) stay in the browser suites.
import { describe, expect, test } from 'bun:test'
import { FLEET_39 } from './fixtures/portal_fleet_39.ts'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()

function indexOfOnce(header: string): number {
  const at = portalSource.indexOf(header)
  if (at < 0) throw new Error('portal client source no longer contains: ' + header)
  if (portalSource.indexOf(header, at + 1) >= 0) throw new Error('ambiguous header: ' + header)
  return at
}

/** Slice a whole function declaration out of the client source by its exact header. */
function declaration(header: string): string {
  const at = indexOfOnce(header)
  let depth = 0
  let quote = ''
  for (let i = at + header.length - 1; i < portalSource.length; i += 1) {
    const ch = portalSource[i]
    if (quote) {
      if (ch === '\\') i += 1
      else if (ch === quote) quote = ''
      continue
    }
    if (ch === '/' && portalSource[i + 1] === '/') {
      // a line comment may hold an apostrophe or a brace; neither is code
      i = portalSource.indexOf('\n', i)
      continue
    }
    if (ch === "'" || ch === '"' || ch === '`') quote = ch
    else if (ch === '{') depth += 1
    else if (ch === '}') {
      depth -= 1
      if (depth === 0) return portalSource.slice(at, i + 1)
    }
  }
  throw new Error('unbalanced braces after: ' + header)
}

/** One-line declarations whose regex literals hold quotes (escAttr's /"/) defeat the brace walker. */
function sourceLine(header: string): string {
  const at = indexOfOnce(header)
  return portalSource.slice(at, portalSource.indexOf('\n', at))
}

/** A contiguous client region: from one declaration header through the end of another. */
function region(firstHeader: string, lastHeader: string): string {
  const start = indexOfOnce(firstHeader)
  const last = declaration(lastHeader)
  const end = portalSource.indexOf(last, start) + last.length
  if (end <= start) throw new Error(lastHeader + ' does not follow ' + firstHeader)
  return portalSource.slice(start, end)
}

// primaryForAgent .. renderPresenceGroups is the whole presence-rendering block: row rendering,
// the three deviation-only stores, the toggles, and the group renderers.
const groupStateSrc = region('function primaryForAgent(id){', 'function renderPresenceGroups(items,opts){')
const filterSeamSrc = portalSource.slice(indexOfOnce('let presenceFilterFn=null'), indexOfOnce('function renderPresenceList(){'))
const escSrc = sourceLine('function esc(s){')
const escAttrSrc = sourceLine('function escAttr(s){')

const API = [
  'renderPresenceGroups', 'readGroupStore', 'pruneGroupStore',
  'isHostCollapsed', 'setHostCollapsed', 'toggleHostCollapsed',
  'isSubExpanded', 'toggleSubExpanded', 'isOfflineExpanded', 'toggleOfflineExpanded',
  'getPresenceFilter', 'setPresenceFilter', 'applyPresenceFilter', 'presenceListNarrowed',
]

const HOST_COLLAPSE_KEY = 'a2a.portal.hostCollapse'
const SUB_EXPAND_KEY = 'a2a.portal.subExpand'
const OFFLINE_EXPAND_KEY = 'a2a.portal.offlineExpand'

interface Sandbox {
  api: Record<string, (...args: any[]) => any>
  store: Map<string, string>
  writes(): number
  renders(): number
  render(items?: unknown[], opts?: { autoExpand?: boolean; hostOrder?: string[] }): string
}

function makeSandbox(o: { presence?: unknown[]; stored?: Record<string, string>; mutate?: (src: string) => string } = {}): Sandbox {
  const presence = o.presence ?? FLEET_39
  const store = new Map<string, string>(Object.entries(o.stored ?? {}))
  let writes = 0
  let renders = 0
  const localStorage = {
    getItem: (key: string) => (store.has(key) ? store.get(key)! : null),
    setItem: (key: string, value: string) => { writes += 1; store.set(key, String(value)) },
    removeItem: (key: string) => void store.delete(key),
  }
  const mutate = o.mutate ?? (src => src)
  const factory = new Function(
    'localStorage', 'presenceList', 'portalAgent', 'active', 'color', 'renderPresenceList',
    [escSrc, escAttrSrc, filterSeamSrc, mutate(groupStateSrc), 'return {' + API.join(',') + '}'].join('\n'),
  )
  const api = factory(localStorage, presence, '', '__fleet_dashboard__', () => '#abcdef', () => { renders += 1 })
  return {
    api,
    store,
    writes: () => writes,
    renders: () => renders,
    render: (items = presence, opts) => String(api.renderPresenceGroups(items, { hostOrder: ['nodeb', 'nodea', 'nodec'], ...opts })),
  }
}

// ── rendered-HTML readers ──────────────────────────────────────────────────────────────────

interface Group { name: string; collapsed: boolean; html: string }

const HOST_GROUP = /<div class="hostgrp( collapsed)?" role="group" aria-label="[^"]*" data-host="([^"]*)">/g
const SUB_GROUP = /<div class="subgrp( collapsed)?" data-primary="([^"]*)">/g
const OFFLINE_BUCKET = /<div class="bucket( collapsed)?" data-offline-host="([^"]*)">/g
const HOST_BOUNDARY = /<div class="hostgrp(?: collapsed)?" role=/
const ANY_BOUNDARY = /<div class="(?:hostgrp|subgrp|bucket)(?: collapsed)?" (?:role|data-primary|data-offline-host)=/

/** Each group's html runs from its opening tag to the next boundary marker (or the end). */
function groupsOf(html: string, marker: RegExp, boundary: RegExp): Group[] {
  return [...html.matchAll(marker)].map(m => {
    const start = m.index!
    const after = start + m[0].length
    const next = html.slice(after).search(boundary)
    return { name: m[2], collapsed: m[1] === ' collapsed', html: html.slice(start, next < 0 ? html.length : after + next) }
  })
}
const hostGroups = (html: string) => groupsOf(html, HOST_GROUP, HOST_BOUNDARY)
const subGroups = (html: string) => groupsOf(html, SUB_GROUP, ANY_BOUNDARY)
const offlineBuckets = (html: string) => groupsOf(html, OFFLINE_BUCKET, ANY_BOUNDARY)
const byName = (list: Group[], name: string): Group => {
  const g = list.find(x => x.name === name)
  if (!g) throw new Error('no group named ' + name + ' in ' + list.map(x => x.name).join(','))
  return g
}

const count = (html: string, needle: string) => html.split(needle).length - 1
// rows are counted as emitted nodes: one data-agent per agent row, one class per row kind
const agentRows = (html: string) => count(html, ' data-agent="')
const subRows = (html: string) => count(html, 'class="pr sub"')
const offlineRows = (html: string) => count(html, 'class="pr bucketed"')

function headerCount(html: string, cls: string): number {
  const m = html.match(new RegExp('<span class="' + cls + '" data-count="(\\d+)">'))
  if (!m) throw new Error(cls + ' header count missing')
  return Number(m[1])
}
function ariaExpanded(html: string, toggleCls: string): string {
  const m = html.match(new RegExp('<button class="' + toggleCls + '" [^>]*aria-expanded="(true|false)"'))
  if (!m) throw new Error(toggleCls + ' control missing')
  return m[1]
}
function emptyRows(html: string, cls: string, id: string): boolean {
  return html.includes('<div class="' + cls + '" id="' + id + '"></div>')
}

// ── the fixture, pinned ────────────────────────────────────────────────────────────────────

type Rec = { id: string; logical_host: string; ttl: number }
const isSub = (r: Rec) => r.id.includes('-sub-')
const online = (r: Rec) => r.ttl > 0
const FIXTURE = {
  total: 39, onlinePrimaries: 14, onlineSubs: 11, offline: 14,
  hosts: { nodeb: { total: 12, subs: 3, offline: 4 }, nodea: { total: 14, subs: 5, offline: 5 }, nodec: { total: 8, subs: 2, offline: 3 }, west: { total: 5, subs: 1, offline: 2 } },
}
const HOSTS = Object.keys(FIXTURE.hosts) as (keyof typeof FIXTURE.hosts)[]

test('the 39-record fixture still has the ratio the tickets were written against', () => {
  const recs = FLEET_39 as Rec[]
  expect(recs.length).toBe(FIXTURE.total)
  expect(recs.filter(r => online(r) && !isSub(r)).length).toBe(FIXTURE.onlinePrimaries)
  expect(recs.filter(r => online(r) && isSub(r)).length).toBe(FIXTURE.onlineSubs)
  expect(recs.filter(r => !online(r)).length).toBe(FIXTURE.offline)
  for (const host of HOSTS) {
    const on = recs.filter(r => r.logical_host === host)
    expect(on.length).toBe(FIXTURE.hosts[host].total)
    expect(on.filter(r => online(r) && isSub(r)).length).toBe(FIXTURE.hosts[host].subs)
    expect(on.filter(r => !online(r)).length).toBe(FIXTURE.hosts[host].offline)
  }
})

// ── task 11604: host-group collapse state ──────────────────────────────────────────────────

describe('host-group collapse state (task 11604)', () => {
  test('a collapsed host group emits zero agent rows and an empty rows container; expanded hosts still render', () => {
    const sb = makeSandbox({ stored: { [HOST_COLLAPSE_KEY]: JSON.stringify({ nodea: true }) } })
    const hosts = hostGroups(sb.render())
    expect(hosts.map(h => h.name)).toEqual(['nodeb', 'nodea', 'nodec', 'west'])

    const nodea = byName(hosts, 'nodea')
    expect(nodea.collapsed).toBe(true)
    expect(ariaExpanded(nodea.html, 'hosttoggle')).toBe('false')
    expect(agentRows(nodea.html)).toBe(0)
    expect(count(nodea.html, 'role="listitem"')).toBe(0)
    expect(emptyRows(nodea.html, 'hostrows', 'hostgrp-nodea')).toBe(true)
    // the header still says what collapsing hid
    expect(headerCount(nodea.html, 'hostcount')).toBe(FIXTURE.hosts.nodea.total)

    const nodeb = byName(hosts, 'nodeb')
    expect(nodeb.collapsed).toBe(false)
    expect(ariaExpanded(nodeb.html, 'hosttoggle')).toBe('true')
    expect(agentRows(nodeb.html)).toBe(FIXTURE.hosts.nodeb.total - FIXTURE.hosts.nodeb.subs - FIXTURE.hosts.nodeb.offline)
    expect(agentRows(sb.render())).toBe(FIXTURE.onlinePrimaries - (FIXTURE.hosts.nodea.total - FIXTURE.hosts.nodea.subs - FIXTURE.hosts.nodea.offline))
  })

  test('a fresh profile renders every host expanded and writes nothing to localStorage', () => {
    const sb = makeSandbox()
    const html = sb.render()
    const hosts = hostGroups(html)
    expect(hosts.length).toBe(HOSTS.length)
    for (const h of hosts) {
      expect(h.collapsed).toBe(false)
      expect(ariaExpanded(h.html, 'hosttoggle')).toBe('true')
      expect(agentRows(h.html)).toBeGreaterThan(0)
    }
    expect(count(html, 'hostgrp collapsed')).toBe(0)
    expect(agentRows(html)).toBe(FIXTURE.onlinePrimaries)
    expect(sb.writes()).toBe(0)
    expect(sb.store.size).toBe(0)
  })

  test('toggling stores only the deviation, re-renders, and a repaint from the store alone still emits zero rows', () => {
    const sb = makeSandbox()
    expect(sb.api.toggleHostCollapsed('nodea')).toBe(true)
    expect(sb.renders()).toBe(1)
    expect(sb.store.get(HOST_COLLAPSE_KEY)).toBe('{"nodea":true}')
    expect([...sb.store.keys()]).toEqual([HOST_COLLAPSE_KEY])
    expect(sb.api.isHostCollapsed('nodea')).toBe(true)
    expect(sb.api.isHostCollapsed('nodeb')).toBe(false)

    // the 12 s #presence wipe and a reload both rebuild from storage with nothing else carried over
    const repaint = makeSandbox({ stored: Object.fromEntries(sb.store) })
    const nodea = byName(hostGroups(repaint.render()), 'nodea')
    expect(nodea.collapsed).toBe(true)
    expect(agentRows(nodea.html)).toBe(0)
    expect(agentRows(repaint.render())).toBe(FIXTURE.onlinePrimaries - 4)
    expect(repaint.writes()).toBe(0)
  })

  test('returning a host to its default deletes the key instead of storing false', () => {
    const sb = makeSandbox({ stored: { [HOST_COLLAPSE_KEY]: JSON.stringify({ nodea: true, nodeb: true }) } })
    expect(sb.api.toggleHostCollapsed('nodea')).toBe(false)
    expect(sb.store.get(HOST_COLLAPSE_KEY)).toBe('{"nodeb":true}')
    expect(sb.api.toggleHostCollapsed('nodeb')).toBe(false)
    expect(sb.store.get(HOST_COLLAPSE_KEY)).toBe('{}')
    expect(count(sb.render(), 'hostgrp collapsed')).toBe(0)
  })

  test('writing the store prunes departed hosts, but an empty live set cannot wipe it', () => {
    const sb = makeSandbox()
    expect(sb.api.pruneGroupStore({ nodeb: true, departed: true, nodee: false, nodea: 'yes' }, new Set(['nodeb', 'nodea', 'nodee']))).toEqual({ nodeb: true })
    // a failed fleet poll leaves the store untouched rather than emptied
    const populated = { nodeb: true, nodea: true }
    expect(sb.api.pruneGroupStore(populated, new Set())).toEqual(populated)
    expect(sb.api.pruneGroupStore(populated, null)).toEqual(populated)

    const departed = makeSandbox({ stored: { [HOST_COLLAPSE_KEY]: JSON.stringify({ nodea: true, 'old-host': true }) } })
    departed.api.setHostCollapsed('nodeb', true)
    expect(JSON.parse(departed.store.get(HOST_COLLAPSE_KEY)!)).toEqual({ nodea: true, nodeb: true })

    const failedPoll = makeSandbox({ presence: [], stored: { [HOST_COLLAPSE_KEY]: JSON.stringify({ nodea: true, 'old-host': true }) } })
    failedPoll.api.setHostCollapsed('nodeb', true)
    expect(JSON.parse(failedPoll.store.get(HOST_COLLAPSE_KEY)!)).toEqual({ nodea: true, 'old-host': true, nodeb: true })
  })

  test('a corrupt or foreign-shaped store reads as empty and renders expanded', () => {
    for (const bad of ['[1,2]', 'null', '"nodea"', '42', '{not json', '']) {
      const sb = makeSandbox({ stored: { [HOST_COLLAPSE_KEY]: bad, [SUB_EXPAND_KEY]: bad, [OFFLINE_EXPAND_KEY]: bad } })
      expect(sb.api.readGroupStore(HOST_COLLAPSE_KEY)).toEqual({})
      const html = sb.render()
      expect(count(html, 'hostgrp collapsed')).toBe(0)
      expect(agentRows(html)).toBe(FIXTURE.onlinePrimaries)
      expect(sb.writes()).toBe(0)
    }
    // an array store must not be read as a map: ['nodea'] has a "0" key, not a nodea key
    const arr = makeSandbox({ stored: { [HOST_COLLAPSE_KEY]: '["nodea"]' } })
    expect(arr.api.isHostCollapsed('0')).toBe(false)
  })

  test('negative control: emitting rows regardless of expanded state puts rows under a collapsed host', () => {
    const unguarded = makeSandbox({
      stored: { [HOST_COLLAPSE_KEY]: JSON.stringify({ nodea: true }) },
      mutate: src => src.replace("const rows=expanded?renderHostRows(agents,{host,usedIds,autoExpand}):''", 'const rows=renderHostRows(agents,{host,usedIds,autoExpand})'),
    })
    const nodea = byName(hostGroups(unguarded.render()), 'nodea')
    expect(nodea.collapsed).toBe(true)
    expect(agentRows(nodea.html)).toBe(4)
  })
})

// ── task 11605: sub-agent and offline groups collapse by default ───────────────────────────

describe('sub-agent and offline group defaults (task 11605)', () => {
  test('a fresh profile emits online primaries only, with every collapsed header stating its hidden count', () => {
    const sb = makeSandbox()
    const html = sb.render()
    expect(agentRows(html)).toBe(FIXTURE.onlinePrimaries)
    expect(subRows(html)).toBe(0)
    expect(offlineRows(html)).toBe(0)
    expect(sb.writes()).toBe(0)

    for (const host of hostGroups(html)) {
      const spec = FIXTURE.hosts[host.name as keyof typeof FIXTURE.hosts]
      expect(headerCount(host.html, 'hostcount')).toBe(spec.total)

      const subs = subGroups(host.html)
      expect(subs.length).toBeGreaterThan(0)
      for (const g of subs) {
        expect(g.collapsed).toBe(true)
        expect(ariaExpanded(g.html, 'subtoggle')).toBe('false')
        expect(emptyRows(g.html, 'subrows', 'subgrp-' + g.name)).toBe(true)
        expect(subRows(g.html)).toBe(0)
      }
      expect(subs.reduce((n, g) => n + headerCount(g.html, 'subcount'), 0)).toBe(spec.subs)

      const buckets = offlineBuckets(host.html)
      expect(buckets.length).toBe(1)
      expect(buckets[0].collapsed).toBe(true)
      expect(ariaExpanded(buckets[0].html, 'buckettoggle')).toBe('false')
      expect(emptyRows(buckets[0].html, 'bucketrows', 'offgrp-' + host.name)).toBe(true)
      expect(offlineRows(buckets[0].html)).toBe(0)
      expect(headerCount(buckets[0].html, 'bucketcount')).toBe(spec.offline)
    }
    expect(subGroups(html).reduce((n, g) => n + headerCount(g.html, 'subcount'), 0)).toBe(FIXTURE.onlineSubs)
    expect(offlineBuckets(html).reduce((n, g) => n + headerCount(g.html, 'bucketcount'), 0)).toBe(FIXTURE.offline)
  })

  test('expanding one sub-agent group persists a single deviation and leaves the others collapsed', () => {
    const sb = makeSandbox()
    expect(sb.api.toggleSubExpanded('codex-gw')).toBe(true)
    expect(sb.renders()).toBe(1)
    expect([...sb.store.entries()]).toEqual([[SUB_EXPAND_KEY, '{"codex-gw":true}']])

    const html = sb.render()
    const codex = byName(subGroups(html), 'codex-gw')
    expect(codex.collapsed).toBe(false)
    expect(ariaExpanded(codex.html, 'subtoggle')).toBe('true')
    expect(subRows(codex.html)).toBe(2)
    expect(codex.html).toContain(' data-agent="codex-gw-sub-build"')
    expect(codex.html).toContain(' data-agent="codex-gw-sub-test"')
    expect(subRows(html)).toBe(2)
    expect(offlineRows(html)).toBe(0)
    expect(subGroups(html).filter(g => g.collapsed).length).toBe(subGroups(html).length - 1)

    expect(sb.api.toggleSubExpanded('codex-gw')).toBe(false)
    expect(sb.store.get(SUB_EXPAND_KEY)).toBe('{}')
    expect(subRows(sb.render())).toBe(0)
  })

  test('expanding one offline bucket persists per host and survives a repaint', () => {
    const sb = makeSandbox()
    expect(sb.api.toggleOfflineExpanded('west')).toBe(true)
    expect(sb.renders()).toBe(1)
    expect([...sb.store.entries()]).toEqual([[OFFLINE_EXPAND_KEY, '{"west":true}']])

    const repaint = makeSandbox({ stored: Object.fromEntries(sb.store) })
    const html = repaint.render()
    const west = byName(offlineBuckets(html), 'west')
    expect(west.collapsed).toBe(false)
    expect(ariaExpanded(west.html, 'buckettoggle')).toBe('true')
    expect(offlineRows(west.html)).toBe(FIXTURE.hosts.west.offline)
    expect(west.html).toContain(' data-agent="west-probe"')
    expect(offlineRows(html)).toBe(FIXTURE.hosts.west.offline)
    expect(offlineBuckets(html).filter(g => g.collapsed).map(g => g.name)).toEqual(['nodeb', 'nodea', 'nodec'])
    expect(subRows(html)).toBe(0)
    expect(repaint.writes()).toBe(0)
  })

  test('a narrowed list renders fully expanded and writes nothing', () => {
    const stored = { [HOST_COLLAPSE_KEY]: JSON.stringify({ nodea: true }) }
    const sb = makeSandbox({ stored })
    const html = sb.render(FLEET_39, { autoExpand: true })
    expect(agentRows(html)).toBe(FIXTURE.total)
    expect(subRows(html)).toBe(FIXTURE.onlineSubs)
    expect(offlineRows(html)).toBe(FIXTURE.offline)
    expect(count(html, ' collapsed"')).toBe(0)
    expect(count(html, 'aria-expanded="false"')).toBe(0)
    expect(byName(hostGroups(html), 'nodea').collapsed).toBe(false)
    expect(sb.writes()).toBe(0)
    expect(Object.fromEntries(sb.store)).toEqual(stored)
    // the stored deviation is still honoured once the list is no longer narrowed
    expect(byName(hostGroups(sb.render()), 'nodea').collapsed).toBe(true)
  })

  test('the presence filter seam narrows the list and fails open on a throwing predicate', () => {
    const sb = makeSandbox()
    expect(sb.api.getPresenceFilter()).toBeNull()
    expect(sb.api.presenceListNarrowed([])).toBe(false)
    expect(sb.api.applyPresenceFilter(FLEET_39)).toBe(FLEET_39)

    const westOnly = (p: Rec) => p.logical_host === 'west'
    expect(sb.api.setPresenceFilter(westOnly)).toBe(westOnly)
    expect(sb.renders()).toBe(1)
    expect(sb.api.presenceListNarrowed([])).toBe(true)
    expect(sb.api.applyPresenceFilter(FLEET_39).length).toBe(FIXTURE.hosts.west.total)

    sb.api.setPresenceFilter(() => { throw new Error('broken predicate') })
    expect(sb.api.applyPresenceFilter(FLEET_39).length).toBe(FIXTURE.total)

    expect(sb.api.setPresenceFilter('not a function')).toBeNull()
    expect(sb.api.presenceListNarrowed([])).toBe(false)
    expect(sb.api.presenceListNarrowed(['x'])).toBe(true)
    expect(sb.renders()).toBe(3)
    expect(sb.writes()).toBe(0)
  })

  test('negative control: defaulting sub-agent groups to expanded emits their rows on a fresh profile', () => {
    const unguarded = makeSandbox({
      mutate: src => src.replace('renderPrimaryBlock(primary,g,autoExpand||isSubExpanded(primary,subStore),usedIds)', 'renderPrimaryBlock(primary,g,true,usedIds)'),
    })
    expect(subRows(unguarded.render())).toBe(FIXTURE.onlineSubs)
  })
})

describe('group state wiring', () => {
  test('host collapse has exactly one write path, through the shared deviation store', () => {
    expect(groupStateSrc).toContain('function setHostCollapsed(host,collapsed){setGroupFlag(HOST_COLLAPSE_KEY,host,collapsed,liveHostKeys())}')
    expect(groupStateSrc).toContain('function setSubExpanded(primary,expanded){setGroupFlag(SUB_EXPAND_KEY,primary,expanded,livePrimaryKeys())}')
    expect(groupStateSrc).toContain('function setOfflineExpanded(host,expanded){setGroupFlag(OFFLINE_EXPAND_KEY,host,expanded,liveHostKeys())}')
    expect(portalSource).not.toContain('pruneHostCollapse')
    expect(portalSource).not.toContain('writeHostCollapse')
  })

  test('every collapse decision is read from JS state at render time, never from the DOM', () => {
    expect(groupStateSrc).not.toContain('document.')
    expect(groupStateSrc).not.toContain('querySelector')
    expect(groupStateSrc).not.toContain('classList')
    expect(groupStateSrc).toContain('const collapseStore=readHostCollapse()')
    expect(groupStateSrc).toContain('const subStore=readSubExpand(),offlineStore=readOfflineExpand()')
  })
})


describe('configured sidebar host order', () => {
  test('uses live order and falls back to alphabetical order without topology', () => {
    const presence = [
      { id: 'worker-a', logical_host: 'east', online: true },
      { id: 'worker-b', logical_host: 'west', online: true },
    ]
    const sandbox = makeSandbox({ presence })
    const names = (hostOrder: string[]) => hostGroups(sandbox.render(presence, { hostOrder })).map(group => group.name)
    expect(names(['west', 'east'])).toEqual(['west', 'east'])
    expect(names(['east', 'west'])).toEqual(['east', 'west'])
    expect(names([])).toEqual(['east', 'west'])
  })
})

test('custom workers and grandchildren nest under their root, with the legacy collapse control', () => {
  const host = { ttl: 90, logical_host: 'nodeb' }
  const sb = makeSandbox({ presence: [
    { ...host, id: 'owner' }, { ...host, id: 'z-parent', parent_agent_id: 'owner', primary_id: 'owner' },
    { ...host, id: 'a-grandchild', parent_agent_id: 'z-parent', primary_id: 'owner' },
    { ...host, id: 'owner-sub-legacy' },
  ] })
  const collapsed = byName(subGroups(sb.render()), 'owner')
  expect(headerCount(collapsed.html, 'subcount')).toBe(3)
  expect(subRows(collapsed.html)).toBe(0)
  sb.api.toggleSubExpanded('owner')
  const expanded = byName(subGroups(sb.render()), 'owner')
  expect(subRows(expanded.html)).toBe(3)
  expect(expanded.html).toContain('data-agent="owner-sub-legacy"')
  expect(expanded.html).toMatch(/data-agent="z-parent"[^]*?<div class="subrows"><div class="agent-item"[^]*?data-agent="a-grandchild"/)
})
