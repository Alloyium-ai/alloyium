import { describe, expect, test } from 'bun:test'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()

function renderedPortalHtml() {
  const marker = 'const HTML = `'
  const start = portalSource.indexOf(marker) + marker.length
  const end = portalSource.indexOf('`\n\n// ── boot', start)
  expect(start).toBeGreaterThan(marker.length - 1)
  expect(end).toBeGreaterThan(start)
  const render = new Function('PORTAL_LANGCHAIN_CHANNEL', 'return `' + portalSource.slice(start, end) + '`')
  return String(render('langchain-agent'))
}

describe('a2a portal sidebar', () => {
  test('keeps fleet metrics in the dedicated main dashboard', () => {
    expect(portalSource).not.toContain('id="fleetStats"')
    expect(portalSource).not.toContain('function renderFleetStats(')
    expect(portalSource).toContain('id="homeBtn"')
    expect(portalSource).toContain("function renderDashboard(data)")
    expect(portalSource).toContain('<div class="dash-grid">')
  })

  test('focuses the sidebar on navigation, agents, and channels', () => {
    const sidebarStart = portalSource.indexOf('<div class="side">')
    const sidebarEnd = portalSource.indexOf('<div class="resizer"', sidebarStart)
    const sidebar = portalSource.slice(sidebarStart, sidebarEnd)

    expect(sidebar).toContain('aria-label="Portal views"')
    expect(sidebar).toContain('id="agentSearch"')
    expect(sidebar).toContain('id="presence"')
    expect(sidebar).toContain('id="channels"')
    expect(sidebar).not.toContain('attentionPanel')
    expect(sidebar).not.toContain('dash-grid')
  })

  test('supports fast agent filtering without changing selection behavior', () => {
    expect(portalSource).toContain('function agentSearchText(p)')
    expect(portalSource).toContain('function renderPresenceList()')
    expect(portalSource).toContain('query.split(/\\\\s+/)')
    expect(portalSource).toContain("terms.every(term=>agentSearchText(p).includes(term))")
    expect(portalSource).toContain('<button class="pr')
    expect(portalSource).toContain('role="listitem"')
    expect(portalSource).toContain("open_('@'+row.dataset.agent)")
    expect(portalSource).toContain('setupAgentSearch()')
  })

  test('removes the closed mobile drawer from focus order and restores menu focus', () => {
    expect(portalSource).toContain("side.toggleAttribute('inert',mobile&&!expanded)")
    expect(portalSource).toContain('if(mobile&&!expanded&&restoreFocus)b.focus()')
    expect(portalSource).toContain('function closeNavOnMobile(){if(isMobileNav())setNav(false,true)}')
  })

  test('exposes only the current agent view to assistive technology', () => {
    expect(portalSource).toContain('(current?\' aria-current="page"\':\'\')')
    expect(portalSource).toContain("document.querySelectorAll('#presence button[data-agent]').forEach")
    expect(portalSource).toContain("else b.removeAttribute('aria-current')")
  })

  test('renders a parsable portal template', () => {
    const html = renderedPortalHtml()
    const script = html.match(/<script>([\s\S]*?)<\/script>/)?.[1]

    expect(script).toBeDefined()
    expect(() => new Function(script!)).not.toThrow()
    expect(script).toContain('query.split(/\\s+/)')
  })

  test('gives the agent browser the flexible space on small screens', () => {
    expect(portalSource).toContain('.agent-browser{flex:1 1 auto}')
    expect(portalSource).toContain('.channel-browser{flex:0 1 30dvh')
    expect(portalSource).toContain('.agentsearch input{height:44px;font-size:16px}')
    expect(portalSource).toContain('.ch,.pr{min-height:44px')
  })

  test('keeps inbox selection in the main inbox surface', () => {
    expect(portalSource).toContain('id="ibAgent" aria-label="Inbox agent"')
    expect(portalSource).toContain("localStorage.setItem('a2a.portal.inboxAgent',inboxAgent)")
  })
})
