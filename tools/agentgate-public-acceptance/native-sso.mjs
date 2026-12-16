import { chromium } from 'playwright'
import { readFile, stat } from 'node:fs/promises'
import assert from 'node:assert/strict'
import { validateActors, nativeLogin, assertHumanSession, publicOrigin } from './native-login.mjs'
import { privateDirectory, writePrivateFile, writePrivateScreenshot } from './private-output.mjs'
import { assertDeniedLogin } from '../agentgate-native-install/denied-login.mjs'
import { checkNavigation } from './native-navigation.mjs'

async function checkActor(browser, actor, output) {
  const context = await browser.newContext({ ignoreHTTPSErrors: false, viewport: { width: 1440, height: 1000 } })
  try {
    const page = await context.newPage()
    let errors = 0
    page.on('pageerror', () => errors++)
    const progress = stage => writePrivateFile(output + '/native-sso-progress.json', JSON.stringify({ role: actor.role, stage }))
    let currentStage = 'APP_PAGE'
    const mark = async stage => { currentStage = stage; await progress(stage) }
    try {
    const response = await nativeLogin(page, actor, mark)
    assert(response, 'The actual callback response is required')
    await mark('CALLBACK_CONTRACT')
    if (['unknown', 'service'].includes(actor.role)) {
      await assertDeniedLogin(response, page, context, publicOrigin, actor.role)
      return { role: actor.role, native_callback: 303, session_status: 401 }
    }
    await mark('APP_SESSION')
    await page.getByRole('heading', { name: 'Keep intent and execution in view.', exact: true }).waitFor()
    const session = await page.evaluate(async () => (await fetch('/api/v1/session')).json())
    assertHumanSession(session, actor.role)
    await mark('COOKIE_FLAGS')
    const cookie = (await context.cookies(publicOrigin)).find(item => item.name === '__Host-enforcer-session')
    assert(cookie?.secure && cookie.httpOnly && cookie.sameSite === 'Lax')
    await mark('NAVIGATION')
    await checkNavigation(page, actor.role, session.csrf_token)
    await writePrivateScreenshot(page, `${output}/${actor.role}-desktop.private.png`)
    await page.setViewportSize({ width: 390, height: 844 })
    await mark('MOBILE')
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
    await writePrivateScreenshot(page, `${output}/${actor.role}-mobile.private.png`)
    await mark('LOGOUT')
    await page.getByRole('button', { name: 'Sign out' }).click()
    await page.getByRole('link', { name: 'Continue with Authentik' }).waitFor()
    assert.equal(await page.evaluate(async () => (await fetch('/api/v1/session')).status), 401)
    assert.equal(errors, 0)
    return { role: actor.role, subject: session.actor.subject, kind: 'human', native_callback: response.status(),
      cookie_flags: true, navigation: true, role_controls: true, mobile: true, logout: true }
    } catch {
      const url = new URL(page.url())
      const nativeStages = await page.locator('ak-stage-identification,ak-stage-password,ak-stage-authenticator-validate,ak-stage-user-login').evaluateAll(nodes => nodes.map(node => node.localName))
      await writePrivateFile(output + '/native-sso-failure.json', JSON.stringify({ status: 'FAIL', role: actor.role,
        stage: currentStage, origin: url.origin, path: url.pathname, native_stages: nativeStages }, null, 2))
      await writePrivateScreenshot(page, output + '/native-sso-failure.private.png')
      throw new Error('The native acceptance step failed')
    }
  } finally { await context.close() }
}

async function run(actorPath, output) {
  assert(actorPath && output)
  const metadata = await stat(actorPath)
  assert.equal(metadata.mode & 0o077, 0)
  assert.equal(metadata.uid, process.getuid())
  const actors = validateActors(JSON.parse(await readFile(actorPath, 'utf8')))
  await privateDirectory(output)
  const browser = await chromium.launch({ headless: true })
  const cases = []
  try {
    for (const actor of actors) {
      await writePrivateFile(output + '/native-sso-progress.json', JSON.stringify({ role: actor.role, stage: 'NATIVE_LOGIN', completed: cases }))
      cases.push(await checkActor(browser, actor, output))
    }
    await writePrivateFile(output + '/native-sso-report.json', JSON.stringify({ status: 'PASS', public_route: true,
      tls_verified: true, native_oidc: true, cases }, null, 2))
    console.log('PUBLIC_NATIVE_SSO_RBAC_PASS')
  } finally { await browser.close() }
}

await run(...process.argv.slice(2)).catch(() => {
  console.error('PUBLIC_NATIVE_SSO_RBAC_FAIL')
  process.exitCode = 1
})
