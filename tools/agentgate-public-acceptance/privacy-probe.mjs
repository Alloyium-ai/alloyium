// Real public TLS/Authentik probe. This module never accepts passwords or session fixtures.
import { chromium } from 'playwright'
import assert from 'node:assert/strict'
import { privateDirectory, writePrivateFile, writePrivateScreenshot } from './private-output.mjs'
const origin = 'https://gateway.example.invalid'

async function run(output) {
  assert(output, 'A private output directory is required')
  await privateDirectory(output)
  const started = new Date().toISOString(), requests = [], pending = []
  let markers, requestError = false
  const browser = await chromium.launch({ headless: true })
  try {
    const context = await browser.newContext({ ignoreHTTPSErrors: false, viewport: { width: 1440, height: 1000 } })
    context.on('request', request => {
      const url = new URL(request.url())
      if (url.hostname === 'login.example.invalid' && url.pathname === '/application/o/authorize/' && url.searchParams.get('client_id') === 'agentgate') {
        markers = { state: url.searchParams.get('state'), nonce: url.searchParams.get('nonce') }
      }
      pending.push(request.allHeaders().then(headers => requests.push({ url: request.url(), resource_type: request.resourceType(), headers }))
        .catch(() => { requestError = true }))
    })
    const page = await context.newPage()
    const response = await page.goto(origin, { waitUntil: 'networkidle' })
    assert.equal(response.status(), 200)
    await page.getByRole('link', { name: 'Continue with Authentik' }).click()
    await page.locator('ak-stage-identification input[name="uidField"]').waitFor({ state: 'visible' })
    await page.waitForLoadState('networkidle')
    assert(markers?.state && markers?.nonce, 'The owned native authorization markers are required')
    await Promise.all(pending)
    assert(!requestError, 'Native request capture must complete')
    await writePrivateFile(output + '/owned-markers.private.json', JSON.stringify({ started, markers }, null, 2))
    await writePrivateFile(output + '/browser-network.private.json', JSON.stringify({ started, requests }, null, 2))
    await writePrivateScreenshot(page, output + '/native-before-password.private.png')
    await writePrivateFile(output + '/probe-report.json', JSON.stringify({ status: 'PASSWORD_NOT_ENTERED', started,
      public_route: true, tls_verified: true, native_identification_visible: true, request_count: requests.length }, null, 2))
    console.log('PUBLIC_NATIVE_BROWSER_BEFORE_PASSWORD_PASS')
    await context.close()
  } finally { await browser.close() }
}

await run(process.argv[2]).catch(() => {
  console.error('PUBLIC_NATIVE_BROWSER_BEFORE_PASSWORD_FAIL')
  process.exitCode = 1
})
