// Native IdP acceptance in private browser contexts. No policy or rights edits.
import { chromium } from 'playwright';
import { readFile, mkdir, writeFile, stat } from 'node:fs/promises';
import assert from 'node:assert/strict';
import { assertDeniedLogin } from './denied-login.mjs';
const [manifestPath, actorPath, output] = process.argv.slice(2);
assert(manifestPath && actorPath && output, 'Private manifest, actor file, and output paths are required.');
for (const path of [manifestPath, actorPath]) assert.equal((await stat(path)).mode & 0o077, 0);
const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));
const actors = JSON.parse(await readFile(actorPath, 'utf8'));
assert.equal(manifest.services.control.image, 'forge.example.invalid/sample-owner/alloyium-policy-control@sha256:2b454b3c02558bb832bedfe5cc3955bd0b4136a6acaca8197babbcabba350090');
const binding = manifest.services.control.ports[0].split(':');
assert.equal(binding[0], '127.0.0.1');
assert.equal(binding[1], '8930');
const backend = `http://${binding[0]}:${binding[1]}`;
const origin = 'https://gateway.example.invalid';
assert.deepEqual(actors.items.map(value => value.role).sort(), ['admin', 'approver', 'auditor', 'editor', 'service', 'unknown', 'viewer']);
await mkdir(output, { recursive: true, mode: 0o700 });
const browser = await chromium.launch({ headless: true });
const result = [];
try {
  for (const actor of actors.items) {
    assert(['admin', 'editor', 'approver', 'auditor', 'viewer', 'unknown', 'service'].includes(actor.role));
    assert(actor.username.startsWith(`agentgate-acceptance-${actors.owner}-`));
    assert.equal(typeof actor.password, 'string');
    assert(actor.password.length >= 32);
    assert(!('idp_state_file' in actor) && !('cookies' in actor));
    const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
    // This private browser forwards only AgentGate requests to its approved LAN binding.
    // It leaves native Authentik HTTPS unchanged. It does not validate public ingress.
    await context.route(`${origin}/**`, async route => {
      const request = route.request();
      const url = new URL(request.url());
      const headers = { ...request.headers(), host: 'gateway.example.invalid', 'x-forwarded-proto': 'https' };
      const response = await context.request.fetch(backend + url.pathname + url.search, {
        method: request.method(), headers, data: request.postDataBuffer() ?? undefined,
        maxRedirects: 0, failOnStatusCode: false,
      });
      await route.fulfill({ response });
    });
    const page = await context.newPage();
    let errors = 0;
    page.on('pageerror', () => errors++);
    await page.goto(origin);
    const callback = page.waitForResponse(response => { const url = new URL(response.url()); return url.origin === origin && url.pathname === '/auth/callback'; }).catch(() => null);
    await page.getByRole('link', { name: 'Continue with Authentik' }).click();
    const identification = page.locator('ak-stage-identification');
    await identification.locator('input[name="uidField"]').fill(actor.username);
    const inlinePassword = identification.locator('input[type="password"]:visible');
    if (await inlinePassword.count()) {
      await inlinePassword.fill(actor.password);
      await identification.getByRole('button', { name: /continue|log in|sign in/i }).first().click();
    } else {
      await identification.getByRole('button', { name: /continue|log in|sign in/i }).first().click();
      const passwordStage = page.locator('ak-stage-password');
      await passwordStage.locator('input[type="password"]:visible').fill(actor.password);
      await passwordStage.getByRole('button', { name: /continue|log in|sign in/i }).first().click();
    }
    if (actor.role === 'unknown' || actor.role === 'service') {
      const response = await callback;
      await assertDeniedLogin(response, page, context, origin, actor.role);
      result.push({ role: actor.role, session_denied: true });
      await context.close();
      continue;
    }
    await page.getByRole('heading', { name: 'Keep intent and execution in view.' }).waitFor();
    const session = await page.evaluate(async () => (await fetch('/api/v1/session')).json());
    assert.equal(session.actor.kind, 'human');
    assert(session.actor.roles.includes(actor.role));
    const cookies = await context.cookies(origin);
    const auth = cookies.find(cookie => cookie.name.includes('session'));
    assert(auth?.secure && auth?.httpOnly, 'A secure HttpOnly app session is required.');
    for (const name of ['Policies', 'Requests', 'Runs', 'Audit', 'Overview']) {
      await page.getByRole('link', { name, exact: true }).click();
      const titles = { Policies: 'Policies', Requests: 'Requests', Runs: 'Runs', Audit: 'Audit explorer', Overview: 'Keep intent and execution in view.' };
      await page.getByRole('heading', { name: titles[name], exact: true }).waitFor();
    }
    await page.getByRole('link', { name: 'Policies', exact: true }).click();
    assert.equal(await page.getByRole('button', { name: 'New policy', exact: true }).count(),
      ['admin', 'editor'].includes(actor.role) ? 1 : 0);
    if (['viewer', 'auditor', 'approver'].includes(actor.role)) {
      const denied = await page.evaluate(async csrf => (await fetch('/api/v1/policies', {
        method: 'POST', headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf },
        body: JSON.stringify({ name: 'Native acceptance denied edit', description: '',
          rights: { workspace_write: true, tcp_address: '127.0.0.1', tcp_port: 18081 },
          reason: 'Native acceptance verifies a denied role mutation.' }),
      })).status, session.csrf_token);
      assert.equal(denied, 403);
    }
    await page.screenshot({ path: `${output}/${actor.role}-desktop.png`, fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await page.screenshot({ path: `${output}/${actor.role}-mobile.png`, fullPage: true });
    await page.getByRole('button', { name: 'Sign out' }).click();
    await page.getByRole('link', { name: 'Continue with Authentik' }).waitFor();
    const status = await page.evaluate(async () => (await fetch('/api/v1/session')).status);
    assert.equal(status, 401);
    assert.equal(errors, 0);
    result.push({ role: actor.role, native_human_claim: true, cookie_flags: true,
      navigation: true, role_controls: true, logout: true, mobile: true });
    await context.close();
  }
  assert.equal(result.length, actors.items.length);
  await writeFile(`${output}/native-browser-report.json`, JSON.stringify({ status: 'PASS',
    native_oidc: true, ingress_verified: false, policy_edits: false,
    denied_attempt_audit_expected: true, cases: result }, null, 2), { mode: 0o600 });
  console.log('NATIVE_BROWSER_ACCEPTANCE_PASS');
} catch {
  await writeFile(`${output}/native-browser-report.json`, JSON.stringify({ status: 'FAIL', code: 'native_browser_check_failed' }), { mode: 0o600 });
  console.error('NATIVE_BROWSER_ACCEPTANCE_FAILED');
  process.exitCode = 1;
} finally { await browser.close(); }
