import assert from 'node:assert/strict'

export const publicOrigin = 'https://gateway.example.invalid'
export const roles = ['admin', 'editor', 'approver', 'auditor', 'viewer', 'unknown', 'service']

export function validateActors(actors) {
  assert.equal(typeof actors.owner, 'string')
  assert(actors.owner.length > 0)
  assert.deepEqual(actors.items.map(item => item.role).sort(), [...roles].sort())
  for (const actor of actors.items) {
    assert(actor.username.startsWith(`agentgate-acceptance-${actors.owner}-`))
    assert(typeof actor.password === 'string' && actor.password.length >= 32)
    assert(!('cookies' in actor) && !('idp_state_file' in actor) && !('session' in actor))
  }
  return actors.items
}

export function assertHumanSession(session, role) {
  assert.equal(session.actor.kind, 'human')
  assert.equal(typeof session.actor.subject, 'string')
  assert(session.actor.subject.length > 0)
  assert(session.actor.roles.includes(role))
  assert.equal(typeof session.csrf_token, 'string')
  assert(session.csrf_token.length > 0)
}

export async function nativeLogin(page, actor, progress = async () => {}) {
  await progress('APP_PAGE')
  await page.goto(publicOrigin, { waitUntil: 'networkidle' })
  const callback = page.waitForResponse(response => {
    const url = new URL(response.url())
    return url.origin === publicOrigin && url.pathname === '/auth/callback'
  }).catch(() => null)
  await progress('IDP_IDENTIFICATION')
  await page.getByRole('link', { name: 'Continue with Authentik' }).click()
  const identification = page.locator('ak-stage-identification')
  await identification.locator('input[name="uidField"]').fill(actor.username)
  const password = identification.locator('input[type="password"]:visible')
  if (await password.count()) {
    await password.fill(actor.password)
    await identification.getByRole('button', { name: /continue|log in|sign in/i }).first().click()
  } else {
    await identification.getByRole('button', { name: /continue|log in|sign in/i }).first().click()
    const stage = page.locator('ak-stage-password')
    await progress('IDP_PASSWORD')
    await stage.locator('input[type="password"]:visible').fill(actor.password)
    await stage.getByRole('button', { name: /continue|log in|sign in/i }).first().click()
  }
  await progress('CALLBACK')
  return callback
}
