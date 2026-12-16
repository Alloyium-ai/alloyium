// Check the application callback contract without native credentials.
import assert from 'node:assert/strict';

export function denialExpectation(role) {
  assert(['unknown', 'service'].includes(role), 'A denied acceptance role is required.');
  return role === 'service'
    ? { code: 'machine_session_forbidden', message: 'This sign-in did not complete. Start a new login.' }
    : { code: 'untrusted_groups', message: 'Your Authentik groups do not grant access. Contact the application administrator.' };
}

export function assertDeniedCallback(response, origin, role) {
  assert(response, 'A native callback response is required.');
  const expected = denialExpectation(role);
  assert.equal(response.status(), 303, 'A denied callback must redirect to sign-in.');
  const headers = response.headers();
  const location = new URL(headers.location, origin);
  assert.equal(location.origin, origin);
  assert.equal(location.pathname, '/');
  assert.equal(location.search, `?signin_error=${expected.code}`);
  assert.equal(location.hash, '');
  assert(!/(?:^|[;,]\s*)__Host-enforcer-session=/.test(headers['set-cookie'] ?? ''),
    'A denied callback set an app session cookie.');
  return expected;
}

export function assertDeniedSession(cookies, status) {
  assert(!cookies.some(cookie => cookie.name === '__Host-enforcer-session'),
    'A denied identity received an app session cookie.');
  assert.equal(status, 401, 'A denied identity received an app session.');
}

export async function assertDeniedLogin(response, page, context, origin, role) {
  const expected = assertDeniedCallback(response, origin, role);
  const alert = page.getByRole('alert');
  await alert.waitFor();
  assert.equal((await alert.innerText()).trim(), expected.message);
  const status = await page.evaluate(async () => (await fetch('/api/v1/session')).status);
  assertDeniedSession(await context.cookies(origin), status);
}
