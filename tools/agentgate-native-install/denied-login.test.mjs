// Disconnected HTTP fixtures retain the packaged app's 303/no-session contract.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { assertDeniedCallback, assertDeniedSession, denialExpectation } from './denied-login.mjs';

const callbackContract = [
  { role: 'unknown', code: 'untrusted_groups', message: 'Your Authentik groups do not grant access. Contact the application administrator.' },
  { role: 'service', code: 'machine_session_forbidden', message: 'This sign-in did not complete. Start a new login.' },
];
for (const { role, ...expected } of callbackContract) {
  test(`${role}: actual HTTP redirect and absent session`, async t => {
    const server = createServer((req, res) => {
      if (req.url === '/auth/callback') {
        res.writeHead(303, { location: `/?signin_error=${expected.code}`, 'set-cookie': '__Host-enforcer-login=; Max-Age=0; Secure; HttpOnly' });
        res.end();
      } else if (req.url === '/api/v1/session') {
        res.writeHead(401, { 'content-type': 'application/json' });
        res.end('{"error":{"code":"authentication_required"}}');
      } else {
        res.writeHead(404); res.end();
      }
    });
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    t.after(() => new Promise(resolve => server.close(resolve)));
    const origin = `http://127.0.0.1:${server.address().port}`;
    const response = await fetch(origin + '/auth/callback', { redirect: 'manual' });
    assert.deepEqual(assertDeniedCallback({ status: () => response.status,
      headers: () => Object.fromEntries(response.headers) }, origin, role), expected);
    assertDeniedSession([], (await fetch(origin + '/api/v1/session')).status);
  });
}

test('wrong status, reason, destination and unexpected session fail', () => {
  const origin = 'https://gateway.example.invalid';
  const valid = { location: '/?signin_error=untrusted_groups' };
  const response = (status, headers) => ({ status: () => status, headers: () => headers });
  for (const [status, headers] of [
    [403, valid], [302, valid], [303, {}],
    [303, { location: '/?signin_error=machine_session_forbidden' }],
    [303, { location: 'https://other.invalid/?signin_error=untrusted_groups' }],
    [303, { location: '/?signin_error=untrusted_groups&state=unexpected' }],
    [303, { location: '/?signin_error=untrusted_groups#extra' }],
    [303, { ...valid, 'set-cookie': '__Host-enforcer-session=unexpected; Secure; HttpOnly' }],
  ]) assert.throws(() => assertDeniedCallback(response(status, headers), origin, 'unknown'));
  assert.throws(() => assertDeniedSession([{ name: '__Host-enforcer-session' }], 401));
  assert.throws(() => assertDeniedSession([], 200));
  assert.throws(() => denialExpectation('admin'));
});
