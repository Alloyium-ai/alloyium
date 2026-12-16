import { chromium } from 'playwright'
import { readFile, stat } from 'node:fs/promises'
import assert from 'node:assert/strict'
import { validateActors, nativeLogin, assertHumanSession, publicOrigin } from './native-login.mjs'
import { ownedKey, machineCall } from './native-machine.mjs'
import { privateDirectory, writePrivateFile, writePrivateScreenshot } from './private-output.mjs'

async function human(page, path, method = 'GET', body, operation) {
  return page.evaluate(async input => {
    const session = await (await fetch('/api/v1/session')).json()
    const response = await fetch(input.path, { method: input.method,
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token,
        'X-Request-ID': input.operation || 'native-owned-read', 'Idempotency-Key': input.operation || 'native-owned-read' },
      body: input.method === 'GET' ? undefined : JSON.stringify(input.body) })
    return { status: response.status, body: await response.json() }
  }, { path, method, body, operation })
}

async function decide(page, button, reason) {
  await page.getByRole('button', { name: button, exact: true }).click()
  await page.getByLabel('Decision reason').fill(reason)
  await page.getByLabel('I reviewed the exact version and rights.').last().check()
  await page.getByRole('button', { name: 'Confirm decision', exact: true }).click()
  await page.locator('dialog').waitFor({ state: 'hidden' })
}

async function openHuman(browser, actor) {
  const context = await browser.newContext({ ignoreHTTPSErrors: false, viewport: { width: 1440, height: 1000 } })
  const page = await context.newPage()
  assert.equal((await nativeLogin(page, actor)).status(), 302)
  await page.getByRole('heading', { name: 'Keep intent and execution in view.', exact: true }).waitFor()
  const session = (await human(page, '/api/v1/session')).body
  assertHumanSession(session, actor.role)
  return { page, context, subject: session.actor.subject }
}

async function createPublished(editor, approver, owner, output) {
  const page = editor.page, name = `AgentGate native ${owner}`
  await page.getByRole('link', { name: 'Policies', exact: true }).click()
  await page.getByRole('button', { name: 'New policy', exact: true }).click()
  await page.getByLabel('Policy name').fill(name)
  await page.getByLabel('Description').fill('Owned native public acceptance. Selected kernel fixture only.')
  await page.getByLabel('Allow workspace write opens').check()
  await page.getByLabel('Allowed endpoint').selectOption('18081')
  await page.getByLabel('Reason', { exact: true }).fill('Create the owned native acceptance policy.')
  await page.getByRole('button', { name: 'Create draft', exact: true }).click()
  await page.getByRole('heading', { name, exact: true }).waitFor()
  const id = page.url().split('/').at(-1)
  await decide(page, 'Submit for approval', 'Submit this exact native version for human approval.')
  await approver.page.goto(`${publicOrigin}/#/policies/${id}`)
  await decide(approver.page, 'Approve this version', 'Approve the selected workspace and IPv4 TCP rights.')
  await decide(approver.page, 'Publish this version', 'Publish this exact native policy version.')
  await approver.page.getByRole('button', { name: 'Retire this version', exact: true }).waitFor()
  const response = await human(approver.page, `/api/v1/policies/${id}/versions`)
  assert.equal(response.status, 200)
  const version = response.body.items[0]
  assert.equal(version.state, 'published')
  assert.deepEqual(version.rights, { workspace_write: true, tcp_address: '127.0.0.1', tcp_port: 18081 })
  await writePrivateScreenshot(approver.page, output + '/native-policy-v1.private.png')
  return { policy_id: id, version, name }
}

async function enroll(admin, output) {
  const records = []
  for (const kind of ['agent', 'service']) {
    const key = ownedKey(), subject = `agentgate-native-20261014-${kind}`
    const body = { subject, kind, public_key: key.publicKey,
      scopes: kind === 'agent' ? ['policy:read', 'proposal:create', 'request:create', 'request:read', 'run:read']
        : ['admission:write', 'admission:read', 'admission:release', 'evidence:write', 'run:read', 'policy:read'],
      node: kind === 'service' ? 'kernel-poc-disposable' : '' }
    const response = await human(admin.page, '/api/v1/agents', 'POST', body, subject + '-enroll')
    assert.equal(response.status, 200)
    await writePrivateFile(output + '/' + kind + '.key', key.rawPrivate)
    records.push({ ...key, subject, enrollment: response.body })
  }
  return records
}

async function requests(agent, version, approver, output) {
  const results = []
  for (const state of ['approved', 'rejected']) {
    const reason = `Request the owned native ${state} policy.`
    const created = await machineCall(agent.subject, agent.privateKey, '/api/v1/requests', 'POST',
      { version_id: version.id, reason }, agent.subject + '-' + state)
    assert.equal(created.status, 200)
    const id = created.body.id
    if (state === 'approved') {
      const denial = await machineCall(agent.subject, agent.privateKey, `/api/v1/requests/${id}/decision`, 'POST',
        { state, version_id: version.id, reason: 'Verify denied machine self-approval.' }, agent.subject + '-self-approve')
      assert.equal(denial.status, 403)
    }
    const page = approver.page
    await page.goto(publicOrigin + '/#/requests')
    const row = page.locator('tbody tr').filter({ hasText: agent.subject }).filter({ hasText: reason })
    await row.getByRole('button', { name: 'Review', exact: true }).click()
    await decide(page, state === 'approved' ? 'Approve exact version' : 'Reject', 'Record the owned native request decision.')
    const response = await human(page, '/api/v1/requests/' + id)
    assert.equal(response.status, 200)
    assert.equal(response.body.state, state)
    assert.equal(response.body.requested_version, version.id)
    if (state === 'approved') assert.equal(response.body.approved_version, version.id)
    results.push(response.body)
  }
  await writePrivateScreenshot(approver.page, output + '/native-request-decisions.private.png')
  return results
}

async function run(actorPath, output) {
  assert(actorPath && output)
  const metadata = await stat(actorPath)
  assert.equal(metadata.uid, process.getuid())
  assert.equal(metadata.mode & 0o077, 0)
  const actors = JSON.parse(await readFile(actorPath, 'utf8'));validateActors(actors)
  await privateDirectory(output)
  const browser = await chromium.launch({ headless: true }), opened = []
  let stage = 'NATIVE_LOGIN'
  try {
    const sessions = {}
    for (const role of ['admin', 'editor', 'approver']) {
      sessions[role] = await openHuman(browser, actors.items.find(actor => actor.role === role));opened.push(sessions[role])
      await writePrivateFile(output + '/' + role + '-state.private.json', JSON.stringify(await sessions[role].context.storageState()))
    }
    stage = 'POLICY_V1'
    const policy = await createPublished(sessions.editor, sessions.approver, actors.owner, output)
    await writePrivateFile(output + '/native-policy-receipt.json', JSON.stringify(policy, null, 2))
    stage = 'MACHINE_ENROLLMENT'
    const [agent, manager] = await enroll(sessions.admin, output)
    await writePrivateFile(output + '/native-machine-receipt.json', JSON.stringify([agent, manager].map(({ subject, publicKey, enrollment }) => ({ subject, public_key: publicKey, enrollment })), null, 2))
    stage = 'REQUEST_DECISIONS'
    const decisions = await requests(agent, policy.version, sessions.approver, output)
    const trust = await human(sessions.admin.page, '/api/v1/trust');assert.equal(trust.status, 200)
    await writePrivateFile(output + '/controller.private.json', JSON.stringify({ url: publicOrigin, audience: publicOrigin,
      subject: manager.subject, private_key_file: '/var/lib/kernel-poc-controller-keys/service.key',
      authority: trust.body.authority, agent: agent.subject, agent_key: agent.publicKey, request_id: decisions[0].id }, null, 2))
    await writePrivateFile(output + '/native-product-prevm.json', JSON.stringify({ status: 'PASS', public_route: true,
      human_subjects: Object.fromEntries(Object.entries(sessions).map(([role, item]) => [role, item.subject])),
      policy, decisions, machine_self_approval_denied: true }, null, 2))
    console.log('PUBLIC_NATIVE_POLICY_REQUESTS_PASS')
  } catch {
    await writePrivateFile(output + '/native-product-failure.json', JSON.stringify({ status: 'FAIL', stage }))
    console.error('PUBLIC_NATIVE_POLICY_REQUESTS_FAIL');process.exitCode = 1
  } finally { for (const item of opened) await item.context.close();await browser.close() }
}

await run(...process.argv.slice(2)).catch(() => {
  console.error('PUBLIC_NATIVE_POLICY_REQUESTS_FAIL');process.exitCode = 1
})
