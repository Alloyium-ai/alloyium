import assert from 'node:assert/strict'

export async function checkNavigation(page, role, csrf) {
  const titles = { Policies: 'Policies', Requests: 'Requests', Runs: 'Runs', Audit: 'Audit explorer', Overview: 'Keep intent and execution in view.' }
  for (const [name, title] of Object.entries(titles)) {
    await page.getByRole('link', { name, exact: true }).click()
    await page.getByRole('heading', { name: title, exact: true }).waitFor()
  }
  await page.getByRole('link', { name: 'Policies', exact: true }).click()
  await page.getByRole('heading', { name: 'Policies', exact: true }).waitFor()
  assert.equal(await page.getByRole('button', { name: 'New policy', exact: true }).count(), ['admin', 'editor'].includes(role) ? 1 : 0)
  if (['viewer', 'auditor', 'approver'].includes(role)) {
    const status = await page.evaluate(async csrf => (await fetch('/api/v1/policies', {
      method: 'POST', headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf },
      body: JSON.stringify({ name: 'Native role denial', description: '', rights: { workspace_write: true,
        tcp_address: '127.0.0.1', tcp_port: 18081 }, reason: 'Verify the owned native role denial.' }),
    })).status, csrf)
    assert.equal(status, 403)
  }
}
