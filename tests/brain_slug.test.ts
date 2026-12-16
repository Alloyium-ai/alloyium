import { expect, spyOn, test } from 'bun:test'
import { setup } from './_brain_setup.ts'
import { matchedSecretClass } from '../src/access/secret_patterns.ts'

const CALLER = { agentId: 'agent-a' }
const STAMPED = 'example-brain-skill-secret-check-20261215T1610Z'
const STAMPED_MIXED_CASE = 'Ab9xQ2-kLm8Zp-Rt5Yw3-Hn7Vc1-Jd4-20261215T1610Z'
test('each refused write logs the secret class and never the value', async () => {
  const { raw } = setup()
  const fixture = 'a1B2'.repeat(12)
  const lines: string[] = []
  const spy = spyOn(console, 'error').mockImplementation((line: string) => { lines.push(line) })
  try {
    await raw('a2a_remember', { title: 'Note', body: fixture }, CALLER)
    await raw('a2a_skill_save', { name: 'procedure', body: fixture }, CALLER)
  } finally {
    spy.mockRestore()
  }
  const refusals = lines.filter(line => line.includes('brain_write_secret_refused'))
  expect(refusals.map(line => line.split(' brain_write_secret_refused ')[1])).toEqual([
    'tool="a2a_remember" agent_id="agent-a" secret_class="long_token"',
    'tool="a2a_skill_save" agent_id="agent-a" secret_class="long_token"',
  ])
  expect(lines.join('\n')).not.toContain(fixture.slice(0, 8))
})


test('UTC-stamped work directories are accepted while credentials remain blocked', () => {
  for (const name of [STAMPED, `/data/work/${STAMPED}/note.md`, `${STAMPED}-wt`]) expect(matchedSecretClass(name)).toBeFalsy()
  for (const bad of [STAMPED_MIXED_CASE, `https://example.com/api/v1/${STAMPED_MIXED_CASE}`, 'Bearer ' + STAMPED, 'https://' + 'user:' + STAMPED + '@example.org']) {
    expect(matchedSecretClass(bad)).toBeTruthy()
  }
})
