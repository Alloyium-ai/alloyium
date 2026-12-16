import { expect, test } from 'bun:test'
import { oneshotRunSettleSteps, terminalOneshotProfile } from '../src/taskboard/taskboard_event_dispatcher.ts'

test('taskboard completion preserves persona and follows intermediate transitions', () => {
  expect(terminalOneshotProfile('oneshot:old:low:developer', {backend:'codex',effort:'high'}))
    .toBe('oneshot:codex:high:developer')
  expect(oneshotRunSettleSteps('queued')).toEqual(['dispatching','spawning','running'])
  expect(oneshotRunSettleSteps('dispatching')).toEqual(['spawning','running'])
  expect(oneshotRunSettleSteps('spawning')).toEqual(['running'])
  expect(oneshotRunSettleSteps('running')).toEqual([])
})

import { loadRuntimeConfigLegacySource, legacyRuntimeCapabilityAllowed } from '../src/runtime/runtime_config_legacy_source.ts'
import { assertA2ASubject } from '../src/transport/a2a-channel.ts'

test('local startup resolves a validated policy with no inherited write grants', () => {
  const policy = loadRuntimeConfigLegacySource()
  expect(policy.snapshot.acl_rules).toEqual([])
  expect(legacyRuntimeCapabilityAllowed(policy, 'a2a-portal', 'codex-gateway.write','agent:worker')).toBe(false)
  expect(() => assertA2ASubject('alloyium.a2a.topic.sdlc')).not.toThrow()
  expect(() => assertA2ASubject('alloyium.a2a.topic.>')).toThrow()
})
