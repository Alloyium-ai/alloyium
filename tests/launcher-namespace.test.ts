import {test, expect} from 'bun:test'
import {buildA2ANamespaceEnv, validateA2ANamespaceEnv} from '../a2a_launcher.ts'
import {DEPLOYMENT_DEFINITIONS} from '../deployment_contract.ts'

test('a new launcher accepts the default namespace and rejects cross-fleet combinations', () => {
  const local = buildA2ANamespaceEnv({})
  const prod = buildA2ANamespaceEnv(DEPLOYMENT_DEFINITIONS.prod.namespace)
  expect(local.A2A_STREAM).not.toBe(prod.A2A_STREAM)
  expect(validateA2ANamespaceEnv(local).ok).toBe(true)
  expect(validateA2ANamespaceEnv(prod).ok).toBe(true)
  expect(validateA2ANamespaceEnv({...local, A2A_STREAM:prod.A2A_STREAM}).ok).toBe(false)
  expect(validateA2ANamespaceEnv({...prod, A2A_STREAM:local.A2A_STREAM}).ok).toBe(false)
  for (const key of Object.keys(local).filter(k=>k.endsWith('_KEY_PREFIX'))) {
    expect(local[key]).not.toBe(prod[key])
    expect(validateA2ANamespaceEnv({...local, [key]:prod[key]}).ok).toBe(false)
  }
})
