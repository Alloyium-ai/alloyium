import { describe, expect, test } from 'bun:test'
import { PortalLangChainAgent, PORTAL_LANGCHAIN_CHANNEL, scrubForModel } from '../src/portal/portal_langchain_agent.ts'
import { PORTAL_LANGCHAIN_DEFAULT_MODEL } from '../src/codex/codex_model_policy.ts'

function deps(env: Record<string, string | undefined> = {}) {
  let n = 0
  return {
    portalAgentId: 'a2a-portal',
    env,
    now: () => 1_700_000_000_000 + n,
    randomId: () => `id-${++n}`,
    getSendChannel: () => null,
    getSendStatus: () => ({ enabled: false, agent_id: 'a2a-portal', error: 'disabled' }),
    listPeers: async () => [{ id: 'agent-1', host: 'nodeb', ttl: 42 }],
    listChannels: () => [{ name: 'ops', kind: 'topic' as const, count: 1, lastT: 1, lastFrom: 'agent-1' }],
    readChannel: async () => [{ from: 'agent-1', to: 'topic:ops', type: 'msg', ts: '2026-06-19T00:00:00.000Z', body: 'hello' }],
  }
}

describe('PortalLangChainAgent', () => {
  test('reports missing OpenAI key without constructing a model', async () => {
    const agent = new PortalLangChainAgent(deps({ OPENAI_API_KEY: '' }))
    expect(agent.status()).toMatchObject({
      enabled: true,
      ready: false,
      channel: PORTAL_LANGCHAIN_CHANNEL,
      error: 'missing_openai_api_key',
    })

    const result = await agent.chat('hello')
    expect(result.ok).toBe(false)
    expect(result.error).toBe('missing_openai_api_key')
    expect(result.messages.map((m) => m.from)).toEqual(['a2a-portal', 'langchain-agent'])
  })

  test('can be disabled by env flag', async () => {
    const agent = new PortalLangChainAgent(deps({ A2A_PORTAL_LANGCHAIN_ENABLED: '0', OPENAI_API_KEY: 'sk-test-local' }))
    expect(agent.status()).toMatchObject({ enabled: false, ready: false, error: 'disabled' })
    const result = await agent.chat('hello')
    expect(result.ok).toBe(false)
    expect(result.reply).toBe('disabled')
  })

  test('resolves its default model from its OWN config key, with an explicit env still winning', () => {
    // this agent runs on the OpenAI provider through @langchain/openai, not on the Codex
    // CLI, so it reads `portal_langchain_model` from config/codex-model-defaults.json instead of
    // the Codex `default_model`. The config-driven proof that the key is READ (not restated) lives
    // in tests/codex_model_policy.test.ts, which drives a fixture through this class.
    expect(new PortalLangChainAgent(deps()).status().model).toBe(PORTAL_LANGCHAIN_DEFAULT_MODEL)
    expect(new PortalLangChainAgent(deps({ OPENAI_MODEL: 'openai-env-model' })).status().model).toBe('openai-env-model')
    expect(new PortalLangChainAgent(deps({ OPENAI_MODEL: 'openai-env-model', A2A_PORTAL_LANGCHAIN_MODEL: 'portal-env-model' })).status().model).toBe('portal-env-model')
  })

  test('scrubs obvious credential-shaped text before model exposure', () => {
    const out = scrubForModel(`OPENAI_API_KEY=sk-${'1'.repeat(15)} and sk-${'x'.repeat(32)}`)
    expect(out).toContain('OPENAI_API_KEY=[redacted]')
    expect(out).toContain('sk-[redacted]')
    expect(out).not.toContain('x'.repeat(32))
  })
})
