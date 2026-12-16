import { describe, expect, test } from 'bun:test'
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises'
import { readFileSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { AgentProfileError, AGENT_PROFILE_SCHEMA, resolveAgentProfile } from '../src/agents/agent_profile.ts'
import { profilePresenceFromResolvedProfile } from '../src/agents/agent_profile_refs.ts'
import { AGENT_ROLES } from '../src/access/materialize_kai_token.ts'

async function withFixture<T>(fn: (f: { base: string; agents: string; outside: string }) => Promise<T> | T): Promise<T> {
  const base = await mkdtemp(join(tmpdir(), 'agent-profile-'))
  const agents = join(base, 'agents')
  const outside = join(base, 'outside')
  await mkdir(agents, { recursive: true })
  await mkdir(outside, { recursive: true })
  try {
    return await fn({ base, agents, outside })
  } finally {
    await rm(base, { recursive: true, force: true })
  }
}

async function writeRoleProfile(agents: string, role = 'developer', overrides: Record<string, unknown> = {}, soul = '# Developer\n\nDo scoped work.'): Promise<string> {
  const dir = join(agents, 'roles', role)
  await mkdir(dir, { recursive: true })
  const profile = {
    schema: AGENT_PROFILE_SCHEMA,
    profile_id: role,
    role,
    display_name: 'Developer',
    soul: {
      path: 'SOUL.md',
      required: true,
      max_bytes: 24576,
      inject: 'bootstrap',
    },
    prompt: {
      bootstrap_once: true,
      max_bootstrap_bytes: 32768,
      max_turn_header_bytes: 2048,
    },
    ...overrides,
  }
  await writeFile(join(dir, 'profile.json'), JSON.stringify(profile, null, 2))
  await writeFile(join(dir, 'SOUL.md'), soul)
  return dir
}

async function writeAgentProfile(agents: string, agentId: string, overrides: Record<string, unknown> = {}, soul = '# Agent\n\nCoordinate work.'): Promise<string> {
  const dir = join(agents, 'agents', agentId)
  await mkdir(dir, { recursive: true })
  const profile = {
    schema: AGENT_PROFILE_SCHEMA,
    profile_id: agentId,
    role: 'cto',
    agent_id: agentId,
    display_name: 'Agent CTO',
    soul: {
      path: 'SOUL.md',
      required: true,
      max_bytes: 24576,
      inject: 'bootstrap',
    },
    prompt: {
      bootstrap_once: true,
      max_bootstrap_bytes: 32768,
      max_turn_header_bytes: 2048,
    },
    ...overrides,
  }
  await writeFile(join(dir, 'profile.json'), JSON.stringify(profile, null, 2))
  await writeFile(join(dir, 'SOUL.md'), soul)
  return dir
}

function expectProfileError(fn: () => unknown, code: string): void {
  try {
    fn()
    throw new Error('expected profile error')
  } catch (e) {
    expect(e).toBeInstanceOf(AgentProfileError)
    expect((e as AgentProfileError).code).toBe(code)
  }
}

describe('agent profile loader', () => {
  test('loads a valid role profile and soul under the default agents root', async () => {
    await withFixture(async ({ base, agents }) => {
      await writeRoleProfile(agents)

      const got = resolveAgentProfile({
        env: { CHANNELS: base, CODEX_AGENT_ROLE: 'developer', A2A_AGENT_ID: 'codex-gw' },
        channelsDir: base,
      })

      expect(got.enabled).toBe(true)
      if (!got.enabled) return
      expect(got.profile.schema).toBe(AGENT_PROFILE_SCHEMA)
      expect(got.profile.profileId).toBe('developer')
      expect(got.profile.role).toBe('developer')
      expect(got.profile.soul.markdown).toContain('Do scoped work.')
      expect(got.profile.soul.bytes).toBeGreaterThan(0)
      expect(got.profile.revision).toMatch(/^[0-9a-f]{64}$/)
      expect(got.profile.source.ref).toBe('roles/developer')
      expect(profilePresenceFromResolvedProfile(got.profile)).toEqual({
        features: [
          'a2a.profile.v1',
          'a2a.profile.soul-md.v1',
          'a2a.profile.bootstrap-once.v1',
          'a2a.profile.role-template.v1',
        ],
        profile: {
          role: 'developer',
          profile_id: 'developer',
          revision: got.profile.revision.slice(0, 12),
          source: 'roles/developer',
          soul_bytes: got.profile.soul.bytes,
        },
      })
    })
  })

  test('wraps a plain SOUL.md path in a minimal profile', async () => {
    await withFixture(async ({ base, agents }) => {
      const dir = await writeRoleProfile(agents, 'developer')
      const got = resolveAgentProfile({
        env: {
          CHANNELS: base,
          CODEX_AGENT_SOUL_PATH: join(dir, 'SOUL.md'),
          CODEX_AGENT_ROLE: 'developer',
        },
        channelsDir: base,
      })

      expect(got.enabled).toBe(true)
      if (!got.enabled) return
      expect(got.profile.source.kind).toBe('plain-soul')
      expect(got.profile.profileId).toBe('developer')
      expect(got.profile.soul.markdown).toContain('Do scoped work.')
    })
  })

  test('prefers an agent-specific profile over the role profile', async () => {
    await withFixture(async ({ base, agents }) => {
      await writeRoleProfile(agents, 'developer')
      await writeAgentProfile(agents, 'agent-1', {}, '# Agent 1\n\nManage the fleet at CTO level.')

      const got = resolveAgentProfile({
        env: {
          CHANNELS: base,
          A2A_AGENT_ID: 'agent-1',
          CODEX_AGENT_ROLE: 'developer',
          CODEX_AGENT_PROFILE_REQUIRED: '1',
        },
        channelsDir: base,
      })

      expect(got.enabled).toBe(true)
      if (!got.enabled) return
      expect(got.profile.source.kind).toBe('agent-profile')
      expect(got.profile.source.ref).toBe('agents/agent-1')
      expect(got.profile.profileId).toBe('agent-1')
      expect(got.profile.role).toBe('cto')
      expect(got.profile.soul.markdown).toContain('Manage the fleet at CTO level.')
    })
  })

  test('disabled mode is allowed unless profiles are required', async () => {
    await withFixture(({ base }) => {
      expect(resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_PROFILE_ENABLED: '0' }, channelsDir: base }))
        .toEqual({ enabled: false, reason: 'disabled', required: false, warnings: [] })

      expectProfileError(
        () => resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_PROFILE_ENABLED: '0', CODEX_AGENT_PROFILE_REQUIRED: '1' }, channelsDir: base }),
        'profile-disabled-required',
      )
    })
  })

  test('required mode rejects when no profile is found', async () => {
    await withFixture(({ base }) => {
      expectProfileError(
        () => resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_PROFILE_REQUIRED: '1', CODEX_AGENT_ROLE: 'developer' }, channelsDir: base }),
        'profile-required',
      )
    })
  })

  test('rejects oversize required soul files', async () => {
    await withFixture(async ({ base, agents }) => {
      await writeRoleProfile(agents, 'developer', {
        soul: { path: 'SOUL.md', required: true, max_bytes: 8, inject: 'bootstrap' },
      }, 'this is too large')

      expectProfileError(
        () => resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_ROLE: 'developer' }, channelsDir: base }),
        'soul-oversize',
      )
    })
  })

  test('loads disabled soul injection as non-injectable profile metadata', async () => {
    await withFixture(async ({ base, agents }) => {
      await writeRoleProfile(agents, 'developer', {
        soul: { path: 'SOUL.md', required: true, max_bytes: 24576, inject: 'disabled' },
      })

      const got = resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_ROLE: 'developer' }, channelsDir: base })

      expect(got.enabled).toBe(true)
      if (!got.enabled) return
      expect(got.profile.soul.inject).toBe('disabled')
      expect(got.profile.soul.markdown).toContain('Do scoped work.')
    })
  })

  test('rejects invalid profile identifiers', async () => {
    await withFixture(async ({ base, agents }) => {
      await writeRoleProfile(agents, 'developer', { role: 'Bad Role' })

      expectProfileError(
        () => resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_ROLE: 'developer' }, channelsDir: base }),
        'profile-invalid',
      )
    })
  })

  test('rejects traversal in profile soul paths', async () => {
    await withFixture(async ({ base, agents }) => {
      await writeRoleProfile(agents, 'developer', {
        soul: { path: '../SOUL.md', required: true, max_bytes: 24576, inject: 'bootstrap' },
      })

      expectProfileError(
        () => resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_ROLE: 'developer' }, channelsDir: base }),
        'soul-path-unsafe',
      )
    })
  })

  test('rejects symlink escapes outside allowed roots', async () => {
    await withFixture(async ({ base, agents, outside }) => {
      const dir = join(agents, 'roles', 'developer')
      await mkdir(dir, { recursive: true })
      await writeFile(join(outside, 'SOUL.md'), '# Outside\n')
      await writeFile(join(dir, 'profile.json'), JSON.stringify({
        schema: AGENT_PROFILE_SCHEMA,
        profile_id: 'developer',
        role: 'developer',
        soul: { path: 'SOUL.md', required: true, max_bytes: 24576, inject: 'bootstrap' },
      }))
      await symlink(join(outside, 'SOUL.md'), join(dir, 'SOUL.md'))

      expectProfileError(
        () => resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_ROLE: 'developer' }, channelsDir: base }),
        'soul-symlink-escape',
      )
    })
  })

  test('keeps revisions stable and changes them when soul content changes', async () => {
    await withFixture(async ({ base, agents }) => {
      const dir = await writeRoleProfile(agents)
      const env = { CHANNELS: base, CODEX_AGENT_ROLE: 'developer' }

      const a = resolveAgentProfile({ env, channelsDir: base })
      const b = resolveAgentProfile({ env, channelsDir: base })
      expect(a.enabled && b.enabled && a.profile.revision === b.profile.revision).toBe(true)

      await writeFile(join(dir, 'SOUL.md'), '# Developer\n\nChanged.')
      const c = resolveAgentProfile({ env, channelsDir: base })
      expect(a.enabled && c.enabled && a.profile.revision !== c.profile.revision).toBe(true)
    })
  })

  test('warns on token-looking content without returning the value', async () => {
    await withFixture(async ({ base, agents }) => {
      await writeRoleProfile(agents, 'developer', {}, 'api_key = value-that-must-not-be-returned')
      const got = resolveAgentProfile({ env: { CHANNELS: base, CODEX_AGENT_ROLE: 'developer' }, channelsDir: base })

      expect(got.enabled).toBe(true)
      if (!got.enabled) return
      expect(got.warnings).toContain('token-looking-content')
      expect(got.warnings.join('\n')).not.toContain('value-that-must-not-be-returned')
    })
  })
})

// Discover directories, including incomplete profiles. Missing files must fail the gate.
function shippedProfileRefs(agents: string): string[] {
  return ['roles', 'agents'].flatMap((kind) =>
    readdirSync(join(agents, kind), { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => `${kind}/${entry.name}`),
  ).sort()
}

function assertLoadableProfile(repoRoot: string, ref: string) {
  const [kind, id] = ref.split('/')
  const got = resolveAgentProfile({
    env: {
      CHANNELS: repoRoot,
      CODEX_AGENT_ROLE: kind === 'roles' ? id : 'developer',
      CODEX_AGENT_PROFILE_REQUIRED: '1',
      A2A_AGENT_ID: kind === 'agents' ? id : 'profile-gate',
    },
    channelsDir: repoRoot,
  })
  expect(got.enabled).toBe(true)
  if (!got.enabled) return
  expect(got.profile.schema).toBe(AGENT_PROFILE_SCHEMA)
  expect(got.profile.profileId).toBe(id)
  expect(got.profile.source.kind).toBe(kind === 'roles' ? 'role-profile' : 'agent-profile')
  expect(got.profile.source.ref).toBe(ref)
  if (kind === 'roles') expect(got.profile.role).toBe(id)
  expect(got.profile.soul.bytes).toBeGreaterThan(0)
  expect(readFileSync(join(repoRoot, 'agents', ref, 'SOUL.md'), 'utf8').length).toBeGreaterThan(0)
}

describe('shipped role profiles', () => {
  const repoRoot = join(import.meta.dir, '..')
  const shippedRefs = shippedProfileRefs(join(repoRoot, 'agents'))
  // Preserve the registered-role missing-directory gate after the 86-crash architect incident.
  test.each([...AGENT_ROLES])('registered role %s has a shipped directory', (role) => {
    expect(shippedRefs).toContain(`roles/${role}`)
  })

  test.each(shippedRefs)('profile %s ships a loadable profile and soul', (ref) => {
    assertLoadableProfile(repoRoot, ref)
  })

  test('new role and agent directories enter the gate and broken profiles fail', async () => {
    await withFixture(async ({ base, agents }) => {
      await writeRoleProfile(agents, 'future-role')
      await writeAgentProfile(agents, 'future-agent')
      expect(shippedProfileRefs(agents)).toEqual(['agents/future-agent', 'roles/future-role'])
      for (const ref of shippedProfileRefs(agents)) assertLoadableProfile(base, ref)
      await writeRoleProfile(agents, 'future-role', { schema: 'a2a.agent.profile.v9' })
      expect(() => assertLoadableProfile(base, 'roles/future-role')).toThrow()
      await writeRoleProfile(agents, 'future-role')
      await rm(join(agents, 'roles/future-role/SOUL.md'))
      expect(shippedProfileRefs(agents)).toContain('roles/future-role')
      expect(() => assertLoadableProfile(base, 'roles/future-role')).toThrow()
      await rm(join(agents, 'agents/future-agent/profile.json'))
      expect(shippedProfileRefs(agents)).toContain('agents/future-agent')
      expect(() => assertLoadableProfile(base, 'agents/future-agent')).toThrow()
    })
  })

  test.each(shippedRefs)('SOUL %s names its memory mechanism and requires corrections', (ref) => {
    const soul = readFileSync(join(repoRoot, 'agents', ref, 'SOUL.md'), 'utf8')
    // The read-only results peer has no memory tool by design (alloyium research_results_peer.ts);
    // its SOUL must say so explicitly instead of naming a tool it cannot call.
    const tools = ref === 'roles/quant-research'
      ? ['a2a_quant_research_remember', 'a2a_quant_research_recall']
      : ref === 'roles/research-results' ? [] : ['a2a_skill_save', 'a2a_remember']
    for (const tool of tools) expect(soul).toContain(tool)
    if (ref === 'roles/research-results') {
      expect(JSON.parse(readFileSync(join(repoRoot, 'agents', ref, 'profile.json'), 'utf8')).memory.save_skills).toBe(false)
      expect(soul).toContain('You have no remember, recall or skill tool.')
      for (const tool of ['a2a_skill_save', 'a2a_remember', 'a2a_recall']) expect(soul).not.toContain(tool)
    }
    expect(soul).toContain('Record a correction when you were wrong')
  })

  test.each(shippedRefs.filter((ref) => ref.startsWith('roles/')))('role %s SOUL states the ASD-STE100 rule', (ref) => {
    const soul = readFileSync(join(repoRoot, 'agents', ref, 'SOUL.md'), 'utf8')
    expect(soul).toContain('**Write in ASD-STE100 (Simplified Technical English).**')
  })
})
