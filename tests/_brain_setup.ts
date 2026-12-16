// Shared setup for the brain tool tests: a runtime configuration plane fake and BrainTools wired to
// the in-memory brain fake (tests/_fake_brain.ts). Every test drives BrainTools.callTool.
import { BrainTools, type SkillCaller } from '../src/knowledge/brain_tools.ts'
import { emptyRuntimeConfigSnapshot, type RuntimeConfigEntry, type RuntimeConfigSnapshot } from '../src/runtime/runtime_config_plane.ts'
import { FakeBrain } from './_fake_brain.ts'

export const SRC = 'skills'
export const NOTES = 'alloyium-dev'

const provenance = { actor_id: 'test', reason: 'test', recorded_at: '2026-11-10T00:00:00.000Z' }

export type PlaneEntries = Array<Pick<RuntimeConfigEntry, 'key' | 'value'> & Partial<RuntimeConfigEntry>>

export function snapshot(config: PlaneEntries, revision = 3): RuntimeConfigSnapshot {
  const base = emptyRuntimeConfigSnapshot('dev-test', provenance, {
    freshness: { authorization_stale_after_ms: 60_000, configuration_stale_after_ms: 60_000 },
    project_registry_mode: 'legacy',
  })
  return { ...base, revision, config: config.map((entry, i) => ({ entry_id: `e${i}`, provenance, ...entry }) as RuntimeConfigEntry) }
}

export type PlaneFailReason = 'no_projection' | 'redis_unavailable' | 'projection_invalid' | 'projection_stale' | 'projection_rollback'

/** A plane whose snapshot the test can change between calls (hot reload). */
export function plane(config: PlaneEntries = []) {
  let snap = snapshot(config)
  let failed: PlaneFailReason | null = null
  return {
    resolver: { readConfiguration: async () => failed
      ? { ok: false as const, reason: failed, telemetry: {} as never }
      : { ok: true as const, snapshot: snap, telemetry: {} as never } },
    set(next: PlaneEntries) { snap = snapshot(next, snap.revision + 1) },
    fail(reason: PlaneFailReason = 'redis_unavailable') { failed = reason },
    recover() { failed = null },
  }
}

export function setup(config: PlaneEntries = [{ key: 'a2a.skills.similar_mode', value: 'off' }], environments = ['dev', 'shared']) {
  const brain = new FakeBrain()
  const p = plane(config)
  const bt = new BrainTools({
    brainUrl: 'http://brain.test', source: NOTES, skillSource: SRC, environment: 'dev',
    environments, readSources: [NOTES, SRC], writeSources: [NOTES, SRC],
    fetchImpl: brain.fetch, runtimeConfigResolver: p.resolver,
  })
  /** The raw tool result: text and isError. */
  const raw = async (name: string, args: Record<string, any>, caller?: SkillCaller) => {
    const r = await bt.callTool(name, args, caller)
    return { text: r.content[0].text, isError: r.isError === true }
  }
  /** The tool result parsed as JSON, with isError. */
  const call = async (name: string, args: Record<string, any>, caller?: SkillCaller) => {
    const r = await raw(name, args, caller)
    return { ...JSON.parse(r.text), isError: r.isError }
  }
  return {
    brain, bt, plane: p, call, raw,
    save: (args: Record<string, any>, caller?: SkillCaller) => call('a2a_skill_save', args, caller),
    get: (args: Record<string, any>, caller?: SkillCaller) => call('a2a_skill_get', args, caller),
  }
}
