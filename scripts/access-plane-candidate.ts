#!/usr/bin/env bun
// Emit a candidate only. The authenticated runtime-config CLI owns validation and publication.
import { accessPlaneCandidate } from '../src/access/access_plane_revision.ts'
const [snapshotPath, policyPath, pattern, role, source, stage, actor] = process.argv.slice(2)
if (!snapshotPath || !policyPath || !pattern || !role || !source || !actor || !['shadow', 'store'].includes(stage ?? '')) {
  throw new Error('usage: access-plane-candidate SNAPSHOT POLICY SUBJECT_PATTERN ROLE SOURCE_AGENT shadow|store ACTOR')
}
const result = accessPlaneCandidate(await Bun.file(snapshotPath).json(), await Bun.file(policyPath).json(), {
  subject_pattern: pattern, role, source_agent: source, stage: stage as 'shadow' | 'store', actor_id: actor, recorded_at: new Date().toISOString(),
})
console.log(JSON.stringify(result, null, 2))
