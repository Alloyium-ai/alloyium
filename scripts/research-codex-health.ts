import { readFileSync } from 'node:fs'
import { RESEARCH_CODEX_PEER_ID } from '../src/research/research_reviewer_peers.ts'
try {
  const health = JSON.parse(readFileSync('/state/health.json', 'utf8'))
  if (health.peerId !== RESEARCH_CODEX_PEER_ID || health.runtime !== 'codex-app-server'
    || Date.now() - Date.parse(health.at) > 120000) throw new Error('research_health_stale')
} catch { process.exit(1) }
