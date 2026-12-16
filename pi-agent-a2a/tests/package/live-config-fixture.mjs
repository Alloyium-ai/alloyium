/** Test-only DB projection writer and isolated Redis; never contacts a live bus. */
import fs from 'node:fs';
import path from 'node:path';
import { createHash } from 'node:crypto';
import { startRedis } from '../queue/lib/redis-server.mjs';
import { Redis } from '../../lib/oneshot-redis.mjs';

export const fixtureLimits = {
  toolTimeoutMs: 600000, handshakeTimeoutMs: 30000, schemaMaxDepth: 64,
  seenCap: 512, pendingCap: 256, holdMaxMs: 3600000, respawnBaseMs: 1000,
  respawnMaxMs: 30000, respawnMaxAttempts: 8, respawnHeartbeatMs: 300000,
  killGraceMs: 2000, respawnDwellMs: 60000, maxLineChars: 1048576,
  stderrTail: 3, statusTextChars: 160, diagnosticChars: 500, notifyChars: 160,
  storeTimeoutMs: 5000, storeMaxBytes: 1048576, storeReconnectMs: 100,
};
export function shimReceipt(binary) {
  const sha256 = createHash('sha256').update(fs.readFileSync(binary)).digest('hex');
  const packageRoot = path.dirname(binary);
  const registry = 'https://registry.example.test/alloyium/a2a-shim';
  const version = 'fixture-1';
  fs.writeFileSync(path.join(packageRoot, 'alloyium-package.json'), JSON.stringify({
    binary: path.basename(binary), sha256, registry, version, configProtocol: 'pi-a2a-redis/v1',
  }));
  return { binary, packageRoot, sha256, registry, version, configProtocol: 'pi-a2a-redis/v1' };
}
export function bridgeConfig(binary, childEnv, overrides = {}) {
  const limits = { ...fixtureLimits, ...overrides.limits };
  const bounds = Object.fromEntries(Object.keys(limits).map(key => [key, { min: 1, max: 2 ** 31 - 1 }]));
  return { enabled: true, shim: shimReceipt(binary), identity: { agentId: childEnv.A2A_AGENT_ID, coreSocket: childEnv.A2A_CORE_SOCK }, secretFiles: {}, lane: 'followUp', ...overrides, limits, bounds };
}
export async function configFixture(dir) {
  fs.mkdirSync(dir, { recursive: true });
  const redis = await startRedis(dir);
  if (!redis) throw new Error('redis-server is required for live-config tests');
  const client = new Redis({ url: redis.url, timeoutMs: 5000 });
  const key = 'pi-a2a:test:config';
  const address = `${redis.url}/0?key=${key}&timeout_ms=5000&max_bytes=1048576&reconnect_ms=100`;
  let revision = 0;
  const publish = async (config, options = {}) => {
    const record = { revision: ++revision, actor: 'fixture-db-projector', reason: 'test revision', source: 'database',
      rollbackOf: null, config, sha256: createHash('sha256').update(JSON.stringify(config)).digest('hex'), ...options };
    const fields = ['revision', 'actor', 'reason', 'source', 'rollbackOf', 'sha256'].flatMap(key => [key, String(record[key])]);
    // Same transaction contract as the production database projector: doc,
    // immutable stream audit, and notification become visible atomically.
    await client.call('MULTI');
    await client.call('SET', key, JSON.stringify(record));
    await client.call('XADD', `${key}:audit`, '*', ...fields);
    await client.call('PUBLISH', `${key}:changed`, String(record.revision));
    await client.call('EXEC');
    return record;
  };
  return { address, client, key, publish, close: async () => { await client.quit(); await redis.stop(); } };
}
