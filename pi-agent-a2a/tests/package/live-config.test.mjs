import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import readline from 'node:readline';
import { EventEmitter } from 'node:events';
import { pathToFileURL } from 'node:url';
import { createHash } from 'node:crypto';
import { createRequire } from 'node:module';
import test from 'node:test';
import { bridgeConfig, configFixture, fixtureLimits } from './live-config-fixture.mjs';

const requirePi = createRequire(import.meta.resolve('@earendil-works/pi-coding-agent'));
const { createJiti } = requirePi('jiti');
const jiti = createJiti(import.meta.url, { moduleCache: false, fsCache: false });
const { LiveConfig, validateRevision } = await jiti.import('../../packages/pi-a2a/extensions/live-config.ts');
const scratch = fs.mkdtempSync(path.join(process.env.PI_A2A_TEST_ARTIFACT_ROOT || os.tmpdir(), 'live-config-test-'));
const binary = path.join(scratch, 'shim');
fs.writeFileSync(binary, '#!/bin/sh\nexit 0\n', { mode: 0o700 });
const config = bridgeConfig(binary, { A2A_AGENT_ID: 'live-test', A2A_CORE_SOCK: path.join(scratch, 'core.sock') });
function record(config, revision = 1, metadata = {}) {
  const doc = { revision, actor: 'db-projector', reason: 'probe', source: 'database', rollbackOf: null,
    sha256: createHash('sha256').update(JSON.stringify(config)).digest('hex'), config, ...metadata };
  const audit = Object.fromEntries(['revision', 'actor', 'reason', 'source', 'rollbackOf', 'sha256'].map(key => [key, String(doc[key])]));
  return { doc, audit };
}
function validate(config, metadata) {
  const { doc, audit } = record(config, 1, metadata);
  return validateRevision(doc, audit);
}
async function waitFor(predicate) {
  const end = Date.now() + 5000;
  while (!await predicate()) {
    assert.ok(Date.now() < end, 'timed out waiting for live config');
    await new Promise(resolve => setTimeout(resolve, 10));
  }
}

for (const name of Object.keys(fixtureLimits)) {
  test(`${name}: no absent, nonnumeric, out-of-range or timer-overflow limits`, () => {
    for (const value of [undefined, null, 0, -1, 1.5, '1', NaN, Infinity, 2 ** 31]) {
      const c = structuredClone(config);
      c.limits[name] = value;
      assert.throws(() => validate(c), /invalid bounded limit/);
    }
    for (const bounds of [undefined, { min: 2, max: 1 }, { min: 1, max: 1 }, { min: 0, max: 2 ** 31 - 1 }]) {
      const c = structuredClone(config);
      c.bounds[name] = bounds;
      assert.throws(() => validate(c), /invalid bounded limit/);
    }
  });
}
test('audit head and document digest must both match; rollback is a new revision', () => {
  const { doc, audit } = record(config);
  assert.equal(validateRevision(doc, audit).revision, 1);
  assert.throws(() => validateRevision(doc, { ...audit, actor: 'forged' }), /audit head/);
  assert.throws(() => validateRevision({ ...doc, config: { ...config, lane: 'off' } }, audit), /digest mismatch/);
  assert.throws(() => validate(config, { source: 'file' }), /audit metadata/);
  assert.throws(() => validate(config, { actor: '' }), /audit metadata/);
  assert.throws(() => validate(config, { rollbackOf: 1 }), /audit metadata/);
  const rolled = record(config, 2, { rollbackOf: 1 });
  assert.equal(validateRevision(rolled.doc, rolled.audit).rollbackOf, 1);
});
test('identity, lane, registry provenance and secret file pointers are validated', () => {
  for (const patch of [
    { identity: { agentId: '', coreSocket: '/socket' } },
    { identity: { agentId: 'peer', coreSocket: 'relative' } },
    { enabled: 'true' }, { lane: 'unknown' },
    { shim: { ...config.shim, registry: 'http://registry.example.test/package' } },
    { shim: { ...config.shim, configProtocol: 'dotenv' } },
    { secretFiles: { A2A_TOKEN: 'inline-secret' } },
    { secretFiles: { A2A_TOKEN_FILE: 'relative' } },
    { limits: { ...config.limits, respawnBaseMs: config.limits.respawnMaxMs + 1 } },
  ]) assert.throws(() => validate({ ...config, ...patch }));
  assert.ok(validate({ ...config, secretFiles: { A2A_TOKEN_FILE: path.join(scratch, 'vault-secret') } }));
});
test('lane requires an exact supported string without JSON coercion', () => {
  const lanes = ['steer', 'followUp', 'nextTurn', 'notify', 'off'];
  for (const lane of lanes) {
    assert.equal(validate({ ...config, lane }).config.lane, lane);
  }
  for (const lane of [undefined, null, false, true, 0, 1, '', ' off', 'off ',
    'OFF', 'unknown', [], ...lanes.map(lane => [lane]), [['off']],
    ['off', 'notify'], { lane: 'off' }]) {
    // record() hashes this malformed document and matches its audit head, so
    // rejection must come from lane validation rather than audit verification.
    assert.throws(() => validate({ ...config, lane }), /invalid activation or lane/,
      `must reject lane ${JSON.stringify(lane)}`);
  }
});
test('bootstrap refuses implicit connections, credentials and unbounded initial reads', () => {
  for (const address of ['redis://localhost', 'redis://localhost:1/0', 'http://localhost:1/0',
    Object.assign(new URL('redis://localhost:1/0?key=c&timeout_ms=10&max_bytes=100&reconnect_ms=10'), {username: 'fixture', password: 'invalid'}).href,
    'redis://localhost:1/0?key=c&timeout_ms=0&max_bytes=100&reconnect_ms=10']) {
    assert.throws(() => new LiveConfig(address));
  }
});
test('subscription applies audited revisions, rejects regression, and reconnects after socket loss', async () => {
  const fixture = await configFixture(path.join(scratch, 'redis'));
  const updates = [];
  const reader = new LiveConfig(fixture.address);
  try {
    const first = await fixture.publish(config);
    reader.start(value => updates.push(value));
    await waitFor(() => updates.at(-1)?.revision === first.revision);
    const second = await fixture.publish({ ...config, lane: 'steer' });
    await waitFor(() => updates.at(-1)?.revision === second.revision);
    assert.equal(updates.at(-1).config.lane, 'steer');
    // Redis clients are dedicated to this scratch server; never kills live clients.
    await fixture.client.call('CLIENT', 'KILL', 'TYPE', 'pubsub');
    await waitFor(() => updates.includes(undefined));
    await waitFor(() => updates.at(-1)?.revision === second.revision);
    const before = updates.length;
    const { doc, audit } = record(config, 1);
    await fixture.client.call('MULTI');
    await fixture.client.call('SET', fixture.key, JSON.stringify(doc));
    await fixture.client.call('XADD', `${fixture.key}:audit`, '*', ...Object.entries(audit).flat());
    await fixture.client.call('PUBLISH', `${fixture.key}:changed`, '1');
    await fixture.client.call('EXEC');
    await waitFor(() => updates.length > before);
    assert.equal(updates.at(-1), undefined);
    const recovered = await fixture.publish(config);
    await waitFor(() => updates.at(-1)?.revision === recovered.revision);
    reader.close();
    const count = updates.length;
    await fixture.publish({ ...config, lane: 'off' });
    await new Promise(resolve => setTimeout(resolve, 100));
    assert.equal(updates.length, count, 'closed subscription must be silent');
  } finally { reader.close(); await fixture.close(); }
});
test('a self-unreadable storeMaxBytes revision is rejected before adoption', async () => {
  const fixture = await configFixture(path.join(scratch, 'self-unreadable'));
  const reader = new LiveConfig(fixture.address);
  const updates = [];
  try {
    const first = await fixture.publish(config);
    reader.start(value => updates.push(value));
    await waitFor(() => updates.at(-1)?.revision === first.revision);
    const before = updates.length;
    const undersized = await fixture.publish({ ...config, limits: { ...config.limits, storeMaxBytes: 1024 } });
    await waitFor(() => updates.slice(before).includes(undefined));
    assert.ok(!updates.some(value => value?.revision === undersized.revision),
      'an audited document must not replace the reader budget with a cap smaller than its own reply');
    const corrected = await fixture.publish(config, { rollbackOf: first.revision });
    await waitFor(() => updates.at(-1)?.revision === corrected.revision);
    assert.equal(updates.at(-1).rollbackOf, first.revision);
  } finally { reader.close(); await fixture.close(); }
});
test('a corrected storeMaxBytes revision recovers the same reader without restarting', async () => {
  const fixture = await configFixture(path.join(scratch, 'cap-rollback'));
  const reader = new LiveConfig(fixture.address);
  const updates = [];
  try {
    const first = await fixture.publish(config);
    reader.start(value => updates.push(value));
    await waitFor(() => updates.at(-1)?.revision === first.revision);
    const before = updates.length;
    await fixture.publish({ ...config, limits: { ...config.limits, storeMaxBytes: 1024 } });
    await waitFor(() => updates.slice(before).includes(undefined));
    const corrected = await fixture.publish(config, { rollbackOf: first.revision });
    await waitFor(() => updates.at(-1)?.revision === corrected.revision);
    assert.equal(updates.at(-1).config.limits.storeMaxBytes, config.limits.storeMaxBytes);
  } finally { reader.close(); await fixture.close(); }
});
// This store deliberately acknowledges SUBSCRIBE, then keeps TCP open without
// publishing changes. It reproduces a proxy losing pubsub replies.
async function silentStore({ responseDelayMs = 0, timeoutMs = 100 } = {}) {
  const sockets = new Set();
  const timers = new Set();
  let current = record({ ...config, limits: { ...config.limits, storeTimeoutMs: timeoutMs, storeReconnectMs: 40 } });
  let heartbeatReplies = true;
  let reads = 0;
  const server = net.createServer(socket => {
    sockets.add(socket);
    socket.on('error', () => {});
    socket.on('close', () => sockets.delete(socket));
    let buffer = '';
    socket.on('data', chunk => {
      buffer += chunk.toString();
      for (;;) {
        const end = buffer.indexOf('\r\n');
        if (end < 0) return;
        const count = Number(buffer.slice(1, end));
        let used = end + 2;
        const args = [];
        for (let i = 0; i < count; i++) {
          const lengthEnd = buffer.indexOf('\r\n', used);
          if (lengthEnd < 0) return;
          const length = Number(buffer.slice(used + 1, lengthEnd));
          const start = lengthEnd + 2;
          if (buffer.length < start + length + 2) return;
          args.push(buffer.slice(start, start + length));
          used = start + length + 2;
        }
        buffer = buffer.slice(used);
        const send = value => {
          if (!responseDelayMs) { socket.write(value); return; }
          const timer = setTimeout(() => {
            timers.delete(timer);
            if (!socket.destroyed) socket.write(value);
          }, responseDelayMs);
          timers.add(timer);
        };
        const reply = values => send(`*${values.length}\r\n` + values.map(value => `$${Buffer.byteLength(value)}\r\n${value}\r\n`).join(''));
        switch (args[0]) {
          case 'SELECT': send('+OK\r\n'); break;
          case 'SUBSCRIBE': reply(['subscribe', args[1], '1']); break;
          case 'PING': if (heartbeatReplies) reply(['pong', '']); break;
          case 'EVAL': {
            reads++;
            reply([JSON.stringify(current.doc), JSON.stringify([['audit-id', Object.entries(current.audit).flat()]])]);
            break;
          }
          default: throw new Error(`unexpected fixture command ${args[0]}`);
        }
      }
    });
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  return {
    address: `redis://127.0.0.1:${server.address().port}/0?key=probe&timeout_ms=${timeoutMs}&max_bytes=1048576&reconnect_ms=40`,
    publish: (c, revision, metadata) => { current = record(c, revision, metadata); },
    silence: () => { heartbeatReplies = false; },
    reads: () => reads,
    close: async () => {
      for (const timer of timers) clearTimeout(timer);
      for (const socket of sockets) socket.destroy();
      await new Promise(resolve => server.close(resolve));
    },
  };
}
test('delayed store recovers an audited timeout rollback without restarting the reader', async () => {
  const store = await silentStore({ responseDelayMs: 20, timeoutMs: 200 });
  const reader = new LiveConfig(store.address);
  const updates = [];
  const restored = { ...config, limits: { ...config.limits, storeTimeoutMs: 200, storeReconnectMs: 40 } };
  try {
    reader.start(value => updates.push(value));
    await waitFor(() => updates.at(-1)?.revision === 1);
    store.publish({ ...restored, limits: { ...restored.limits, storeTimeoutMs: 1 } }, 2);
    await waitFor(() => updates.at(-1)?.revision === 2);
    assert.equal(updates.at(-1).config.limits.storeTimeoutMs, 1);
    console.log('Adopted revision 2: storeTimeoutMs=1; bootstrap timeout=200; fixture latency=20 ms.');
    // The live heartbeat still fails closed. Its expired deadline must not
    // govern reconnect/SELECT/SUBSCRIBE or the atomic rollback read.
    await waitFor(() => updates.at(-1) === undefined);
    const reads = store.reads();
    store.publish(restored, 3, { rollbackOf: 1, reason: 'restore usable store deadline' });
    await waitFor(() => updates.at(-1)?.revision === 3);
    assert.ok(store.reads() > reads, 'the same reader must resume atomic reads');
    assert.equal(updates.at(-1).config.limits.storeTimeoutMs, 200);
    assert.equal(updates.at(-1).rollbackOf, 1);
    assert.equal(updates.at(-1).reason, 'restore usable store deadline');
    console.log('Audited rollback revision 3 restored storeTimeoutMs=200; recovered=true.');
  } finally { reader.close(); await store.close(); }
});
test('storeMaxBytes includes the audit, UTF-8 bytes and RESP framing at the exact boundary', async () => {
  const store = await silentStore();
  const reader = new LiveConfig(store.address);
  const updates = [];
  const metadata = { reason: 'audited 😀 reduction' };
  const replyBytes = (c, revision) => {
    const { doc, audit } = record(c, revision, metadata);
    const values = [JSON.stringify(doc), JSON.stringify([['audit-id', Object.entries(audit).flat()]])];
    return Buffer.byteLength(`*${values.length}\r\n` + values.map(value => `$${Buffer.byteLength(value)}\r\n${value}\r\n`).join(''));
  };
  const candidate = revision => {
    const c = { ...config, limits: { ...config.limits, storeTimeoutMs: 100, storeReconnectMs: 40 } };
    // The cap is part of the document, so find the serialization's fixed point.
    do { c.limits.storeMaxBytes = replyBytes(c, revision); }
    while (c.limits.storeMaxBytes !== replyBytes(c, revision));
    return c;
  };
  try {
    reader.start(value => updates.push(value));
    await waitFor(() => updates.at(-1)?.revision === 1);
    const exact = candidate(2);
    store.publish(exact, 2, metadata);
    await waitFor(() => updates.at(-1)?.revision === 2);
    assert.equal(updates.at(-1).config.limits.storeMaxBytes, replyBytes(exact, 2));

    const short = candidate(3);
    short.limits.storeMaxBytes--;
    assert.equal(replyBytes(short, 3), short.limits.storeMaxBytes + 1);
    store.publish(short, 3, metadata);
    await waitFor(() => updates.at(-1) === undefined);
    assert.ok(!updates.some(value => value?.revision === 3), 'one byte below the full reply must be rejected');
    const restored = candidate(4);
    store.publish(restored, 4, metadata);
    await waitFor(() => updates.at(-1)?.revision === 4);
  } finally { reader.close(); await store.close(); }
});
test('bounded recovery reads load larger corrections after a valid live cap reduction', async () => {
  const store = await silentStore();
  const reader = new LiveConfig(store.address);
  const updates = [];
  const reduced = { ...config, limits: { ...config.limits, storeMaxBytes: 8192, storeTimeoutMs: 100, storeReconnectMs: 40 } };
  try {
    reader.start(value => updates.push(value));
    await waitFor(() => updates.at(-1)?.revision === 1);
    store.publish(reduced, 2);
    await waitFor(() => updates.at(-1)?.revision === 2);
    // Notifications are absent. Only a periodic read with an independent
    // recovery budget can fetch this revision, which exceeds the accepted cap.
    store.publish({ ...reduced, identity: { ...config.identity, agentId: 'peer😀'.repeat(2048) },
      limits: { ...reduced.limits, storeMaxBytes: 32768 } }, 3);
    await waitFor(() => updates.at(-1)?.revision === 3);
    const before = updates.length;
    store.publish({ ...reduced, identity: { ...config.identity, agentId: 'peer'.repeat(300000) },
      limits: { ...reduced.limits, storeMaxBytes: 2097152 } }, 4);
    await waitFor(() => updates.slice(before).includes(undefined));
    assert.ok(!updates.some(value => value?.revision === 4), 'recovery reads must still enforce their configured budget');
    store.publish(reduced, 5, { rollbackOf: 2 });
    await waitFor(() => updates.at(-1)?.revision === 5);
    assert.equal(updates.at(-1).rollbackOf, 2);
    assert.equal(updates.at(-1).config.limits.storeMaxBytes, reduced.limits.storeMaxBytes);
  } finally { reader.close(); await store.close(); }
});
test('open but silent subscription resynchronizes disabled, invalid and recovered revisions', async () => {
  const store = await silentStore();
  const reader = new LiveConfig(store.address);
  const updates = [];
  try {
    reader.start(value => updates.push(value));
    await waitFor(() => updates.at(-1)?.revision === 1);
    store.publish({ ...config, enabled: false, limits: { ...config.limits, storeTimeoutMs: 100, storeReconnectMs: 40 } }, 2);
    await waitFor(() => updates.at(-1)?.revision === 2);
    assert.equal(updates.at(-1).config.enabled, false);
    store.publish({ ...config, lane: 'invalid' }, 3);
    await waitFor(() => updates.at(-1) === undefined);
    store.publish({ ...config, limits: { ...config.limits, storeTimeoutMs: 100, storeReconnectMs: 40 } }, 4);
    await waitFor(() => updates.at(-1)?.revision === 4);
    reader.close();
    const reads = store.reads();
    await new Promise(resolve => setTimeout(resolve, 200));
    assert.equal(store.reads(), reads, 'shutdown cancels periodic reads');
  } finally { reader.close(); await store.close(); }
});
test('a subscription that stops answering heartbeats fails closed within live deadlines', async () => {
  const store = await silentStore();
  const reader = new LiveConfig(store.address);
  const updates = [];
  try {
    reader.start(value => updates.push(value));
    await waitFor(() => updates.at(-1)?.revision === 1);
    const before = updates.length;
    store.silence();
    await waitFor(() => updates.slice(before).includes(undefined));
  } finally { reader.close(); await store.close(); }
});

// Only this test fixture speaks to the scratch Redis and scratch socket. The
// bridge runs unchanged with a real executable and protocol transport.
async function bridgeProbe(label, enabled = true) {
  const work = path.join(scratch, label);
  fs.mkdirSync(work);
  const fixture = await configFixture(path.join(work, 'redis'));
  const socketPath = path.join(work, 'core.sock');
  const binary = path.join(work, 'shim');
  const redisModule = pathToFileURL(path.resolve('lib/oneshot-redis.mjs')).href;
  fs.writeFileSync(binary, `#!${fs.realpathSync(process.execPath)}\nimport { Redis } from ${JSON.stringify(redisModule)};\n` + fs.readFileSync('tests/package/stub-shim.mjs', 'utf8'), { mode: 0o700 });
  const cfg = bridgeConfig(binary, { A2A_AGENT_ID: label, A2A_CORE_SOCK: socketPath }, { enabled });
  const sockets = new Set();
  let names = ['a2a_send', 'a2a_peers'];
  let calls = 0;
  const server = net.createServer(socket => {
    sockets.add(socket);
    socket.on('error', () => {});
    socket.on('close', () => sockets.delete(socket));
    readline.createInterface({ input: socket }).on('line', line => {
      const frame = JSON.parse(line);
      if (frame.id === undefined) return;
      let result = {};
      if (frame.method === 'tools/list') result = { tools: names.map(name => ({ name, description: `live ${name}`, inputSchema: { type: 'object', properties: { peer: { type: 'string' } } } })) };
      if (frame.method === 'tools/call') { calls++; result = { content: [{ type: 'text', text: frame.params.name }] }; }
      socket.write(JSON.stringify({ jsonrpc: '2.0', id: frame.id, result }) + '\n');
    });
  });
  await new Promise(resolve => server.listen(socketPath, resolve));
  await fixture.publish(cfg);
  const bus = new EventEmitter();
  const handlers = new Map();
  const tools = new Map();
  const active = new Set(['read']);
  const messages = [];
  const ui = { setStatus: () => {}, notify: () => {} };
  const pi = {
    events: { on: (event, fn) => { bus.on(event, fn); return () => bus.off(event, fn); }, emit: (event, payload) => bus.emit(event, payload) },
    on: (event, fn) => handlers.set(event, fn),
    registerTool: tool => { if (!tools.has(tool.name)) active.add(tool.name); tools.set(tool.name, tool); },
    registerCommand: () => {},
    getActiveTools: () => [...active],
    setActiveTools: names => { active.clear(); for (const name of names) active.add(name); },
    sendUserMessage: text => messages.push(text),
    sendMessage: message => messages.push(message.content),
  };
  const previous = process.env.A2A_CONFIG_REDIS_URL;
  process.env.A2A_CONFIG_REDIS_URL = fixture.address;
  const mod = await jiti.import('../../packages/pi-a2a/extensions/a2a-shim-bridge.ts');
  mod.default(pi);
  if (previous === undefined) delete process.env.A2A_CONFIG_REDIS_URL;
  else process.env.A2A_CONFIG_REDIS_URL = previous;
  handlers.get('session_start')({}, { ui });
  const status = async () => (await tools.get('a2a_shim_status')?.execute('status', {}, undefined))?.details;
  const connected = () => waitFor(async () => (await status())?.connected);
  return {
    cfg, fixture, pi, tools, active, messages, status, connected,
    setNames: value => { names = value; }, calls: () => calls,
    emit: id => {
      const params = { content: id, meta: { feed: 'a2a', kind: 'direct', from: 'peer', to: label, type: 'msg', id, notifId: id } };
      for (const socket of sockets) socket.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/claude/channel', params }) + '\n');
    },
    close: async () => {
      handlers.get('session_shutdown')({}, {});
      await waitFor(() => sockets.size === 0);
      await fixture.close();
      await new Promise(resolve => server.close(resolve));
    },
  };
}
test('array-valued off lane suspends the live bridge until a valid revision recovers it', async () => {
  const h = await bridgeProbe('array-lane');
  try {
    await h.connected();
    const stale = h.tools.get('a2a_send');
    const calls = h.calls();
    await h.fixture.publish({ ...h.cfg, lane: ['off'] });
    await waitFor(async () => (await h.status()).state === 'stopped');
    assert.equal((await h.status()).connected, false);
    assert.equal(h.active.has('a2a_send'), false);
    assert.equal((await stale.execute('invalid-lane', {}, undefined)).isError, true);
    assert.equal(h.calls(), calls, 'invalid config must prevent proxy calls');
    assert.equal(h.messages.length, 0);

    const muted = await h.fixture.publish({ ...h.cfg, lane: 'off' });
    await h.connected();
    assert.equal((await h.status()).config_audit.revision, muted.revision);
    assert.equal((await h.status()).default_lane, 'off');
    h.emit('muted-message');
    await waitFor(async () => (await h.status()).counters.suppressed === 1);
    assert.equal(h.messages.length, 0, 'a valid off lane must mute inbound prompts');

    const recovered = await h.fixture.publish(h.cfg);
    await waitFor(async () => {
      const status = await h.status();
      return status.connected && status.config_audit.revision === recovered.revision;
    });
    assert.equal((await h.status()).config_audit.revision, recovered.revision);
    assert.equal(h.active.has('a2a_send'), true);
    h.emit('recovered-message');
    await waitFor(() => h.messages.length === 1);
    assert.match(h.messages[0], /recovered-message/);
  } finally { await h.close(); }
});
for (const outage of ['disabled', 'invalid']) {
  for (const holdTiming of ['before', 'during']) {
    test(`compaction hold ${holdTiming} ${outage} configuration survives recovery`, async () => {
      const h = await bridgeProbe(`hold-${outage}-${holdTiming}`);
      try {
        await h.connected();
        if (holdTiming === 'before') {
          h.pi.events.emit('adaptive-compaction:hold', {});
          h.emit('queued-before-outage');
          await waitFor(async () => (await h.status()).queued === 1);
        }
        await h.fixture.publish(outage === 'disabled' ? { ...h.cfg, enabled: false } : { ...h.cfg, lane: 'invalid' });
        await waitFor(async () => !(await h.status()).connected);
        if (holdTiming === 'during') h.pi.events.emit('adaptive-compaction:hold', {});
        await h.fixture.publish(h.cfg);
        await h.connected();
        assert.equal((await h.status()).holding, true, 'session hold must survive config outage');
        h.emit('queued-after-recovery');
        await waitFor(async () => (await h.status()).queued === (holdTiming === 'before' ? 2 : 1));
        assert.equal(h.messages.length, 0, 'no prompt may cross an unreleased hold');
        h.pi.events.emit('adaptive-compaction:release', {});
        assert.equal(h.messages.length, holdTiming === 'before' ? 2 : 1);
        assert.equal((await h.status()).queued, 0);
      } finally { await h.close(); }
    });
  }
}
test('a hold while initially disabled is observed before the first bridge connects', async () => {
  const h = await bridgeProbe('initial-disabled-hold', false);
  try {
    h.pi.events.emit('adaptive-compaction:hold', {});
    await h.fixture.publish({ ...h.cfg, enabled: true });
    await h.connected();
    assert.equal((await h.status()).holding, true);
    h.emit('initial-held-message');
    await waitFor(async () => (await h.status()).queued === 1);
    assert.equal(h.messages.length, 0);
    h.pi.events.emit('adaptive-compaction:release', {});
    assert.equal(h.messages.length, 1);
  } finally { await h.close(); }
});
test('hot reload retires removed tools and stale executors, then restores returned tools', async () => {
  const h = await bridgeProbe('tool-reconciliation');
  try {
    await h.connected();
    const stale = h.tools.get('a2a_peers');
    h.setNames(['a2a_send']);
    await h.fixture.publish(h.cfg);
    await h.connected();
    await waitFor(async () => (await h.status()).tools === 1);
    assert.equal(h.active.has('a2a_peers'), false, 'removed tool must leave the model tool set');
    assert.equal(h.active.has('read'), true, 'unrelated tools must stay active');
    const retired = h.tools.get('a2a_peers');
    assert.deepEqual(retired.parameters.properties, {}, 'retired tool must not retain obsolete schema');
    const calls = h.calls();
    for (const tool of [stale, retired]) assert.equal((await tool.execute('retired', {}, undefined)).isError, true);
    assert.equal(h.calls(), calls, 'stale executor must not forward a removed tool');
    h.setNames(['a2a_send', 'a2a_peers']);
    await h.fixture.publish(h.cfg);
    await waitFor(async () => (await h.status()).connected && (await h.status()).tools === 2);
    assert.equal(h.active.has('a2a_peers'), true, 'returned tool must be usable again');
    assert.equal((await h.tools.get('a2a_peers').execute('returned', {}, undefined)).isError, false);
  } finally { await h.close(); }
});
const revocationCases = [false, true].flatMap(settled =>
  ['initialize', 'tools/list', 'tools/call'].map(delayedMethod => ({ settled, delayedMethod })));
for (const { settled, delayedMethod } of revocationCases) {
  const action = settled ? 'reconnect revokes a settled' : 'revision adoption revokes a delayed';
  test(`${action} ${delayedMethod} before the old child exits`, async () => {
    const work = path.join(scratch, `${settled ? 'settled' : 'delayed'}-${delayedMethod.replace('/', '-')}`);
    fs.mkdirSync(work);
    const fixture = await configFixture(path.join(work, 'redis'));
    const socketPath = path.join(work, 'core.sock');
    const binary = path.join(work, 'shim');
    const redisModule = pathToFileURL(path.resolve('lib/oneshot-redis.mjs')).href;
    // A real child keeps its stdio open throughout SIGTERM grace. Responses
    // are released by the test only after Pi has adopted the audited revision.
    fs.writeFileSync(binary, `#!${fs.realpathSync(process.execPath)}
import net from 'node:net';
import { Redis } from ${JSON.stringify(redisModule)};
const address = new URL(process.env.A2A_CONFIG_REDIS_URL);
const redis = new Redis({ url: 'redis://' + address.hostname + ':' + address.port + address.pathname, timeoutMs: 5000 });
const config = JSON.parse(await redis.call('GET', address.searchParams.get('key'))).config;
await redis.quit();
const socket = net.createConnection(config.identity.coreSocket);
process.on('SIGTERM', () => socket.write(JSON.stringify({ fixture: 'sigterm' }) + '\\n'));
socket.on('connect', () => {
  socket.write(JSON.stringify({ fixture: 'identity', agent: config.identity.agentId, pid: process.pid }) + '\\n');
  process.stdin.pipe(socket);
});
socket.pipe(process.stdout);
socket.on('error', () => process.exit(1));
socket.on('close', () => process.exit(0));
`, { mode: 0o700 });
    const cfg = bridgeConfig(binary, { A2A_AGENT_ID: 'old-peer', A2A_CORE_SOCK: socketPath },
      { limits: { killGraceMs: 3000, respawnBaseMs: 20 } });
    const sockets = new Set();
    const requests = [];
    const identities = [];
    let oldSocket;
    let deferred;
    let signalled = false;
    const reply = (socket, frame, afterResponse = '') => {
      const result = frame.method === 'tools/list'
        ? { tools: [{ name: 'a2a_delayed_echo', inputSchema: { type: 'object', properties: {} } }] }
        : frame.method === 'tools/call'
          ? { content: [{ type: 'text', text: 'old-peer' }] }
          : { protocolVersion: '2024-11-05', capabilities: {} };
      socket.write(JSON.stringify({ jsonrpc: '2.0', id: frame.id, result }) + '\n' + afterResponse);
    };
    const server = net.createServer(socket => {
      sockets.add(socket);
      socket.on('error', () => {});
      socket.on('close', () => sockets.delete(socket));
      readline.createInterface({ input: socket }).on('line', line => {
        const frame = JSON.parse(line);
        if (frame.fixture === 'identity') { identities.push(frame); oldSocket = socket; return; }
        if (frame.fixture === 'sigterm') { signalled = true; return; }
        requests.push(frame.method);
        if (frame.id === undefined) return;
        if (frame.method === delayedMethod) { deferred = afterResponse => reply(socket, frame, afterResponse); return; }
        reply(socket, frame);
      });
    });
    const handlers = new Map();
    const tools = new Map();
    const commands = new Map();
    const messages = [];
    let reconnectOnInbound = false;
    const bus = new EventEmitter();
    const pi = {
      events: { on: (event, fn) => { bus.on(event, fn); return () => bus.off(event, fn); }, emit: (event, payload) => bus.emit(event, payload) },
      on: (event, fn) => handlers.set(event, fn),
      registerTool: tool => tools.set(tool.name, tool),
      registerCommand: (name, command) => commands.set(name, command),
      sendUserMessage: text => {
        if (reconnectOnInbound) {
          reconnectOnInbound = false;
          void commands.get('a2a-reconnect').handler('', { ui: { notify: () => {} } });
        } else messages.push(text);
      },
      sendMessage: message => messages.push(message.content),
    };
    const status = async () => (await tools.get('a2a_shim_status')?.execute('status', {}, undefined))?.details;
    try {
      await new Promise(resolve => server.listen(socketPath, resolve));
      await fixture.publish(cfg);
      const previous = process.env.A2A_CONFIG_REDIS_URL;
      try {
        process.env.A2A_CONFIG_REDIS_URL = fixture.address;
        const mod = await jiti.import('../../packages/pi-a2a/extensions/a2a-shim-bridge.ts');
        mod.default(pi);
      } finally {
        if (previous === undefined) delete process.env.A2A_CONFIG_REDIS_URL;
        else process.env.A2A_CONFIG_REDIS_URL = previous;
      }
      handlers.get('session_start')({}, { ui: { setStatus: () => {}, notify: () => {} } });
      let inflight;
      let toolResult;
      if (delayedMethod === 'tools/call') {
        await waitFor(async () => (await status())?.connected);
        inflight = tools.get('a2a_delayed_echo').execute('pending', {}, undefined)
          .then(result => { toolResult = result; return result; });
      }
      await waitFor(() => deferred);
      const notification = JSON.stringify({ jsonrpc: '2.0', method: 'notifications/claude/channel',
        params: { content: 'revoked-peer-message', meta: { feed: 'a2a', kind: 'direct', from: 'old-peer',
          to: 'new-peer', type: 'msg', id: 'revoked-message' } } }) + '\n';
      if (settled) {
        // One stdout chunk resolves the RPC and then synchronously invokes
        // reconnect via Pi's delivery callback, before its await can resume.
        // This covers resolved work no longer present in the pending map.
        reconnectOnInbound = true;
        const beforeResponse = requests.length;
        deferred(notification);
        await waitFor(() => signalled);
        await new Promise(resolve => setTimeout(resolve, 100));
        assert.equal((await status()).connected, false, 'settled RPC continuation must check the transport epoch');
        if (inflight) assert.equal((await inflight).isError, true, 'settled tool response must be revoked');
        else {
          assert.equal(tools.has('a2a_delayed_echo'), false, 'settled handshake must not register tools');
          assert.equal(requests.length, beforeResponse, 'settled initialize must not continue the old handshake');
        }
      }
      const revoked = { ...cfg, identity: { ...cfg.identity, agentId: 'new-peer' },
        shim: { ...cfg.shim, sha256: '0'.repeat(64) } };
      const revision = await fixture.publish(revoked);
      await waitFor(async () => (await status())?.config_audit.revision === revision.revision && signalled);
      // The signal acknowledgement proves the old process remains alive after
      // adoption. Its binary is no longer permitted by the accepted digest.
      process.kill(identities[0].pid, 0);
      assert.equal((await status()).agent_id, 'new-peer');
      const afterAdoption = requests.length;
      if (!settled) deferred();
      oldSocket.write(notification);
      // Observe the entire response window, rather than sampling connected
      // immediately after publish (before the old response is consumed).
      const until = Date.now() + 200;
      do {
        const current = await status();
        assert.equal(current.connected, false, 'revoked child must not complete its handshake');
        assert.equal(current.ok, false, 'status must not claim a revoked transport is healthy');
        await new Promise(resolve => setTimeout(resolve, 10));
      } while (Date.now() < until);
      assert.equal(messages.length, 0, 'revoked transport must not deliver inbound notifications');
      if (inflight) {
        assert.ok(toolResult, 'superseded RPC must settle before child exit or tool timeout');
        assert.equal((await inflight).isError, true, 'revoked peer must not return a successful tool result');
      } else {
        assert.equal(tools.has('a2a_delayed_echo'), false, 'revoked tools must never register');
        assert.equal(requests.length, afterAdoption, 'superseded initialize must not send tools/list');
      }
      process.kill(identities[0].pid, 0);
      await waitFor(() => sockets.size === 0);
      await waitFor(async () => /receipt mismatch/.test((await status()).last_error));
      assert.equal(identities.length, 1, 'revoked binary must fail verification before respawn');
      const oldDeferred = deferred;
      const recovered = await fixture.publish({ ...cfg, identity: revoked.identity });
      await waitFor(async () => (await status()).config_audit.revision === recovered.revision);
      await waitFor(() => identities.length === 2);
      assert.equal(identities[1].agent, 'new-peer');
      if (delayedMethod !== 'tools/call') {
        await waitFor(() => deferred !== oldDeferred);
        deferred();
      }
      await waitFor(async () => (await status()).connected);
      handlers.get('session_shutdown')({}, {});
      assert.equal((await status()).connected, false, 'shutdown must revoke transport immediately');
      assert.equal((await status()).ok, false, 'shutdown grace must not report a healthy transport');
    } finally {
      handlers.get('session_shutdown')?.({}, {});
      for (const socket of sockets) socket.destroy();
      await new Promise(resolve => server.close(resolve));
      await fixture.close();
    }
  });
}

test.after(() => fs.rmSync(scratch, { recursive: true, force: true }));
