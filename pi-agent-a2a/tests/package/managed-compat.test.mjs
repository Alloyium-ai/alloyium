// Offline regressions for the unchanged managed-launcher contract and Pi loader.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test from 'node:test';
import { configFixture } from './live-config-fixture.mjs';

const piDist = path.dirname(fileURLToPath(import.meta.resolve('@earendil-works/pi-coding-agent')));
const { loadExtensions } = await import(pathToFileURL(path.join(piDist, 'core/extensions/loader.js')));
const { createEventBus } = await import(pathToFileURL(path.join(piDist, 'core/event-bus.js')));

const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const entry = path.join(repo, 'extensions/a2a-shim-bridge.ts');
const previousEnv = { ...process.env };
const scratch = fs.mkdtempSync(path.join(process.env.PI_A2A_TEST_ARTIFACT_ROOT || os.tmpdir(), 'managed-compat-'));
const link = path.join(scratch, 'pi-agent/extensions/a2a-shim-bridge.ts');
fs.mkdirSync(path.dirname(link), { recursive: true });
fs.symlinkSync(entry, link);
const shim = path.join(scratch, 'shim');
const envFile = path.join(scratch, 'existing-shim.env');
fs.writeFileSync(envFile, `A2A_AGENT_ID=managed-fixture\nA2A_CORE_SOCK=${path.join(scratch, 'core.sock')}\nA2A_PI_INBOUND=off\n`);
fs.writeFileSync(shim, `#!${fs.realpathSync(process.execPath)}
const readline = require('node:readline');
readline.createInterface({ input: process.stdin }).on('line', line => {
  const frame = JSON.parse(line);
  if (frame.id === undefined) return;
  const result = frame.method === 'tools/list'
    ? { tools: [{ name: 'a2a_managed_echo', inputSchema: { type: 'object', properties: {} } }] }
    : frame.method === 'tools/call'
      ? { content: [{ type: 'text', text: JSON.stringify({ agent: process.env.A2A_AGENT_ID, socket: process.env.A2A_CORE_SOCK }) }] }
      : { protocolVersion: '2024-11-05', capabilities: {} };
  process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: frame.id, result }) + '\\n');
});
`, { mode: 0o700 });

function resetEnv() {
  for (const key of Object.keys(process.env)) {
    if (key.startsWith('A2A_') || key.startsWith('ALLOYIUM_')) delete process.env[key];
  }
}
async function shutdown(loaded) {
  for (const ext of loaded?.extensions || []) {
    for (const handler of ext.handlers.get('session_shutdown') || []) {
      await handler({ type: 'session_shutdown', reason: 'quit' }, {});
    }
  }
}
async function connected(loaded) {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    const status = loaded.extensions.flatMap(ext => [...ext.tools.values()])
      .find(tool => tool.definition.name === 'a2a_shim_status')?.definition;
    if (status && (await status.execute('status', {}, undefined)).details.connected) return status;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  assert.fail('managed launcher did not connect without Redis bootstrap');
}

test('Pi loads the managed entry through its global extension symlink', async () => {
  resetEnv();
  const loaded = await loadExtensions([link], scratch);
  try {
    assert.deepEqual(loaded.errors, []);
    assert.equal(loaded.extensions.length, 1);
    assert.equal(loaded.extensions[0].tools.size, 0);
    assert.equal(loaded.extensions[0].handlers.size, 0);
  } finally { await shutdown(loaded); }
});

for (const location of [entry, link]) {
  for (const flag of [undefined, '1']) {
    test(`managed ${location === link ? 'symlink' : 'direct'}: shim env ${flag ? 'and enable flag' : 'alone'} activate without Redis`, async () => {
      resetEnv();
      Object.assign(process.env, { A2A_PI_SHIM_ENV: envFile, A2A_SHIM_BIN: shim,
        A2A_AGENT_ID: 'ambient-forged', A2A_PI_INBOUND: 'steer' });
      if (flag) process.env.A2A_PI_ENABLE = flag;
      const loaded = await loadExtensions([location], scratch);
      try {
        assert.deepEqual(loaded.errors, []);
        const status = await connected(loaded);
        const current = (await status.execute('status', {}, undefined)).details;
        assert.equal(current.agent_id, 'managed-fixture');
        assert.equal(current.core_sock, path.join(scratch, 'core.sock'));
        assert.equal(current.default_lane, 'steer');
        const echo = loaded.extensions[0].tools.get('a2a_managed_echo').definition;
        const result = await echo.execute('echo', {}, undefined);
        assert.equal(result.isError, false);
        assert.deepEqual(JSON.parse(result.content[0].text), {
          agent: 'managed-fixture', socket: path.join(scratch, 'core.sock'),
        });
      } finally { await shutdown(loaded); }
    });
  }
}

test('managed and portable claim the same session in either activation order', async () => {
  const fixture = await configFixture(path.join(scratch, 'redis'));
  const portable = path.join(repo, 'packages/pi-a2a/extensions/a2a-shim-bridge.ts');
  try {
    for (const firstManaged of [true, false]) {
      resetEnv();
      const eventBus = createEventBus();
      let first;
      let second;
      try {
        if (firstManaged) Object.assign(process.env, { A2A_PI_SHIM_ENV: envFile, A2A_SHIM_BIN: shim });
        else process.env.A2A_CONFIG_REDIS_URL = fixture.address;
        first = await loadExtensions([firstManaged ? link : portable], scratch, eventBus);
        assert.deepEqual(first.errors, []);
        assert.ok(first.extensions[0].handlers.has('session_shutdown'));
        if (firstManaged) await connected(first);
        for (const payload of [undefined, null, [], {}, Object.freeze({ active: false, version: '' }),
          { get active() { throw new Error('getter must not run'); }, version: '' }]) {
          eventBus.emit('alloyium:pi-a2a:claim', payload);
        }
        if (firstManaged) process.env.A2A_CONFIG_REDIS_URL = fixture.address;
        else {
          delete process.env.A2A_CONFIG_REDIS_URL;
          Object.assign(process.env, { A2A_PI_SHIM_ENV: envFile, A2A_SHIM_BIN: shim });
        }
        second = await loadExtensions([firstManaged ? portable : link], scratch, eventBus);
        assert.deepEqual(second.errors, []);
        assert.equal(second.extensions[0].tools.size, 0);
        assert.equal(second.extensions[0].commands.size, 0);
        assert.equal(second.extensions[0].handlers.size, 0);
        await shutdown(first); first = undefined;
        await shutdown(second); second = undefined;
        resetEnv();
        Object.assign(process.env, { A2A_PI_SHIM_ENV: envFile, A2A_SHIM_BIN: shim });
        first = await loadExtensions([link], scratch, eventBus);
        assert.deepEqual(first.errors, []);
        await connected(first);
      } finally { await shutdown(first); await shutdown(second); }
    }
  } finally { await fixture.close(); }
});

test('explicit invalid Redis bootstrap fails closed without legacy fallback', async () => {
  resetEnv();
  Object.assign(process.env, { A2A_CONFIG_REDIS_URL: 'invalid-bootstrap', A2A_PI_ENABLE: '1',
    A2A_PI_SHIM_ENV: envFile, A2A_SHIM_BIN: shim });
  const loaded = await loadExtensions([link], scratch);
  try {
    assert.deepEqual(loaded.errors, []);
    assert.equal(loaded.extensions[0].tools.size, 0);
    assert.equal(loaded.extensions[0].handlers.size, 0);
  } finally { await shutdown(loaded); }
});

test.after(() => {
  for (const key of Object.keys(process.env)) if (!(key in previousEnv)) delete process.env[key];
  Object.assign(process.env, previousEnv);
  fs.rmSync(scratch, { recursive: true, force: true });
});
