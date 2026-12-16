import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync, existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

const home = mkdtempSync(join(tmpdir(), 'alloyium-pi-test-'));
after(() => rmSync(home, {recursive: true, force: true}));
process.env.PI_CODING_AGENT_DIR = home;
process.env.PI_SUBAGENT_PROMPT_DIR = join(home, 'handoff');
process.env.PI_SUBAGENT_WAIT_SLICE_SECONDS = '2';
process.env.A2A_PI_ENABLE = '1';
process.env.A2A_PI_SHIM_ENV = join(home, 'parent-only');
const extension = await import('../subagent/index.ts');
function harness() {
  const tools = new Map(), handlers = new Map(), messages = [];
  extension.default({
    registerTool(tool) { tools.set(tool.name, tool); },
    registerMessageRenderer() {},
    on(name, fn) { handlers.set(name, fn); },
    sendMessage(m) { messages.push(m); }
  });
  return {tools, handlers, messages};
}
test('a wait must be the only operation in its batch', () => {
  const wait = {name: 'subagent_wait', id: 'w'};
  const read = {name: 'read', id: 'r'};
  const check = (tool, batch) => extension.decideToolCallGuard({toolName: tool.name, toolCallId: tool.id, batch});
  assert.equal(check(wait, [wait]).action, 'allow');
  assert.equal(check(wait, undefined).action, 'block');
  assert.equal(check(read, [wait, read]).action, 'block');
  assert.equal(check(wait, [wait, read]).action, 'block');
  assert.equal(check(read, [read]).action, 'allow');
});
test('bounded waits yield without consuming the remaining job lifetime', () => {
  assert.deepEqual(extension.planWaitSlice(20), {sliceMs: 2000, expiryKind: 'slice_expired'});
  assert.deepEqual(extension.planWaitSlice(0), {sliceMs: 0, expiryKind: 'timed_out'});
  assert.equal(extension.normalizeWaitTimeoutSeconds(-1).ok, false);
  const fan = extension.createCompletionFanOut();
  let deliveries = 0;
  const cancel = fan.subscribe(() => assert.fail('cancelled listener'));
  fan.subscribe(() => deliveries++);
  cancel(); cancel(); fan.notify(); fan.notify();
  assert.equal(deliveries, 1);
  assert.equal(fan.listenerCount(), 0);
});
test('bounded recovery checks completion markers and preserves task context', () => {
  assert.equal(extension.reportMarkersSatisfied('unfinished', extension.resolveReportMarkers([])), false);
  assert.equal(extension.reportMarkersSatisfied('STATUS: done', extension.resolveReportMarkers(undefined)), true);
  assert.equal(extension.isIncompleteResult({results: [{incomplete: true}]}), true);
  assert.match(extension.buildContinuationPrompt('check dependencies', []), /check dependencies/);
});
test('a separate child reads a private prompt file and cannot inherit the parent bus identity', async () => {
  const {tools, handlers} = harness();
  assert.deepEqual([...tools.keys()].sort(), ['subagent','subagent_cancel','subagent_status','subagent_wait']);
  mkdirSync(join(home, 'agents'), {recursive:true});
  writeFileSync(join(home,'agents','helper.md'), '---\nname: helper\ndescription: Offline test agent\ntools: read\n---\nReview locally.');
  const program = join(home,'child.mjs');
  writeFileSync(program, `
    import assert from 'node:assert/strict';
    import {readFileSync,writeFileSync,statSync} from 'node:fs';
    const file = process.argv.at(-1).slice(1);
    assert.equal(process.argv.at(-1)[0], '@');
    assert.equal(statSync(file).mode & 0o077, 0);
    assert.ok(readFileSync(file,'utf8').includes('private fixture'));
    assert.ok(!process.argv.join(' ').includes('private fixture'));
    assert.ok(!Object.keys(process.env).some(key => key.startsWith('A2A_')));
    writeFileSync('prompt-path', file);
    console.log(JSON.stringify({type:'message_end',message:{role:'assistant',content:[{type:'text',text:'STATUS: done'}],stopReason:'stop'}}));
  `);
  const entry=process.argv[1];
  try {
    process.argv[1]=program;
    const ctx={cwd:home, hasUI:false};
    const out=await tools.get('subagent').execute('call', {agent:'helper', task:'private fixture', background:true}, undefined, undefined, ctx);
    assert.match(out.content[0].text, /STATUS: done/);
    assert.equal(existsSync(readFileSync(join(home,'prompt-path'),'utf8')), false);
    assert.equal((await tools.get('subagent_status').execute('id',{job:'unknown'})).isError, true);
  } finally {
    process.argv[1]=entry;
    await handlers.get('session_shutdown')();
  }
});
