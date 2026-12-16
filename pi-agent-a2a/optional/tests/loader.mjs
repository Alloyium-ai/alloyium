// Verify the actual loader used by the locked Pi runtime, with no credentials.
import assert from 'node:assert/strict';
import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';

const scratch=mkdtempSync(join(tmpdir(), 'alloyium-loader-'));
try {
  for (const key of Object.keys(process.env)) {
    if (/^(A2A_|MEDIA_|PI_)/.test(key)) delete process.env[key];
  }
  process.env.HOME = scratch;
  process.env.PI_ASSISTANT_MODE='enforced';
  process.env.MEDIA_WORKSPACE_ROOT=join(scratch, 'artifacts');
  const {loadExtensions}=await import('../../node_modules/@earendil-works/pi-coding-agent/dist/core/extensions/loader.js');
  const root=fileURLToPath(new URL('../../', import.meta.url));
  const paths=['extensions/a2a-shim-bridge.ts', 'optional/subagent/index.ts',
    'optional/adaptive-compaction.ts', 'optional/media-workflows/index.ts'];
  const {extensions,errors}=await loadExtensions(paths,root);
  assert.deepEqual(errors, []);
  assert.equal(extensions.length, paths.length);
  const names=extensions.flatMap(e=>[...e.tools.keys()]);
  assert.deepEqual(names.sort(), ['media_asset_generate','media_capabilities','media_presentation_build',
    'media_workflow_cancel','media_workflow_resume','media_workflow_status',
    'subagent','subagent_cancel','subagent_status','subagent_wait']);
  assert.ok(extensions[2].handlers.size > 0, 'compaction hooks are missing');
  console.log('Pi loaded all four extensions together with the bridge dormant.');
} finally {
  rmSync(scratch,{recursive:true,force:true});
}
