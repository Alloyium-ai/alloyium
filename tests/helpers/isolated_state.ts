// Preloaded for every `bun test` run by bunfig.toml ([test] preload). Ticket 13331.
// A test run must never write under the real ~/.local/state/alloyium: before this guard, test cores
// created 217 fixture inbox directories there on nodeb. Every core, inbox function and child process
// of the run now resolves its state below one private temporary directory, removed at exit.
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const root = mkdtempSync(join(tmpdir(), 'alloyium-test-state-'))
process.env.ALLOYIUM_TEST_STATE_ROOT = root
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.A2A_CORE_INBOX_ROOT = join(root, 'inboxes')
process.on('exit', () => rmSync(root, { recursive: true, force: true }))
