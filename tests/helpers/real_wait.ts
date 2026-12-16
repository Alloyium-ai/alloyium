import settings from '../fixtures/real-wait.json'

if (!settings || typeof settings !== 'object' || !settings.bounds || typeof settings.bounds !== 'object') {
  throw new Error('fixture_real_wait_invalid')
}
const bounds = settings.bounds
for (const key of ['turn_ms', 'max_turns'] as const) {
  if (!Number.isSafeInteger(settings[key]) || !Number.isSafeInteger(bounds[key])
    || settings[key] < 1 || settings[key] > bounds[key]) throw new Error('fixture_real_wait_invalid')
}
if (!Number.isSafeInteger(bounds.max_wait_ms) || bounds.max_wait_ms < 1
  || !Number.isSafeInteger(settings.turn_ms * settings.max_turns)
  || settings.turn_ms * settings.max_turns > bounds.max_wait_ms) throw new Error('fixture_real_wait_invalid')
const sleeper = new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT))
export async function realTurn(): Promise<void> {
  // Bun freezes promise timers too. Yield for I/O, then use a kernel wait to avoid hot polling.
  await new Promise<void>(resolve => setImmediate(resolve))
  Atomics.wait(sleeper, 0, 0, settings.turn_ms)
}
export async function realUntil(check: () => boolean, code: string, advance = () => {}): Promise<void> {
  for (let turn = 0; turn < settings.max_turns; turn++) {
    if (check()) return
    await realTurn()
    if (!check()) advance()
  }
  if (!check()) throw new Error(code)
}
