import { lstatSync, readdirSync, realpathSync } from 'node:fs'
import { isAbsolute, join, relative, resolve, sep } from 'node:path'

/** Last night is a calendar date in the source's configured timezone, not UTC midnight. */
export function previousNight(now: Date, timezone: string): string {
  const parts = new Intl.DateTimeFormat('en-US', { timeZone: timezone, year: 'numeric', month: '2-digit', day: '2-digit' }).formatToParts(now)
  const value = (key: string) => parts.find(part => part.type === key)!.value
  const date = new Date(`${value('year')}-${value('month')}-${value('day')}T12:00:00Z`)
  date.setUTCDate(date.getUTCDate() - 1)
  return date.toISOString().slice(0, 10)
}

/** Inspect only one allow-listed report directory; no recursive lake or artifact discovery exists. */
export function latestReport(root: string, directory: string, kind: 'latest_a_cycle' | 'latest_b_cycle',
  night: string, maxEntries: number): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(night)) throw new Error('invalid_night_selector')
  const day = new Date(night + 'T12:00:00Z')
  day.setUTCDate(day.getUTCDate() + 1)
  const utcDay = day.toISOString().slice(0, 10).replaceAll('-', '')
  const path = kind === 'latest_a_cycle' ? directory + '/' + night : directory
  if (!isAbsolute(root) || resolve(root) === sep || realpathSync(root) !== resolve(root)
    || isAbsolute(path) || path.split(/[\\/]/).includes('..')) throw new Error('unsafe_report_directory')
  const target = resolve(root, path)
  if (relative(root, target).startsWith('..')) throw new Error('unsafe_report_directory')
  let cursor = root
  for (const part of relative(root, target).split(sep)) {
    cursor = join(cursor, part)
    if (lstatSync(cursor).isSymbolicLink()) throw new Error('report_directory_symlink')
  }
  const entries = readdirSync(target)
  if (entries.length > maxEntries) throw new Error('directory_budget')
  const names = entries.filter(name => kind === 'latest_a_cycle'
    ? /^cycle-\d{8}T\d{6}Z\.json$/.test(name)
    : new RegExp('^nightly_research_' + utcDay + 'T\\d{6}Z\\.json$').test(name)).sort()
  const selected = names.at(-1)
  if (!selected) throw Object.assign(new Error('source_missing'), { code: 'ENOENT' })
  return path + '/' + selected
}
