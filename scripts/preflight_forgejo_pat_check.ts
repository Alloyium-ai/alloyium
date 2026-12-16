#!/usr/bin/env bun
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { join, relative } from 'node:path'

type Finding = {
  file: string
  line: number
  kind: 'literal'
}

const TARGET_KEY = 'FORGEJO_CODEX_GW_PUSH_PAT'
const SKIP_DIRS = new Set([
  '.cache',
  '.git',
  'a2a',
  'build',
  'coverage',
  'data',
  'dist',
  'logs',
  'node_modules',
])

export function parseEnvAssignment(line: string): { key: string; value: string } | null {
  const m = line.match(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$/)
  if (!m) return null
  let value = m[2] ?? ''
  if (
    (value.startsWith('"') && value.endsWith('"')) ||
    (value.startsWith("'") && value.endsWith("'"))
  ) {
    value = value.slice(1, -1)
  }
  return { key: m[1], value: value.trim() }
}

export function isAllowedForgejoPatReference(value: string): boolean {
  const v = value.trim()
  if (!v) return true
  const lower = v.toLowerCase()
  if (['redacted', '<redacted>', 'changeme', 'change-me', 'replace-me', 'placeholder', 'unset'].includes(lower)) return true
  if ((v.startsWith('<') && v.endsWith('>')) || (v.startsWith('__') && v.endsWith('__'))) return true
  if (v.includes('$')) return true
  if (/^(?:@?file|path|cmd|exec|vault|ref|secret):/.test(lower)) return true
  if (/^(?:\/|\.\.?\/)[^\s]+$/.test(v)) return true
  return false
}

export function findLiteralForgejoPatAssignments(file: string, text: string): Finding[] {
  const findings: Finding[] = []
  const lines = text.split(/\r?\n/)
  lines.forEach((line, idx) => {
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith('#')) return
    const parsed = parseEnvAssignment(line)
    if (!parsed || parsed.key !== TARGET_KEY) return
    if (!isAllowedForgejoPatReference(parsed.value)) {
      findings.push({ file, line: idx + 1, kind: 'literal' })
    }
  })
  return findings
}

function shouldSkipFile(file: string): boolean {
  const basename = file.split('/').pop() ?? file
  if (basename === '.git') return true
  if (
    basename === '.env' ||
    (basename.startsWith('.env.') && basename !== '.env.example' && basename !== '.env.sample')
  ) return true
  if (basename.endsWith('.a2a.env') || basename.endsWith('.seed') || basename.endsWith('.nk')) return true
  if (basename.endsWith('.log') || basename.includes('.sqlite3')) return true
  return false
}

export function repoFiles(root = process.cwd()): string[] {
  const files: string[] = []

  function walk(dir: string): void {
    const entries = readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      if (entry.isSymbolicLink()) continue
      const fullPath = join(dir, entry.name)
      const relPath = relative(root, fullPath).split('\\').join('/')
      if (entry.isDirectory()) {
        if (SKIP_DIRS.has(entry.name)) continue
        walk(fullPath)
        continue
      }
      if (!entry.isFile() || shouldSkipFile(relPath)) continue
      files.push(relPath)
    }
  }

  walk(root)
  return files
}

function usage(): never {
  console.error('usage: preflight_forgejo_pat_check.ts [--repo | --allow-missing <file> ... | <file> ...]')
  process.exit(2)
}

export function main(argv: string[]): number {
  let allowMissing = false
  let files: string[] = []
  for (const arg of argv) {
    if (arg === '--repo') {
      files = repoFiles()
      continue
    }
    if (arg === '--allow-missing') {
      allowMissing = true
      continue
    }
    if (arg.startsWith('-')) usage()
    files.push(arg)
  }
  if (files.length === 0) usage()

  const findings: Finding[] = []
  let checked = 0
  for (const file of files) {
    if (!existsSync(file)) {
      if (allowMissing) continue
      console.log(`FAIL forgejo_pat_file_missing file=${file}`)
      findings.push({ file, line: 0, kind: 'literal' })
      continue
    }
    const text = readFileSync(file, 'utf8')
    if (!text.includes(TARGET_KEY)) continue
    checked++
    findings.push(...findLiteralForgejoPatAssignments(file, text))
  }

  if (findings.length === 0) {
    console.log(`PASS forgejo_pat_no_literal files_with_key=${checked}`)
    return 0
  }
  for (const finding of findings) {
    if (finding.line > 0) {
      console.log(`FAIL forgejo_pat_literal file=${finding.file} line=${finding.line}`)
    }
  }
  return 1
}

if (import.meta.main) {
  process.exit(main(Bun.argv.slice(2)))
}
