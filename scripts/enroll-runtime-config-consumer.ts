#!/usr/bin/env bun
import { FileProjectionConsumerStateStore } from '../src/runtime/runtime_config_consumer.ts'
import { randomUUID } from 'node:crypto'
import { mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises'
import { dirname } from 'node:path'

const REGISTRY_SCHEMA = 'alloyium.runtime-config.consumer-enrollment-registry.v1' as const

async function main(args: string[]): Promise<void> {
  const consumers = flags(args, '--consumer')
  if (consumers.length) {
    const stateRoot = requiredFlag(args, '--state-root')
    const anchorRoot = requiredFlag(args, '--anchor-root')
    const registryPath = requiredFlag(args, '--registry')
    const enrolled = await readRegistry(registryPath)
    for (const consumer of consumers) {
      if (!/^[A-Za-z0-9._-]+$/.test(consumer)) throw new Error('invalid_consumer')
      await enroll(
        `${stateRoot}/${consumer}/state.json`,
        `${stateRoot}/${consumer}/state.key`,
        `${anchorRoot}/${consumer}/anchor.json`,
        `${anchorRoot}/${consumer}/anchor.key`,
        !enrolled.has(consumer),
      )
      if (!enrolled.has(consumer)) {
        enrolled.add(consumer)
        await writeRegistry(registryPath, enrolled)
      }
    }
    process.stdout.write(`${JSON.stringify({ ok: true, enrolled: consumers.length })}\n`)
    return
  }
  await enroll(
    requiredFlag(args, '--state'),
    requiredFlag(args, '--state-key'),
    requiredFlag(args, '--anchor'),
    requiredFlag(args, '--anchor-key'),
    args.includes('--create'),
  )
  process.stdout.write(`${JSON.stringify({ ok: true, enrolled: 1 })}\n`)
}

async function enroll(statePath: string, stateKeyPath: string, anchorPath: string, anchorKeyPath: string, create: boolean): Promise<void> {
  const store = new FileProjectionConsumerStateStore(statePath, stateKeyPath, { anchorPath, anchorKeyPath, allowBootstrap: false })
  await store.enroll({ create })
}

async function readRegistry(path: string): Promise<Set<string>> {
  let raw: string
  try { raw = await readFile(path, 'utf8') } catch (error: any) {
    if (error?.code === 'ENOENT') return new Set()
    throw error
  }
  let value: any
  try { value = JSON.parse(raw) } catch { throw new Error('runtime_config_consumer_enrollment_registry_invalid') }
  if (value?.schema !== REGISTRY_SCHEMA || !Array.isArray(value.consumers)
    || value.consumers.some((consumer: unknown) => typeof consumer !== 'string' || !/^[A-Za-z0-9._-]+$/.test(consumer))) {
    throw new Error('runtime_config_consumer_enrollment_registry_invalid')
  }
  return new Set(value.consumers)
}

async function writeRegistry(path: string, consumers: Set<string>): Promise<void> {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 })
  const temporary = `${path}.${process.pid}.${randomUUID()}.tmp`
  try {
    await writeFile(temporary, `${JSON.stringify({ schema: REGISTRY_SCHEMA, consumers: [...consumers].sort() })}\n`, { mode: 0o600 })
    await rename(temporary, path)
  } finally {
    await unlink(temporary).catch(() => {})
  }
}

function flags(args: string[], name: string): string[] {
  return args.flatMap((value, index) => value === name ? [args[index + 1]?.trim() ?? ''] : []).filter(Boolean)
}

function requiredFlag(args: string[], name: string): string {
  const index = args.indexOf(name)
  const value = index >= 0 ? args[index + 1]?.trim() : undefined
  if (!value || value.startsWith('--')) throw new Error(`missing_${name.slice(2).replace(/-/g, '_')}`)
  return value
}

if (import.meta.main) {
  main(process.argv.slice(2)).catch((error) => {
    console.error(error instanceof Error ? error.message : String(error))
    process.exit(1)
  })
}
