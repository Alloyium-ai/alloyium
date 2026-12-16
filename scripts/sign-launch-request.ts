#!/usr/bin/env bun
import { readFile } from 'node:fs/promises'
import { createFileLaunchCreatorAssertion } from '../src/launch/launcher_creator_assertion.ts'

async function main(args: string[]): Promise<void> {
  const principalId = flag(args, '--principal') ?? process.env.A2A_AGENT_ID?.trim()
  const signingKeyPath = flag(args, '--signing-key') ?? process.env.A2A_SIGNING_KEY?.trim()
  if (!principalId) throw new Error('launch_creator_principal_required')
  if (!signingKeyPath) throw new Error('launch_creator_signing_key_required')
  const inputPath = flag(args, '--input')
  const raw = inputPath ? await readFile(inputPath, 'utf8') : await new Response(Bun.stdin.stream()).text()
  const payload = JSON.parse(raw) as Record<string, unknown>
  process.stdout.write(`${JSON.stringify(await signLaunchRequestPayload(payload, {
    principalId,
    signingKeyPath,
    maxAgeMs: configuredPositiveInteger(process.env.A2A_LAUNCH_CREATOR_ASSERTION_MAX_AGE_MS, 30_000),
  }))}\n`)
}

export async function signLaunchRequestPayload(
  payload: Record<string, unknown>,
  options: { principalId: string; signingKeyPath: string; maxAgeMs?: number },
): Promise<Record<string, unknown>> {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) throw new Error('launch_request_invalid')
  if (payload.created_by !== options.principalId) throw new Error('launch_creator_principal_mismatch')
  const assertion = await createFileLaunchCreatorAssertion(payload, {
    principalId: options.principalId,
    signingKeyPath: options.signingKeyPath,
    maxAgeMs: options.maxAgeMs,
  })
  if (!assertion) throw new Error('launch_creator_signing_failed')
  return { ...payload, creator_assertion: assertion }
}

function flag(args: string[], name: string): string | undefined {
  const index = args.indexOf(name)
  if (index < 0) return undefined
  const value = args[index + 1]?.trim()
  if (!value || value.startsWith('--')) throw new Error(`missing_${name.slice(2).replace(/-/g, '_')}`)
  return value
}

function configuredPositiveInteger(value: string | undefined, fallback: number): number {
  const selected = Number(value ?? fallback)
  return Number.isInteger(selected) && selected > 0 && selected <= 2_147_483_647 ? selected : fallback
}

if (import.meta.main) {
  main(process.argv.slice(2)).catch((error) => {
    console.error(error instanceof Error ? error.message : String(error))
    process.exit(1)
  })
}
