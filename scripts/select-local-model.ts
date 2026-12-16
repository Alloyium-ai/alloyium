#!/usr/bin/env bun
// Resolves the local-model preference order to a single live endpoint and prints it as shell
// `export` lines, for the codex gateway entrypoint to eval before exec'ing the gateway.
//
// Kept to a thin main on purpose: every decision lives in local_model_routing.ts, which is pure
// and unit-tested. This file only does the three impure things - read the config file, probe the
// network, write to stdout - and maps failure onto a non-zero exit.
//
// Exit codes:
//   0  routing disabled (nothing printed, or the enable flag cleared when only the config file
//      switched it off) OR an endpoint was selected (exports printed)
//   3  routing enabled but no endpoint is reachable, or the config is unusable
//
// Diagnostics go to stderr so `eval "$(bun run scripts/select-local-model.ts)"` stays clean.
import { readFileSync } from 'node:fs'
import {
  createHttpLocalModelProbe,
  loadLocalModelRoutingConfig,
  localModelEndpointsForRequestedModel,
  localModelRoutingRequested,
  localModelSelectionEnv,
  resolveLocalModelRequest,
  selectLocalModelEndpoint,
} from '../src/codex/local_model_routing.ts'

function shellQuote(value: string): string {
  return `'${value.replace(/'/g, `'\\''`)}'`
}

function emitEnvironment(values: Record<string, string>): void {
  if (process.argv.includes('--json')) process.stdout.write(`${JSON.stringify(values)}\n`)
  else for (const [key, value] of Object.entries(values)) {
    const quoted = key === 'A2A_LOCAL_MODEL_ROUTING_ENABLED' && value === '0' ? '0' : shellQuote(value)
    process.stdout.write(`export ${key}=${quoted}\n`)
  }
}

async function main(): Promise<number> {
  let config
  try {
    config = loadLocalModelRoutingConfig(process.env, (p) => readFileSync(p, 'utf8'))
  } catch (e) {
    process.stderr.write(`select-local-model: ${e instanceof Error ? e.message : String(e)}\n`)
    return 3
  }
  if (!config) {
    process.stderr.write('select-local-model: local model routing disabled; leaving provider config untouched\n')
    // The `"enabled": false` file kill switch has to clear the env flag as well. The gateway
    // throws at import when the flag is set with no forwarded selection - that is its fail-closed
    // guard - so backing the feature out through the config file alone would crash-loop the
    // container instead of restoring the previous provider, which is what the switch documents.
    emitEnvironment(localModelRoutingRequested(process.env) ? { A2A_LOCAL_MODEL_ROUTING_ENABLED: '0' } : {})
    return 0
  }

  // ONE RESOLUTION RULE FOR EVERY PATH (#11659 review 3735 / comment 14998). An empty or
  // whitespace-only CODEX_GW_MODEL is a request for the ONE Codex default in
  // config/codex-model-defaults.json, exactly as the launcher resolves it; this selector CAN read
  // that default. The RESOLVED model is then matched against the configured local endpoints, so
  // default_model = qwen3.8-27b routes locally here (never to OpenAI) and a default no endpoint
  // serves (gpt-6-sol) leaves the provider config untouched with the local endpoints down.
  // `localModelEndpointsForRequestedModel` returns null for any non-matching model; returning
  // without printing leaves the resolved default to the gateway, which reads the same config.
  const requestedModel = resolveLocalModelRequest(process.env.CODEX_GW_MODEL)
  const endpoints = localModelEndpointsForRequestedModel(config, requestedModel)
  if (!endpoints) {
    process.stderr.write('select-local-model: requested model is not served by a local endpoint; leaving provider config untouched\n')
    // The gateway throws at import when the enable flag is set with no forwarded selection. Clearing
    // it here is what routes this model to the openai provider instead of crash-looping.
    emitEnvironment(localModelRoutingRequested(process.env) ? { A2A_LOCAL_MODEL_ROUTING_ENABLED: '0' } : {})
    return 0
  }

  let selection
  try {
    selection = await selectLocalModelEndpoint(
      { ...config, endpoints, source: `${config.source}:model=${endpoints[0]!.model}` },
      createHttpLocalModelProbe(),
    )
  } catch (e) {
    process.stderr.write(`select-local-model: ${e instanceof Error ? e.message : String(e)}\n`)
    return 3
  }

  for (const attempt of selection.attempts) {
    process.stderr.write(`select-local-model: probe ${attempt.id} ${attempt.baseUrl} -> ${attempt.ok ? 'live' : `down (${attempt.detail})`}\n`)
  }
  process.stderr.write(`select-local-model: selected ${selection.endpoint.id} (${selection.endpoint.model}) at ${selection.endpoint.baseUrl}\n`)

  const exported = {
    ...localModelSelectionEnv(selection.endpoint),
    // The gateway cross-checks these three against its own CODEX_GW_MODEL; pinning them to the
    // SELECTED model is what stops a stale OpenAI default from tripping the mismatch guard.
    CODEX_GW_MODEL: selection.endpoint.model,
    CODEX_GW_REQUESTED_MODEL: selection.endpoint.model,
    CODEX_GW_EFFECTIVE_MODEL: selection.endpoint.model,
  }
  emitEnvironment(exported)
  return 0
}

process.exit(await main())
