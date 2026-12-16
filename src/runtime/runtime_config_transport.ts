// This key is the deployment-wide transport protocol, not an operational default.
export const RUNTIME_CONFIG_TRANSPORT_KEY = 'runtime-config.transport'
export type ConfigurationTransportSettings = { readTimeoutMs: number; bounds: { readTimeoutMs: number } }

/** Validate operator-supplied connection deadlines, including JS timer representation. */
export function parseConfigurationTransportSettings(value: unknown): ConfigurationTransportSettings {
  const input = value as ConfigurationTransportSettings | undefined
  const timeout = input?.readTimeoutMs
  const maximum = input?.bounds?.readTimeoutMs
  // Signed 32-bit milliseconds are a JavaScript timer invariant.
  if (!Number.isSafeInteger(timeout) || !Number.isSafeInteger(maximum) || timeout! <= 0
    || maximum! <= 0 || timeout! > maximum! || maximum! > 2_147_483_647) {
    throw new Error('runtime_config_transport_invalid')
  }
  return { readTimeoutMs: timeout!, bounds: { readTimeoutMs: maximum! } }
}

/** Validate connection bootstrap metadata and return a copy with only those fields removed. */
export function parseConfigurationTransportRedisUrl(address: URL): { url: URL; settings: ConfigurationTransportSettings } {
  const url = new URL(address)
  if (url.protocol !== 'redis:' && url.protocol !== 'rediss:') throw new Error('runtime_config_transport_invalid')
  // These names and one value per field are connection-bootstrap protocol invariants.
  const timeoutValues = url.searchParams.getAll('configReadTimeoutMs')
  const maximumValues = url.searchParams.getAll('configReadTimeoutMaxMs')
  if (timeoutValues.length !== 1 || maximumValues.length !== 1) throw new Error('runtime_config_transport_invalid')
  const settings = parseConfigurationTransportSettings({
    readTimeoutMs: Number(timeoutValues[0]),
    bounds: { readTimeoutMs: Number(maximumValues[0]) },
  })
  url.searchParams.delete('configReadTimeoutMs')
  url.searchParams.delete('configReadTimeoutMaxMs')
  return { url, settings }
}
