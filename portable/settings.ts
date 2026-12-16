// Shared defaults for the launcher, sweeper and runtime configuration clients.
export const busNamespace = 'alloyium:a2a:'
export const mounts = '/run/secrets/a2a'
export const integrationRecord = 'integrations.v1'
export const skillSettings = {
  threshold: 'a2a.skills.similar_threshold',
  bodyBytes: 'a2a.skills.max_body_bytes',
  reasonLimit: 'a2a.skills.reason_max_chars',
} as const
