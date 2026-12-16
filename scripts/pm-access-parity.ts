import contract from '../config/pm-access-parity.dev.json'

export function pmParityProbes(): { klass: string; scope: string; expect: 'allow' | 'deny' }[] {
  return [
    ...['projects:create', 'project:1:read', 'project:1:task:create', 'project:1:epic:create',
      'task:1:read', 'task:1:update', 'task:1:comment', 'task:1:move', 'task:1:review-request',
      'task:1:dependency:create', 'task:1:dependencies:read', 'epic:1:update', 'epic:1:comment',
      'review-request:1:verdict'].map(verb => ({ klass: 'pm-taskboard', scope: `taskboard:${verb}`, expect: 'allow' as const })),
    ...[...contract.repo_owners, ...Object.keys(contract.owner_aliases)].flatMap(owner => [
      ...['read', 'branch:push:fix/pm-parity-canary', 'pr:create', 'pr:review'].map(verb => ({
        klass: 'pm-repository', scope: `forgejo:repo:${owner}/parity-canary:${verb}`, expect: 'allow' as const,
      })),
      { klass: 'pm-merge-gate', scope: `forgejo:repo:${owner}/parity-canary:pr:merge`, expect: 'deny' as const },
      ...contract.protected_branches.map(branch => ({ klass: 'pm-protected-branch', scope: `forgejo:repo:${owner}/parity-canary:branch:push:${branch}`, expect: 'deny' as const })),
      { klass: 'pm-admin', scope: `forgejo:repo:${owner}/parity-canary:admin`, expect: 'deny' as const },
    ]),
    ...contract.vault_read_paths.map(path => ({ klass: 'pm-vault', scope: `vault:path:${path.replace('*', 'parity-canary')}:read`, expect: 'allow' as const })),
    ...contract.denied_vault_paths.map(path => ({ klass: 'pm-vault-boundary', scope: `vault:path:${path}:read`, expect: 'deny' as const })),
    { klass: 'pm-outside-org', scope: 'forgejo:repo:outside-fleet/parity-canary:read', expect: 'deny' },
  ]
}
