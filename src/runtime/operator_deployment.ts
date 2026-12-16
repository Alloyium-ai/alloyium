// Shared transport and identity checks for local operator repair commands.
// The existing deployment contract owns the paired NATS/Redis endpoints and the namespace
// prefixes. A topology change is one change to that contract; no operator command repeats it.
import { deploymentContractRequired, resolveDeploymentContract, type DeploymentContract } from '../../deployment_contract.ts'

/** Return the endpoint without credentials, for the contract's endpoint identity check only. */
export function endpointIdentity(raw: string): string {
  const url = new URL(raw)
  url.username = ''
  url.password = ''
  return url.toString()
}

/**
 * Check that `env` is the managed bootstrap of `agentId` and that `redisUrl` is the Redis
 * endpoint the deployment contract pairs with its NATS endpoint for this host.
 *
 * @throws Error `operator_identity_mismatch`, `operator_managed_contract_required` or
 *   `operator_redis_url_required`; a contract refusal keeps its DeploymentContractError code.
 */
export function operatorDeploymentContract(env: Record<string, string | undefined>, redisUrl: string | undefined, agentId: string): DeploymentContract {
  if (!agentId || env.A2A_AGENT_ID !== agentId) throw new Error('operator_identity_mismatch')
  if (!deploymentContractRequired(env)) throw new Error('operator_managed_contract_required')
  if (!redisUrl) throw new Error('operator_redis_url_required')
  const contract = resolveDeploymentContract({ ...env, REDIS_URL: endpointIdentity(redisUrl) }, { required: true })
  if (!contract) throw new Error('operator_managed_contract_required')
  return contract
}
