/**
 * The durable JetStream pull consumer of the Forgejo event consumer.
 *
 * One durable name per environment. Explicit ack: a message is acked only after its intake write,
 * so a failed write is delivered again. Deliver policy `new`: the consumer starts at the stream end
 * when it is created, and its stored position covers every later downtime. The filter subjects are
 * the trigger event types (four PR actions and `review.approved`), so the consumer reads no other
 * event.
 *
 * Identity fields (ack policy, deliver policy, filter subjects, pull mode) of an existing consumer
 * must match: a mismatch stops the process and nothing is rewritten. The tunables (ack wait,
 * maximum deliveries, maximum ack pending) are updated in place when the settings change them.
 *
 * The isolated verdict consumption uses the same plan and identity rule on its own
 * durable name and its own filter subjects (`verdictFilterSubjects`); the review consumer's
 * identity is never rewritten by it.
 */
import { AckPolicy, DeliverPolicy, nanos, type ConsumerConfig, type ConsumerInfo, type ConsumerUpdateConfig } from 'nats'
import { subjectTail, TRIGGER_EVENT_TYPES, VERDICT_EVENT_TYPES } from './forgejo_review_trigger.ts'
import type { ConsumerSettings } from './forgejo_event_consumer_config.ts'

/** Milliseconds in one second: a unit conversion. */
const MS_PER_SECOND = 1_000
/** NATS JetStream API error code of "consumer not found" (protocol value). */
const CONSUMER_NOT_FOUND = 10_014
/** HTTP-style status the nats.js client reports for a missing consumer (protocol value). */
const NOT_FOUND_STATUS = '404'

/** The JetStream consumer API calls this module uses (nats.js `jsm.consumers`). */
export type ConsumerApi = {
  info(stream: string, durable: string): Promise<ConsumerInfo>
  add(stream: string, config: Partial<ConsumerConfig>): Promise<ConsumerInfo>
  update(stream: string, durable: string, config: Partial<ConsumerUpdateConfig>): Promise<ConsumerInfo>
}

/** An existing consumer of this name was created with a different identity. */
export class ConsumerIdentityConflict extends Error {
  constructor(readonly fields: string[]) {
    super(`durable consumer identity differs: ${fields.join(', ')}`)
    this.name = 'ConsumerIdentityConflict'
  }
}

/** The filter subjects of one set of event types under a subject prefix. */
export function filterSubjectsOf(eventTypes: readonly string[], subjectPrefix: string): string[] {
  return eventTypes.map((eventType) => `${subjectPrefix}.*.*.pr.*.${subjectTail(eventType)}`)
}

/** The filter subjects of the trigger event types under a subject prefix. */
export function filterSubjects(subjectPrefix: string): string[] {
  return filterSubjectsOf(TRIGGER_EVENT_TYPES, subjectPrefix)
}

/**
 * The filter subjects of the isolated verdict consumption: the two submitted
 * verdict types on the same signed feed. The review consumer's own filter subjects are untouched.
 */
export function verdictFilterSubjects(subjectPrefix: string): string[] {
  return filterSubjectsOf(VERDICT_EVENT_TYPES, subjectPrefix)
}

/** One consumer plan override: the durable name and the event types of an isolated consumer. */
export type ConsumerPlanOptions = { durable?: string, eventTypes?: readonly string[] }

/** The consumer configuration the settings ask for. */
export function consumerPlan(settings: Pick<ConsumerSettings, 'nats' | 'consumer'>, opts: ConsumerPlanOptions = {}): Partial<ConsumerConfig> {
  return {
    durable_name: opts.durable ?? settings.nats.durable,
    ack_policy: AckPolicy.Explicit,
    deliver_policy: DeliverPolicy.New,
    filter_subjects: filterSubjectsOf(opts.eventTypes ?? TRIGGER_EVENT_TYPES, settings.nats.subjectPrefix),
    ...tunables(settings),
  }
}

function tunables(settings: Pick<ConsumerSettings, 'consumer'>): Partial<ConsumerUpdateConfig> {
  return {
    ack_wait: nanos(settings.consumer.ackWaitSeconds * MS_PER_SECOND),
    max_deliver: settings.consumer.maxDeliver,
    max_ack_pending: settings.consumer.maxAckPending,
  }
}

const sorted = (list: readonly string[] | undefined): string => JSON.stringify([...(list ?? [])].sort())

/** The identity fields where the existing consumer differs from the plan. */
export function identityMismatch(plan: Partial<ConsumerConfig>, found: Partial<ConsumerConfig>): string[] {
  const fields: string[] = []
  if (found.ack_policy !== plan.ack_policy) fields.push('ack_policy')
  if (found.deliver_policy !== plan.deliver_policy) fields.push('deliver_policy')
  const foundFilters = found.filter_subjects ?? (found.filter_subject ? [found.filter_subject] : [])
  if (sorted(foundFilters) !== sorted(plan.filter_subjects)) fields.push('filter_subjects')
  if (found.deliver_subject) fields.push('deliver_subject')
  return fields
}

/** The tunables to update on the existing consumer, or null when it already has them. */
export function tunableUpdate(settings: Pick<ConsumerSettings, 'consumer'>, found: Partial<ConsumerConfig>): Partial<ConsumerUpdateConfig> | null {
  const wanted = tunables(settings)
  const differs = (Object.keys(wanted) as Array<keyof ConsumerUpdateConfig>).some((key) => found[key] !== wanted[key])
  return differs ? wanted : null
}

function isNotFound(err: unknown): boolean {
  const e = err as { code?: unknown, api_error?: { err_code?: unknown } } | null
  return e?.code === NOT_FOUND_STATUS || e?.api_error?.err_code === CONSUMER_NOT_FOUND
}

/**
 * Create the durable consumer, or check and update the one that exists.
 *
 * Returns:
 *   `created`, `updated` or `ok`. Raises ConsumerIdentityConflict on an identity mismatch.
 */
export async function ensureConsumer(api: ConsumerApi, settings: Pick<ConsumerSettings, 'nats' | 'consumer'>, opts: ConsumerPlanOptions = {}): Promise<'created' | 'updated' | 'ok'> {
  const { stream } = settings.nats
  const durable = opts.durable ?? settings.nats.durable
  const plan = consumerPlan(settings, opts)
  let found: ConsumerInfo | null
  try {
    found = await api.info(stream, durable)
  } catch (err) {
    if (!isNotFound(err)) throw err
    found = null
  }
  if (found === null) {
    await api.add(stream, plan)
    return 'created'
  }
  const mismatch = identityMismatch(plan, found.config)
  if (mismatch.length) throw new ConsumerIdentityConflict(mismatch)
  const update = tunableUpdate(settings, found.config)
  if (update === null) return 'ok'
  await api.update(stream, durable, update)
  return 'updated'
}
