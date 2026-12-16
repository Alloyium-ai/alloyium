import {z} from 'zod'

export const VOICE_POLICY_KEY='operator.voice' // Registered configuration document ABI.

const id = z.string().regex(/^[a-z0-9][a-z0-9-]{0,63}$/)
const path = z.string().startsWith('/').refine(value=>value!=='/'&&!value.split('/').some(part=>part==='..'||part==='.'))
const positive = z.number().int().positive().safe()
const seconds=positive.max(Math.floor(Number.MAX_SAFE_INTEGER/1000))
const endpoint = z.url().refine(value => {
  const url = new URL(value)
  return ['http:', 'https:'].includes(url.protocol) && !url.username && !url.password && !url.search && !url.hash
})
const window = z.object({ day: z.number().int().min(0).max(6), start: z.number().int().min(0).max(1439), end: z.number().int().min(1).max(1440) }).strict().refine(row => row.start < row.end)

/** All mutable authority and resource settings come from the signed configuration plane. */
export const voicePolicySchema = z.object({
  schema: z.literal('alloyium.operator-voice.v1'), environment: z.literal('dev'), agentId: id, hostId: id,
  storage: z.object({ backupDirectory:path, backupIntervalMs:positive, backupRetentionCount:positive, busyTimeoutMs:positive,
    retention:z.object({auditSeconds:seconds,receiptSeconds:seconds,requestSeconds:seconds,closedCallSeconds:seconds,callbackSeconds:seconds}).strict() }).strict(),
  listen: z.object({ host: z.string().min(1), port: positive.max(65535), certificateFile: path.nullable(), keyFile: path.nullable() }).strict(),
  ari: z.object({ url: endpoint, usernameFile: path, passwordFile: path, application: id, mediaClient: id, channelPrefix: id, context: id, extension: z.string().regex(/^[a-zA-Z0-9-]+$/), operatorId:id, timeoutMs: positive, reconnectMs: positive, callTimeoutSeconds: positive }).strict(),
  media: z.object({ usernameFile: path, passwordFile: path, format: z.literal('slin16'), sampleRate: z.literal(16000), frameBytes: positive.refine(n => n % 2 === 0), rmsThreshold: positive, minSpeechMs: positive, silenceMs: positive, maxSegmentMs: positive, maxQueuedTurns: positive, maxAudioBytes: positive, maxSpeechBytes: positive, maxPinDigits: positive.max(64), authPrompt: z.string().min(1), authFailure: z.string().min(1), readyPrompt: z.string().min(1), unavailablePrompt: z.string().min(1), queueFullPrompt: z.string().min(1) }).strict(),
  voice: z.object({ sttUrl: endpoint, ttsUrl: endpoint, modelUrl: endpoint, sttTokenFile: path.nullable(), ttsTokenFile: path.nullable(), modelTokenFile: path, model: z.string().min(1), voice: z.string().min(1), systemPrompt: z.string().min(1), maxHistoryTurns: positive, maxTokens: positive, temperature: z.number().finite().min(0).max(2), timeoutMs: positive, maxToolRounds: positive, maxToolCalls: positive }).strict(),
  context: z.object({ taskboardUrl: endpoint, taskboardTokenFile: path, brainUrl: endpoint, brainTokenFile: path, brainSource: id, brainEnvironments:z.array(z.enum(['dev','shared'])).min(1), timeoutMs: positive, maxResultBytes: positive, maxResults: positive.max(50) }).strict(),
  limits: z.object({ authTtlMs: positive, authWindowMs: positive, authMaxAttempts: positive, authLockMs: positive, maxCallMs: positive, pollMs: positive, maxPendingCallbacks: positive, maxPendingRequests:positive, requestStaleMs:positive,eventClockSkewMs:positive, maxDailyCallbacks: positive, maxCallbackAttempts: positive, callbackRetryMs: positive, callbackLeaseMs: positive, peerMessageMaxBytes: positive, maxTextBytes: positive, maxConcurrentCalls: positive }).strict(),
  callbacks: z.object({ enabled: z.boolean(), timezone: z.string().refine(value => { try { new Intl.DateTimeFormat('en', { timeZone: value }); return true } catch { return false } }), windows: z.array(window), expiresMs: positive }).strict(),
  operators: z.array(z.object({ id, pinHashFile: path, allowedPeers: z.array(id), allowedProjects: z.array(positive), callbackContact: id.nullable() }).strict()).min(1),
  contacts: z.array(z.object({ id, endpoint: z.string().regex(/^PJSIP\/[A-Za-z0-9+@._/-]+$/) }).strict()),
  peers: z.array(z.object({ id, mode: z.enum(['codex-session', 'request']), features: z.array(z.string().min(1)).min(1), sandbox: z.enum(['read-only', 'workspace-write', 'danger-full-access']), approvalPolicy: z.enum(['never', 'on-request', 'untrusted']) }).strict()),
  bus: z.object({ natsUrl: z.url(), redisUrl: z.url(), credsPath: path, signingKeyPath: path, stream: z.string().regex(/^[A-Za-z0-9_-]+$/), prefix: z.string().regex(/^(claude|alloyium)\.a2a(?:\.[a-z0-9-]+)?\.$/), controlSubject: z.string().min(1), topicsKeyPrefix: z.string().min(1), secretKeyPrefix: z.string().min(1), pubkeyKeyPrefix: z.string().min(1), directEncCapKeyPrefix: z.string().min(1), peerProtocolKeyPrefix: z.string().min(1), presenceKeyPrefix: z.string().min(1), keyCacheTtlS: positive, maxSendBytes: positive, ratePerMin: positive, ratePerPeerPerMin: positive, pubTimeoutMs: positive, presenceTtlS: positive, directEncCapTtlS: positive, heartbeatMs: positive, dedupLru: positive, inboxMinIntervalMs: positive, inboxQueueMax: positive, inboxInjectQueueMax: positive, inboxInjectRetryBaseMs: positive, inboxInjectRetryMaxMs: positive, inboxInjectMaxAttempts: positive, inboxMaxAckPending: positive, inboxAckWaitMs: positive, streamMaxAgeH: positive, streamMaxMsgSize: positive, streamMaxBytes: positive, maxMsgsPerSubject: positive, inboxDbPath: path }).strict(),
}).strict().superRefine((value, ctx) => {
  const unique = (rows: { id: string }[]) => new Set(rows.map(row => row.id)).size === rows.length
  if (![value.operators, value.contacts, value.peers].every(unique)) ctx.addIssue({ code: 'custom', message: 'voice_duplicate_identity' })
  for (const operator of value.operators) {
    if (operator.callbackContact && !value.contacts.some(c => c.id === operator.callbackContact)) ctx.addIssue({ code: 'custom', message: 'voice_contact_not_enrolled' })
    if (operator.allowedPeers.some(peer => !value.peers.some(p => p.id === peer))) ctx.addIssue({ code: 'custom', message: 'voice_peer_not_enrolled' })
  }
  if(!value.operators.some(row=>row.id===value.ari.operatorId))ctx.addIssue({code:'custom',message:'voice_route_operator_not_enrolled'})
  if (!!value.listen.certificateFile !== !!value.listen.keyFile) ctx.addIssue({ code: 'custom', message: 'voice_tls_pair_required' })
  if(value.storage.retention.requestSeconds*1000<value.limits.requestStaleMs||value.storage.retention.receiptSeconds<value.storage.retention.requestSeconds)ctx.addIssue({code:'custom',message:'voice_retention_window_invalid'})
  const checkTimers=(row:any):void=>{for(const [key,item] of Object.entries(row)){if(key.endsWith('Ms') && typeof item==='number' && item>2_147_483_647)ctx.addIssue({code:'custom',message:'voice_timer_out_of_range'});else if(item && typeof item==='object' && !Array.isArray(item))checkTimers(item)}}
  checkTimers(value)
})

export type VoicePolicy = z.infer<typeof voicePolicySchema>
