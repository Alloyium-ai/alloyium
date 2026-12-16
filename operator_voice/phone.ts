import { createHash,randomUUID, timingSafeEqual } from 'node:crypto'
import { VoiceAuthentication } from './auth.ts'
import { VoiceConversation } from './conversation.ts'
import { boundedFetch } from './http.ts'
import { VoiceMedia, VoiceSpeech, type MediaSocket } from './media.ts'
import { operatorPolicy, privateText,privateBasicDigest, VoiceError, type PolicyReader,type PrivateIdentityDigest } from './policy.ts'
import { VoiceStore } from './store.ts'

type Call = { operator: string; bridge: string; media: string; pin: string; callback: string | null; socket: VoiceMedia | null; started: number }

/** Control only the dedicated application and its configured route and resource prefix. */
export class VoicePhone {
  private calls = new Map<string, Call>()
  private mediaCalls = new Map<string, string>()
  private events: WebSocket | null = null
  private stopped = false
  private eventChain: Promise<void> = Promise.resolve()
  private mediaIdentity:PrivateIdentityDigest|null=null
  constructor(readonly store: VoiceStore, readonly read: PolicyReader, readonly auth: VoiceAuthentication, readonly conversation: VoiceConversation, readonly speech: VoiceSpeech, readonly fetcher: typeof fetch = fetch, readonly now = Date.now) {}
  connected(): boolean { return this.events?.readyState === WebSocket.OPEN }

  private async headers(): Promise<Record<string, string>> {
    const policy = await this.read()
    return { Authorization: 'Basic ' + Buffer.from(await privateText(policy.ari.usernameFile) + ':' + await privateText(policy.ari.passwordFile)).toString('base64') }
  }
  private async rest(method: string, path: string, values: Record<string, string> = {}): Promise<any> {
    const policy = await this.read()
    const url = policy.ari.url.replace(/\/$/, '') + path + (Object.keys(values).length ? '?' + new URLSearchParams(values) : '')
    const result = await boundedFetch(url, { method, headers: await this.headers() }, policy.ari.timeoutMs, policy.context.maxResultBytes, this.fetcher)
    return result.body.length ? JSON.parse(new TextDecoder().decode(result.body)) : null
  }
  async present(channel: string): Promise<boolean> {
    const policy = await this.read()
    if (!channel.startsWith(policy.ari.channelPrefix + '-')) throw new VoiceError('voice_foreign_channel_denied')
    try {
      const own = await this.rest('GET', '/applications/' + encodeURIComponent(policy.ari.application))
      return Array.isArray(own.channel_ids) && own.channel_ids.includes(channel)
    } catch (error) { throw error }
  }
  async originate(channel: string, endpoint: string, operator: string, callback: string): Promise<void> {
    const policy = await this.read()
    const contact = policy.contacts.find(c => c.id === operatorPolicy(policy, operator).callbackContact)
    const record = this.store.getCallback(callback)
    if (!policy.callbacks.enabled || !contact || contact.endpoint !== endpoint || !record || record.operator !== operator || record.channel !== channel || record.state !== 'originating') throw new VoiceError('voice_callback_authority_missing')
    await this.rest('POST', '/channels/' + encodeURIComponent(channel), { endpoint, app: policy.ari.application, appArgs: operator + ',' + callback, timeout: String(policy.ari.callTimeoutSeconds) })
  }
  async run(initialReconnectMs:number): Promise<void> {
    if(!Number.isSafeInteger(initialReconnectMs)||initialReconnectMs<=0||initialReconnectMs>2_147_483_647)throw new VoiceError('voice_reconnect_budget_required')
    let retryMs=initialReconnectMs
    while (!this.stopped) {
      try {
        const policy=await this.read()
        retryMs=policy.ari.reconnectMs
        const url = new URL(policy.ari.url.replace(/\/$/, '') + '/events')
        url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
        url.searchParams.set('app', policy.ari.application)
        const headers=await this.headers()
        await new Promise<void>((resolve, reject) => {
          const socket = new WebSocket(url, { headers })
          this.events = socket
          socket.onmessage = event => {
            this.eventChain = this.eventChain.then(() => this.event(JSON.parse(String(event.data)))).catch(() => this.store.auditRepeated('ari_event_unavailable', policy.ari.application, this.now()))
          }
          socket.onclose = () => resolve()
          socket.onerror = () => reject(new VoiceError('voice_ari_disconnected'))
        })
      } catch { this.store.auditRepeated('ari_unavailable','configuration-or-transport',this.now()) }
      // A last verified backoff schedules a retry. It never permits a connection without a fresh policy.
      if (!this.stopped) await Bun.sleep(retryMs)
    }
  }
  stop(): void { this.stopped = true; this.events?.close(); for (const call of this.calls.values()) call.socket?.close() }
  async mediaAuthorized(header: string | null): Promise<boolean> {
    const policy = await this.read()
    try{
      this.mediaIdentity=await privateBasicDigest([policy.media.usernameFile,policy.media.passwordFile],this.mediaIdentity)
      return timingSafeEqual(createHash('sha256').update(header??'').digest(),this.mediaIdentity.digest)
    }catch{this.mediaIdentity=null;this.store.auditRepeated('media_identity_unavailable',policy.agentId,this.now());return false}
  }
  async attach(mediaId: string, socket: MediaSocket): Promise<VoiceMedia> {
    const channel = this.mediaCalls.get(mediaId)
    const call = channel ? this.calls.get(channel) : undefined
    if (!channel || !call || call.socket) throw new VoiceError('voice_media_channel_not_owned')
    const policy = await this.read()
    const media = new VoiceMedia(channel, socket, this.store, this.read, this.conversation, this.speech, policy, this.now)
    call.socket = media
    void media.say(policy.media.authPrompt)
    return media
  }
  async event(event: any): Promise<void> {
    const policy = await this.read()
    if (event.application !== policy.ari.application || typeof event.channel?.id !== 'string') return
    const channel = event.channel.id
    if (event.type === 'StasisStart' && this.mediaCalls.has(channel)) {
      const owner = this.calls.get(this.mediaCalls.get(channel)!)!
      await this.rest('POST', '/bridges/' + encodeURIComponent(owner.bridge) + '/addChannel', { channel })
      return
    }
    if (event.type === 'StasisStart' && !this.calls.has(channel)) {
      const operator = event.args?.[0]
      const callback = event.args?.[1] ?? null
      if(!policy.operators.some(row=>row.id===operator))return this.refuseOwned(channel,'operator_not_enrolled')
      const queued = callback ? this.store.getCallback(callback) : null
      const inbound = event.channel.dialplan?.context === policy.ari.context && event.channel.dialplan?.exten === policy.ari.extension && operator===policy.ari.operatorId
      if (!inbound && !(queued && queued.operator === operator && queued.channel === channel && ['originating','ringing'].includes(queued.state))) return this.refuseOwned(channel,'route_not_owned')
      if (this.calls.size >= policy.limits.maxConcurrentCalls) return this.refuseOwned(channel,'capacity_full')
      const call: Call = { operator, bridge: policy.ari.channelPrefix + '-bridge-' + randomUUID(), media: policy.ari.channelPrefix + '-media-' + randomUUID(), pin: '', callback, socket: null, started: this.now() }
      this.store.openCall(channel, operator)
      this.calls.set(channel, call); this.mediaCalls.set(call.media, channel)
      try {
        await this.rest('POST', '/channels/' + encodeURIComponent(channel) + '/answer')
        await this.rest('POST', '/bridges', { bridgeId: call.bridge, type: 'mixing' })
        await this.rest('POST', '/bridges/' + encodeURIComponent(call.bridge) + '/addChannel', { channel })
        await this.rest('POST', '/channels/externalMedia', { app: policy.ari.application, channelId: call.media, external_host: policy.ari.mediaClient, transport: 'websocket', encapsulation: 'none', connection_type: 'client', format: policy.media.format, transport_data: 'f(json)', direction: 'both' })
      } catch { await this.closeCall(channel) }
      return
    }
    const call = this.calls.get(channel)
    if (!call) return
    if (event.type === 'StasisEnd' || event.type === 'ChannelDestroyed') { await this.closeCall(channel); return }
    if (this.now() - call.started > policy.limits.maxCallMs) { await this.rest('DELETE', '/channels/' + encodeURIComponent(channel)); await this.closeCall(channel); return }
    if (event.type === 'ChannelDtmfReceived') {
      const digit = event.digit
      if (digit === '*') { call.pin = ''; return }
      if (/^[0-9]$/.test(digit) && call.pin.length < policy.media.maxPinDigits) { call.pin += digit; return }
      if (digit !== '#') return
      const pin = call.pin; call.pin = ''
      const authenticated = await this.auth.authenticate(channel, pin)
      if (authenticated) call.socket?.authorize()
      await call.socket?.say(authenticated ? policy.media.readyPrompt : policy.media.authFailure)
      if (authenticated && call.callback) {
        const pending=await this.conversation.callback(call.operator,call.callback)
        await call.socket?.say(pending.question,true)
      }
    }
  }
  private async refuseOwned(channel:string,reason:string):Promise<void>{
    const policy=await this.read()
    const application=await this.rest('GET','/applications/'+encodeURIComponent(policy.ari.application))
    if(application?.channel_ids?.includes(channel))await this.rest('DELETE','/channels/'+encodeURIComponent(channel))
    this.store.audit('call_refused',reason,this.now())
  }
  async refresh(): Promise<void> {
    const policy = await this.read()
    for(const [channel,call] of this.calls) {
      if(!policy.operators.some(row=>row.id===call.operator) || this.now()-call.started>=policy.limits.maxCallMs) {
        await this.rest('DELETE','/channels/'+encodeURIComponent(channel)); await this.closeCall(channel)
      } else if(call.socket) call.socket.segments.policy=policy.media
    }
  }
  private async closeCall(channel: string): Promise<void> {
    const call = this.calls.get(channel)
    if (!call) return
    call.socket?.close(); this.store.endCall(channel)
    this.calls.delete(channel); this.mediaCalls.delete(call.media)
    for (const path of ['/channels/' + encodeURIComponent(call.media), '/bridges/' + encodeURIComponent(call.bridge)]) {
      try { await this.rest('DELETE', path) } catch { this.store.audit('own_resource_cleanup_pending', channel, this.now()) }
    }
  }
}
