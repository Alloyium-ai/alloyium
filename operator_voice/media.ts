import { bearer, boundedFetch } from './http.ts'
import { VoiceError, type VoicePolicy, type PolicyReader } from './policy.ts'
import { VoiceConversation } from './conversation.ts'
import { VoiceStore } from './store.ts'

export interface MediaSocket { send(value: string | Uint8Array): unknown; close(code?: number): void }

/** Segment mono signed little-endian PCM in linear time, with explicit memory bounds. */
export class SpeechSegments {
  private chunks: Uint8Array[] = []
  private bytes = 0
  private speech = 0
  private silence = 0
  constructor(public policy: VoicePolicy['media']) {}
  push(frame: Uint8Array): { started: boolean; segment: Uint8Array | null } {
    if (frame.length % 2 || frame.length > this.policy.maxAudioBytes) throw new VoiceError('voice_audio_frame_invalid')
    const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength)
    let energy = 0
    for (let i = 0; i < frame.length; i += 2) energy += view.getInt16(i, true) ** 2
    const spoken = frame.length > 0 && Math.sqrt(energy / (frame.length / 2)) >= this.policy.rmsThreshold
    const started = spoken && this.speech === 0
    if (spoken || this.speech > 0) {
      if (this.bytes + frame.length > this.policy.maxAudioBytes) { this.reset(); throw new VoiceError('voice_audio_budget') }
      this.chunks.push(frame.slice()); this.bytes += frame.length
      if (spoken) { this.speech += frame.length; this.silence = 0 } else this.silence += frame.length
    }
    const ms = (bytes: number) => bytes * 1000 / (this.policy.sampleRate * 2)
    if (ms(this.bytes) < this.policy.maxSegmentMs && ms(this.silence) < this.policy.silenceMs) return { started, segment: null }
    const result = ms(this.speech) >= this.policy.minSpeechMs ? new Uint8Array(Buffer.concat(this.chunks)) : null
    this.reset()
    return { started, segment: result }
  }
  reset(): void { this.chunks = []; this.bytes = this.speech = this.silence = 0 }
}

/** The same bounded client contract serves the existing faster-whisper and Piper endpoints. */
export class VoiceSpeech {
  constructor(readonly read: PolicyReader, readonly fetcher: typeof fetch = fetch) {}
  async transcribe(audio: Uint8Array, signal: AbortSignal): Promise<string> {
    const policy = await this.read()
    const result = await boundedFetch(policy.voice.sttUrl, { method: 'POST', headers: { ...await bearer(policy.voice.sttTokenFile), 'x-audio-sample-rate': String(policy.media.sampleRate) }, body: audio, signal }, policy.voice.timeoutMs, policy.context.maxResultBytes, this.fetcher)
    const text = JSON.parse(new TextDecoder().decode(result.body)).text
    if (typeof text !== 'string' || Buffer.byteLength(text) > policy.limits.maxTextBytes) throw new VoiceError('voice_transcript_invalid')
    return text.trim()
  }
  async synthesize(text: string, signal: AbortSignal): Promise<Uint8Array> {
    const policy = await this.read()
    const result = await boundedFetch(policy.voice.ttsUrl, { method: 'POST', headers: { ...await bearer(policy.voice.ttsTokenFile), 'Content-Type': 'application/json' }, body: JSON.stringify({ text, voice: policy.voice.voice, sample_rate: policy.media.sampleRate }), signal }, policy.voice.timeoutMs, policy.media.maxSpeechBytes, this.fetcher)
    if (result.body.length % 2) throw new VoiceError('voice_tts_format_invalid')
    return result.body
  }
}

export class VoiceMedia {
  private queue: Uint8Array[] = []
  private processing = false
  private controller: AbortController | null = null
  private paused = false
  private closed = false
  private expiry: ReturnType<typeof setTimeout> | null = null
  private flowWaiters=new Set<()=>void>()
  readonly segments: SpeechSegments
  constructor(readonly channel: string, readonly socket: MediaSocket, readonly store: VoiceStore, readonly read: PolicyReader, readonly conversation: VoiceConversation, readonly speech: VoiceSpeech, policy: VoicePolicy, readonly now = Date.now) { this.segments = new SpeechSegments(policy.media) }
  control(document: any): void {
    if (document.event === 'MEDIA_XOFF') this.paused = true
    if (document.event === 'MEDIA_XON') {this.paused = false;for(const wake of this.flowWaiters)wake()}
  }
  async audio(frame: Uint8Array): Promise<void> {
    if (this.closed) return
    try { this.store.authenticated(this.channel, this.now()) } catch { return }
    const event = this.segments.push(frame)
    if (event.started) this.interrupt()
    if (!event.segment) return
    if (this.queue.length >= this.segments.policy.maxQueuedTurns) { this.store.audit('speech_queue_full', this.channel, this.now()); return this.say(this.segments.policy.queueFullPrompt) }
    this.queue.push(event.segment)
    void this.drain()
  }
  interrupt(): void {
    this.controller?.abort()
    this.conversation.interrupt(this.channel)
    this.socket.send(JSON.stringify({ command: 'FLUSH_MEDIA' }))
  }
  authorize(): void {
    if (this.expiry) clearTimeout(this.expiry)
    const authority = this.store.authenticated(this.channel,this.now())
    this.expiry = setTimeout(() => this.interrupt(),authority.authenticated_until-this.now())
  }
  async say(text: string, privateSpeech = false): Promise<void> {
    this.controller?.abort()
    const controller = new AbortController()
    this.controller = controller
    try { await this.play(text, controller.signal, privateSpeech) } catch { this.socket.send(JSON.stringify({command:'FLUSH_MEDIA'})) }
  }
  close(): void { if(this.closed)return; this.closed = true; if(this.expiry)clearTimeout(this.expiry); this.controller?.abort(); this.queue = []; this.conversation.end(this.channel); this.socket.close() }
  private async drain(): Promise<void> {
    if (this.processing || this.closed) return
    this.processing = true
    try {
      while (this.queue.length && !this.closed) {
        const audio = this.queue.shift()!
        const controller = new AbortController(); this.controller = controller
        try {
          this.store.authenticated(this.channel, this.now())
          const text = await this.speech.transcribe(audio, controller.signal)
          if (!text || controller.signal.aborted) continue
          const result = await this.conversation.turn(this.channel, text)
          this.store.authenticated(this.channel, this.now())
          if (!controller.signal.aborted) await this.play(result, controller.signal, true)
        } catch { this.socket.send(JSON.stringify({command:'FLUSH_MEDIA'})); if (!controller.signal.aborted) this.store.audit('voice_turn_unavailable', this.channel, this.now()) }
      }
    } finally { this.processing = false }
  }
  private async play(text: string, signal: AbortSignal, privateSpeech: boolean): Promise<void> {
    const policy = await this.read()
    const audio = await this.speech.synthesize(text, signal)
    signal.throwIfAborted()
    this.socket.send(JSON.stringify({ command: 'START_MEDIA_BUFFERING' }))
    const deadline = this.now() + policy.voice.timeoutMs
    for (let offset = 0; offset < audio.length; offset += policy.media.frameBytes) {
      if (privateSpeech) this.store.authenticated(this.channel,this.now())
      while (this.paused) {
        signal.throwIfAborted()
        if (this.now() >= deadline) throw new VoiceError('voice_media_flow_timeout')
        await this.waitForFlow(signal,deadline)
      }
      signal.throwIfAborted()
      this.socket.send(audio.subarray(offset, offset + policy.media.frameBytes))
      await Bun.sleep(0)
    }
    this.socket.send(JSON.stringify({ command: 'STOP_MEDIA_BUFFERING', correlation_id: crypto.randomUUID() }))
  }
  private waitForFlow(signal:AbortSignal,deadline:number):Promise<void>{
    return new Promise((resolve,reject)=>{
      const finish=(error?:Error)=>{clearTimeout(timer);this.flowWaiters.delete(wake);signal.removeEventListener('abort',abort);error?reject(error):resolve()}
      const wake=()=>finish();const abort=()=>finish(new VoiceError('voice_turn_interrupted'))
      const timer=setTimeout(()=>finish(new VoiceError('voice_media_flow_timeout')),Math.max(0,deadline-this.now()))
      this.flowWaiters.add(wake);signal.addEventListener('abort',abort,{once:true})
      if(signal.aborted)abort();else if(!this.paused)wake()
    })
  }
}
