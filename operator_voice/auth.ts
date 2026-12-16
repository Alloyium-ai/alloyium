import { operatorPolicy, privateText, type PolicyReader } from './policy.ts'
import { VoiceStore } from './store.ts'

/** Authentication depends on the enrolled PIN hash, not the SIP caller identity. */
export class VoiceAuthentication {
  constructor(readonly store: VoiceStore, readonly read: PolicyReader, readonly now = Date.now, readonly verify = Bun.password.verify) {}
  async authenticate(channel: string, pin: string): Promise<boolean> {
    const policy = await this.read()
    const call = this.store.db.query('SELECT operator,closed FROM calls WHERE channel=?').get(channel) as { operator: string; closed: number } | null
    if (!call || call.closed || !this.store.consumeAuth(call.operator, this.now(), policy)) return false
    const operator = operatorPolicy(policy, call.operator)
    const hash = await privateText(operator.pinHashFile)
    if (!hash.startsWith('$argon2') || !/^[0-9]+$/.test(pin) || !(await this.verify(pin, hash))) return false
    const active = await this.read()
    if (operatorPolicy(active, operator.id).pinHashFile !== operator.pinHashFile || await privateText(operator.pinHashFile) !== hash) return false
    this.store.db.query('DELETE FROM auth WHERE operator=?').run(operator.id)
    this.store.authorizeCall(channel, this.now() + active.limits.authTtlMs)
    this.store.audit('operator_authenticated', channel, this.now())
    return true
  }
}
