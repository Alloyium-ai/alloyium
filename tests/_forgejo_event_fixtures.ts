// Shared fixtures for the forgejo-event-bridge suites. Not a test file.
export async function generateIdentity(): Promise<{ seed: Uint8Array; pub: Uint8Array }> {
  const pair = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
  const pkcs8 = new Uint8Array(await crypto.subtle.exportKey('pkcs8', pair.privateKey))
  return { seed: pkcs8.slice(pkcs8.length - 32), pub: new Uint8Array(await crypto.subtle.exportKey('raw', pair.publicKey)) }
}

/** Base64 text with a trailing newline, the form onboard.ts writes. */
export function base64File(bytes: Uint8Array): Uint8Array {
  return new TextEncoder().encode(`${Buffer.from(bytes).toString('base64')}\n`)
}
