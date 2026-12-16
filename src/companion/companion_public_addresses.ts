import { isIP } from 'node:net'

// Security protocol data, not deployment hosts. IANA registries, updated 2025-10-09, verified 2026-10-14:
// https://www.iana.org/assignments/iana-ipv4-special-registry/
// https://www.iana.org/assignments/iana-ipv6-special-registry/
// A more specific globally-reachable allocation overrides its enclosing special-purpose block.
const IPV4 = [
  ['0.0.0.0/8', false], ['10.0.0.0/8', false], ['100.64.0.0/10', false], ['127.0.0.0/8', false],
  ['169.254.0.0/16', false], ['172.16.0.0/12', false], ['192.0.0.0/24', false],
  ['192.0.0.9/32', true], ['192.0.0.10/32', true], ['192.0.2.0/24', 'documentation'],
  ['192.31.196.0/24', true], ['192.52.193.0/24', true], ['192.88.99.0/24', false],
  ['192.168.0.0/16', false], ['192.175.48.0/24', true], ['198.18.0.0/15', false],
  ['198.51.100.0/24', 'documentation'], ['203.0.113.0/24', 'documentation'], ['224.0.0.0/4', false], ['240.0.0.0/4', false],
] as const
const IPV6 = [
  ['::/128', false], ['::1/128', false], ['::ffff:0:0/96', false], ['64:ff9b::/96', true],
  ['64:ff9b:1::/48', false], ['100::/64', false], ['100:0:0:1::/64', false], ['2001::/23', false],
  ['2001:1::1/128', true], ['2001:1::2/128', true], ['2001:1::3/128', true],
  ['2001:3::/32', true], ['2001:4:112::/48', true], ['2001:20::/28', true], ['2001:30::/28', true],
  ['2001:db8::/32', 'documentation'], ['2002::/16', false], ['2620:4f:8000::/48', true], ['3fff::/20', 'documentation'],
  ['5f00::/16', false], ['fc00::/7', false], ['fe80::/10', false], ['ff00::/8', false],
] as const

function addressBits(value: string, family: number): bigint {
  if (family === 4) return value.split('.').reduce((result, byte) => result << 8n | BigInt(byte), 0n)
  const expanded = value.includes('.') ? value.replace(/[^:]+$/, suffix => {
    const bytes = suffix.split('.').map(Number)
    return `${(bytes[0]! * 256 + bytes[1]!).toString(16)}:${(bytes[2]! * 256 + bytes[3]!).toString(16)}`
  }) : value
  const [left, right] = expanded.split('::'), first = left ? left.split(':') : [], last = right ? right.split(':') : []
  const groups = right === undefined ? first : [...first, ...Array(8 - first.length - last.length).fill('0'), ...last]
  return groups.reduce((result, group) => result << 16n | BigInt(`0x${group}`), 0n)
}

function match(value: bigint, cidr: string, family: number): boolean {
  const [address, length] = cidr.split('/'), remaining = BigInt((family === 4 ? 32 : 128) - Number(length))
  return value >> remaining === addressBits(address!, family) >> remaining
}

const rules = (values: ReadonlyArray<readonly [string, boolean | 'documentation']>) => [...values].sort((a, b) => Number(b[0].split('/')[1]) - Number(a[0].split('/')[1]))
const V4_RULES = rules(IPV4), V6_RULES = rules(IPV6)

export function isPublicAddress(address: string): boolean {
  return classifyAddress(address, false)
}

// Published examples can use the IANA documentation ranges.
export function isPublishableAddress(address: string): boolean {
  return classifyAddress(address, true)
}

function classifyAddress(address: string, allowDocumentation: boolean): boolean {
  const family = isIP(address)
  if (!family || address.includes('%')) return false
  const bits = addressBits(address.toLowerCase(), family), selected = (family === 4 ? V4_RULES : V6_RULES)
    .find(([cidr]) => match(bits, cidr, family))
  if (selected) {
    if (selected[1] === 'documentation') return allowDocumentation
    if (!selected[1]) return false
    // RFC6052 translation must not turn a private IPv4 endpoint into a public IPv6 endpoint.
    if (family === 6 && selected[0] === '64:ff9b::/96') {
      const suffix = Number(bits & 0xffffffffn)
      return isPublicAddress([suffix >>> 24, suffix >>> 16 & 255, suffix >>> 8 & 255, suffix & 255].join('.'))
    }
    return true
  }
  // RFC4291 global unicast occupies 2000::/3. IPv4 defaults to unicast outside the special-use blocks.
  return family === 4 || bits >> 125n === 1n
}
