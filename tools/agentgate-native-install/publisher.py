#!/usr/bin/env python3
"""Use the supported mint binary with exactly six AgentGate capabilities."""
import argparse
import base64
import datetime
import json
from pathlib import Path
import subprocess
import sys
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from ops import CAPABILITIES, private_file, read_json, require


def verify_issuer(seed: Path, trust: Path) -> None:
    """Bind the existing private seed to the current public issuer."""
    private_file(seed); private_file(trust)
    key = Ed25519PrivateKey.from_private_bytes(base64.b64decode(seed.read_text().strip(), validate=True))
    public = base64.b64encode(key.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw)).decode()
    require(public == read_json(trust)['admin_issuers']['dev-admin-20261002'], 'issuer_trust_mismatch')


def verify_credential(path: Path, trust: Path) -> None:
    """Verify the dedicated subject, exact scope, signature, and lifetime."""
    private_file(path)
    value = read_json(path); claims = value['claims']
    require(claims['subject_id'] == 'agentgate-config-publisher' and claims['deployments'] == ['dev']
            and sorted(claims['capabilities']) == sorted(CAPABILITIES), 'publisher_scope_invalid')
    begin = datetime.datetime.fromisoformat(claims['issued_at'].replace('Z', '+00:00'))
    end = datetime.datetime.fromisoformat(claims['expires_at'].replace('Z', '+00:00'))
    require((end - begin).total_seconds() == 3600 and end > datetime.datetime.now(datetime.timezone.utc),
            'publisher_lifetime_invalid')
    key = read_json(trust)['admin_issuers'][value['key_id']]
    unsigned = {k: v for k, v in value.items() if k != 'signature'}
    Ed25519PublicKey.from_public_bytes(base64.b64decode(key)).verify(base64.b64decode(value['signature']),
        json.dumps(unsigned, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode())


def main() -> None:
    """Mint only when the caller explicitly selects this private command."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--mint-binary', type=Path, required=True)
    parser.add_argument('--issuer-seed', type=Path, required=True)
    parser.add_argument('--trust-file', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    verify_issuer(args.issuer_seed, args.trust_file)
    require(not args.out.exists(), 'new_credential_file_required')
    args.out.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    command = [str(args.mint_binary), 'credential', '--admin-key', str(args.issuer_seed), '--key-id',
               'dev-admin-20261002', '--deployment', 'dev', '--subject', 'agentgate-config-publisher',
               '--ttl-hours', '1', '--credential-id', 'agentgate-config-publisher-' +
               datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ'), '--out', str(args.out)]
    for capability in CAPABILITIES:
        command += ['--capability', capability]
    result = subprocess.run(command, capture_output=True, check=False)
    require(result.returncode == 0, 'supported_mint_failed')
    verify_credential(args.out, args.trust_file)
    print('DEDICATED_PUBLISHER_SCOPE_SIGNATURE_PASS')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print('PUBLISHER_DENIED:' + (str(error) if isinstance(error, ValueError) else type(error).__name__), file=sys.stderr)
        sys.exit(1)
