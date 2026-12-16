#!/usr/bin/env python3
"""Run isolated or approved native Authentik blueprint commands without secret logs."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from ops import private_file, read_json, require, run, save

INVENTORY = '''import json
from authentik.core.models import Application,Group
from authentik.providers.oauth2.models import OAuth2Provider,ScopeMapping
p=OAuth2Provider.objects.filter(name="AgentGate").first()
value={"apps":list(Application.objects.filter(slug="agentgate").values("pk","provider_id")),
"providers":list(OAuth2Provider.objects.filter(name="AgentGate").values("pk","client_id","client_type","issuer_mode","_redirect_uris")),
"mappings":list(ScopeMapping.objects.filter(name="AgentGate human identity and groups").values("pk","scope_name","expression")),
"groups":list(Group.objects.filter(name__in=["AgentGate Editors","AgentGate Approvers","AgentGate Auditors"]).values("pk","name"))}
print("AGENTGATE_JSON "+json.dumps(value,default=str))'''


def shell(container: str, code: str, payload: str = '') -> dict:
    """Parse one private transport record and suppress all child logs."""
    result = subprocess.run(['docker', 'exec', '-i', container, 'ak', 'shell', '-c', code],
                            input=payload, capture_output=True, text=True, check=False)
    require(result.returncode == 0, 'authentik_command_failed')
    records = [line[15:] for line in result.stdout.splitlines() if line.startswith('AGENTGATE_JSON ')]
    require(len(records) == 1, 'authentik_transport_invalid')
    return json.loads(records[0])


def check(value: dict) -> None:
    """Require exact dedicated provider and serializer redirect readback."""
    require(len(value['apps']) == len(value['providers']) == len(value['mappings']) == 1,
            'dedicated_objects_required')
    provider = value['providers'][0]
    require(value['apps'][0]['provider_id'] == provider['pk'], 'provider_link_invalid')
    require(provider['client_id'] == 'agentgate' and provider['client_type'] == 'confidential'
            and provider['issuer_mode'] == 'per_provider', 'provider_contract_invalid')
    require(provider['_redirect_uris'] == [{'matching_mode': 'strict',
            'url': 'https://gateway.example.invalid/auth/callback'}], 'strict_redirect_invalid')
    require({v['name'] for v in value['groups']} ==
            {'AgentGate Editors', 'AgentGate Approvers', 'AgentGate Auditors'}, 'role_groups_invalid')
    require('"actor_kind"' in value['mappings'][0]['expression']
            and 'request.user.ak_groups.all()' in value['mappings'][0]['expression'], 'identity_mapping_invalid')


def main() -> None:
    """Keep validation, import, and confidential secret export separate."""
    parser = argparse.ArgumentParser()
    parser.add_argument('step', choices=['inventory', 'validate', 'import', 'export'])
    parser.add_argument('--container', default='authentik-server-1')
    parser.add_argument('--blueprint', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--secret-out', type=Path)
    args = parser.parse_args()
    if args.step == 'export':
        check(shell(args.container, INVENTORY))
        value = shell(args.container, '''import base64,json
from authentik.providers.oauth2.models import OAuth2Provider
p=OAuth2Provider.objects.get(name="AgentGate",client_id="agentgate")
print("AGENTGATE_JSON "+json.dumps({"secret":base64.b64encode(p.client_secret.encode()).decode()}))''')
        secret = base64.b64decode(value['secret'], validate=True)
        require(len(secret) >= 32 and b'\n' not in secret, 'client_secret_invalid')
        path = args.secret_out; path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if path.exists():
            private_file(path); require(path.read_bytes() == secret, 'existing_secret_mismatch')
        else:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'wb') as stream:
                stream.write(secret)
        print('PRIVATE_CLIENT_SECRET_CUSTODY_PASS'); return
    before = shell(args.container, INVENTORY)
    if args.step == 'inventory':
        save(args.output / 'inventory.json', before); print('NATIVE_INVENTORY_PASS'); return
    content = args.blueprint.read_text()
    require('client_secret:' not in content and 'redirect_uris:' in content
            and '_redirect_uris:' not in content, 'blueprint_input_invalid')
    validate = '''import json,sys
from authentik.blueprints.v1.importer import Importer
valid,logs=Importer.from_string(sys.stdin.read()).validate()
assert valid,"agentgate_blueprint_invalid"
print("AGENTGATE_JSON "+json.dumps({"valid":valid}))'''
    require(shell(args.container, validate, content)['valid'], 'blueprint_invalid')
    require(shell(args.container, INVENTORY) == before, 'validation_changed_objects')
    save(args.output / 'validation.json', {'valid': True,
         'blueprint_sha256': hashlib.sha256(content.encode()).hexdigest(), 'dedicated_inventory_unchanged': True})
    if args.step == 'validate':
        print('AUTHENTIK_BLUEPRINT_VALIDATE_ROLLBACK_PASS'); return
    receipt = args.output / 'import.json'
    if any(before[field] for field in ['apps', 'providers', 'mappings', 'groups']):
        require(receipt.exists() and read_json(receipt)['after'] == before, 'existing_object_ownership_unverified')
    else:
        save(args.output / 'before.json', before)
    name = 'agentgate-import-' + hashlib.sha256(content.encode()).hexdigest()[:16] + '.yaml'
    destination = '/blueprints/' + name
    run(['docker', 'cp', str(args.blueprint), args.container + ':' + destination])
    run(['docker', 'exec', '--user', '0:0', args.container, 'chown', '1000:1000', destination])
    run(['docker', 'exec', '--user', '0:0', args.container, 'chmod', '0600', destination])
    run(['docker', 'exec', args.container, 'ak', 'apply_blueprint', name])
    after = shell(args.container, INVENTORY); check(after)
    save(receipt, {'before': read_json(args.output / 'before.json'), 'after': after,
                  'blueprint_sha256': hashlib.sha256(content.encode()).hexdigest()})
    print('AUTHENTIK_BLUEPRINT_IMPORT_READBACK_PASS')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print('NATIVE_STEP_DENIED:' + (str(error) if isinstance(error, ValueError) else type(error).__name__), file=sys.stderr)
        sys.exit(1)
