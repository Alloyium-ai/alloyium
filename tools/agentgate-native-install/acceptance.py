#!/usr/bin/env python3
"""Prepare owned native acceptance users and app-only role mappings."""
import argparse
import copy
import json
from pathlib import Path
import re
import secrets
import sys
from native import shell
from ops import active, private_file, read_json, require, save

ROLES = ['admin', 'editor', 'approver', 'auditor', 'viewer', 'unknown', 'service']
MAPPED = ROLES[:5]
OWNER_KEY = 'agentgate_acceptance_owner'


def plan(owner: str) -> dict:
    """Create a private credential plan with no shared or IdP role assignment."""
    require(re.fullmatch(r'[a-z0-9-]{8,32}', owner) is not None, 'acceptance_owner_invalid')
    groups = {role: f'AgentGate Acceptance {owner} {role}' for role in MAPPED}
    users = [{'role': role, 'username': f'agentgate-acceptance-{owner}-{role}',
              'password': secrets.token_urlsafe(32),
              'type': 'service_account' if role == 'service' else 'internal',
              'group': groups['admin' if role == 'service' else role] if role != 'unknown' else None}
             for role in ROLES]
    return {'owner': owner, 'groups': groups, 'items': users}


def mapping(settings: dict, receipt: dict, add: bool) -> dict:
    """Change only receipt-bound temporary group mapping keys."""
    value = copy.deepcopy(settings)
    require(value['schema'] == 'agentgate.control.settings.v1', 'settings_schema_invalid')
    require(set(receipt['groups']) == set(MAPPED), 'exact_temporary_groups_required')
    for role, name in receipt['groups'].items():
        require(role in MAPPED and name == f"AgentGate Acceptance {receipt['owner']} {role}",
                'owned_group_mapping_invalid')
        if add:
            require(name not in value['group_roles'], 'temporary_mapping_collision')
            value['group_roles'][name] = [role]
        else:
            require(value['group_roles'].get(name) == [role], 'temporary_mapping_changed')
            del value['group_roles'][name]
    return value


CREATE = '''import json,sys
from django.db.transaction import atomic
from authentik.core.api.groups import GroupSerializer
from authentik.core.api.users import UserSerializer
from authentik.core.models import Group,User
from authentik.blueprints.v1.importer import SERIALIZER_CONTEXT_BLUEPRINT
from authentik.events.models import Event,EventAction
p=json.load(sys.stdin); owner=p["owner"]; marker="agentgate_acceptance_owner"
with atomic():
 assert not Group.objects.filter(name__in=list(p["groups"].values())).exists()
 assert not User.objects.filter(username__in=[x["username"] for x in p["items"]]).exists()
 groups={}
 for role,name in p["groups"].items():
  s=GroupSerializer(data={"name":name,"is_superuser":False,"parent":None,"attributes":{marker:owner}})
  s.is_valid(raise_exception=True); g=s.save()
  assert not g.is_superuser and g.parent_id is None and g.roles.count()==0
  groups[name]=g
 users=[]
 for item in p["items"]:
  ids=[str(groups[item["group"]].pk)] if item["group"] else []
  s=UserSerializer(data={"username":item["username"],"name":"AgentGate temporary acceptance "+item["role"],
   "password":item["password"],"type":item["type"],"is_active":True,"path":"agentgate/acceptance/"+owner,
   "groups":ids,"permissions":[],"attributes":{marker:owner}},context={SERIALIZER_CONTEXT_BLUEPRINT:True})
  s.is_valid(raise_exception=True); u=s.save()
  assert u.check_password(item["password"]) and not u.is_superuser and u.user_permissions.count()==0
  assert {str(x.pk) for x in u.ak_groups.all()}==set(ids)
  users.append({"pk":u.pk,"username":u.username,"role":item["role"],"type":u.type,"group_ids":ids,
                "idp_superuser":False,"idp_permissions":0})
 Event.new(EventAction.CUSTOM_PREFIX+"agentgate_acceptance_created",app="agentgate",message="Create owned acceptance identities",
           owner=owner,users=len(users),groups=len(groups)).save()
 receipt={"owner":owner,"groups":p["groups"],"users":users,
  "group_objects":[{"pk":str(g.pk),"name":g.name,"idp_superuser":False,"idp_roles":0} for g in groups.values()]}
print("AGENTGATE_JSON "+json.dumps(receipt,default=str))'''

DELETE = '''import json,sys
from django.db.transaction import atomic
from authentik.core.models import Group,User
from authentik.events.models import Event,EventAction
p=json.load(sys.stdin); owner=p["owner"]; marker="agentgate_acceptance_owner"
with atomic():
 users=[]; groups=[]
 for item in p["users"]:
  u=User.objects.get(pk=item["pk"])
  assert u.username==item["username"]=="agentgate-acceptance-"+owner+"-"+item["role"]
  assert u.attributes.get(marker)==owner and u.type==item["type"]
  assert {str(g.pk) for g in u.ak_groups.all()}==set(item["group_ids"])
  assert not u.is_superuser and u.user_permissions.count()==0
  users.append(u)
 ids={u.pk for u in users}
 for item in p["group_objects"]:
  g=Group.objects.get(pk=item["pk"])
  assert g.name==item["name"] and g.attributes.get(marker)==owner
  assert not g.is_superuser and g.parent_id is None and g.roles.count()==0
  assert not g.users.exclude(pk__in=ids).exists()
  groups.append(g)
 for u in users: u.delete()
 for g in groups: g.delete()
 Event.new(EventAction.CUSTOM_PREFIX+"agentgate_acceptance_removed",app="agentgate",message="Remove owned acceptance identities",
           owner=owner,users=len(users),groups=len(groups)).save()
 assert not User.objects.filter(pk__in=ids).exists()
print("AGENTGATE_JSON "+json.dumps({"owner":owner,"owned_users_removed":len(users),"owned_groups_removed":len(groups)}))'''


def provision(container: str, owner: str, output: Path) -> dict:
    """Create only new owned users through the supported blueprint serializer path."""
    require(not (output / 'actors.json').exists() and not (output / 'receipt.json').exists(),
            'new_acceptance_scope_required')
    payload = plan(owner)
    receipt = shell(container, CREATE, json.dumps(payload))
    save(output / 'receipt.json', receipt)
    save(output / 'actors.json', payload)
    return receipt


def withdraw_check(document: dict, receipt: dict) -> None:
    """Require current published settings to remove every temporary mapping."""
    rows = [row for row in document['config'] if row['entry_id'] == 'agentgate-settings']
    require(len(rows) == 1 and rows[0]['subject_pattern'] == 'agentgate-control'
            and rows[0]['target_pattern'] == 'service:agentgate', 'settings_binding_invalid')
    require(not set(receipt['groups'].values()).intersection(rows[0]['value']['group_roles']),
            'withdraw_signed_mapping_first')


def main() -> None:
    """Keep native creation and deletion separate from signed authoring."""
    parser = argparse.ArgumentParser()
    parser.add_argument('step', choices=['provision', 'settings-current', 'settings-add', 'settings-remove', 'cleanup'])
    parser.add_argument('--container', default='authentik-server-1')
    parser.add_argument('--owner')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--settings', type=Path)
    parser.add_argument('--settings-out', type=Path)
    parser.add_argument('--admin', type=Path)
    parser.add_argument('--connections', type=Path)
    parser.add_argument('--reason', default='Remove owned AgentGate acceptance identities')
    args = parser.parse_args()
    if args.step == 'provision':
        provision(args.container, args.owner, args.output)
        print('OWNED_ACCEPTANCE_IDENTITIES_READY'); return
    if args.step == 'settings-current':
        document = active(args)
        rows = [row for row in document['config'] if row['entry_id'] == 'agentgate-settings']
        require(len(rows) == 1 and rows[0]['subject_pattern'] == 'agentgate-control'
                and rows[0]['target_pattern'] == 'service:agentgate', 'settings_binding_invalid')
        save(args.settings_out, rows[0]['value'])
        print('CURRENT_SIGNED_SETTINGS_READY'); return
    private_file(args.output / 'receipt.json')
    receipt = read_json(args.output / 'receipt.json')
    if args.step.startswith('settings-'):
        save(args.settings_out, mapping(read_json(args.settings), receipt, args.step == 'settings-add'))
        print('APP_ONLY_ACCEPTANCE_MAPPING_READY'); return
    withdraw_check(active(args), receipt)
    result = shell(args.container, DELETE, json.dumps(receipt))
    save(args.output / 'cleanup.json', result)
    (args.output / 'actors.json').unlink()
    print('OWNED_ACCEPTANCE_IDENTITIES_REMOVED')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print('ACCEPTANCE_STEP_DENIED:' + (str(error) if isinstance(error, ValueError) else type(error).__name__), file=sys.stderr)
        sys.exit(1)
