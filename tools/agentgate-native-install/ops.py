#!/usr/bin/env python3
"""Prepare and execute separate reviewed AgentGate installation steps."""
import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import stat
import subprocess
import sys
import uuid

HEAD = '884b33b5640ba065a83f91942e13d3b1963b06e0'
DIGEST = '2b454b3c02558bb832bedfe5cc3955bd0b4136a6acaca8197babbcabba350090'
IMAGE = 'forge.example.invalid/sample-owner/alloyium-policy-control@sha256:' + DIGEST
CAPABILITIES = ['runtime-config.revision.' + v for v in ['begin', 'read', 'validate', 'commit']]
CAPABILITIES += ['runtime-config.config.write', 'runtime-config.projection.read']
OWN_IDS = {'agentgate-settings', 'agentgate-deployment'}


def require(condition: bool, message: str) -> None:
    """Stop before an unsafe or ambiguous step."""
    if not condition:
        raise ValueError(message)


def read_json(path: Path) -> dict:
    """Read a bounded regular JSON document."""
    require(not path.is_symlink() and path.is_file(), 'regular_file_required')
    require(path.stat().st_size <= 4_000_000, 'document_too_large')
    value = json.loads(path.read_text())
    require(isinstance(value, dict), 'object_required')
    return value


def private_file(path: Path) -> None:
    """Reject a public or linked custody file."""
    require(not path.is_symlink(), 'linked_custody_forbidden')
    value = path.stat()
    require(stat.S_ISREG(value.st_mode) and value.st_mode & 0o077 == 0,
            'private_regular_custody_required')


def save(path: Path, value: dict) -> None:
    """Write private review evidence atomically."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    require(not path.is_symlink(), 'linked_output_forbidden')
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex)
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as stream:
        json.dump(value, stream, indent=2)
        stream.write('\n')
    os.replace(temporary, path)


def run(argv: list[str], env: dict | None = None) -> str:
    """Keep child output private and expose only a failed command name."""
    result = subprocess.run(argv, env=env, text=True, capture_output=True, check=False)
    require(result.returncode == 0, 'command_failed:' + Path(argv[0]).name)
    return result.stdout


def environment(refs: dict) -> dict:
    """Pass connection secrets through child environment, never arguments."""
    names = {'DATABASE_URL': 'database_url_file', 'REDIS_URL': 'redis_url_file'}
    env = {'PATH': os.environ['PATH'], 'HOME': os.environ['HOME']}
    for name, key in names.items():
        path = Path(refs[key]); private_file(path)
        env[name] = path.read_text().strip()
    fields = {'RUNTIME_CONFIG_TRUST_FILE': 'trust_file',
              'RUNTIME_CONFIG_ADMIN_CREDENTIAL_FILE': 'credential_file',
              'RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_FILE': 'projection_key_file'}
    for name, key in fields.items():
        path = Path(refs[key]); private_file(path)
        env[name] = str(path)
    env['RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_ID'] = refs['projection_key_id']
    return env


def cli(args: argparse.Namespace, *values: str) -> dict:
    """Call only the pinned supported administration binary."""
    return json.loads(run([str(args.admin / 'runtime-config-cli'), *values,
                           '--deployment', 'dev', '--reason', args.reason,
                           '--request-id', str(uuid.uuid4())], environment(read_json(args.connections))))


def active(args: argparse.Namespace) -> dict:
    """Read the current committed configuration document."""
    state = cli(args, 'projection', 'inspect')
    require(not state.get('drift'), 'projection_drift')
    revision = state.get('active_revision')
    require(isinstance(revision, int) and revision > 0, 'active_revision_required')
    return cli(args, 'revision', 'inspect', '--revision', str(revision))['document']


def check_diff(before: dict, after: dict) -> dict:
    """Reject changes outside the two exact AgentGate rows and artifact."""
    require(after['metadata']['parent_revision'] == before['metadata']['revision'], 'parent_changed')
    for field in ['projects', 'acl_rules', 'migration', 'freshness']:
        require(before[field] == after[field], 'unrelated_change:' + field)
    for document in [before, after]:
        require(len({v['entry_id'] for v in document['config']}) == len(document['config']),
                'duplicate_entry_id')
    def other(document: dict) -> dict:
        return {v['entry_id']: v for v in document['config'] if v['entry_id'] not in OWN_IDS}
    require(other(before) == other(after), 'unrelated_config_change')
    artifacts = dict(before['metadata'].get('artifact_digests') or {})
    artifacts['agentgate-control-image'] = DIGEST
    require(after['metadata']['artifact_digests'] == artifacts, 'unrelated_artifact_change')
    for entry in after['config']:
        if entry['entry_id'] in OWN_IDS:
            expected = 'agentgate.control.' + ('settings' if entry['entry_id'].endswith('settings') else 'deployment')
            require(entry['key'] == expected and entry.get('subject_pattern') == 'agentgate-control'
                    and entry.get('target_pattern') == 'service:agentgate', 'entry_binding_invalid')
    own = [v for v in after['config'] if v['entry_id'] in OWN_IDS]
    require(len(own) == 2, 'exact_agentgate_rows_required')
    return {'parent_revision': before['metadata']['revision'],
            'revision': after['metadata']['revision'], 'before_rows':
            [v for v in before['config'] if v['entry_id'] in OWN_IDS], 'after_rows': own,
            'artifact': {'name': 'agentgate-control-image', 'before':
                         (before['metadata'].get('artifact_digests') or {}).get('agentgate-control-image'), 'after': DIGEST},
            'unrelated_rows_and_artifacts_preserved': True}


def draft(args: argparse.Namespace) -> None:
    """Create a bounded draft and retain its exact review diff."""
    require(args.source_commit == HEAD, 'reviewed_source_commit_required')
    before = active(args); save(args.output / 'before.json', before)
    for row in before['config']:
        if row['entry_id'] in OWN_IDS:
            expected = 'agentgate.control.' + ('settings' if row['entry_id'].endswith('settings') else 'deployment')
            require(row['key'] == expected and row.get('subject_pattern') == 'agentgate-control'
                    and row.get('target_pattern') == 'service:agentgate', 'entry_id_collision')
    begin = cli(args, 'revision', 'begin', '--source-release', 'release-01.10.06a',
                '--source-commit', args.source_commit, '--artifact-digests-json',
                json.dumps({'agentgate-control-image': DIGEST}))
    revision = str(begin['revision']); save(args.output / 'begin.json', begin)
    created = cli(args, 'revision', 'inspect', '--revision', revision)['document']
    require(created['metadata']['parent_revision'] == before['metadata']['revision'], 'parent_changed')
    for kind in ['settings', 'deployment']:
        value = read_json(args.settings if kind == 'settings' and args.settings else
                          args.admin / 'deployment' / (kind + '.proposed-v1.json'))
        if kind == 'deployment' and args.settings:
            current = [row for row in before['config'] if row['entry_id'] == 'agentgate-deployment']
            if current:
                require(len(current) == 1, 'deployment_row_ambiguous')
                value = current[0]['value']
        cli(args, 'config', 'set', '--revision', revision, '--entry-id', 'agentgate-' + kind,
            '--key', 'agentgate.control.' + kind, '--subject', 'agentgate-control',
            '--target', 'service:agentgate', '--value-json', json.dumps(value))
    validation = cli(args, 'revision', 'validate', '--revision', revision)
    save(args.output / 'validation.json', validation)
    require(validation.get('valid') is True, 'revision_invalid')
    after = cli(args, 'revision', 'inspect', '--revision', revision)['document']
    diff = check_diff(before, after); save(args.output / 'draft.json', after)
    save(args.output / 'diff.json', diff)
    print('DRAFT_REVIEW_SHA=' + hashlib.sha256((args.output / 'diff.json').read_bytes()).hexdigest())


def commit(args: argparse.Namespace) -> None:
    """Recheck the parent and exact reviewed diff before commit."""
    expected = hashlib.sha256((args.output / 'diff.json').read_bytes()).hexdigest()
    require(args.diff_sha == expected, 'reviewed_diff_hash_required')
    before = read_json(args.output / 'before.json')
    require(active(args)['metadata']['revision'] == before['metadata']['revision'], 'active_parent_changed')
    revision = str(read_json(args.output / 'begin.json')['revision'])
    after = cli(args, 'revision', 'inspect', '--revision', revision)['document']
    require(check_diff(before, after) == read_json(args.output / 'diff.json'), 'draft_changed')
    save(args.output / 'commit.json', cli(args, 'revision', 'commit', '--revision', revision))
    state = cli(args, 'projection', 'inspect'); save(args.output / 'projection.json', state)
    require(not state.get('drift') and state.get('active_revision') == int(revision), 'projection_pending')
    print('COMMIT_PROJECTION_PASS')


def enroll(args: argparse.Namespace) -> None:
    """Enroll exactly one consumer in the existing host registry."""
    registry = read_json(args.registry)
    require(registry['schema'] == 'alloyium.runtime-config.consumer-enrollment-registry.v1', 'registry_invalid')
    require(args.root.is_absolute() and str(args.root).startswith('/home/'), 'home_installation_required')
    state = args.root / 'private/consumer'; anchor = args.root / 'private/anchor'
    run([str(args.admin / 'config-enroll'), '--consumer', 'agentgate-control', '--state-root',
         str(state), '--anchor-root', str(anchor), '--registry', str(args.registry)])
    for directory in [state, anchor]:
        for path in (directory / 'agentgate-control').iterdir():
            private_file(path)
    print('ENROLLMENT_PATHS_PASS')


def render(args: argparse.Namespace) -> None:
    """Render authority through the pinned image and actual nested anchors."""
    root = args.root.resolve(); private = root / 'private'
    text = run(['docker', 'run', '--rm', '--network', 'host', '--read-only', '--cap-drop', 'ALL',
                '--security-opt', 'no-new-privileges:true', '--pids-limit', '128', '--memory', '1g',
                '--cpus', '2', '-v', str(private / 'bootstrap') + ':/run/agentgate:ro',
                '-v', str(private / 'consumer') + ':/var/lib/agentgate-consumer',
                '-v', str(private / 'anchor') + ':/var/lib/agentgate-anchor',
                '-e', 'RUNTIME_CONFIG_BOOTSTRAP_FILE=/run/agentgate/bootstrap.json',
                '--entrypoint', '/opt/alloyium-control/config-adapter', IMAGE, 'render'])
    manifest = json.loads(text); require(manifest['services']['control']['image'] == IMAGE, 'image_mismatch')
    save(root / 'compose.json', manifest)
    run(['docker', 'compose', '--env-file', '/dev/null', '--project-directory', str(root), '-f', str(root / 'compose.json'), 'config', '-q'])
    print('SIGNED_MANIFEST_PASS')


def volume(args: argparse.Namespace) -> None:
    """Provision only the manifest's external volume on the home filesystem."""
    root = args.root.resolve(); require(str(root).startswith('/home/'), 'home_installation_required')
    require(root.stat().st_dev != Path('/').stat().st_dev, 'home_must_be_separate_from_root')
    manifest = read_json(root / 'compose.json')
    name = next(iter(manifest['volumes']))
    require(len(manifest['volumes']) == 1 and manifest['volumes'][name] == {'external': True}, 'external_volume_required')
    require(re.fullmatch(r'agentgate-[a-z0-9-]{1,48}', name) is not None, 'signed_volume_name_unexpected')
    directory = root / 'data' / name
    require(all(not parent.is_symlink() for parent in [directory, *directory.parents]), 'linked_data_forbidden')
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    require(not directory.is_symlink() and directory.resolve() == directory, 'linked_data_forbidden')
    existing = subprocess.run(['docker', 'volume', 'inspect', name], capture_output=True, text=True)
    if existing.returncode != 0:
        run(['docker', 'volume', 'create', '--driver', 'local', '--opt', 'type=none', '--opt',
             'o=bind', '--opt', 'device=' + str(directory), name])
    actual = json.loads(run(['docker', 'volume', 'inspect', name]))[0]
    require(actual['Driver'] == 'local' and actual['Options'] ==
            {'type': 'none', 'o': 'bind', 'device': str(directory)}, 'volume_backing_mismatch')
    run(['docker', 'run', '--rm', '--network', 'none', '--read-only', '--cap-drop', 'ALL',
         '--cap-add', 'CHOWN', '--user', '0:0', '-v', str(directory) + ':/data',
         '--entrypoint', '/bin/chown', IMAGE, '10001:10001', '/data'])
    require(directory.stat().st_uid == 10001 and directory.stat().st_mode & 0o777 == 0o700,
            'data_owner_mode_invalid')
    save(root / 'volume-placement.json', {'name': name, 'device': str(directory),
         'uid': 10001, 'mode': '0700', 'separate_from_root': True})
    print('HOME_VOLUME_PLACEMENT_PASS')


def main() -> None:
    """Expose separate steps; no command starts the service."""
    parser = argparse.ArgumentParser()
    parser.add_argument('step', choices=['draft', 'commit', 'enroll', 'render', 'volume'])
    parser.add_argument('--admin', type=Path, required=True)
    parser.add_argument('--connections', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--root', type=Path)
    parser.add_argument('--registry', type=Path)
    parser.add_argument('--source-commit')
    parser.add_argument('--diff-sha')
    parser.add_argument('--settings', type=Path)
    parser.add_argument('--reason', default='Install reviewed AgentGate dev service')
    args = parser.parse_args()
    globals()[args.step](args)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print('AGENTGATE_STEP_DENIED:' + (str(error) if isinstance(error, ValueError) else type(error).__name__), file=sys.stderr)
        sys.exit(1)
