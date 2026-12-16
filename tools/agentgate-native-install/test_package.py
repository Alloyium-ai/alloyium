"""Negative scope, parent, custody, and real enrollment regressions."""
import argparse
import base64
import copy
import json
import os
from pathlib import Path
import subprocess
import unittest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import ops
import publisher

ROOT = Path(os.environ['AGENTGATE_TEST_ROOT'])
ADMIN = Path(os.environ['AGENTGATE_TEST_ADMIN'])
MINT = Path(os.environ.get('AGENTGATE_TEST_MINT', str(Path(__file__).with_name('mint-runtime-config-credentials'))))


def document() -> dict:
    return {'metadata': {'revision': 24, 'parent_revision': 23,
                         'artifact_digests': {'existing-fleet-image': 'e' * 64}},
            'config': [{'entry_id': 'existing', 'key': 'fleet.setting', 'value': False}],
            'projects': [{'project_id': 'existing'}], 'acl_rules': [{'rule_id': 'existing'}],
            'freshness': {'authorization_stale_after_ms': 300000}, 'migration': {'project_registry': 'store'}}


def changed() -> dict:
    value = document(); value['metadata']['revision'] = 25; value['metadata']['parent_revision'] = 24
    value['metadata']['artifact_digests']['agentgate-control-image'] = ops.DIGEST
    for kind in ['settings', 'deployment']:
        value['config'].append({'entry_id': 'agentgate-' + kind, 'key': 'agentgate.control.' + kind,
                               'subject_pattern': 'agentgate-control', 'target_pattern': 'service:agentgate',
                               'value': {'schema': 'agentgate.control.' + kind + '.v1'}})
    return value


class Bounds(unittest.TestCase):
    def test_exact_two_rows_preserve_false_and_artifacts(self) -> None:
        self.assertTrue(ops.check_diff(document(), changed())['unrelated_rows_and_artifacts_preserved'])
        self.assertIs(document()['config'][0]['value'], False)

    def test_races_and_unrelated_changes_deny(self) -> None:
        cases = []
        value = changed(); value['metadata']['parent_revision'] = 25; cases.append(value)
        value = changed(); value['metadata']['artifact_digests']['existing-fleet-image'] = 'f' * 64; cases.append(value)
        value = changed(); value['config'][0]['value'] = True; cases.append(value)
        value = changed(); value['acl_rules'] = []; cases.append(value)
        value = changed(); value['config'][1]['subject_pattern'] = '*'; cases.append(value)
        value = changed(); value['config'][2]['target_pattern'] = 'service:other'; cases.append(value)
        for value in cases:
            with self.subTest(value=value), self.assertRaises(ValueError):
                ops.check_diff(document(), value)

    def test_secret_environment_never_becomes_arguments(self) -> None:
        base = ROOT / 'connections'; base.mkdir(mode=0o700, exist_ok=True)
        refs = {'projection_key_id': 'synthetic-fixture'}
        for field in ['database_url_file', 'redis_url_file', 'trust_file', 'credential_file', 'projection_key_file']:
            path = base / field; path.write_text('SYNTHETIC_PRIVATE_VALUE'); path.chmod(0o600); refs[field] = str(path)
        env = ops.environment(refs)
        self.assertEqual(env['DATABASE_URL'], 'SYNTHETIC_PRIVATE_VALUE')
        self.assertNotIn('SYNTHETIC_PRIVATE_VALUE', json.dumps(refs))
        (base / 'database_url_file').chmod(0o644)
        with self.assertRaisesRegex(ValueError, 'private_regular'):
            ops.environment(refs)

    def test_real_publisher_exact_scope_and_trust_mismatch(self) -> None:
        base = ROOT / 'publisher'; base.mkdir(mode=0o700, exist_ok=True)
        key = Ed25519PrivateKey.generate()
        seed = key.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption())
        public = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
        (base / 'seed').write_text(base64.b64encode(seed).decode()); (base / 'seed').chmod(0o600)
        trust = {'schema': 'alloyium.runtime-config.trust.v1', 'admin_issuers':
                 {'dev-admin-20261002': base64.b64encode(public).decode()}, 'projection_writers': {}}
        ops.save(base / 'trust.json', trust)
        result = subprocess.run([os.sys.executable, str(Path(__file__).with_name('publisher.py')),
            '--mint-binary', str(MINT),
            '--issuer-seed', str(base / 'seed'), '--trust-file', str(base / 'trust.json'),
            '--out', str(base / 'credential.json')], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn(base64.b64encode(seed).decode(), result.stdout + result.stderr)
        publisher.verify_credential(base / 'credential.json', base / 'trust.json')
        credential = ops.read_json(base / 'credential.json'); credential['claims']['capabilities'].append('runtime-config.*')
        ops.save(base / 'widened.json', credential)
        with self.assertRaisesRegex(ValueError, 'publisher_scope_invalid'):
            publisher.verify_credential(base / 'widened.json', base / 'trust.json')
        trust['admin_issuers']['dev-admin-20261002'] = base64.b64encode(b'a' * 32).decode()
        ops.save(base / 'wrong-trust.json', trust)
        with self.assertRaisesRegex(ValueError, 'issuer_trust_mismatch'):
            publisher.verify_issuer(base / 'seed', base / 'wrong-trust.json')

    def test_real_enrollment_nested_paths_and_repeat(self) -> None:
        base = ROOT / 'enrollment'; base.mkdir(mode=0o700, exist_ok=True)
        registry = base / 'registry.json'
        ops.save(registry, {'schema': 'alloyium.runtime-config.consumer-enrollment-registry.v1',
                            'consumers': ['existing-consumer']})
        state = base / 'consumer'; anchor = base / 'anchor'
        command = [str(ADMIN / 'config-enroll'), '--consumer', 'agentgate-control', '--state-root',
                   str(state), '--anchor-root', str(anchor), '--registry', str(registry)]
        first = subprocess.run(command, capture_output=True); self.assertEqual(first.returncode, 0)
        paths = [state / 'agentgate-control/state.json', state / 'agentgate-control/state.key',
                 anchor / 'agentgate-control/anchor.json', anchor / 'agentgate-control/anchor.key']
        before = [path.read_bytes() for path in paths]
        again = subprocess.run(command, capture_output=True); self.assertEqual(again.returncode, 0)
        self.assertEqual(before, [path.read_bytes() for path in paths])
        self.assertEqual(ops.read_json(registry)['consumers'], ['agentgate-control', 'existing-consumer'])
        for path in paths: ops.private_file(path)
        anchor.joinpath('agentgate-control/anchor.json').unlink()
        self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
