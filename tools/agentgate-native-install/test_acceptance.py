"""Verify temporary identities and bounded mapping cleanup."""
import copy
import unittest
from acceptance import MAPPED, mapping, plan, withdraw_check


class AcceptanceScope(unittest.TestCase):
    def setUp(self) -> None:
        self.receipt = plan('fixture-owned-20261013')
        self.settings = {'schema': 'agentgate.control.settings.v1', 'public_url': 'https://gateway.example.invalid',
                         'group_roles': {'Example Admins': ['admin'], 'Example Users': ['viewer'],
                                         'Existing Editor': ['editor']}}

    def test_temporary_admin_has_only_owned_app_group(self) -> None:
        users = self.receipt['items']
        self.assertEqual(len(users), 7)
        for user in users:
            self.assertTrue(user['username'].startswith('agentgate-acceptance-fixture-owned-20261013-'))
            self.assertGreaterEqual(len(user['password']), 32)
            self.assertNotIn(user['group'], ['Example Admins', 'Example Users'])
            self.assertNotIn('idp_state_file', user)
        self.assertEqual(users[0]['group'], self.receipt['groups']['admin'])
        self.assertEqual(users[-1]['type'], 'service_account')
        self.assertIsNone(users[-2]['group'])

    def test_mapping_add_remove_preserves_shared_settings(self) -> None:
        added = mapping(self.settings, self.receipt, True)
        for role in MAPPED:
            self.assertEqual(added['group_roles'][self.receipt['groups'][role]], [role])
        self.assertEqual(mapping(added, self.receipt, False), self.settings)
        self.assertEqual(self.settings['group_roles']['Example Admins'], ['admin'])

    def test_collision_widening_and_owner_tamper_deny(self) -> None:
        added = mapping(self.settings, self.receipt, True)
        with self.assertRaisesRegex(ValueError, 'collision'):
            mapping(added, self.receipt, True)
        added['group_roles'][self.receipt['groups']['viewer']] = ['admin']
        with self.assertRaisesRegex(ValueError, 'changed'):
            mapping(added, self.receipt, False)
        changed = copy.deepcopy(self.receipt); changed['groups']['admin'] = 'Example Admins'
        with self.assertRaisesRegex(ValueError, 'owned_group_mapping_invalid'):
            mapping(self.settings, changed, True)

    def test_cleanup_requires_published_mapping_withdrawal(self) -> None:
        row = {'entry_id': 'agentgate-settings', 'subject_pattern': 'agentgate-control',
               'target_pattern': 'service:agentgate', 'value': mapping(self.settings, self.receipt, True)}
        with self.assertRaisesRegex(ValueError, 'withdraw_signed_mapping_first'):
            withdraw_check({'config': [row]}, self.receipt)
        row['value'] = self.settings
        withdraw_check({'config': [row]}, self.receipt)
        row['target_pattern'] = 'service:other'
        with self.assertRaisesRegex(ValueError, 'binding_invalid'):
            withdraw_check({'config': [row]}, self.receipt)


if __name__ == '__main__':
    unittest.main(verbosity=2)
