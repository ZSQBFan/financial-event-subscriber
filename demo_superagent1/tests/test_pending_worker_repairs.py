import unittest

from demo_superagent1.output_repair import apply_repair_response


class WorkerRepairCompatibilityTests(unittest.TestCase):
    def test_full_draft_within_allowlist(self):
        before = {'decision': 'approve', 'tag_name': 'Copper', 'aliases': []}
        after = {'aliases': [], 'kind': 'object', 'tag_name': 'Copper', 'decision': 'approve'}
        self.assertEqual(after, apply_repair_response(before, after, ['/kind']))
        self.assertNotIn('kind', before)

    def test_full_draft_refuses_outside_changes_and_deletions(self):
        before = {'decision': 'approve_with_changes', 'tag_name': 'Nike', 'aliases': ['NKE']}
        after = {'decision': 'approve_with_changes', 'tag_name': 'NIKE, Inc.', 'change': 'rename'}
        with self.assertRaisesRegex(ValueError, r'/aliases.*?/tag_name'):
            apply_repair_response(before, after, ['/change'])
        with self.assertRaisesRegex(ValueError, r'/aliases/0'):
            apply_repair_response(before, {**before, 'aliases': []}, ['/aliases'])

    def test_patch_wrapper_preserves_strict_validation(self):
        before = {'decision': 'approve'}
        with self.assertRaisesRegex(ValueError, '/patches/0/op'):
            apply_repair_response(before, {'patches': [{'op': 'add', 'path': '/kind', 'value': 'object'}]}, ['/kind'])
