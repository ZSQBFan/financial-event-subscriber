import unittest

from demo_superagent1.output_repair import apply_field_patches, apply_repair_response


class OutputRepairTests(unittest.TestCase):
    def test_reports_extra_key_value_and_row_index(self):
        reply = {'patches': [{'path': '/kind', 'value': 'object', 'op': 'add'}]}
        with self.assertRaisesRegex(ValueError, r'/patches/0/op.*"add".*删除'):
            apply_field_patches({}, reply, ['/kind'])

    def test_identifies_missing_keys_and_misnamed_keys_together(self):
        reply = {'patches': [{'path': '/kind', 'val': 'object'}, {'value': 'rename'}]}
        with self.assertRaises(ValueError) as ctx:
            apply_field_patches({}, reply, ['/kind', '/change'])
        for detail in ('/patches/0/value 缺失', '/patches/0/val', '/patches/1/path 缺失'):
            self.assertIn(detail, str(ctx.exception))

    def test_identifies_unwrapped_patch(self):
        with self.assertRaises(ValueError) as ctx:
            apply_field_patches({}, {'path': '/kind', 'value': 'object'}, ['/kind'])
        error = str(ctx.exception)
        for detail in ('/patches 缺失', '/path', '/value', '只保留'):
            self.assertIn(detail, error)

    def test_identifies_wrong_patch_value_type_and_allowed_paths(self):
        for path, expected in ((None, 'null'), ('kind', '以 / 开头'), ('/why', '/kind')):
            with self.subTest(path=path):
                with self.assertRaises(ValueError) as ctx:
                    apply_field_patches({}, {'patches': [{'path': path, 'value': 'object'}]}, ['/kind'])
                self.assertIn('/patches/0/path', str(ctx.exception))
                self.assertIn(expected, str(ctx.exception))

    def test_identifies_empty_or_wrong_type_patches(self):
        for value, detail in (({}, '对象'), ([], '空数组'), (None, 'null')):
            with self.subTest(value=value):
                with self.assertRaises(ValueError) as ctx:
                    apply_field_patches({}, {'patches': value}, ['/kind'])
                self.assertIn('/patches', str(ctx.exception))
                self.assertIn(detail, str(ctx.exception))

    def test_duplicate_paths_identify_both_rows_without_changing_draft(self):
        draft = {'tags': [{'kind': 'old'}]}
        rows = [{'path': '/tags/0/kind', 'value': 'object'}, {'path': '/tags/0/kind', 'value': 'new'}]
        with self.assertRaises(ValueError) as ctx:
            apply_field_patches(draft, {'patches': rows}, ['/tags/0/kind'])
        for detail in ('/patches/0/path', '/patches/1/path', '/tags/0/kind'):
            self.assertIn(detail, str(ctx.exception))
        self.assertEqual({'tags': [{'kind': 'old'}]}, draft)

    def test_reports_where_the_target_path_breaks(self):
        for path, location in (('/tags/2/kind', '/tags/2'), ('/tags/0/kind/name', '/tags/0/kind')):
            with self.subTest(path=path):
                with self.assertRaises(ValueError) as ctx:
                    apply_field_patches({'tags': [{'kind': 'object'}]},
                                        {'patches': [{'path': path, 'value': 'example'}]}, [path])
                self.assertIn('/patches/0/path', str(ctx.exception))
                self.assertIn(location, str(ctx.exception))

    def test_remove_patch_requires_exact_remove_allowlist(self):
        draft = {'matches': [{'id': 'keep'}, {'id': 'drop'}]}
        response = {'patches': [{'path': '/matches/1', 'op': 'remove'}]}
        with self.assertRaisesRegex(ValueError, r'allowed_remove_paths'):
            apply_field_patches(draft, response, ['/matches'], allowed_remove_paths=())
        self.assertEqual(
            {'matches': [{'id': 'keep'}]},
            apply_field_patches(draft, response, ['/matches'],
                                allowed_remove_paths=('/matches/1',)),
        )
        self.assertEqual({'matches': [{'id': 'keep'}, {'id': 'drop'}]}, draft)

    def test_remove_patch_rejects_parent_allowlist_and_extra_value(self):
        response = {'patches': [{'path': '/matches/1', 'op': 'remove', 'value': None}]}
        with self.assertRaisesRegex(ValueError, r'/patches/0/value'):
            apply_field_patches({'matches': [{'id': 'drop'}]}, response, ['/matches'],
                                allowed_remove_paths=('/matches',))

    def test_full_draft_can_remove_only_exact_authorized_path(self):
        before = {'matches': [{'id': 'keep'}, {'id': 'drop'}], 'status': 'open', 'decision': 'keep'}
        after = {'matches': [{'id': 'keep'}], 'status': 'open', 'decision': 'keep'}
        with self.assertRaisesRegex(ValueError, r'/matches/1'):
            apply_repair_response(before, after, ['/matches'], allowed_remove_paths=('/matches',))
        self.assertEqual(
            after,
            apply_repair_response(before, after, ['/matches'],
                                  allowed_remove_paths=('/matches/1',)),
        )

    def test_remove_patch_uses_original_array_indices_for_multiple_items(self):
        draft = {'matches': [{'id': 'a'}, {'id': 'b'}, {'id': 'c'}, {'id': 'd'}]}
        response = {'patches': [
            {'path': '/matches/0', 'op': 'remove'},
            {'path': '/matches/2', 'op': 'remove'},
        ]}
        self.assertEqual(
            {'matches': [{'id': 'b'}, {'id': 'd'}]},
            apply_field_patches(draft, response, ['/matches'],
                                allowed_remove_paths=('/matches/0', '/matches/2')),
        )

    def test_value_patch_keeps_original_index_before_deletion(self):
        draft = {'matches': [{'id': 'A'}, {'id': 'B'}, {'id': 'C'}]}
        response = {'patches': [
            {'path': '/matches/0', 'op': 'remove'},
            {'path': '/matches/1/id', 'value': 'BB'},
        ]}
        self.assertEqual(
            {'matches': [{'id': 'BB'}, {'id': 'C'}]},
            apply_field_patches(draft, response, ['/matches/1/id'],
                                allowed_remove_paths=('/matches/0',)),
        )

    def test_full_draft_authorizes_first_and_middle_item_deletions(self):
        before = {'matches': [{'id': 'A'}, {'id': 'B'}, {'id': 'C'}], 'decision': 'ok'}
        for index, after_matches in ((0, [{'id': 'B'}, {'id': 'C'}]),
                                     (1, [{'id': 'A'}, {'id': 'C'}])):
            with self.subTest(index=index):
                after = {'matches': after_matches, 'decision': 'ok'}
                self.assertEqual(
                    after,
                    apply_repair_response(before, after, ['/decision'],
                                          allowed_remove_paths=(f'/matches/{index}',)),
                )

    def test_full_draft_rejects_shifted_item_changes(self):
        before = {'matches': [{'id': 'a'}, {'id': 'b'}, {'id': 'c'}], 'decision': 'keep'}
        after = {'matches': [{'id': 'b'}, {'id': 'changed'}], 'decision': 'keep'}
        with self.assertRaisesRegex(ValueError, r'/matches/0|/matches/2'):
            apply_repair_response(before, after, ['/matches/1/id'],
                                  allowed_remove_paths=('/matches/0',))

    def test_parent_container_patch_cannot_delete_without_exact_remove_grant(self):
        before = {'decision': 'ok', 'matches': [{'id': 'A'}]}
        response = {'patches': [{'path': '/matches', 'value': []}]}
        with self.assertRaisesRegex(ValueError, r'/matches/0'):
            apply_repair_response(before, response, ['/matches'])
        self.assertEqual(
            {'decision': 'ok', 'matches': []},
            apply_repair_response(before, response, ['/matches'],
                                  allowed_remove_paths=('/matches/0',)),
        )
