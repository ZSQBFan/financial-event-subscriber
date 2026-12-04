import unittest

from demo_superagent1.output_repair import apply_field_patches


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
