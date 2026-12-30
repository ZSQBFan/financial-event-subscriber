"""Regression tests for complete catalogue detail receipts."""
from copy import deepcopy

from demo_superagent1.flow.review_scope import ScopedReviewIndex
from demo_superagent1.objects import load_object_index
from demo_superagent1.tests.review_tree_fixture import TreeCase


class DetailReceiptTests(TreeCase):
    def make_index(self):
        detail = {
            'id': 'ticket-fixture', 'kind': 'object', 'proposed_name': 'Blackwell',
            'evidence': [{'candidate': {'suggested_parent_ids': [self.ids['NVIDIA']]}}],
        }
        return ScopedReviewIndex(self.db, detail, load_object_index(self.db))

    def test_context_detail_is_registered_with_provenance(self):
        index = self.make_index()
        context = index.context()
        parent = self.ids['NVIDIA']

        self.assertIn(parent, index.full_detail_reads)
        receipt = index.metadata()['detail_receipts'][parent]
        self.assertEqual(receipt['object_id'], parent)
        self.assertEqual(receipt['source'], 'suggested_parent_objects')
        self.assertEqual(receipt['field_set'], sorted(index.trees.nodes[parent]))
        self.assertEqual(receipt['content_hash'], index.context_details[parent])
        self.assertTrue(receipt['snapshot_id'])
        self.assertIn(index.trees.nodes[parent], context['suggested_parent_objects'])

    def test_tool_detail_uses_shared_registration_entry(self):
        index = self.make_index()
        parent = self.ids['Power']

        self.assertNotIn(parent, index.full_detail_reads)
        result = index.invoke('object_details', {'object_ids': [parent]})

        self.assertIn(parent, result['objects'])
        self.assertIn(parent, index.full_detail_reads)
        self.assertEqual(index.metadata()['detail_receipts'][parent]['source'], 'object_details')

    def test_incomplete_or_stale_rows_do_not_create_receipts(self):
        index = self.make_index()
        parent = self.ids['Energy']
        current = index.trees.nodes[parent]

        self.assertFalse(index.register_detail_receipt({'id': parent}, source='fixture'))
        self.assertFalse(index.register_detail_receipt({**current, 'scope_hint': 'stale'}, source='fixture'))
        self.assertNotIn(parent, index.metadata()['detail_receipts'])

    def test_restore_accepts_legacy_metadata_without_receipts(self):
        index = self.make_index()
        index.context()
        metadata = index.metadata()
        legacy = deepcopy(metadata)
        legacy.pop('detail_receipts')

        restored = self.make_index()
        self.assertTrue(restored.restore(legacy))
        self.assertIn(self.ids['NVIDIA'], restored.full_detail_reads)

    def test_restore_rejects_inconsistent_receipt(self):
        index = self.make_index()
        index.context()
        metadata = index.metadata()
        parent = self.ids['NVIDIA']

        for field, value in (
                ('object_id', 'wrong-object'), ('content_hash', 'stale'),
                ('snapshot_id', ''), ('source', ''), ('field_set', ['id'])):
            with self.subTest(field=field):
                altered = deepcopy(metadata)
                altered['detail_receipts'][parent][field] = value
                self.assertFalse(self.make_index().restore(altered))

    def test_receipts_restore_as_full_reads_when_legacy_id_set_is_missing(self):
        index = self.make_index()
        index.context()
        metadata = index.metadata()
        metadata.pop('full_detail_ids')

        restored = self.make_index()
        self.assertTrue(restored.restore(metadata))
        self.assertIn(self.ids['NVIDIA'], restored.full_detail_reads)

    def test_inherit_retains_matching_receipt_and_discards_changed_row(self):
        original = self.make_index()
        parent = self.ids['NVIDIA']
        original.context()
        receipt = original.metadata()['detail_receipts'][parent]

        inherited = self.make_index()
        inherited.inherit(original)
        self.assertEqual(receipt, inherited.metadata()['detail_receipts'][parent])

        self.db.conn.execute("UPDATE tags SET scope_hint='Changed current scope' WHERE name='NVIDIA'")
        changed = self.make_index()
        changed.inherit(original)
        self.assertNotIn(parent, changed.full_detail_reads)
        self.assertNotIn(parent, changed.metadata()['detail_receipts'])

    def test_metadata_receipts_are_detached_from_live_state(self):
        index = self.make_index()
        index.context()
        parent = self.ids['NVIDIA']
        metadata = index.metadata()
        metadata['detail_receipts'][parent]['field_set'].clear()

        self.assertTrue(index.metadata()['detail_receipts'][parent]['field_set'])
