from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from message_tree.delivery import SA1DeliveryAdapter, deliver_outbox
from message_tree.service import MessageTreeService
from message_tree.store import Store


EMPTY_DECISION = {"schema_version": 1, "matches": [], "subscriptions": []}
NOW = "2026-12-14T09:00:00+00:00"
AFTER_LEASE = "2026-12-14T09:02:00+00:00"


class EmptyProcessor:
    def analyze(self, message, active_subscriptions, now):
        return EMPTY_DECISION


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)

    def test_delivery_preserves_raw_message_and_reuses_stable_id(self):
        sa1_path = self.root / "sa1.sqlite"
        message = {
            "id": "capture-001",
            "origin": "fixture-feed",
            "etype": "event",
            "title": "Planned filing",
            "body": "The full source text is retained verbatim.\nSecond line.",
            "urls": ["https://example.test/filing"],
            "source_name": "fixture",
            "t_event": "2026-12-14T09:00:00+08:00",
            "t_ingest": "2026-12-14T09:01:00+08:00",
            "source_subscription_id": None,
            "metadata": {"capture": 1},
        }
        adapter = SA1DeliveryAdapter(sa1_path)

        first_receipt = adapter.deliver(message)
        second_receipt = adapter.deliver(message)

        with closing(sqlite3.connect(sa1_path)) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("SELECT message_id,payload_json,status FROM pipeline_inbox").fetchall()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["message_id"], "capture-001")
        self.assertEqual(json.loads(rows[0]["payload_json"]), {"revision": 1, **message})
        self.assertTrue(first_receipt["inserted"])
        self.assertFalse(second_receipt["inserted"])

    def test_delivery_rejects_same_id_with_changed_raw_payload(self):
        adapter = SA1DeliveryAdapter(self.root / "sa1.sqlite")
        adapter.deliver({"id": "capture-002", "title": "Original", "body": "Original body"})

        with self.assertRaisesRegex(ValueError, "immutable message conflict: capture-002"):
            adapter.deliver({"id": "capture-002", "title": "Changed", "body": "Original body"})

    def test_adapter_rejects_ephemeral_sa1_database(self):
        with self.assertRaisesRegex(ValueError, "not :memory:"):
            SA1DeliveryAdapter(":memory:")

    def test_delivery_rejects_using_the_message_tree_database_for_sa1(self):
        database_path = self.root / "shared.sqlite"
        store = Store(database_path)
        try:
            with self.assertRaisesRegex(ValueError, "separate files"):
                deliver_outbox(store, SA1DeliveryAdapter(database_path), now=NOW)
        finally:
            store.close()

    def test_sa1_commit_before_ack_is_replayed_after_lease_and_acked(self):
        tree_path = self.root / "tree.sqlite"
        sa1_path = self.root / "sa1.sqlite"
        message = {
            "id": "capture-003",
            "title": "Scheduled release",
            "body": "The complete original text is retained.",
            "urls": ["https://example.test/release"],
        }
        adapter = SA1DeliveryAdapter(sa1_path)

        store = Store(tree_path)
        MessageTreeService(store, EmptyProcessor()).ingest_message(message, now=NOW)
        claimed = store.claim_outbox(1, "crashed-worker", NOW)
        self.assertEqual(len(claimed), 1)
        first_receipt = adapter.deliver(claimed[0]["payload"], event_id=claimed[0]["event_id"])
        self.assertTrue(first_receipt["inserted"])
        store.close()  # Simulate process loss after SA1 commit and before outbox ACK.

        recovered_store = Store(tree_path)
        try:
            stats = deliver_outbox(recovered_store, adapter, now=AFTER_LEASE, owner_id="restarted-worker")
            outbox = recovered_store.one("SELECT * FROM outbox WHERE event_id=?", ("message:capture-003",))
        finally:
            recovered_store.close()

        with closing(sqlite3.connect(sa1_path)) as sa1_db:
            sa1_db.row_factory = sqlite3.Row
            inbox = sa1_db.execute("SELECT message_id,payload_json FROM pipeline_inbox").fetchall()

        self.assertEqual(stats["claimed"], 1)
        self.assertEqual(stats["delivered"], 1)
        self.assertEqual(outbox["status"], "delivered")
        self.assertEqual(outbox["attempts"], 2)
        self.assertEqual(len(inbox), 1)
        self.assertEqual(inbox[0]["message_id"], "capture-003")
        self.assertEqual(json.loads(inbox[0]["payload_json"]), {"revision": 1, **message})
