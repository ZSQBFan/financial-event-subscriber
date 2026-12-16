from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from message_tree.contracts import FetchResult
from message_tree.delivery import SA1DeliveryAdapter, deliver_outbox
from message_tree.model import LLMProcessor
from message_tree.scheduler import Scheduler
from message_tree.service import MessageTreeService
from message_tree.store import DecisionConflictError, DuplicateMessageError, IdempotencyConflictError, Store


NOW = "2026-12-14T18:00:00+08:00"


def empty_decision():
    return {"schema_version": 1, "matches": [], "subscriptions": []}


class QueueProcessor:
    def __init__(self, outcomes=None):
        self.outcomes = list(outcomes or [empty_decision()])
        self.calls = []

    def analyze(self, message, active_subscriptions, now):
        self.calls.append((message, active_subscriptions, now))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class IndependentMessageTreeAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.db_path = Path(self.tempdir.name) / "message-tree.sqlite"

    def open_store(self):
        store = Store(self.db_path)
        self.addCleanup(store.close)
        return store

    def new_subscription(self, *, field="body", quote="report"):
        return {
            "target_description": "Obtain published report",
            "scheduled_at": "2026-12-15T09:00:00+08:00",
            "evidence": {"field": field, "quote": quote},
        }

    def make_message(self, message_id, body="Full source text, preserved verbatim."):
        return {
            "id": message_id,
            "title": "Source notice",
            "body": body,
            "urls": ["https://example.test/source"],
            "origin": "acceptance-fixture",
            "source_name": "acceptance fixture",
            "t_event": "2026-12-14T17:00:00+08:00",
            "t_ingest": NOW,
            "metadata": {"nested": [1, {"keep": True}]},
        }

    def test_real_sqlite_message_and_outbox_survive_reopen(self):
        processor = QueueProcessor()
        store = Store(self.db_path)
        service = MessageTreeService(store, processor)
        original = self.make_message("acquisition-1")

        service.ingest_message(original, {"collector": "feed-a"}, now=NOW)
        store.close()

        reopened = Store(self.db_path)
        try:
            saved = reopened.get_message("acquisition-1")
            self.assertIsNotNone(saved)
            self.assertEqual(saved["raw_payload"], original)
            self.assertEqual(saved["payload"]["body"], original["body"])
            self.assertEqual(saved["intake_context"], {"collector": "feed-a"})
            pending = reopened.claim_outbox(10, "acceptance-recovery", NOW)
            self.assertEqual(len(pending), 1)
            self.assertEqual(pending[0]["event_id"], "message:acquisition-1")
            self.assertEqual(pending[0]["payload"]["body"], original["body"])
        finally:
            reopened.close()

    def test_equal_content_from_distinct_acquisitions_remains_two_messages(self):
        processor = QueueProcessor([empty_decision(), empty_decision()])
        store = Store(self.db_path)
        service = MessageTreeService(store, processor)
        body = "Identical content fetched independently."

        service.ingest_message(self.make_message("capture-a", body), now=NOW)
        service.ingest_message(self.make_message("capture-b", body), now=NOW)

        try:
            saved = store.list_messages(limit=10)
            self.assertEqual({item["message_id"] for item in saved}, {"capture-a", "capture-b"})
            self.assertEqual(len(processor.calls), 2)
        finally:
            store.close()

    def test_reusing_delivery_key_is_idempotent_but_payload_change_conflicts(self):
        processor = QueueProcessor()
        store = Store(self.db_path)
        service = MessageTreeService(store, processor)
        message = self.make_message("capture-retry")

        first = service.ingest_message(message, delivery_key="task-1:attempt-1:0", now=NOW)
        second = service.ingest_message(message, delivery_key="task-1:attempt-1:0", now=NOW)

        self.assertEqual(first["message_id"], second["message_id"])
        self.assertEqual(len(store.list_messages(limit=10)), 1)
        self.assertEqual(len(processor.calls), 1)
        changed = self.make_message("capture-retry", "Changed result")
        with self.assertRaises(IdempotencyConflictError):
            service.ingest_message(changed, delivery_key="task-1:attempt-1:0", now=NOW)
        store.close()

    def test_duplicate_message_id_without_same_delivery_key_is_rejected(self):
        store = Store(self.db_path)
        service = MessageTreeService(store, QueueProcessor([empty_decision()]))
        service.ingest_message(self.make_message("same-id"), delivery_key="acq-1", now=NOW)

        with self.assertRaises(DuplicateMessageError):
            service.ingest_message(self.make_message("same-id"), delivery_key="acq-2", now=NOW)
        store.close()

    def test_processor_failure_preserves_message_and_outbox_for_analysis_retry(self):
        processor = QueueProcessor([RuntimeError("transient analysis failure"), empty_decision()])
        store = Store(self.db_path)
        service = MessageTreeService(store, processor)
        message = self.make_message("analysis-retry")

        with self.assertRaisesRegex(RuntimeError, "transient analysis failure"):
            service.ingest_message(message, delivery_key="capture-key", now=NOW)

        saved = store.get_message("analysis-retry")
        self.assertEqual(saved["raw_payload"], message)
        self.assertEqual(len(store.list_pending_analysis()), 1)
        service.retry_analysis("analysis-retry", now=NOW)
        self.assertEqual(store.get_message("analysis-retry")["raw_payload"], message)
        self.assertEqual(len(store.list_messages(limit=10)), 1)
        self.assertEqual(len(store.list_pending_analysis()), 0)
        pending = store.claim_outbox(10, "retry-worker", NOW)
        self.assertEqual([item["event_id"] for item in pending], ["message:analysis-retry"])
        store.close()

    def test_analysis_error_and_outbox_delivery_have_separate_lifecycles(self):
        processor = QueueProcessor([empty_decision()])

        def enqueue(_message):
            raise ConnectionError("SA1 unavailable")

        store = Store(self.db_path)
        service = MessageTreeService(store, processor, sa1_enqueue=enqueue)
        message = self.make_message("outbox-independent")

        try:
            service.ingest_message(message, now=NOW)
        except ConnectionError:
            pass

        saved = store.get_message("outbox-independent")
        self.assertEqual(saved["raw_payload"], message)
        pending = store.claim_outbox(10, "delivery-recovery", NOW)
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["payload"]["body"], message["body"])
        self.assertEqual(store.list_pending_analysis(), [])
        store.close()

    def test_separate_process_reads_durable_raw_message(self):
        store = self.open_store()
        original = self.make_message("process-reopen")
        MessageTreeService(store, QueueProcessor()).ingest_message(original, now=NOW)
        script = (
            "import json, sys; from message_tree.store import Store; "
            "store = Store(sys.argv[1]); "
            "print(json.dumps(store.get_message('process-reopen')['raw_payload'])); "
            "store.close()"
        )
        child = subprocess.run(
            [sys.executable, "-c", script, str(self.db_path)],
            capture_output=True, text=True, check=False, timeout=10,
        )
        self.assertEqual(child.returncode, 0, child.stderr)
        self.assertEqual(json.loads(child.stdout), original)

    def test_same_target_creates_independent_subscriptions_and_tasks(self):
        decision = {**empty_decision(), "subscriptions": [self.new_subscription()]}
        processor = QueueProcessor([decision, decision])
        store = self.open_store()
        service = MessageTreeService(store, processor)
        service.ingest_message(self.make_message("source-a", "report tomorrow"), now=NOW)
        service.ingest_message(self.make_message("source-b", "report tomorrow"), now=NOW)
        subscriptions = store.list_active_subscriptions()
        self.assertEqual(len(subscriptions), 2)
        self.assertEqual(len({row["subscription_id"] for row in subscriptions}), 2)
        task_ids = [
            task["task_id"]
            for row in subscriptions
            for task in store.list_subscription_tasks(row["subscription_id"])
        ]
        self.assertEqual(len(task_ids), 2)
        self.assertEqual(len(set(task_ids)), 2)

    def test_cross_source_result_fulfills_multiple_and_terminal_is_excluded(self):
        decision = {**empty_decision(), "subscriptions": [self.new_subscription()]}
        processor = QueueProcessor([decision, decision])
        store = self.open_store()
        service = MessageTreeService(store, processor)
        service.ingest_message(self.make_message("notice-a", "report tomorrow"), now=NOW)
        service.ingest_message(self.make_message("notice-b", "report tomorrow"), now=NOW)
        subscriptions = store.list_active_subscriptions()
        processor.outcomes.extend([
            {**empty_decision(), "matches": [
                {"subscription_id": row["subscription_id"], "action": "fulfilled",
                 "evidence": {"quote": "report"}}
                for row in subscriptions
            ]},
            empty_decision(),
        ])
        result = self.make_message("external-result", "report published")
        result["origin"] = "independent-external-module"
        service.ingest_message(result, now=NOW)
        self.assertEqual(store.list_active_subscriptions(), [])
        edges = store.get_message_edges("external-result")
        fulfilled = [edge for edge in edges if edge["kind"] == "message_fulfills_subscription"]
        self.assertEqual(len(fulfilled), 2)
        for row in subscriptions:
            sid = row["subscription_id"]
            self.assertEqual(store.get_subscription(sid)["status"], "fulfilled")
            self.assertEqual(len(store.list_subscription_tasks(sid)), 1)
            events = store.get_subscription_events(sid)
            self.assertEqual(events[-1]["new_status"], "fulfilled")
        service.ingest_message(self.make_message("later-input"), now=NOW)
        self.assertEqual(processor.calls[-1][1], [])

    def test_invalid_multi_subscription_decision_applies_no_partial_state(self):
        valid = self.new_subscription()
        invalid = self.new_subscription(quote="invented")
        processor = QueueProcessor([
            {**empty_decision(), "subscriptions": [valid, invalid]},
            {**empty_decision(), "subscriptions": [valid]},
        ])
        store = self.open_store()
        service = MessageTreeService(store, processor)
        with self.assertRaises(ValueError):
            service.ingest_message(self.make_message("atomic", "report tomorrow"), now=NOW)
        self.assertEqual(store.list_active_subscriptions(), [])
        self.assertEqual(store.get_message_edges("atomic"), [])
        self.assertEqual(len(store.list_pending_analysis()), 1)
        service.retry_analysis("atomic", now=NOW)
        self.assertEqual(len(store.list_active_subscriptions()), 1)

    def test_applied_decision_replay_is_idempotent_and_conflict_is_explicit(self):
        decision = {**empty_decision(), "subscriptions": [self.new_subscription()]}
        store = self.open_store()
        MessageTreeService(store, QueueProcessor([decision])).ingest_message(
            self.make_message("decision-replay", "report tomorrow"), now=NOW,
        )
        before = store.get_message_edges("decision-replay")
        subscription = store.list_active_subscriptions()[0]
        sid = subscription["subscription_id"]
        events = store.get_subscription_events(sid)
        tasks = store.list_subscription_tasks(sid)
        store.apply_decision("decision-replay", decision, NOW)
        self.assertEqual(store.get_message_edges("decision-replay"), before)
        self.assertEqual(store.get_subscription_events(sid), events)
        self.assertEqual(store.list_subscription_tasks(sid), tasks)
        with self.assertRaises(DecisionConflictError):
            store.apply_decision("decision-replay", empty_decision(), NOW)

    def test_title_evidence_preserves_empty_body_without_copying_title(self):
        decision = {**empty_decision(), "subscriptions": [self.new_subscription(field="title")]}
        store = self.open_store()
        message = self.make_message("title-only", "")
        message["title"] = "report tomorrow"
        MessageTreeService(store, QueueProcessor([decision])).ingest_message(message, now=NOW)
        self.assertEqual(store.get_message("title-only")["payload"]["body"], "")
        self.assertEqual(len(store.list_active_subscriptions()), 1)

    def test_mid_transaction_storage_failure_rolls_back_created_objects(self):
        decision = {**empty_decision(), "subscriptions": [self.new_subscription(), self.new_subscription()]}
        processor = QueueProcessor([decision, decision])
        store = self.open_store()
        service = MessageTreeService(store, processor)
        original_event = store._event
        calls = []

        def fail_second_event(*args):
            calls.append(args)
            if len(calls) == 2:
                raise RuntimeError("injected second event write failure")
            return original_event(*args)

        with patch.object(store, "_event", side_effect=fail_second_event):
            with self.assertRaisesRegex(RuntimeError, "injected second event write failure"):
                service.ingest_message(self.make_message("write-failure", "report tomorrow"), now=NOW)
        self.assertEqual(store.list_active_subscriptions(), [])
        self.assertEqual(store.get_message_edges("write-failure"), [])
        self.assertEqual(store.list_subscription_tasks("sub:write-failure:1"), [])
        self.assertEqual(store.get_subscription_events("sub:write-failure:1"), [])
        self.assertIsNone(store.get_message("write-failure")["decision"])
        self.assertEqual(len(store.claim_outbox(10, "atomic-recovery", NOW)), 1)
        service.retry_analysis("write-failure", now=NOW)
        self.assertEqual(len(store.list_active_subscriptions()), 2)

    def test_delayed_message_preserves_unknown_date_and_cancels_queued_retrieval(self):
        first = {**empty_decision(), "subscriptions": [self.new_subscription()]}
        store = self.open_store()
        processor = QueueProcessor([first])
        service = MessageTreeService(store, processor)
        service.ingest_message(self.make_message("delay-notice", "report tomorrow"), now=NOW)
        subscription_id = store.list_active_subscriptions()[0]["subscription_id"]
        processor.outcomes.append({**empty_decision(), "matches": [{
            "subscription_id": subscription_id, "action": "delayed",
            "evidence": {"quote": "delayed"},
        }]})
        service.ingest_message(self.make_message("delay-update", "delayed with date to follow"), now=NOW)
        self.assertEqual(store.get_subscription(subscription_id)["status"], "delayed")
        tasks = store.list_subscription_tasks(subscription_id)
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]["status"], "cancelled")
        event = store.get_subscription_events(subscription_id)[-1]
        self.assertEqual(event["new_status"], "delayed")
        self.assertEqual(event["message_id"], "delay-update")

    def test_lost_sa1_ack_retries_one_receiver_message_after_lease_expiry(self):
        store = self.open_store()
        message = self.make_message("lost-ack")
        MessageTreeService(store, QueueProcessor()).ingest_message(message, now=NOW)
        sa1_path = Path(self.tempdir.name) / "sa1.sqlite"
        adapter = SA1DeliveryAdapter(sa1_path)
        with patch.object(store, "ack_outbox", side_effect=RuntimeError("ACK write interrupted")):
            first = deliver_outbox(store, adapter, now=NOW, owner_id="first-worker")
        self.assertEqual(first["failed"], 1)
        self.assertEqual(first["delivered"], 0)
        reopened = Store(self.db_path)
        self.addCleanup(reopened.close)
        recovered = deliver_outbox(
            reopened, adapter, now="2026-12-14T18:02:00+08:00", owner_id="recovery-worker",
        )
        self.assertEqual(recovered["delivered"], 1)
        self.assertEqual(recovered["failed"], 0)
        self.assertEqual(reopened.claim_outbox(10, "third-worker", "2026-12-14T18:04:00+08:00"), [])
        receiver = sqlite3.connect(sa1_path)
        self.addCleanup(receiver.close)
        receiver.row_factory = sqlite3.Row
        rows = receiver.execute("SELECT message_id,payload_json FROM pipeline_inbox").fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["message_id"], message["id"])
        self.assertEqual(json.loads(rows[0]["payload_json"])["body"], message["body"])

    def test_unresolved_previous_result_analysis_blocks_later_empty_business_fail(self):
        store = self.open_store()
        processor = QueueProcessor([
            {**empty_decision(), "subscriptions": [self.new_subscription()]},
            RuntimeError("unresolved fetched-result analysis"),
        ])
        service = MessageTreeService(store, processor)
        service.ingest_message(self.make_message("pending-analysis-seed", "report tomorrow"), now=NOW)
        results = [
            FetchResult([self.make_message("unresolved-result", "report published")], False, "partial timeout"),
            FetchResult([], True),
        ]

        class Executor:
            def fetch(self, task, attempt_id):
                return results.pop(0)

        scheduler = Scheduler(store, service, Executor())
        scheduler.run_due_tasks("2026-12-15T09:00:00+08:00")
        scheduler.run_due_tasks("2026-12-15T09:02:00+08:00")
        self.assertEqual(len(store.list_pending_analysis()), 1)
        self.assertEqual(store.list_pending_analysis()[0]["message_id"], "unresolved-result")
        subscription = store.get_subscription("sub:pending-analysis-seed:1")
        self.assertEqual(subscription["status"], "pending")
        self.assertTrue(all(event["new_status"] != "fail" for event in store.get_subscription_events(subscription["subscription_id"])))

    def test_due_task_delay_with_or_without_date_survives_old_task_completion(self):
        for schedule in ("2026-12-16T09:00:00+08:00", None):
            with self.subTest(schedule=schedule):
                path = Path(self.tempdir.name) / f"delay-{bool(schedule)}.sqlite"
                store = Store(path)
                self.addCleanup(store.close)
                sid = "sub:delay-seed:1"
                match = {
                    "subscription_id": sid, "action": "delayed",
                    "evidence": {"quote": "delayed"},
                }
                if schedule:
                    match["scheduled_at"] = schedule
                processor = QueueProcessor([
                    {**empty_decision(), "subscriptions": [self.new_subscription()]},
                    {**empty_decision(), "matches": [match]},
                ])
                service = MessageTreeService(store, processor)
                service.ingest_message(self.make_message("delay-seed", "report tomorrow"), now=NOW)

                class Executor:
                    def fetch(inner, task, attempt_id):
                        text = "report delayed until tomorrow" if schedule else "report delayed, date unknown"
                        return FetchResult([self.make_message("delay-result", text)], True)

                Scheduler(store, service, Executor()).run_due_tasks("2026-12-15T09:00:00+08:00")
                self.assertEqual(store.get_subscription(sid)["status"], "delayed")
                self.assertEqual(store.get_subscription(sid).get("scheduled_at"), schedule)
                self.assertTrue(all(event["new_status"] != "fail" for event in store.get_subscription_events(sid)))

    def test_task_a_cancellation_prevents_same_batch_task_b_fetch(self):
        store = self.open_store()
        processor = QueueProcessor([
            {**empty_decision(), "subscriptions": [self.new_subscription(), self.new_subscription()]},
            {**empty_decision(), "matches": [{
                "subscription_id": "sub:batch-seed:2", "action": "cancelled",
                "evidence": {"quote": "cancelled"},
            }]},
            empty_decision(),
        ])
        service = MessageTreeService(store, processor)
        service.ingest_message(self.make_message("batch-seed", "report tomorrow"), now=NOW)
        calls = []

        class Executor:
            def fetch(inner, task, attempt_id):
                calls.append(task["subscription_id"])
                if len(calls) == 1:
                    return FetchResult([self.make_message("batch-cancellation", "cancelled B retrieval")], True)
                return FetchResult([], True)

        Scheduler(store, service, Executor()).run_due_tasks("2026-12-15T09:00:00+08:00")
        self.assertEqual(calls, ["sub:batch-seed:1"])
        task_b = store.list_subscription_tasks("sub:batch-seed:2")[0]
        self.assertEqual(task_b["status"], "cancelled")
        self.assertEqual(store.list_task_attempts(task_b["task_id"]), [])

    def test_process_crash_after_result_persistence_keeps_analysis_pending_on_recovery(self):
        script = '''
import os
import sys
from message_tree.contracts import FetchResult
from message_tree.scheduler import Scheduler
from message_tree.service import MessageTreeService
from message_tree.store import Store

class Processor:
    def analyze(self, message, active, now):
        if message['id'] == 'crash-seed':
            return {'schema_version': 1, 'matches': [], 'subscriptions': [{
                'target_description': 'Obtain report',
                'scheduled_at': '2026-12-15T09:00:00+08:00',
                'evidence': {'quote': 'report'},
            }]}
        os._exit(77)

class Executor:
    def fetch(self, task, attempt_id):
        return FetchResult([{'id': 'crashed-result', 'body': 'report published'}], True)

store = Store(sys.argv[1])
service = MessageTreeService(store, Processor())
service.ingest_message({'id': 'crash-seed', 'body': 'report tomorrow'}, now='2026-12-14T18:00:00+08:00')
Scheduler(store, service, Executor()).run_due_tasks('2026-12-15T09:00:00+08:00')
'''
        child = subprocess.run(
            [sys.executable, "-c", script, str(self.db_path)],
            capture_output=True, text=True, check=False, timeout=10,
        )
        self.assertEqual(child.returncode, 77, child.stderr)
        store = self.open_store()
        self.assertIsNotNone(store.get_message("crashed-result"))
        self.assertEqual(len(store.list_pending_analysis()), 1)

        class Executor:
            def fetch(self, task, attempt_id):
                raise AssertionError("durable fetch result must be recovered without another fetch")

        service = MessageTreeService(store, QueueProcessor([empty_decision()]))
        recovery = Scheduler(store, service, Executor()).run_due_tasks("2026-12-15T09:02:00+08:00")
        self.assertEqual(recovery["recovered"], 1)
        self.assertEqual(len(store.list_messages()), 2)
        subscription = store.get_subscription("sub:crash-seed:1")
        pending = store.list_pending_analysis()
        self.assertFalse(subscription["status"] == "fail" and pending)
        self.assertEqual(len(store.claim_outbox(10, "post-crash-delivery", "2026-12-15T09:02:00+08:00")), 2)

    def test_second_process_does_not_claim_tasks_while_scheduler_lock_is_held(self):
        store = self.open_store()
        MessageTreeService(store, QueueProcessor([
            {**empty_decision(), "subscriptions": [self.new_subscription()]},
        ])).ingest_message(self.make_message("locked-seed", "report tomorrow"), now=NOW)
        script = '''
import json
import sys
from message_tree.scheduler import Scheduler
from message_tree.service import MessageTreeService
from message_tree.store import Store

class NeverCalled:
    def analyze(self, *args):
        raise AssertionError('locked scheduler analyzed a result')
    def fetch(self, *args):
        raise AssertionError('locked scheduler fetched a task')

store = Store(sys.argv[1])
collaborator = NeverCalled()
result = Scheduler(store, MessageTreeService(store, collaborator), collaborator).run_due_tasks('2026-12-15T09:00:00+08:00')
print(json.dumps(result))
store.close()
'''
        with Path(f"{self.db_path}.scheduler.lock").open("a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            child = subprocess.run(
                [sys.executable, "-c", script, str(self.db_path)],
                capture_output=True, text=True, check=False, timeout=10,
            )
            fcntl.flock(handle, fcntl.LOCK_UN)
        self.assertEqual(child.returncode, 0, child.stderr)
        self.assertEqual(json.loads(child.stdout), {"executed": 0, "recovered": 0, "locked": True})
        task = store.list_subscription_tasks("sub:locked-seed:1")[0]
        self.assertEqual(task["status"], "queued")
        self.assertEqual(store.list_task_attempts(task["task_id"]), [])

    def test_anthropic_http_repair_roundtrip_persists_lineage_and_current_input_only(self):
        requests = []
        responses = [
            {"schema_version": "1", "matches": [], "subscriptions": []},
            empty_decision(),
        ]

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                requests.append({"path": self.path, "body": json.loads(raw)})
                decision = responses.pop(0)
                payload = json.dumps({
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": json.dumps(decision)}],
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        store = self.open_store()
        message = self.make_message("http-repair", "plain source text")
        try:
            with patch.dict(os.environ, {"LLM_API_KEY": "acceptance-fixture-key"}):
                processor = LLMProcessor(
                    model="acceptance-fixture-model", api="anthropic-messages",
                    base_url=f"http://127.0.0.1:{server.server_port}/v1", max_output_tokens=128,
                )
                MessageTreeService(store, processor).ingest_message(message, now=NOW)
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=5)
        self.assertEqual(len(requests), 2)
        self.assertTrue(all(request["path"].endswith("/messages") for request in requests))
        prefix = "Return only JSON. Input data:\n"
        initial_body = requests[0]["body"]
        repair_body = requests[1]["body"]
        initial_messages = initial_body["messages"]
        repair_messages = repair_body["messages"]
        self.assertEqual(initial_body["system"], repair_body["system"])
        self.assertEqual(initial_messages[0]["role"], "user")
        initial_content = initial_messages[0]["content"]
        self.assertTrue(initial_content.startswith(prefix))
        initial = json.loads(initial_content.removeprefix(prefix))
        self.assertEqual(initial, {"message": message, "now": NOW})
        self.assertEqual(repair_messages[0], initial_messages[0],
                         "repair must reuse the complete initial user input")
        self.assertEqual(repair_messages[1]["role"], "assistant")
        self.assertIn('"schema_version": "1"', repair_messages[1]["content"][0]["text"])
        self.assertEqual(repair_messages[2]["role"], "user")
        repair = json.loads(repair_messages[2]["content"].removeprefix(prefix))
        repair_context = repair.get("context", repair)
        self.assertEqual(repair_context["validation_errors"][0]["path"], "/schema_version")
        self.assertEqual(repair_context["repair_attempt"], 1)
        self.assertEqual(repair_context["allowed_paths"], ["/schema_version"])
        self.assertEqual(repair_body["max_tokens"], 128)
        self.assertNotIn("old-task-secret", json.dumps(repair_body, ensure_ascii=False))
        self.assertIn(message["body"], json.dumps(repair_body, ensure_ascii=False))
        runs = store.list_analysis_runs("http-repair")
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0]["status"], "completed")
        self.assertEqual([trace["stage"] for trace in runs[0]["traces"]], ["discovery"])
        self.assertEqual(len(runs[0]["traces"][0]["attempts"]), 2)
        self.assertEqual(store.list_pending_analysis(), [])

    def test_recovering_early_empty_window_result_still_fetches_at_window_end(self):
        store = self.open_store()
        subscription = self.new_subscription()
        subscription.pop("scheduled_at")
        subscription.update(
            window_start="2026-12-15T09:00:00+08:00",
            window_end="2026-12-15T10:00:00+08:00",
        )
        service = MessageTreeService(store, QueueProcessor([
            {**empty_decision(), "subscriptions": [subscription]},
        ]))
        service.ingest_message(self.make_message("window-recovery", "report tomorrow"), now=NOW)
        calls = []

        class Executor:
            def fetch(inner, task, attempt_id):
                calls.append(attempt_id)
                return FetchResult([], True)

        scheduler = Scheduler(store, service, Executor())
        with patch.object(scheduler, "_finish", side_effect=SystemExit("simulated process boundary")):
            with self.assertRaises(SystemExit):
                scheduler.run_due_tasks("2026-12-15T09:00:00+08:00")
        reopened = Store(self.db_path)
        self.addCleanup(reopened.close)
        recovery_service = MessageTreeService(reopened, QueueProcessor())
        Scheduler(reopened, recovery_service, Executor()).run_due_tasks("2026-12-15T10:00:00+08:00")
        self.assertEqual(len(calls), 2)
        task = reopened.list_subscription_tasks("sub:window-recovery:1")[0]
        attempts = reopened.list_task_attempts(task["task_id"])
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[-1]["started_at"], "2026-12-15T10:00:00+08:00")

    def test_early_fulfilled_task_still_ingests_matches_other_target_and_creates_new_target(self):
        store = self.open_store()
        processor = QueueProcessor([
            {**empty_decision(), "subscriptions": [self.new_subscription(), self.new_subscription()]},
            {**empty_decision(), "matches": [{
                "subscription_id": "sub:early-seed:1", "action": "fulfilled",
                "evidence": {"quote": "report"},
            }]},
            {**empty_decision(), "matches": [{
                "subscription_id": "sub:early-seed:2", "action": "fulfilled",
                "evidence": {"quote": "report"},
            }], "subscriptions": [{
                **self.new_subscription(), "scheduled_at": "2026-12-16T09:00:00+08:00",
            }]},
            empty_decision(),
        ])
        service = MessageTreeService(store, processor)
        service.ingest_message(self.make_message("early-seed", "report tomorrow"), now=NOW)
        service.ingest_message(self.make_message("external-early", "report published"), now=NOW)
        fetched = []

        class Executor:
            def fetch(inner, task, attempt_id):
                fetched.append(task["subscription_id"])
                return FetchResult([self.make_message(f"early-result-{len(fetched)}", "report published and next planned")], True)

        Scheduler(store, service, Executor()).run_due_tasks("2026-12-15T09:00:00+08:00")
        self.assertEqual(fetched, ["sub:early-seed:1", "sub:early-seed:2"])
        self.assertEqual([row["subscription_id"] for row in processor.calls[2][1]], ["sub:early-seed:2"])
        self.assertEqual(store.get_subscription("sub:early-seed:1")["status"], "fulfilled")
        self.assertEqual(store.get_subscription("sub:early-seed:2")["status"], "fulfilled")
        self.assertEqual([row["subscription_id"] for row in store.list_active_subscriptions()], ["sub:early-result-1:1"])
        self.assertEqual(len(store.list_messages()), 4)
        self.assertEqual(len(store.claim_outbox(10, "early-acceptance", "2026-12-15T09:02:00+08:00")), 4)

    def test_all_terminal_statuses_remain_excluded_from_later_analysis(self):
        store = self.open_store()
        processor = QueueProcessor([
            {**empty_decision(), "subscriptions": [self.new_subscription() for _ in range(3)]},
            {**empty_decision(), "matches": [
                {"subscription_id": "sub:terminal-seed:2", "action": "cancelled",
                 "evidence": {"quote": "report"}},
                {"subscription_id": "sub:terminal-seed:3", "action": "fulfilled",
                 "evidence": {"quote": "report"}},
            ]},
            empty_decision(),
        ])
        service = MessageTreeService(store, processor)
        service.ingest_message(self.make_message("terminal-seed", "report tomorrow"), now=NOW)
        service.ingest_message(self.make_message("terminal-update", "report cancelled and published"), now=NOW)

        class Executor:
            def fetch(inner, task, attempt_id):
                return FetchResult([], True)

        Scheduler(store, service, Executor()).run_due_tasks("2026-12-15T09:00:00+08:00")
        states = {store.get_subscription(f"sub:terminal-seed:{index}")["status"] for index in range(1, 4)}
        self.assertEqual(states, {"fail", "cancelled", "fulfilled"})
        history = {index: store.get_subscription_events(f"sub:terminal-seed:{index}") for index in range(1, 4)}
        service.ingest_message(self.make_message("terminal-later", "report update"), now="2026-12-15T10:00:00+08:00")
        self.assertEqual(processor.calls[-1][1], [])
        for index in range(1, 4):
            self.assertEqual(store.get_subscription_events(f"sub:terminal-seed:{index}"), history[index])

    def test_cli_subprocess_ingest_process_due_execute_deliver_and_tree(self):
        root = Path(self.tempdir.name)
        source = root / "source.json"
        source.write_text(json.dumps(self.make_message("cli-seed", "report tomorrow")), encoding="utf-8")
        factory = root / "acceptance_executor.py"
        factory.write_text(
            "from message_tree.contracts import FetchResult\n"
            "class Executor:\n"
            "    def fetch(self, task, attempt_id):\n"
            "        return FetchResult([{'id': 'cli-result', 'body': 'report published'}], True)\n"
            "def create():\n"
            "    return Executor()\n",
            encoding="utf-8",
        )
        inputs = []
        responses = [
            {**empty_decision(), "subscriptions": [self.new_subscription()]},
            empty_decision(),
            {"schema_version": 1, "absorbed_candidates": [], "matches": [{
                "subscription_id": "sub:cli-seed:1", "action": "fulfilled",
                "evidence": {"quote": "report"},
            }]},
        ]

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                content = request["messages"][0]["content"]
                inputs.append(json.loads(content.removeprefix("Return only JSON. Input data:\n")))
                decision = responses.pop(0)
                payload = json.dumps({
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": json.dumps(decision)}],
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        environment = {
            **os.environ,
            "LLM_API_KEY": "acceptance-fixture-key",
            "LLM_API": "anthropic-messages",
            "LLM_MODEL": "acceptance-fixture-model",
            "LLM_BASE_URL": f"http://127.0.0.1:{server.server_port}/v1",
            "PYTHONPATH": os.pathsep.join([str(root), str(Path.cwd())]),
        }

        def invoke(*arguments):
            result = subprocess.run(
                [sys.executable, "-m", "message_tree.cli", "--db", str(self.db_path), *arguments],
                capture_output=True, text=True, env=environment, timeout=10, check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            return json.loads(result.stdout)

        try:
            self.assertTrue(invoke("init")["initialized"])
            self.assertEqual(invoke("ingest", "--input", str(source), "--now", NOW)["analysis_status"], "pending")
            self.assertEqual(invoke("process", "--now", NOW, "--max-output-tokens", "128")["processed"], 1)
            due = invoke("due", "--now", "2026-12-15T09:00:00+08:00")
            self.assertEqual(len(due["tasks"]), 1)
            executed = invoke("run-due", "--now", "2026-12-15T09:00:00+08:00", "--executor-factory", "acceptance_executor:create", "--max-output-tokens", "128")
            self.assertEqual(executed["executed"], 1)
            delivered = invoke("deliver", "--sa1-db", str(root / "sa1.sqlite"), "--now", "2026-12-15T09:02:00+08:00")
            self.assertEqual(delivered["delivered"], 2)
            self.assertEqual(invoke("show", "cli-result")["message"]["raw_payload"]["body"], "report published")
            tree = invoke("tree", "cli-seed")
            self.assertEqual(tree["subscriptions"][0]["status"], "fulfilled")
            self.assertEqual(len(tree["tasks"]), 1)
            self.assertTrue(tree["edges"])
            self.assertEqual(len(tree["tasks"][0]["attempts"]), 1)
            self.assertEqual(len(tree["messages"]), 2)
            self.assertEqual(len(tree["deliveries"]), 2)
            history = tree["status_history"]["sub:cli-seed:1"]
            self.assertEqual([event["new_status"] for event in history], ["pending", "fulfilled"])
            self.assertEqual(history[-1]["message_id"], "cli-result")
            self.assertTrue(tree["paths"])
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=5)
        self.assertEqual(responses, [])
        self.assertEqual([item["message"]["id"] for item in inputs], ["cli-seed", "cli-result", "cli-result"])
        self.assertEqual([set(item) for item in inputs[:2]], [{"message", "now"}] * 2)
        self.assertEqual(inputs[2]["candidates"], [])
        self.assertEqual([item["subscription_id"] for item in inputs[2]["active_subscriptions"]], ["sub:cli-seed:1"])

    def test_llm_replay_gold_canary_never_reaches_request_or_business_database(self):
        root = Path(self.tempdir.name)
        split = root / "fixtures" / "development"
        split.mkdir(parents=True)
        message = self.make_message("canary-input")
        scenario = {
            "scenario_id": "isolated-canary", "split": "development", "initial_now": NOW,
            "message_ids": [message["id"]], "task_result_ids": [],
            "events": [{"type": "inject_external_message", "at": NOW, "message_id": message["id"]}],
        }
        canary = "GOLD_ONLY_CANARY_7c3f91"
        expected = {
            "scenario_id": scenario["scenario_id"], "subscription_status": [], "edges": [], "tasks": [],
            "deliveries": [{
                "event_id": f"message:{message['id']}", "message_id": message["id"],
                "status": "delivered", "attempts": 1,
                "receipt": {"event_id": f"message:{message['id']}", "message_id": canary,
                            "inserted": True, "status": "queued"},
            }],
        }
        (split / "scenarios.json").write_text(json.dumps([scenario]), encoding="utf-8")
        for filename, rows in {
            "messages.jsonl": [message], "task_results.jsonl": [], "expected.jsonl": [expected],
        }.items():
            (split / filename).write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                requests.append(self.rfile.read(int(self.headers["Content-Length"])).decode())
                payload = json.dumps({
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": json.dumps(empty_decision())}],
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        output = root / "run"
        try:
            result = subprocess.run(
                [sys.executable, "-m", "message_tree.cli", "replay", "--fixtures", str(split.parent),
                 "--split", "development", "--output", str(output), "--mode", "llm",
                 "--max-output-tokens", "128"],
                env={**os.environ, "LLM_API_KEY": "acceptance-fixture-key", "LLM_API": "anthropic-messages",
                     "LLM_MODEL": "acceptance-fixture-model", "LLM_BASE_URL": f"http://127.0.0.1:{server.server_port}/v1"},
                capture_output=True, text=True, timeout=10, check=False,
            )
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=5)
        self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
        self.assertEqual(len(requests), 1)
        self.assertNotIn(canary, requests[0])
        self.assertNotIn("expected.jsonl", requests[0])
        for filename in ("message_tree.sqlite", "sa1.sqlite"):
            database = sqlite3.connect(output / scenario["scenario_id"] / filename)
            try:
                self.assertNotIn(canary, "\n".join(database.iterdump()))
            finally:
                database.close()

    def test_duplicate_gold_keys_are_configuration_errors(self):
        from message_tree.replay import ReplayConfigurationError, compare_gold

        subscription = {"subscription_id": "sub:duplicate:1", "status": "fulfilled"}
        actual = {
            "scenario_id": "duplicate-gold", "subscription_status": [subscription],
            "edges": [], "tasks": [], "deliveries": [],
        }
        expected = {**actual, "subscription_status": [subscription, subscription]}
        with self.assertRaises(ReplayConfigurationError):
            compare_gold(expected, actual)

    def test_tool_error_retries_stop_at_limit_without_business_failure(self):
        store = self.open_store()
        service = MessageTreeService(store, QueueProcessor([
            {**empty_decision(), "subscriptions": [self.new_subscription()]},
        ]))
        service.ingest_message(self.make_message("retry-limit", "report tomorrow"), now=NOW)
        calls = []

        class Executor:
            def fetch(inner, task, attempt_id):
                calls.append(attempt_id)
                raise ConnectionError("fixture connection reset")

        scheduler = Scheduler(store, service, Executor(), max_attempts=2)
        scheduler.run_due_tasks("2026-12-15T09:00:00+08:00")
        scheduler.run_due_tasks("2026-12-15T09:02:00+08:00")
        scheduler.run_due_tasks("2026-12-15T10:00:00+08:00")
        self.assertEqual(len(calls), 2)
        task = store.list_subscription_tasks("sub:retry-limit:1")[0]
        self.assertEqual(task["status"], "failed")
        self.assertEqual(store.get_subscription("sub:retry-limit:1")["status"], "pending")
        attempts = store.list_task_attempts(task["task_id"])
        self.assertEqual(len(attempts), 2)
        self.assertTrue(all(attempt["error_type"] == "ConnectionError" for attempt in attempts))
        self.assertTrue(all(attempt["error"] == "fixture connection reset" for attempt in attempts))

    def test_checked_in_package_replays_every_scenario_in_both_splits(self):
        fixtures = Path(__file__).resolve().parents[1] / "testdata"
        for split in ("development", "holdout"):
            with self.subTest(split=split):
                scenarios = json.loads((fixtures / split / "scenarios.json").read_text(encoding="utf-8"))
                self.assertTrue(scenarios)
                output = Path(self.tempdir.name) / f"all-{split}"
                result = subprocess.run(
                    [sys.executable, "-m", "message_tree.cli", "replay", "--fixtures", str(fixtures),
                     "--split", split, "--output", str(output), "--mode", "stub"],
                    capture_output=True, text=True, timeout=30, check=False,
                )
                self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                report = json.loads((output / "report.json").read_text(encoding="utf-8"))
                self.assertEqual(report["summary"]["scenarios"], len(scenarios))
                self.assertEqual(report["summary"]["passed"], len(scenarios))
                self.assertEqual(report["summary"]["failed"], 0)
                self.assertEqual({row["scenario_id"] for row in report["scenarios"]},
                                 {row["scenario_id"] for row in scenarios})
                for scenario in report["scenarios"]:
                    self.assertEqual(scenario["engineering"]["status"], "PASS", scenario)
                    self.assertEqual(scenario["mismatches"], [], scenario)
                    self.assertEqual(scenario["model_quality"]["status"], "not_run")


if __name__ == "__main__":
    unittest.main()
