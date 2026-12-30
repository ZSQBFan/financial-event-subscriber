"""Business-entry repairs over serialized, local-only HTTP in all provider APIs.

Nothing replaces ModelAdapter.request or catalogue/tool execution.  Only urlopen
is intercepted, including the citation-fetch endpoint, so real request builders,
continuation histories, gates and SQLite commits remain under test.
"""
from copy import deepcopy
from dataclasses import dataclass
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.review import review_batch
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import load_object_index
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import seed_object
from demo_superagent1.tests.review_tree_fixture import seed_legacy_ticket
from fes_shared.tests.wire import PROTOCOLS


@dataclass
class ToolReply:
    name: str
    arguments: dict
    identity: str


class LocalRepairWire:
    """A strict provider/server fixture; the application executes all tool calls."""

    def __init__(self, api, replies):
        self.api = api
        self.replies = list(replies)
        self.bodies = []
        self.fetches = []

    @staticmethod
    def response(data):
        result = io.BytesIO(json.dumps(data, ensure_ascii=False).encode())
        result.headers = {'Content-Type': 'application/json'}
        return result

    def __call__(self, request, **kwargs):
        if not request.full_url.startswith('http://127.0.0.1:9/'):
            raise AssertionError('External HTTP blocked by repair fixture: ' + request.full_url)
        body = json.loads(request.data)
        if request.full_url.endswith('/tools/fetch'):
            self.fetches.append(body)
            return self.response({'url': body['url'], 'content': 'WirePump is a stable pump product.'})
        self.bodies.append(body)
        if len(self.bodies) > len(self.replies):
            raise AssertionError('Unexpected additional model request')
        reply = self.replies[len(self.bodies) - 1]
        if isinstance(reply, ToolReply):
            if self.api == 'openai-chat':
                data = {'choices': [{'message': {'role': 'assistant', 'content': None, 'tool_calls': [{
                    'id': reply.identity, 'type': 'function', 'function': {
                        'name': reply.name, 'arguments': json.dumps(reply.arguments)}}]}}]}
            elif self.api == 'openai-responses':
                data = {'status': 'completed', 'output': [{'type': 'function_call', 'call_id': reply.identity,
                        'name': reply.name, 'arguments': json.dumps(reply.arguments)}]}
            else:
                data = {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': reply.identity,
                        'name': reply.name, 'input': reply.arguments}]}
        else:
            text = json.dumps(reply, ensure_ascii=False)
            if self.api == 'openai-chat':
                data = {'choices': [{'message': {'role': 'assistant', 'content': text}}]}
            elif self.api == 'openai-responses':
                data = {'status': 'completed', 'output': [{'type': 'message', 'role': 'assistant',
                        'content': [{'type': 'output_text', 'text': text}]}]}
            else:
                data = {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}
        return self.response(data)

    def messages(self, body):
        return body['input'] if self.api == 'openai-responses' else body['messages']

    def tool_result(self, body, identity):
        matches = []
        for row in self.messages(body):
            if row.get('role') == 'tool' and row.get('tool_call_id') == identity:
                matches.append(row['content'])
            if row.get('type') == 'function_call_output' and row.get('call_id') == identity:
                matches.append(row['output'])
            if isinstance(row.get('content'), list):
                matches.extend(block['content'] for block in row['content']
                               if block.get('type') == 'tool_result' and block.get('tool_use_id') == identity)
        if len(matches) != 1:
            raise AssertionError(f'Expected one tool result for {identity}, received {matches!r}')
        return json.loads(matches[0])

    @staticmethod
    def tools(body):
        return {row.get('name') or row['function']['name'] for row in body.get('tools', [])}


class RepairWireCasesTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {
            'LLM_API_KEY': 'offline-wire-key', 'DEEPSEEK_API_KEY': 'offline-wire-key',
            'DEEPSEEK_BASE_URL': 'http://127.0.0.1:9',
        }, clear=True))

    def database(self):
        db = Database(':memory:')
        self.addCleanup(db.close)
        return db

    def pipeline_database(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        db = Database(directory / 'source.sqlite')
        self.addCleanup(db.close)
        return db

    @staticmethod
    def model(api):
        return ModelAdapter('live', taxonomy='hierarchical', model='wire-fixture', api=api,
                            base_url='http://127.0.0.1:9/v1', max_output_tokens=1000)

    def test_duplicate_tagger_node_can_discover_actual_child_during_structure_repair(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                db = self.pipeline_database()
                root = seed_object(db, 'WireSector')
                child = seed_object(db, 'WireProduct', [root])
                source = {'id': 'duplicate-' + api, 'title': 'WireSector WireProduct'}
                original = {'paths': [{'why': 'Both source objects are explicit.', 'nodes': [
                    {'object_id': root, 'quote': 'WireSector'},
                    {'object_id': root, 'quote': 'WireProduct'},
                ]}]}
                repair = {'patches': [{'path': '/paths/0/nodes/1/object_id', 'value': child}]}
                wire = LocalRepairWire(api, [original, ToolReply(
                    'object_children', {'parent_ids': [root]}, 'repair-child'), repair])
                model = self.model(api)
                aw = ModelResult({'decision': 'approve', 'message_assessments': [
                    {'message_id': source['id'], 'applicability': 'applies',
                     'reason': 'The source explicitly names both path objects.'}]},
                    'fake', 'fixture', 'AW fixture', 0)
                with patch('urllib.request.urlopen', side_effect=wire):
                    with patch.object(model, 'review_aw', return_value=aw):
                        enqueue(db, source)
                        outcome = run_pipeline(db, model,
                                              lambda payload: {'event_id': payload['event_id']},
                                              taggers=1, reviewers=1, poll_interval=.001)
                self.assertEqual(outcome['delivered'], 1, outcome)
                self.assertEqual(len(wire.bodies), 3, outcome)
                initial = wire.messages(wire.bodies[0])
                self.assertNotIn(child, json.dumps(initial))
                resumed = wire.messages(wire.bodies[2])
                self.assertEqual(initial, resumed[:len(initial)])
                self.assertIn('repair-child', json.dumps(resumed))
                self.assertIn(child, json.dumps(resumed))
                self.assertNotIn('unexpected tool calls', json.dumps(resumed))
                children = wire.tool_result(wire.bodies[2], 'repair-child')
                self.assertEqual([row['id'] for row in children['children'][root]], [child])
                self.assertEqual(children['unknown_ids'], [])
                paths = load_paths(db, source['id'])
                self.assertEqual([[node['object_id'] for node in row['nodes']] for row in paths],
                                 [[root, child]], outcome)
                self.assertEqual(db.one('SELECT count(*) FROM tickets')[0], 0)
                self.assertEqual(db.all('PRAGMA foreign_key_check'), [])

    def seed_worker_ticket(self, db, model, api):
        source = {'id': 'worker-' + api, 'title': 'WirePump'}
        seed_legacy_ticket(db, source, {'name': 'WirePump', 'quote': 'WirePump',
                                        'scope_hint': 'Pump product'})
        return source

    @staticmethod
    def worker_decision(parent=None):
        decision = {'decision': 'approve', 'kind': 'object', 'tag_name': 'WirePump', 'aliases': [],
                    'one_liner': 'Pump product', 'scope_hint': 'Pump product',
                    'research_body': 'WirePump is a stable pump product.',
                    'external_citations': [{'source_url': 'https://www.cmegroup.com/wire-pump',
                                            'quote': 'WirePump is a stable pump product.'}]}
        if parent:
            decision['placement'] = {'parent_ids': [parent]}
        return decision

    def test_worker_unshown_nonroot_parent_can_be_read_in_continuous_repair_and_committed(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                db = self.database()
                root = seed_object(db, 'UnrelatedRoot')
                branch = seed_object(db, 'IntermediateGroup', [root])
                parent = seed_object(db, 'UnshownParent', [branch])
                model = self.model(api)
                self.seed_worker_ticket(db, model, api)
                decision = self.worker_decision(parent)
                revised = deepcopy(decision)
                revised['edge_reviews'] = [dict(child_id='target', parent_id=parent,
                    relation_type='scope_inclusion', fully_covered=True, exclusion_conflict=False,
                    reason='The parent subscription covers all pump events.')]
                url = decision['external_citations'][0]['source_url']
                wire = LocalRepairWire(api, [
                    ToolReply('web_fetch', {'url': url}, 'source-fetch'), decision,
                    ToolReply('object_details', {'object_ids': [parent]}, 'read-unshown-parent'),
                    revised,
                ])
                with patch('urllib.request.urlopen', side_effect=wire):
                    outcome = review_batch(db, model, concurrency=1)[0]
                self.assertGreaterEqual(len(wire.bodies), 3, outcome)
                self.assertIn('object_details', wire.tools(wire.bodies[2]), outcome)
                self.assertEqual(wire.tools(wire.bodies[2]), {
                    'object_details', 'object_lookup', 'object_children', 'review_catalog'})
                self.assertEqual(len(wire.bodies), 4, outcome)
                first = wire.messages(wire.bodies[0])
                self.assertNotIn(parent, json.dumps(first), 'Parent must genuinely be unshown initially')
                resumed = wire.messages(wire.bodies[3])
                self.assertEqual(first, resumed[:len(first)])
                self.assertIn('read-unshown-parent', json.dumps(resumed))
                self.assertIn('/edge_reviews', json.dumps(resumed))
                self.assertIn('/placement/parent_ids', json.dumps(resumed))
                self.assertIn('UnshownParent', json.dumps(resumed))
                self.assertNotIn('unexpected tool calls', json.dumps(resumed))
                details = wire.tool_result(wire.bodies[3], 'read-unshown-parent')
                self.assertEqual(details['objects'][parent]['name'], 'UnshownParent')
                self.assertEqual(details['objects'][parent]['scope_hint'], 'UnshownParent')
                self.assertEqual(details['unknown_ids'], [])
                self.assertEqual(outcome.get('action'), 'new', outcome)
                product = next(row for row in load_object_index(db) if row['name'] == 'WirePump')
                self.assertEqual(product['parents'], [parent])
                self.assertEqual(db.one('SELECT status FROM tickets')[0], 'completed')
                self.assertEqual(wire.fetches, [{'url': url}])
                self.assertEqual(db.all('PRAGMA foreign_key_check'), [])

    def test_ordinary_tagger_quote_repair_has_no_tools(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                db = self.pipeline_database()
                identity = seed_object(db, 'WireSector')
                source = {'id': 'quote-' + api, 'title': 'WireSector'}
                original = {'paths': [{'why': 'Explicit object.', 'nodes': [
                    {'object_id': identity, 'quote': 'not in this source'}]}]}
                wire = LocalRepairWire(api, [original, {'patches': [
                    {'path': '/paths/0/nodes/0/quote', 'value': 'WireSector'}]}])
                aw = ModelResult({'decision': 'approve', 'message_assessments': [
                    {'message_id': source['id'], 'applicability': 'applies',
                     'reason': 'The source explicitly names the object.'}]},
                    'fake', 'fixture', 'AW fixture', 0)
                with patch('urllib.request.urlopen', side_effect=wire):
                    model = self.model(api)
                    with patch.object(model, 'review_aw', return_value=aw):
                        enqueue(db, source)
                        outcome = run_pipeline(db, model,
                                              lambda payload: {'event_id': payload['event_id']},
                                              taggers=1, reviewers=1, poll_interval=.001)
                self.assertEqual(outcome['delivered'], 1, outcome)
                self.assertEqual(len(wire.bodies), 2, outcome)
                self.assertEqual(wire.tools(wire.bodies[1]), set())
                self.assertEqual(load_paths(db, source['id'])[0]['nodes'][0]['quote'], 'WireSector')

    def test_ordinary_worker_kind_repair_has_no_tools(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                db = self.database()
                model = self.model(api)
                self.seed_worker_ticket(db, model, api)
                original = self.worker_decision()
                del original['kind']
                url = original['external_citations'][0]['source_url']
                wire = LocalRepairWire(api, [ToolReply('web_fetch', {'url': url}, 'source-fetch'), original,
                                           {'patches': [{'path': '/kind', 'value': 'object'}]}])
                with patch('urllib.request.urlopen', side_effect=wire):
                    outcome = review_batch(db, model, concurrency=1)[0]
                self.assertEqual(len(wire.bodies), 3, outcome)
                self.assertEqual(wire.tools(wire.bodies[2]), set())
                self.assertEqual(outcome.get('action'), 'new', outcome)
                stored = json.loads(db.one('SELECT decision_json FROM tickets')[0])
                self.assertEqual(stored, {**deepcopy(original), 'kind': 'object'})


if __name__ == '__main__':
    unittest.main()
