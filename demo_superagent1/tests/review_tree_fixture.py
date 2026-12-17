"""Isolated, offline SA1 review fixtures with a shared multi-parent catalogue."""
from pathlib import Path
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.flow.intake import ingest_message
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import load_object_index
from scripts.sa1_replay import seed_catalogue


CATALOGUE = Path(__file__).resolve().parents[1] / 'testdata' / 'review_trees' / 'catalogue.json'


class TreeCase(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        seed_catalogue(self.db, CATALOGUE.read_bytes())
        self.ids = {node['name']: node['id'] for node in load_object_index(self.db)}

    def propose(self, mid, name, parent='NVIDIA', *, body=None):
        message = {'id': mid, 'title': name, 'body': name if body is None else body}
        proposal = {'name': name, 'quote': name, 'scope_hint': name,
                    'suggested_parent_ids': [self.ids[parent]] if parent else []}
        model = ModelAdapter('fake')
        result = ModelResult({'tags': [], 'proposals': [proposal]}, 'fake', 'fixture', '', 0)
        with patch.object(model, 'tag', return_value=result):
            outcome = ingest_message(self.db, message, model)
        self.assertEqual(outcome['status'], 'waiting_review', outcome)
        ticket, = self.db.all('''SELECT t.* FROM tickets t JOIN ticket_evidence e ON e.ticket_id=t.id
                                 WHERE e.message_id=?''', (mid,))
        return dict(ticket)
