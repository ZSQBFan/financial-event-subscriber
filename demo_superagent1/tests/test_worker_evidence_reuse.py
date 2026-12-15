import json
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.flow.intake import ingest_message
from demo_superagent1.flow.review import review_batch
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import ensure_object
from demo_superagent1.prompts import worker_prompt


class WorkerEvidenceReuseTests(unittest.TestCase):
    def test_prompt_defaults_to_committed_tagger_quotes(self):
        prompt = worker_prompt({'kind': 'object'})
        self.assertIn('默认复用 evidence 中 Tagger 已提交的 quote', prompt)
        self.assertIn('citations 可省略或给 []', prompt)
        reuse_example = next(line for line in prompt.splitlines() if line.startswith('- 复用：'))
        self.assertNotIn('"citations"', reuse_example)

    def test_review_commits_original_quote_without_extra_citations(self):
        class ProposalModel(ModelAdapter):
            def tag(self, message, index, feedback=None):
                result = super().tag(message, index, feedback)
                result.payload = {'tags': [], 'proposals': [
                    {'name': 'Equipment docket', 'quote': 'CDU test',
                     'scope_hint': 'Track equipment testing reports'}]}
                return result

        db = Database(':memory:')
        self.addCleanup(db.close)
        message = {'id': 'reuse', 'title': 'Equipment report', 'body': 'A supplier submitted a CDU test.'}
        ingest_message(db, message, ProposalModel())
        with db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                         ('CDU', 'object', '[]', 'CDU equipment', 'Includes CDU equipment testing',
                          'active', 'fixture', 'now', None))
            ensure_object(conn, 'CDU')
        model = ModelAdapter('live')
        decision = {'decision': 'approve', 'kind': 'object', 'tag_name': 'CDU', 'aliases': [],
                    'research_body': 'The existing equipment object covers the reported test.'}
        with patch.object(model, 'request', return_value=ModelResult(decision, 'live', 'fixture', '', 0)) as request:
            result, = review_batch(db, model, concurrency=1)
        self.assertEqual(result['action'], 'attach')
        request.assert_called_once()
        self.assertEqual(request.call_args.args[1]['evidence'][0]['quote'], 'CDU test')
        self.assertEqual(tuple(db.one('SELECT tag_name,quote FROM message_tags')), ('CDU', 'CDU test'))
        self.assertEqual(db.one('SELECT count(*) FROM external_citations')[0], 0)
        saved = json.loads(db.one('SELECT raw_json FROM worker_decisions')[0])
        self.assertNotIn('citations', saved)


if __name__ == '__main__':
    unittest.main()
