import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1 import prompts
from demo_superagent1.model import ModelAdapter, ModelResult


class PromptTests(unittest.TestCase):
    def setUp(self):
        self.template_dir = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(prompts, '_PROMPT_DIR', self.template_dir))
        self.enterContext(patch.dict('os.environ', {'LLM_API_KEY': ''}))
        self.model = ModelAdapter('live', model='fixture', base_url='')
        self.template('user-input-prefix', 'JSON 输入：\n')

    def template(self, name, text):
        (self.template_dir / f'{name}.txt').write_text(text, encoding='utf-8')

    def test_path_audit_has_distinct_prompt_version(self):
        self.assertTrue(prompts.PROMPT_VERSION.startswith('tagging-paths-'), prompts.PROMPT_VERSION)

    def test_rewrite_prompt_covers_excess_assessments(self):
        text = (Path(prompts.__file__).parent / 'worker-rewrite-suffix.txt').read_text(encoding='utf-8')
        self.assertIn('message_assessments', text)
        self.assertIn('当前工单', text)
        self.assertIn('完整审核 JSON', text)

    def test_router_and_user_prefix_reload_between_requests(self):
        routing = {'attach_candidate_ids': [], 'pending_query_results': []}
        self.template('router-prompt', '原路由说明\n')
        before = self.model.plan_proposal({}, {}, routing)
        self.template('router-prompt', '更新后的路由说明\n')
        self.template('user-input-prefix', '新输入：\n')
        after = self.model.plan_proposal({}, {}, routing)

        self.assertEqual(json.loads(before.prompt)['system'], '原路由说明')
        request = json.loads(after.prompt)
        self.assertEqual(request['system'], '更新后的路由说明')
        self.assertEqual(request['user'], '新输入：\n' + json.dumps(request['context'], ensure_ascii=False))
        self.assertNotEqual(before.params['prompt_sha256'], after.params['prompt_sha256'])

    def test_worker_shares_rules_and_preserves_legacy_separator(self):
        self.template('worker-object-intro', '分层说明\n')
        self.template('worker-legacy-intro', '历史说明\n')
        self.template('worker-review-output', '\n')
        self.template('worker-review-rules', '共享规则\n')
        self.assertEqual(prompts.worker_prompt({'kind': 'object'}), '分层说明\n共享规则')
        self.assertEqual(prompts.worker_prompt({'kind': 'entity'}), '历史说明\n共享规则\n')
        self.template('worker-review-rules', '新规则\n')
        self.assertEqual(prompts.worker_prompt({'kind': 'object'}), '分层说明\n新规则')

    def test_repair_variants_use_separate_files(self):
        self.template('object-tagging-prompt', '分层打标\n')
        self.template('object-tagging-output', '完整标签结构\n')
        self.template('repair-regenerate', '重出完整结果\n')
        self.template('repair-fields', '修复字段\n')
        self.template('tagger-field-repair-suffix', '目录边界\n')
        original = ModelResult(None, 'live', 'fixture', '', 0)
        full = self.model.repair_tag({}, [], original, {}, draft=None)
        fields = self.model.repair_tag({}, [], original, {}, draft={})
        self.assertIn('完整标签结构', json.loads(full.prompt)['system'])
        self.assertIn('重出完整结果', json.loads(full.prompt)['system'])
        self.assertIn('修复字段', json.loads(fields.prompt)['system'])
        self.assertNotIn('完整标签结构', json.loads(fields.prompt)['system'])

    def test_worker_fields_excludes_full_schema_and_rewrite_keeps_it(self):
        for name, text in [('worker-object-intro', '对象规则'), ('worker-review-rules', '共享规则'),
                           ('worker-review-output', '完整审核结构'), ('repair-fields', '字段补丁'),
                           ('worker-field-repair-suffix', '字段细则'), ('worker-rewrite-suffix', '重写原稿')]:
            self.template(name, text + '\n')
        ticket = {'kind': 'object'}
        original = ModelResult(None, 'live', 'fixture', '', 0)
        fields = self.model.repair_review(ticket, [], [], original, {}, draft={})
        rewrite = self.model.repair_review(ticket, [], [], original, {}, draft={}, rewrite=True)
        self.assertIn('共享规则', json.loads(fields.prompt)['system'])
        self.assertNotIn('完整审核结构', json.loads(fields.prompt)['system'])
        self.assertIn('完整审核结构', json.loads(rewrite.prompt)['system'])
