import json
import unittest

from demo_superagent1.flow.worker import _merge_materials
from demo_superagent1.model import _parse_model_object
from demo_superagent1.output_repair import json_error
from demo_superagent1.prompts import worker_prompt


class PromptAuditTests(unittest.TestCase):
    def test_sibling_topics_branch_and_supported_middle_levels_are_kept(self):
        from demo_superagent1.prompts import tagger_prompt
        example = next((line for line in tagger_prompt().splitlines() if line.startswith('判例：并列分项')), None)
        self.assertIsNotNone(example)
        paths = json.loads(example.split('输出：', 1)[1])['paths']
        self.assertEqual([[node['name'] for node in path['nodes']] for path in paths],
                         [['货运量', '公路货运量'], ['货运量', '铁路货运量']])
        prompt = worker_prompt({'kind': 'object'})
        self.assertIn('保留有原文证据的中层', prompt)
        self.assertIn('设备本身与设备某一方面', prompt)

    def test_object_review_requires_every_supported_original_path_node(self):
        prompt = worker_prompt({'kind': 'object'})
        self.assertIn('path_review', prompt)
        self.assertIn('每一级均直接挂标', prompt)
        self.assertIn('目录专用上级', prompt)
        self.assertNotIn('只挂原文支持的最细对象', prompt)
        self.assertNotIn('纯分组', prompt)
        self.assertIn('全部不适用时输出 reject', prompt)

    def test_supplement_requires_self_contained_materials(self):
        first = {'source_url': 'https://a.test'}
        second = {'source_url': 'https://b.test'}
        original = {'external_citations': [first, second], 'research_body': 'Research'}
        partial = _merge_materials(original, {'external_citations': [{'quote': 'B'}]})
        self.assertEqual([first, second], partial['external_citations'])
        full = _merge_materials(original, {'external_citations': [{**second, 'quote': 'B'}]})
        self.assertEqual([first, {**second, 'quote': 'B'}], full['external_citations'])

    def test_output_prompt_demonstrates_supported_path_refs_and_directory_reattachment(self):
        from pathlib import Path
        prompt = (Path(__file__).parents[1] / 'prompts' / 'worker-review-output.txt').read_text()
        example = json.loads(prompt.split('```json\n', 1)[1].split('\n```', 1)[0])
        prefix_refs = {row['ref'] for row in example['path_review'] if row['action'] == 'new'}
        self.assertEqual(2, len(prefix_refs))
        self.assertTrue(any(move['child_id'] in prefix_refs and set(move['add_parent_ids']) & prefix_refs
                            for move in example['placement']['reparent']))
        self.assertTrue(example['placement']['new_nodes'])
        self.assertTrue(any(move['remove_parent_ids'] for move in example['placement']['reparent']))

    def test_worker_prioritizes_stable_nodes_edges_and_observed_sources(self):
        from pathlib import Path
        directory = Path(__file__).parents[1] / 'prompts'
        intro = (directory / 'worker-object-intro.txt').read_text()
        rules = (directory / 'worker-review-rules.txt').read_text()
        output = (directory / 'worker-review-output.txt').read_text()
        self.assertIn('稳定对象', intro.splitlines()[0])
        self.assertIn('明确包含时应当显式建边', intro)
        self.assertIn('各方面', intro)
        self.assertIn('真实调用', rules)
        self.assertIn('工具实际返回', output)
        self.assertIn('逐字复制', output)
        for old_example in ('NVIDIA', 'Blackwell', 'Hopper', 'https://example.test', '独立查询维度'):
            self.assertNotIn(old_example, intro + rules + output)

    def test_worker_prompt_makes_external_citations_conditional_on_research(self):
        from pathlib import Path
        directory = Path(__file__).parents[1] / 'prompts'
        rules = (directory / 'worker-review-rules.txt').read_text()
        output = (directory / 'worker-review-output.txt').read_text()
        self.assertIn('当前消息原文和已读目录足以支持判决时（包括新建、改名、合并、别名、path_review 或 placement）填写空数组', rules)
        self.assertIn('若明确需要外部研究，必须先 web_fetch 并提交可核对的正文引文', output)

    def test_fence_errors_reveal_the_specific_defect(self):
        cases = [('```json\n{}\n```\nNotes', '尾随正文'),
                 ('```json\n{}\n```\n```json\n{}\n```', '多个代码块'),
                 ('```json\n{bad}\n```', '围栏内 JSON')]
        for text, expected in cases:
            with self.subTest(text=text):
                with self.assertRaises(json.JSONDecodeError) as error:
                    _parse_model_object(text)
                self.assertIn(expected, json_error(text, error.exception))
