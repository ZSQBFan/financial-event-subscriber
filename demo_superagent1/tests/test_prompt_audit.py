import json
import unittest

from demo_superagent1.flow.worker import _merge_materials
from demo_superagent1.model import _parse_model_object
from demo_superagent1.output_repair import json_error
from demo_superagent1.prompts import worker_prompt


class PromptAuditTests(unittest.TestCase):
    def test_object_review_requires_finest_supported_path(self):
        prompt = worker_prompt({'kind': 'object'})
        self.assertIn('同一父子路径只挂原文支持的最细对象', prompt)
        self.assertIn('全部不适用时输出 reject', prompt)

    def test_supplement_requires_self_contained_materials(self):
        first = {'source_url': 'https://a.test'}
        second = {'source_url': 'https://b.test'}
        original = {'external_citations': [first, second], 'research_body': 'Research'}
        partial = _merge_materials(original, {'external_citations': [{'quote': 'B'}]})
        self.assertEqual([first, second], partial['external_citations'])
        full = _merge_materials(original, {'external_citations': [{**second, 'quote': 'B'}]})
        self.assertEqual([first, {**second, 'quote': 'B'}], full['external_citations'])

    def test_fence_errors_reveal_the_specific_defect(self):
        cases = [('```json\n{}\n```\nNotes', '尾随正文'),
                 ('```json\n{}\n```\n```json\n{}\n```', '多个代码块'),
                 ('```json\n{bad}\n```', '围栏内 JSON')]
        for text, expected in cases:
            with self.subTest(text=text):
                with self.assertRaises(json.JSONDecodeError) as error:
                    _parse_model_object(text)
                self.assertIn(expected, json_error(text, error.exception))
