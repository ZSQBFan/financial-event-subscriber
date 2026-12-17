"""Offline prompt contracts; these checks do not measure model compliance."""
import json
import unittest

from demo_superagent1.prompts import load_prompt, tagger_prompt


class TaggerPromptEvidenceTests(unittest.TestCase):
    def test_current_message_evidence_rules_survive_outputless_repair_prompt(self):
        for include_output in (True, False):
            with self.subTest(include_output=include_output):
                prompt = tagger_prompt(include_output=include_output)
                for rule in ('主体、关系、状态、范围', '逐字引用出现只是必要条件',
                             '历史工单、其他消息或标签共现', '不构成当前消息证据',
                             '省略该标签或提案'):
                    self.assertIn(rule, prompt)

    def test_weak_overlap_or_nonfinal_status_does_not_establish_specific_fact(self):
        prompt = tagger_prompt(include_output=False)
        for rule in ('弱关键词重叠', '被否定、预测或待审', '不得升级为已批准',
                     '按其真实状态', '更宽或不同范围的对象'):
            self.assertIn(rule, prompt)

    def test_contrast_examples_have_supported_quotes_and_only_contract_fields(self):
        prompt = tagger_prompt(include_output=False)
        examples = [line for line in prompt.splitlines() if line.startswith('判例：')]
        cases = [
            ('The company aims to reduce data-center power costs.', []),
            ('Amazon announced a data-center investment in Pennsylvania.', ['pa-investment']),
            ('The permit application is pending review.', []),
            ('The permit application was approved.', ['permit-approved']),
        ]
        self.assertEqual(len(examples), len(cases))
        for line, (quote, object_ids) in zip(examples, cases):
            with self.subTest(quote=quote):
                self.assertIn('正文=' + json.dumps(quote), line)
                result = json.loads(line.split('输出：', 1)[1])
                self.assertEqual(set(result), {'tags', 'proposals'})
                self.assertEqual(result['proposals'], [])
                self.assertEqual([tag['object_id'] for tag in result['tags']], object_ids)
                for tag in result['tags']:
                    self.assertEqual(set(tag), {'object_id', 'quote', 'why'})
                    self.assertEqual(tag['quote'], quote)
                    self.assertTrue(tag['why'])

    def test_directory_workflow_and_json_output_contract_remain_available(self):
        rules = tagger_prompt(include_output=False)
        output = load_prompt('object-tagging-output')
        self.assertEqual(tagger_prompt(), rules + '\n\n' + output)
        for instruction in ('full_object_index', 'root_objects', 'object_children',
                            'object_lookup', 'parent_ids', 'object_id', 'assignable=true'):
            self.assertIn(instruction, rules)
        for instruction in ('单个字段内的连续逐字原文', 'tags=[] 时仍可有 proposals',
                            'suggested_parent_ids 可省略或填 []'):
            self.assertIn(instruction, output)


if __name__ == '__main__':
    unittest.main()
