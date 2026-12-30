"""Offline prompt contracts; these checks do not measure model compliance."""
import json
import unittest

from demo_superagent1.prompts import load_prompt, tagger_prompt


class TaggerPromptEvidenceTests(unittest.TestCase):
    def test_current_message_evidence_rules_survive_outputless_repair_prompt(self):
        for include_output in (True, False):
            with self.subTest(include_output=include_output):
                prompt = tagger_prompt(include_output=include_output)
                for rule in ('主体、关系、状态和范围', '逐字引用只是必要条件',
                             '历史工单、其他消息、标签共现', '不能构成当前消息证据',
                             '省略该对象或路径'):
                    self.assertIn(rule, prompt)

    def test_weak_overlap_or_nonfinal_status_does_not_establish_specific_fact(self):
        prompt = tagger_prompt(include_output=False)
        for rule in ('弱关键词重叠', '被否定、预测或待审', '按原文真实状态处理',
                     '方向、幅度、时间窗', '事件长名称'):
            self.assertIn(rule, prompt)

    def test_examples_use_paths_only_and_each_node_has_article_evidence(self):
        prompt = tagger_prompt(include_output=False)
        examples = [line for line in prompt.splitlines() if line.startswith('判例：')]
        self.assertGreaterEqual(len(examples), 4)
        for line in examples:
            with self.subTest(example=line):
                result = json.loads(line.split('输出：', 1)[1])
                self.assertEqual(set(result), {'paths'})
                for path in result['paths']:
                    self.assertTrue(path['why'])
                    self.assertTrue(path['nodes'])
                    for node in path['nodes']:
                        self.assertTrue(node['quote'])
                        self.assertTrue(node.get('object_id') or node.get('name'))

    def test_model_facing_contract_has_no_legacy_top_level_fields(self):
        prompt = tagger_prompt()
        self.assertIn('唯一顶层字段为 paths', prompt)
        self.assertNotIn('tags', prompt)
        self.assertNotIn('proposals', prompt)

    def test_catalog_intents_are_explicit_path_fields_not_adjacency(self):
        prompt = tagger_prompt()
        for rule in ('catalog_requests', 'suggested_parent_ids', '共现或相邻不构成目录父子边',
                     'message_id、source 和 path_id 由程序绑定'):
            self.assertIn(rule, prompt)

    def test_prompt_requires_singletons_and_preserves_mixed_chains(self):
        prompt = tagger_prompt()
        for rule in ('单点也必须输出一条只有一个节点的路径',
                     '公司、产品族和具体产品',
                     '空目录中的多层路径',
                     '混合多链',
                     '同名的不同路径',
                     '事件长名称',
                     '不要从目录补齐'):
            self.assertIn(rule, prompt)

    def test_directory_workflow_and_json_output_contract_remain_available(self):
        rules = tagger_prompt(include_output=False)
        output = load_prompt('object-tagging-output')
        self.assertEqual(tagger_prompt(), rules + '\n\n' + output)
        for instruction in ('full_object_index', 'root_objects', 'object_children',
                            'object_lookup', 'parent_ids', 'object_id', 'assignable=true'):
            self.assertIn(instruction, rules)
        for instruction in ('单个字段内的连续逐字原文', '单点也必须是一条单节点路径',
                            '唯一顶层字段为 paths'):
            self.assertIn(instruction, output)

    def test_path_output_requires_ordered_nodes_and_article_evidence(self):
        rules = tagger_prompt(include_output=False)
        output = load_prompt('object-tagging-output')
        for instruction in ('paths', '按原文明确的业务范围从大到小', '每个节点', 'path_id'):
            self.assertIn(instruction, rules + output)


if __name__ == '__main__':
    unittest.main()
