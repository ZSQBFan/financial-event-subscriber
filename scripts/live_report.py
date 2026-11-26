"""Serialization and Markdown views for live acceptance evidence."""
from __future__ import annotations

import json
from pathlib import Path


STAGES = ('intake', 'tagger', 'manifest', 'route', 'worker', 'commit', 'handoff')
PHASE_TITLES = {'cold': '冷启动', 'follow': '相关消息', 'new-tag': '无关消息与新标签'}
FILES = ('run_config.json', 'calls.jsonl', 'tool_calls.jsonl', 'ticket_materials.json',
         'tags.json', 'tickets.json', 'handoffs.jsonl', 'cost.json', 'snapshots.json', 'replay.json', 'first_run.json')


def dumps(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + '\n'


def scrub(value, secrets):
    # A provider can echo a bearer credential in an error, raw reply or tool output.
    if isinstance(value, str):
        for secret in secrets:
            value = value.replace(secret, '[REDACTED]')
        return value
    if isinstance(value, dict):
        return {scrub(k, secrets): scrub(v, secrets) for k, v in value.items()}
    if isinstance(value, list):
        return [scrub(v, secrets) for v in value]
    return value


def empty_snapshot(phase, ids):
    return {'phase': phase, 'status': 'not_run', 'input_ids': ids, 'metrics': None, 'messages': []}


def empty_evidence(config, plan, snapshots):
    return {'run_config.json': config, 'calls.jsonl': [], 'tool_calls.jsonl': [],
            'ticket_materials.json': {'status': 'not_run', 'material_count': None, 'tickets': []},
            'first_run.json': {'status': 'not_run', 'messages': []},
            'tags.json': [], 'tickets.json': [], 'handoffs.jsonl': [],
            'cost.json': {'status': 'not_run', 'planning_estimate': plan, 'actual': None},
            'snapshots.json': snapshots,
            'replay.json': {'status': 'not_run', 'ready': [], 'non_ready': [], 'receipt_count': None}}


def emit(folder: Path, evidence, rubric, secrets):
    evidence, rubric = scrub(evidence, secrets), scrub(rubric, secrets)
    for filename in FILES:
        content = evidence[filename]
        text = (''.join(json.dumps(x, ensure_ascii=False, sort_keys=True) + '\n' for x in content)
                if filename.endswith('.jsonl') else dumps(content))
        (folder / filename).write_text(text, encoding='utf-8')
    (folder / 'REPORT.md').write_text(render(evidence, rubric), encoding='utf-8')


def cell(value):
    if value is None:
        return 'N/A'
    if isinstance(value, bool):
        return '通过' if value else '失败'
    if isinstance(value, (list, dict)):
        value = json.dumps(value, ensure_ascii=False, sort_keys=True)
    return str(value).replace('|', r'\|').replace('\r', '').replace('\n', '<br>')


def table(lines, headers, rows):
    lines.extend(['| ' + ' | '.join(headers) + ' |', '| ' + ' | '.join('---' for _ in headers) + ' |'])
    lines.extend('| ' + ' | '.join(cell(item) for item in row) + ' |' for row in rows)
    lines.append('')


def render(data, rubric):
    config, snapshots, replay = (data[name] for name in ('run_config.json', 'snapshots.json', 'replay.json'))
    first_run = data['first_run.json']
    provenance = {'live': '真实 API 调用', 'local_mock': '本地 HTTP mock；不代表真实模型质量',
                  'not_run': '未运行；没有真实模型结果'}[config['provenance']]
    lines = ['# Superagent-1 Live 验收报告', '', f"- 执行状态：`{config['status']}`；证据来源：**{provenance}**。",
             f"- 目标模型：`{config['model']}`；请求模型：`{config.get('provider_model', config['model'])}`；推理预算：`{config['reasoning_effort']}`；协议：`{config['api']}`。",
             f"- 本轮数据库：{cell(config.get('database'))}；历史快照：{cell(config.get('historical_snapshot'))}。"]
    lines.extend(f'- 运行阻塞：{reason}' for reason in config.get('blockers', []))
    lines.extend(f'- 运行异常：{reason}' for reason in config.get('errors', []))
    lines.extend(['', '## 首跑业务结论', '', f"- 状态 `{first_run['status']}`。"])
    if first_run['messages']:
        lines.extend([f"- 共 {first_run['message_count']} 条消息，应交接 {first_run['expected_handoff_count']} 条，实际 Ready {first_run['ready_count']} 条，SQLite 回执 {first_run['receipt_count']} 条。",
                      f"- 逐条结论汇总 {cell(first_run['disposition_counts'])}。", ''])
        table(lines, ('消息', '首跑结论', '有效标签', '依据', '业务拒绝', '逐工单适用性与理由', '未完成工单', '技术失败', 'Ready', 'SQLite 回执'),
              [(row['id'], row['disposition'], row['effective_tags'], row['reasons'], row['business_rejects'],
                row.get('message_assessments'), row['pending_ticket_ids'], row['ticket_failures'],
                row['ready_event_ids'], row['receipt_event_ids']) for row in first_run['messages']])
        # Older artifacts stored message-level review separately from open tickets.
        for row in first_run['messages']:
            if row.get('unresolved_applicability'):
                lines.append(f"- 历史消息复核记录 {cell(row['id'])}：{cell(row['unresolved_applicability'])}")
        for key, value in first_run.items():
            if key.startswith(('missing_', 'duplicate_', 'unexpected_')) and value:
                lines.append(f'- `{key}` {cell(value)}')
    lines.extend(['', '## 三阶段快照', '', '实测数字为每阶段结束时同一隔离库的累计快照。输入列是计划样本数量。', ''])
    metric_keys = ('messages', 'tags', 'tickets', 'completed_tickets', 'failed_tickets', 'ready_handoffs', 'requests')
    table(lines, ('阶段', '运行状态', '计划输入', '消息', '标签', '工单', '已完成', '失败', 'Ready handoff', '模型请求'),
          [(PHASE_TITLES[s['phase']], '未运行' if s['status'] == 'not_run' else s['status'], len(s['input_ids']),
            *((s['metrics'] or {}).get(k) for k in metric_keys)) for s in snapshots])
    for s in snapshots:
        lines.extend([f"### {PHASE_TITLES[s['phase']]}", ''])
        if s['status'] == 'not_run':
            lines.extend(['未运行，阶段账本、路由和标签结果均为 N/A。', ''])
            continue
        lines.extend([f"- 入阶段前的 active tags：{cell(s['prior_tags'])}",
                      f"- 阶段末标签：{cell([t['name'] for t in s['tag_snapshot']])}",
                      f"- 七阶段全部完成：{s['phase_metrics']['all_seven_completed']} / {len(s['messages'])}",
                      f"- 本阶段路由与校验摘要：{cell(s['phase_metrics'])}", ''])
        table(lines, ('消息', '状态', *STAGES, '已绑定标签', '工单', 'Handoff'),
              [(m['id'], m['status'], *(m['stages'][stage]['status'] for stage in STAGES),
                [t['tag_name'] for t in m['tags']], m['ticket_ids'], m['handoffs']) for m in s['messages']])
    lines.extend(['## 各消息的错误与未完成工单', ''])
    issue_labels = {'routing_semantic': '语义路由失败', 'transport_timeout': '传输超时',
                    'routing_request_error': '路由请求错误', 'worker_unresolved': 'Worker 工单未完成',
                    'intake_failed': '接入失败', 'unexpected_error': '执行异常'}
    messages = {m['id']: m for s in snapshots for m in s['messages']}
    for kind in ('routing_semantic', 'transport_timeout', 'worker_unresolved'):
        count = sum(any(issue['kind'] == kind for issue in m.get('issues', [])) for m in messages.values())
        lines.append(f'- {issue_labels[kind]}消息数：{count}' if messages else f'- {issue_labels[kind]}消息数：N/A')
    lines.append('')
    table(lines, ('消息', '类别', '阶段', '原因', '未决工单 ID'),
          [(mid, issue_labels.get(issue['kind'], issue['kind']), issue.get('stage'), issue.get('error'),
            issue.get('ticket_ids')) for mid, msg in messages.items() for issue in msg.get('issues', [])])
    lines.extend(['## 样本质量 Rubric', '',
                  '概念命中、禁止标签与 quote 是机器检查；相同话题是否应复用、边界、定义质量和漏标由人工复核。没有实际观察就标 N/A；引用逐字标志不等同语义正确。', ''])
    table(lines, ('消息', '类别', '期望概念', '期望行为', '边界', '实际标签', '路由/工单动作', '概念命中',
                  '必需标签', '原文逐字 quote', '标签名/alias 锚点', '禁止标签未污染', '异常', '人工复核（定义／边界／建单合并）'),
          [tuple(r.get(k) for k in ('id', 'category', 'expected_concept', 'expected_behavior', 'boundary', 'observed_tags',
                          'observed_actions', 'concept_hit', 'expected_tag_checks', 'exact_quote', 'tag_anchor', 'forbidden_clean', 'error',
                          'human_review')) for r in rubric])
    materials = data['ticket_materials.json']
    lines.extend(['## 工单研究材料', '', f"- 状态 `{materials['status']}`。SQLite 记录 {cell(materials['material_count'])} 份材料。",
                  '- [逐工单的研究材料、URL 与支持片段](ticket_materials.json)', '', '## 失败与未决工单', ''])
    unresolved = [t for t in data['tickets.json'] if t['review_state'] != 'completed']
    if config['provenance'] == 'not_run':
        lines.extend(['工单状态和失败原因均为 N/A。', ''])
    elif unresolved:
        table(lines, ('工单', '提案', '状态', '决策', '观察到的原因', '归因复核'),
              [(t['id'], t['proposed_name'], t['review_state'], (t['decision'] or {}).get('decision'),
                t['research_body'] or None, '待人工判断') for t in unresolved])
    else:
        lines.extend(['本轮没有失败或未决工单。', ''])
    lines.extend(['## Handoff 回放', ''])
    if replay['status'] == 'not_run':
        lines.extend(['- 未运行，ready 数和幂等结论为 N/A。', ''])
    else:
        lines.extend([f"- 状态：`{replay['status']}`；可回放 ready 数：{len(replay['ready'])}；receipt 数：{replay['receipt_count']}。",
                      '- 0 条 ready 时幂等未证实；非 ready 探针只验证拒收及状态不变。', ''])
    lines.extend(['## 显式恢复', '', '需要恢复时，先用 SQLite backup 建立副本。在仓库根目录把 `recovery_db` 设为副本路径，然后执行：', '',
                  '```bash', 'python3 -B -m demo_superagent1.cli --mode live --db "$recovery_db" recover',
                  'python3 -B -m demo_superagent1.cli --mode live --db "$recovery_db" review --retry-failed', '```', '',
                  '首跑结论按恢复前的数据计算。恢复可能产生模型调用，另记交接差异与追加费用。', '',
                  '## Token 与费用', ''])
    cost = data['cost.json']
    if cost.get('request_breakdown'):
        lines.extend([f"- 传输尝试、补充材料和格式修复请求统计 {cell(cost['request_breakdown'])}。", ''])
    if cost['actual'] is None:
        lines.extend(['- 未执行真实请求；实测请求数、token、耗时和费用为 N/A。', ''])
    else:
        actual = cost['actual']
        table(lines, ('角色', 'HTTP 请求', '有 token 账单', '输入', '缓存输入', '输出', '总计', '请求耗时 ms', '估算 USD'),
              [(role, v['request_count'], v['usage_reported_count'], v['input_tokens'], v['cached_input_tokens'],
                v['output_tokens'], v['total_tokens'], v['elapsed_ms'], v['estimated_cost_usd'])
               for role, v in [('total', actual['total']), *actual['by_role'].items()]])
    if cost.get('tools') is not None:
        table(lines, ('工具', '成功', '失败'),
              [(name, counts['success'], counts['failed']) for name, counts in cost['tools'].items()])
    if cost.get('planning_estimate'):
        plan = cost['planning_estimate']
        lines.extend([f"- 规划估计：{plan['estimated_model_requests']} 次请求、{plan['estimated_input_tokens']} 输入 token、"
                      f"{plan['estimated_output_tokens']} 输出 token；费用 USD {cell(plan['estimated_cost_usd'])}。",
                      f"- 规划工具调用：Search {plan['estimated_search_calls']} 次，Fetch {plan['estimated_fetch_calls']} 次。",
                      '- 费用依赖配置费率。规划费用仅含模型 token。', '',
                      *[f'- 假设：{item}' for item in plan['assumptions']], ''])
    lines.extend(['## 证据索引', ''] + [f'- [{name}]({name})' for name in FILES])
    return '\n'.join(lines) + '\n'
