"""Validate article-only permutations and splits against approved source positions."""
from ..quotes import find_quote


def _exclusions(decision):
    reviewed = decision.get('path_review')
    rejected = [(r.get('path_id'), r.get('position')) for r in (reviewed if isinstance(reviewed, list) else [])
                if isinstance(r, dict) and r.get('action') == 'reject']
    assessments = decision.get('message_assessments')
    excluded = [a.get('message_id') for a in (assessments if isinstance(assessments, list) else [])
                if isinstance(a, dict) and a.get('applicability') in ('does_not_apply', 'unresolved')]
    return rejected, excluded


def position_error(path, edit, decision):
    """The wire and final review number this edit's extras after the original nodes."""
    rejected, excluded = _exclusions(decision)
    count = len(path['nodes'])
    expected = {j for j in range(count) if (path['path_id'], j) not in rejected}
    if decision.get('decision') == 'reject' or edit.get('source') in excluded:
        expected.discard(count - 1)
    extras = edit.get('extra_nodes', [])
    if isinstance(extras, list):
        expected.update(range(count, count + len(extras)))
    groups = edit.get('paths')
    if (not isinstance(groups, list) or not groups or
            any(not isinstance(g, list) or not g or any(type(n) is not int or n not in expected for n in g)
                or len(set(g)) != len(g) for g in groups) or
            len({tuple(g) for g in groups}) != len(groups) or set().union(*groups) != expected):
        return (f'本稿 paths 须完整且仅覆盖位置 {sorted(expected)}；非空、互异，单链不得重复，拆分可共享前缀。'
                f'位置 {count} 起只来自本条调整的 extra_nodes，按声明顺序编号，不因驳回重排。'
                '补充节点时须在同一稿保留 extra_nodes 的 object_id、quote，并在 paths 使用每个补充位置；'
                '目录请求本身不分配位置，不得跨链借用。')


def adjustment_errors(paths, decision, *, normalize=False):
    edits = decision.get('path_adjustments', [])
    if not isinstance(edits, list):
        return {'/path_adjustments': '须为路径调整数组。'}
    by_id = {p['path_id']: (ev, p) for ev, p in paths if isinstance(p.get('path_id'), str)}
    rejected, excluded = _exclusions(decision)
    seen, errors = set(), {}
    for i, edit in enumerate(edits):
        base = f'/path_adjustments/{i}'
        pid = edit.get('path_id') if isinstance(edit, dict) else None
        if not isinstance(pid, str) or pid not in by_id or pid in seen:
            errors[base] = '每个原始 path_id 至多调整一次，只能使用当前工单路径。'
            continue
        seen.add(pid)
        ev, path = by_id[pid]
        if edit.keys() - {'path_id', 'source', 'quote', 'reason', 'paths', 'extra_nodes'}:
            errors[base] = '仅允许 path_id、source、quote、reason、paths、extra_nodes。'
        if edit.get('source') != ev['message_id']:
            errors[base + '/source'] = f'须为本路径消息 ID {ev["message_id"]!r}。'
        if not isinstance(edit.get('reason'), str) or not edit['reason'].strip():
            errors[base + '/reason'] = '说明原路径哪里错误、为何调整。'
        if not (quote := find_quote(ev['message'], edit.get('quote'))):
            errors[base + '/quote'] = '请填写本消息标题或正文连续逐字引文。'
        elif normalize:
            edit['quote'] = quote
        if not isinstance(path.get('nodes'), list):
            continue
        extras = edit.get('extra_nodes', [])
        if not isinstance(extras, list):
            errors[base + '/extra_nodes'] = '补充节点须为数组。'
            continue
        for offset, extra in enumerate(extras):
            loc = f'{base}/extra_nodes/{offset}'
            if (not isinstance(extra, dict) or set(extra) != {'object_id', 'quote'}
                    or not isinstance(extra['object_id'], str) or not extra['object_id'].strip()):
                errors[loc] = '只允许已审核正式对象 ID 或本工单声明的新标签引用 object_id 和当前消息 quote。'
                continue
            if not (source_quote := find_quote(ev['message'], extra['quote'])):
                errors[loc + '/quote'] = '补充节点必须逐字引用本条标题或正文。'
            elif normalize:
                extra['quote'] = source_quote
        if error := position_error(path, edit, decision):
            errors[base + '/paths'] = error
    # Require both source coordination and corroboration from the review.
    for pid, (ev, path) in by_id.items():
        groups = next((e.get('paths') for e in edits if isinstance(e, dict) and e.get('path_id') == pid), None)
        for pair in _coordinated_siblings(pid, path, ev, decision, rejected, excluded):
            if not isinstance(groups, list) or any(isinstance(g, list) and all(i in g for i in pair) for g in groups):
                errors['/path_adjustments'] = errors.get('/path_adjustments', '') + (
                    f'路径 {pid} 位置 {pair} 的引文并列且审核认定并列或同父，不能串为上下级。'
                    f'请在顶层 path_adjustments 按来源 {ev["message_id"]} 提交拆分后的完整位置数组、连续原文和理由；'
                    '两项各自成链，保留共同前缀。无需为拆链添加目录边。')
    return errors


def _coordinated_siblings(pid, path, ev, decision, rejected, excluded):
    from .edge_review import placement_intents
    nodes = path.get('nodes')
    if not isinstance(nodes, list) or len(nodes) < 2 or ev['message_id'] in excluded or decision.get('decision') == 'reject':
        return
    parents = {}
    for child, parent in placement_intents(decision):
        parents.setdefault(child, set()).add(parent)
    rows = decision.get('path_review')
    review = {r['position']:r for r in (rows if isinstance(rows, list) else [])
              if isinstance(r, dict) and r.get('path_id') == pid and type(r.get('position')) is int}
    previous = []
    for i, node in enumerate(nodes):
        if not isinstance(node, dict) or (pid,i) in rejected:
            continue
        row = review.get(i, {})
        ref = 'target' if i == len(nodes)-1 else row.get('ref') or row.get('object_id') or node.get('object_id')
        quote = node.get('quote')
        if not isinstance(quote, str) or not quote.strip():
            continue
        reason = str(row.get('reason') or '')
        if not isinstance(ref, str):
            ref = None
        for j, prior, prev_quote, prior_reason in previous:
            siblings = parents.get(prior, set()).intersection(parents.get(ref, set()))
            parallel = any('并列' in s and other.casefold() in s.casefold()
                           and not any(neg in s for neg in ('非并列', '不是并列', '并非并列', '不属于并列'))
                           for s, other in ((prior_reason, quote), (reason, prev_quote)))
            if not (siblings or parallel) or quote == prev_quote:
                continue
            for key in ('title','body'):
                text = ev['message'].get(key) or ''
                if any(a + sep + b in text for a,b in ((prev_quote,quote),(quote,prev_quote))
                       for sep in (' and ', ' or ', '、', '和', '与', '及')):
                    yield j, i
                    break
        previous.append((i, ref, quote, reason))


def terminal_guidance(evidence, target, proposed_name):
    """Show the exact business distinction to reconsider, without deciding applicability."""
    excerpts = [ev['quote'] for ev in evidence if isinstance(ev.get('quote'), str)][:3]
    return (f'工单末端是 {proposed_name!r}，对应原文 {excerpts!r}；'
            f'当前末端名称 {target or proposed_name!r}。先核对末端和路径前缀是否真正同义。'
            '设备包含某个方面、试验或部件，不等于两者同义；有独立配置或测试要求的末端应保留为独立对象。'
            '若原提案成立，decision=approve，tag_name 用原提案名，补齐 one_liner 和 scope_hint，'
            '保留有效前缀，并删除不适用的 change 与 merge_to_existing。'
            '只有同义时才使用 change="merge_to_existing" 和同名顶层字段填写已有规范名。'
            '父范围不容纳时只撤销有冲突的边并给 withdrawn_edges 理由，不得用父对象覆盖末端。')
