"""Bind explicit scope decisions to the actual directory changes, independent of article order."""
from __future__ import annotations

from ..output_repair import MISSING, describe_value


def _rows(value):
    return value if isinstance(value, list) else []


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def placement_intents(decision):
    """Collect explicit additions even from an invalid duplicate declaration before rewrite."""
    if not isinstance(decision, dict) or not isinstance(placement := decision.get('placement'), dict):
        return set()
    edges = set()

    def add(child, parents):
        if _text(child):
            edges.update((child, parent) for parent in _rows(parents) if _text(parent))

    add('target', placement.get('parent_ids'))
    for row in _rows(placement.get('new_nodes')):
        if isinstance(row, dict):
            add(row.get('ref'), row.get('parent_ids'))
    for row in _rows(placement.get('reparent')):
        if isinstance(row, dict):
            add(row.get('child_id'), row.get('add_parent_ids'))
    return edges


def _key(row):
    if isinstance(row, dict) and _text(row.get('child_id')) and _text(row.get('parent_id')):
        return row['child_id'], row['parent_id']
    return None


def intent_errors(previous, decision):
    if not isinstance(decision, dict):
        return {}
    current = placement_intents(decision)
    withdrawals = decision.get('withdrawn_edges', [])
    if not isinstance(withdrawals, list):
        return {'/withdrawn_edges': '须为明确撤销的父边数组，每项列 child_id、parent_id、reason。'}
    errors, removed = {}, set()
    for i, row in enumerate(withdrawals):
        pair = _key(row)
        if (not pair or pair in current or pair in removed
                or set(row) - {'reason'} != {'child_id', 'parent_id'}):
            errors[f'/withdrawn_edges/{i}'] = '撤销项须唯一，写明 child_id、parent_id、非空 reason，且不得同时提交这条边。'
        else:
            removed.add(pair)
        if isinstance(row, dict) and not _text(row.get('reason')):
            errors[f'/withdrawn_edges/{i}/reason'] = (
                f'/withdrawn_edges/{i}/reason 收到 {describe_value(row.get("reason", MISSING))}。请补充撤销理由。')
    if missing := previous - current - removed:
        errors['/withdrawn_edges'] = (f'修订遗失父级意图 (child_id, parent_id)={sorted(missing)!r}。'
            '请用 placement 恢复（前缀使用 reparent.child_id 和 add_parent_ids），或在 withdrawn_edges 中逐边说明撤销理由。')
    return errors


def edge_errors(decision, *, require=False):
    if not isinstance(decision, dict):
        return {}
    errors = intent_errors(set(), decision)
    if not require and 'edge_reviews' not in decision:
        return errors  # Historical verdicts predate the structured edge contract.
    expected = placement_intents(decision)
    rows = decision.get('edge_reviews', [])
    if not isinstance(rows, list):
        return {**errors, '/edge_reviews': '逐边审核须为数组。'}
    seen = set()
    for i, row in enumerate(rows):
        key = _key(row)
        path = f'/edge_reviews/{i}'
        if key not in expected or key in seen:
            errors[path] = f'须唯一对应 placement 中实际声明的 (child_id, parent_id)，收到 {key!r}，期望 {sorted(expected)!r}。'
            continue
        seen.add(key)
        if (row.get('relation_type') not in ('scope_inclusion', 'composition') or
                row.get('fully_covered') is not True or row.get('exclusion_conflict') is not False):
            errors[path] = (f'{key!r} 只能以完整范围包含或经确认完全覆盖的组成关系建边；须给 reason、'
                            'fully_covered=true、exclusion_conflict=false。因果、并列、共现或范围冲突请撤销该边并说明。')
        if not _text(row.get('reason')):
            errors[path + '/reason'] = (
                f'{path}/reason 收到 {describe_value(row.get("reason", MISSING))}。请补充该边的审核理由。')
    if missing := expected - seen:
        errors['/edge_reviews'] = (f'缺少逐边审核 (child_id, parent_id)={sorted(missing)!r}；末端用 target，'
            '其他对象用正式 ID 或 new: 引用。请逐一核对定义、排除项及只谈子对象时的订阅适用性并给理由。')
    return errors


def remembered_intents(decision, proposed_name=None):
    """Only collapse duplicate declarations of the same terminal for repair history.

    The actual wire contract still checks every raw placement operation. Distinct
    children keep their own intent even if they share this terminal's parent.
    """
    edges = placement_intents(decision)
    if not edges or decision.get('decision') not in ('approve','approve_with_changes'):
        return edges
    name = (decision.get('merge_to_existing') if decision.get('change') == 'merge_to_existing'
            else decision.get('tag_name', proposed_name))
    if not _text(name):
        return edges
    aliases = {row['ref'] for row in _rows(decision['placement'].get('new_nodes'))
               if isinstance(row, dict) and _text(row.get('ref')) and _text(row.get('name'))
               and row['name'].strip().casefold() == name.strip().casefold()}
    return {('target' if child in aliases else child, parent) for child, parent in edges}


class EdgeHistory:
    """Track proposed edges across corrections using the source prefix identity.

    Keep wire labels in diagnostics. Never equate unrelated prefixes by spelling
    alone, and never infer a withdrawal from a missing placement command.
    """
    def __init__(self, initial=None, *, catalog=()):
        self.by_name = {obj["name"]: obj["id"] for obj in catalog}
        self.stored = {(obj["id"], parent) for obj in catalog for parent in obj["parents"]}
        self.previous = set()
        self.labels = {}
        if initial:
            self.check(initial)

    def check(self, decision, proposed_name=None):
        if not isinstance(decision, dict):
            return {}
        aliases = {}
        for row in _rows(decision.get('path_review')):
            if not isinstance(row, dict) or row.get('action') != 'new':
                continue
            pid, pos, name, ref = (row.get(k) for k in ('path_id','position','name','ref'))
            if not (_text(pid) and type(pos) is int and _text(name) and _text(ref) and ref.startswith('new:')):
                continue
            key = pid, pos, name.strip().casefold()
            aliases[ref] = self.labels.setdefault(key, ref)
        target = (decision.get('merge_to_existing') if decision.get('change') == 'merge_to_existing'
                  else decision.get('tag_name', proposed_name))
        if _text(target) and decision.get('decision') in ('approve', 'approve_with_changes'):
            aliases['target'] = self.by_name.get(target, 'target')

        def stable(pair):
            return tuple(aliases.get(item, item) for item in pair)

        current = {stable(pair) for pair in remembered_intents(decision, proposed_name)}
        # An unchanged edge is retained when placement is omitted. The scope
        # guard independently rejects implicit deletion via parent_ids.
        carried = self.stored & self.previous
        for move in _rows((decision.get('placement') or {}).get('reparent') if isinstance(decision.get('placement'), dict) else None):
            if isinstance(move, dict) and _text(move.get('child_id')):
                for parent in _rows(move.get('remove_parent_ids')):
                    if _text(parent):
                        carried.discard(stable((move['child_id'], parent)))
        current.update(carried)
        errors = intent_errors(set(),decision)
        removed = set()
        for i, row in enumerate(_rows(decision.get('withdrawn_edges'))):
            if pair := _key(row):
                item = stable(pair)
                if item in current or item in removed:
                    errors[f'/withdrawn_edges/{i}'] = '同一对象的父边不可同时保留和撤销，或换名重复撤销。'
                removed.add(item)
        missing = self.previous - current - removed
        self.previous.update(current)
        if missing:
            errors['/withdrawn_edges'] = (f'修订遗失父级意图 (child_id, parent_id)={sorted(missing)!r}。'
                '保留已成立关系请提交 placement 或 reparent；若范围不符，用原引用和非空理由逐条提交 withdrawn_edges。')
        return errors
