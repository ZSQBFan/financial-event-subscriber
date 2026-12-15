"""Apply narrowly authorized model corrections without replacing a valid draft."""
from copy import deepcopy
from functools import lru_cache
import json
import re
from reprlib import repr as bounded_repr

MISSING = object()

def pointer(*parts):
    return ''.join('/' + str(part).replace('~', '~0').replace('/', '~1') for part in parts)


def legacy_pointer(path):
    return pointer(*re.findall(r'[^.\[\]]+', path))


def format_error(error):
    return bool(error and error.startswith(('invalid model JSON:', 'empty model response')))


def _index(value):
    if not re.fullmatch(r'0|[1-9][0-9]{0,8}', value):
        raise ValueError(f'invalid array index: {value!r}')
    return int(value)


def describe_value(value):
    if value is MISSING:
        return '缺失'
    if value is None:
        return 'null'
    if isinstance(value, str):
        if not value.strip():
            return '空字符串'
        suffix = '（已截断）' if len(value) > 120 else ''
        return f'字符串 {json.dumps(value[:120], ensure_ascii=False)}{suffix}'
    if isinstance(value, dict):
        return f'对象（{len(value)} 个字段）'
    if isinstance(value, list):
        return f'数组（{len(value)} 项）' if value else '空数组'
    if isinstance(value, bool):
        return '布尔值 true' if value else '布尔值 false'
    return bounded_repr(value)


def json_error(text, error):
    if isinstance(text, str) and text.lstrip().startswith('```'):
        lines = text.strip().splitlines()
        fences = [i for i, line in enumerate(lines) if line.lstrip().startswith('```')]
        if len(fences) > 2:
            detail = '收到多个代码块，请只保留一个 JSON 对象'
        elif len(fences) == 2 and any(line.strip() for line in lines[fences[1] + 1:]):
            detail = '代码围栏后有尾随正文，请删除说明'
        elif len(fences) == 2 and lines[0].strip().casefold() in ('```', '```json'):
            detail = f'围栏内 JSON 无效：{error}'
        else:
            detail = '收到未闭合或非 JSON 类型的 Markdown 代码围栏'
        return detail + '。移除围栏，只提交完整 JSON 对象。'
    return f'{error}。请检查对应位置，只提交完整 JSON 对象。'


def string_list_errors(field, value, maximum):
    location = pointer(field)
    if not isinstance(value, list) or not 1 <= len(value) <= maximum:
        return [f'{location} 应为 1–{maximum} 项的字符串数组，收到 {describe_value(value)}']
    return [f'{pointer(field, i)} 应为非空字符串，收到 {describe_value(item)}'
            for i, item in enumerate(value) if not isinstance(item, str) or not item.strip()]


def _key_errors(value, expected, *location):
    errors = [f'{pointer(*location, key)} 缺失，补上 {key}' for key in sorted(expected - value.keys())]
    destination = pointer(*location) or '根对象'
    keys = '、'.join(sorted(expected))
    for key in sorted(value.keys() - expected):
        errors.append(f'{pointer(*location, key)} 是多余字段，收到 {describe_value(value[key])}，删除此字段。'
                      f'{destination} 只保留 {keys}')
    return errors


def apply_field_patches(draft, response, allowed_paths, *, allowed_remove_paths=()):
    if not isinstance(draft, dict):
        raise ValueError(f'修复草稿应是 JSON 对象，收到 {describe_value(draft)}')
    if not isinstance(response, dict):
        raise ValueError(f'修复响应根节点应是只含 patches 数组的 JSON 对象，收到 {describe_value(response)}')
    errors = _key_errors(response, {'patches'})
    rows = response.get('patches', MISSING)
    if rows is not MISSING and (not isinstance(rows, list) or not rows):
        errors.append(f'/patches 应为非空数组，收到 {describe_value(rows)}')
    paths = {}
    remove_paths = set(allowed_remove_paths)
    for i, row in enumerate(rows if isinstance(rows, list) else []):
        location = pointer('patches', i)
        if not isinstance(row, dict):
            errors.append(f'{location} 应为含 path、value 的对象，收到 {describe_value(row)}')
            continue
        operation = row.get('op', MISSING)
        expected = {'path', 'op'} if operation == 'remove' else {'path', 'value'}
        errors.extend(_key_errors(row, expected, 'patches', i))
        path = row.get('path', MISSING)
        if path is MISSING:
            continue
        if not isinstance(path, str) or not path.startswith('/'):
            errors.append(f'{location}/path 应为以 / 开头的路径字符串，收到 {describe_value(path)}')
            continue
        if operation == 'remove':
            if path not in remove_paths:
                errors.append(f'{location}/path 收到 {describe_value(path)}，不在 allowed_remove_paths 中。'
                              f'请选择 {sorted(remove_paths)!r}')
                continue
        elif path not in allowed_paths:
            errors.append(f'{location}/path 收到 {describe_value(path)}，不在 allowed_paths 中。'
                          f'请选择 {sorted(allowed_paths)!r}')
            continue
        conflict = next((other for other in paths if path == other or other.startswith(path + '/')
                         or path.startswith(other + '/')), None)
        if conflict is not None:
            errors.append(f'{location}/path 指向 {path}，与 {paths[conflict]}/path 指向的 {conflict} 重复或重叠。'
                          '每个目标只保留一条且互不重叠的修改')
            continue
        paths[path] = location
    if errors:
        raise ValueError('。'.join(errors))

    merged = deepcopy(draft)

    def path_parts(path):
        return [part.replace('~1', '/').replace('~0', '~') for part in path[1:].split('/')]

    def removed_value_paths(before, after, parts):
        if isinstance(before, dict) and isinstance(after, dict):
            for key in sorted(before.keys() - after.keys()):
                yield pointer(*parts, key)
            for key in sorted(before.keys() & after.keys()):
                yield from removed_value_paths(before[key], after[key], (*parts, key))
        elif isinstance(before, list) and isinstance(after, list):
            i = j = 0
            while i < len(before):
                if j >= len(after):
                    yield pointer(*parts, i)
                    i += 1
                elif before[i] == after[j]:
                    i += 1
                    j += 1
                elif any(before[k] == after[j] for k in range(i + 1, len(before))):
                    yield pointer(*parts, i)
                    i += 1
                else:
                    yield from removed_value_paths(before[i], after[j], (*parts, i))
                    i += 1
                    j += 1

    def current_value(path):
        node = draft
        for part in path_parts(path):
            node = node[_index(part)] if isinstance(node, list) else node[part]
        return node

    removal_errors = []
    for row_index, row in enumerate(rows):
        if row.get('op') == 'remove' or row.get('path') is MISSING or row.get('value') is MISSING:
            continue
        try:
            before = current_value(row['path'])
        except (KeyError, IndexError, TypeError, ValueError):
            continue
        if isinstance(before, (dict, list)) and type(before) is type(row['value']):
            removed = set(removed_value_paths(before, row['value'], tuple(path_parts(row['path']))))
            unauthorized = sorted(removed - remove_paths)
            if unauthorized:
                removal_errors.append(f"/patches/{row_index}/path 写入 {row['path']} 会删除未授权字段："
                                      f"{'、'.join(unauthorized)}。请逐项提供 allowed_remove_paths")
    if removal_errors:
        raise ValueError('。'.join(removal_errors))

    # Value changes use the original document coordinates. Deletions run last,
    # deepest first and with descending array indexes so earlier indexes remain stable.
    ordered_rows = [row for row in rows if row.get('op') != 'remove']
    def removal_order(row):
        parts = path_parts(row['path'])
        comparable = tuple((0, int(part)) if part.isdigit() else (1, part) for part in parts)
        return len(parts), comparable

    ordered_rows.extend(sorted((row for row in rows if row.get('op') == 'remove'),
                               key=removal_order, reverse=True))
    for row in ordered_rows:
        path = row['path']
        removing = row.get('op') == 'remove'
        value = row.get('value', MISSING)
        *parents, key = path_parts(path)
        node = merged
        visited = []
        try:
            for part in parents:
                if not isinstance(node, (list, dict)):
                    raise TypeError(f'{pointer(*visited)} 应为对象或数组，实际是 {describe_value(node)}')
                visited.append(part)
                node = node[_index(part)] if isinstance(node, list) else node[part]
            if removing:
                if isinstance(node, list):
                    index = _index(key)
                    if index >= len(node):
                        raise IndexError(index)
                    del node[index]
                elif isinstance(node, dict):
                    if key not in node:
                        raise KeyError(key)
                    del node[key]
                else:
                    raise TypeError(f'{pointer(*visited)} 应为对象或数组，实际是 {describe_value(node)}')
                continue
            if isinstance(node, list):
                index = _index(key)
                if index == len(node):
                    node.append(deepcopy(value))
                else:
                    node[index] = deepcopy(value)
            elif isinstance(node, dict):
                node[key] = deepcopy(value)
            else:
                raise TypeError(f'{pointer(*visited)} 应为对象或数组，实际是 {describe_value(node)}')
        except (KeyError, IndexError, TypeError, ValueError) as exc:
            location = pointer(*visited) or '/'
            raise ValueError(f'{paths[path]}/path 指向 {path}，草稿在 {location} 处无法应用修改（{exc}）。'
                             '使用草稿中的已有父对象或数组位置') from exc
    return merged



def apply_repair_response(draft, response, allowed_paths, *, result_key='decision', allowed_remove_paths=()):
    """Accept a complete draft only if it is equivalent to authorized patches."""
    if not isinstance(response, dict) or 'patches' in response or result_key not in response:
        return apply_field_patches(draft, response, allowed_paths,
                                   allowed_remove_paths=allowed_remove_paths)
    allowed = set(allowed_paths)
    removable = set(allowed_remove_paths)
    changes = []
    violations = []

    def mismatch_score(before, after, parts):
        if before == after:
            return 0
        path = pointer(*parts)
        if path in allowed:
            return 0
        if isinstance(before, dict) and isinstance(after, dict):
            return sum(mismatch_score(before.get(key, MISSING), after.get(key, MISSING), (*parts, key))
                       for key in before.keys() | after.keys())
        if isinstance(before, list) and isinstance(after, list):
            return abs(len(before) - len(after)) + sum(
                mismatch_score(old, new, (*parts, i))
                for i, (old, new) in enumerate(zip(before, after)))
        return 1

    def removed_paths(before, after, parts):
        if isinstance(before, dict) and isinstance(after, dict):
            for key in sorted(before.keys() - after.keys()):
                yield pointer(*parts, key)
            for key in sorted(before.keys() & after.keys()):
                yield from removed_paths(before[key], after[key], (*parts, key))
        elif isinstance(before, list) and isinstance(after, list):
            difference = len(before) - len(after)
            if difference > 0:
                @lru_cache(maxsize=None)
                def align(i, j):
                    if i == len(before):
                        return (0, ()) if j == len(after) else (10 ** 9, ())
                    if j == len(after):
                        tail_cost, tail_removed = align(i + 1, j)
                        cost = 0 if pointer(*parts, i) in removable else 1000
                        return cost + tail_cost, (i, *tail_removed)
                    match_cost, match_removed = align(i + 1, j + 1)
                    match = (match_cost + mismatch_score(before[i], after[j], (*parts, i)),
                             match_removed)
                    delete_cost, delete_removed = align(i + 1, j)
                    delete = (delete_cost + (0 if pointer(*parts, i) in removable else 1000),
                              (i, *delete_removed))
                    return min(match, delete, key=lambda choice: (choice[0], len(choice[1])))

                _, selected = align(0, 0)
                selected_set = set(selected)
                for i in selected:
                    yield pointer(*parts, i)
                for j, i in enumerate(k for k in range(len(before)) if k not in selected_set):
                    yield from removed_paths(before[i], after[j], (*parts, i))
                return
            removed = []
            i = j = 0
            while i < len(before):
                if j >= len(after):
                    removed.append(i)
                    i += 1
                elif before[i] == after[j]:
                    i += 1
                    j += 1
                elif any(before[k] == after[j] for k in range(i + 1, len(before))):
                    removed.append(i)
                    i += 1
                else:
                    yield from removed_paths(before[i], after[j], (*parts, i))
                    i += 1
                    j += 1
            for i in removed:
                yield pointer(*parts, i)

    def compare(before, after, parts=()):
        path = pointer(*parts)
        if before is after or (type(before) is type(after) and
                               not isinstance(before, (dict, list)) and before == after):
            return
        if after is MISSING:
            if path in removable:
                changes.append({'path': path, 'op': 'remove'})
            else:
                violations.append(path)
        elif path in allowed and type(before) is type(after) and isinstance(before, (dict, list)) \
                and not any(candidate.startswith(path + '/') for candidate in removed):
            if json.dumps(before, sort_keys=True) != json.dumps(after, sort_keys=True):
                changes.append({'path': path, 'value': after})
        elif path in allowed:
            changes.append({'path': path, 'value': after})
        elif isinstance(before, dict) and isinstance(after, dict):
            for key in sorted(before.keys() | after.keys()):
                compare(before.get(key, MISSING), after.get(key, MISSING), (*parts, key))
        elif isinstance(before, list) and isinstance(after, list):
            removed_indices = {int(candidate.rsplit('/', 1)[1]) for candidate in removed
                               if candidate.startswith(path + '/') and candidate.count('/') == len(parts) + 1}
            j = 0
            for i in range(len(before)):
                if i in removed_indices:
                    compare(before[i], MISSING, (*parts, i))
                    continue
                compare(before[i], after[j] if j < len(after) else MISSING, (*parts, i))
                j += 1
            for i in range(j, len(after)):
                compare(MISSING, after[i], (*parts, i))
        else:
            violations.append(path)

    removed = set(removed_paths(draft, response, ()))
    violations.extend(path for path in removed if path not in removable)
    compare(draft, response)
    if violations:
        paths = '、'.join(sorted(set(violations)))
        raise ValueError(f'整稿包含删除或超出 allowed_paths 的改动：{paths}。保留这些字段原值，仅修改指定字段')
    if not changes:
        raise ValueError('整稿和当前草稿一致。请修改 validation_feedback 指出的字段')
    return apply_field_patches(draft, {'patches': changes}, allowed_paths,
                               allowed_remove_paths=allowed_remove_paths)
