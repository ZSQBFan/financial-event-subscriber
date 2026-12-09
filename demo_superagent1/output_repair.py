"""Apply narrowly authorized model corrections without replacing a valid draft."""
from copy import deepcopy
import json
import re
from reprlib import repr as bounded_repr

MISSING = object()

WORKER_FIELDS = frozenset({
    'decision', 'kind', 'research_body', 'tag_name', 'change', 'merge_to_existing',
    'aliases', 'one_liner', 'scope_hint', 'citations', 'external_citations',
    'message_assessments', 'reject_reason',
})


def worker_fields(kind):
    return sorted(WORKER_FIELDS | ({'placement'} if kind == 'object' else set()))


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


def apply_field_patches(draft, response, allowed_paths):
    if not isinstance(draft, dict):
        raise ValueError(f'修复草稿应是 JSON 对象，收到 {describe_value(draft)}')
    if not isinstance(response, dict):
        raise ValueError(f'修复响应根节点应是只含 patches 数组的 JSON 对象，收到 {describe_value(response)}')
    errors = _key_errors(response, {'patches'})
    rows = response.get('patches', MISSING)
    if rows is not MISSING and (not isinstance(rows, list) or not rows):
        errors.append(f'/patches 应为非空数组，收到 {describe_value(rows)}')
    paths = {}
    for i, row in enumerate(rows if isinstance(rows, list) else []):
        location = pointer('patches', i)
        if not isinstance(row, dict):
            errors.append(f'{location} 应为含 path、value 的对象，收到 {describe_value(row)}')
            continue
        errors.extend(_key_errors(row, {'path', 'value'}, 'patches', i))
        path = row.get('path', MISSING)
        if path is MISSING:
            continue
        if not isinstance(path, str) or not path.startswith('/'):
            errors.append(f'{location}/path 应为以 / 开头的路径字符串，收到 {describe_value(path)}')
            continue
        if path not in allowed_paths:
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
    for row in rows:
        path, value = row['path'], row['value']
        *parents, key = [part.replace('~1', '/').replace('~0', '~') for part in path[1:].split('/')]
        node = merged
        visited = []
        try:
            for part in parents:
                if not isinstance(node, (list, dict)):
                    raise TypeError(f'{pointer(*visited)} 应为对象或数组，实际是 {describe_value(node)}')
                visited.append(part)
                node = node[_index(part)] if isinstance(node, list) else node[part]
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



def apply_repair_response(draft, response, allowed_paths, *, result_key='decision'):
    """Accept a complete draft only if it is equivalent to authorized patches."""
    if not isinstance(response, dict) or 'patches' in response or result_key not in response:
        return apply_field_patches(draft, response, allowed_paths)
    allowed = set(allowed_paths)
    changes = []
    violations = []

    def removed_paths(before, after, parts):
        if isinstance(before, dict) and isinstance(after, dict):
            for key in sorted(before.keys() - after.keys()):
                yield pointer(*parts, key)
            for key in sorted(before.keys() & after.keys()):
                yield from removed_paths(before[key], after[key], (*parts, key))
        elif isinstance(before, list) and isinstance(after, list):
            for i in range(len(after), len(before)):
                yield pointer(*parts, i)
            for i, (old, new) in enumerate(zip(before, after)):
                yield from removed_paths(old, new, (*parts, i))

    def compare(before, after, parts=()):
        path = pointer(*parts)
        if before is after or (type(before) is type(after) and
                               not isinstance(before, (dict, list)) and before == after):
            return
        if after is MISSING:
            violations.append(path)
        elif path in allowed and type(before) is type(after) and isinstance(before, (dict, list)):
            if json.dumps(before, sort_keys=True) != json.dumps(after, sort_keys=True):
                changes.append({'path': path, 'value': after})
        elif path in allowed:
            changes.append({'path': path, 'value': after})
        elif isinstance(before, dict) and isinstance(after, dict):
            for key in sorted(before.keys() | after.keys()):
                compare(before.get(key, MISSING), after.get(key, MISSING), (*parts, key))
        elif isinstance(before, list) and isinstance(after, list):
            for i in range(max(len(before), len(after))):
                compare(before[i] if i < len(before) else MISSING,
                        after[i] if i < len(after) else MISSING, (*parts, i))
        else:
            violations.append(path)

    violations.extend(removed_paths(draft, response, ()))
    compare(draft, response)
    if violations:
        paths = '、'.join(sorted(set(violations)))
        raise ValueError(f'整稿包含删除或超出 allowed_paths 的改动：{paths}。保留这些字段原值，仅修改指定字段')
    if not changes:
        raise ValueError('整稿和当前草稿一致。请修改 validation_feedback 指出的字段')
    return apply_field_patches(draft, {'patches': changes}, allowed_paths)
