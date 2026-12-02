"""Apply narrowly authorized model corrections without replacing a valid draft."""
from copy import deepcopy
import re

REPAIR_LIMIT = 3


def pointer(*parts):
    return ''.join('/' + str(part).replace('~', '~0').replace('/', '~1') for part in parts)


def legacy_pointer(path):
    return pointer(*re.findall(r'[^.\[\]]+', path))


def format_error(error):
    return bool(error and error.startswith(('invalid model JSON:', 'empty model response')))


def repair_prompt(feedback, *, draft):
    if draft is None:
        return ('上次输出没有可解析的 JSON 对象。根据同一任务、已有证据和 validation_feedback 重出完整 JSON 对象。'
                '不重新搜索，不添加新材料。')
    return ('修正 validation_feedback 标出的字段。只输出 JSON 对象 '
            '{"patches":[{"path":"/field","value":"corrected value"}]}。仅使用 allowed_paths 中的完整路径。'
            '不要输出整份草稿、删除条目或改动其他字段；不重新搜索，不添加新材料。')


def _index(value):
    if not re.fullmatch(r'0|[1-9][0-9]{0,8}', value):
        raise ValueError(f'invalid array index: {value!r}')
    return int(value)


def apply_field_patches(draft, response, allowed_paths):
    if not isinstance(draft, dict):
        raise ValueError('repair requires a JSON object draft')
    if not isinstance(response, dict) or set(response) != {'patches'}:
        raise ValueError('repair must contain only a patches array')
    rows = response['patches']
    if not isinstance(rows, list) or not rows:
        raise ValueError('repair patches must be a nonempty array')
    paths = set()
    for row in rows:
        if not isinstance(row, dict) or set(row) != {'path', 'value'}:
            raise ValueError('repair patch requires path and value only')
        path = row['path']
        if not isinstance(path, str) or not path.startswith('/') or path not in allowed_paths:
            raise ValueError(f'repair path outside allowlist: {path!r}')
        if path in paths or any(other.startswith(path + '/') or path.startswith(other + '/') for other in paths):
            raise ValueError(f'duplicate or overlapping repair path: {path}')
        paths.add(path)
    merged = deepcopy(draft)
    for row in rows:
        path, value = row['path'], row['value']
        *parents, key = [part.replace('~1', '/').replace('~0', '~') for part in path[1:].split('/')]
        node = merged
        try:
            for part in parents:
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
                raise TypeError('not a container')
        except (KeyError, IndexError, TypeError) as exc:
            raise ValueError(f'repair path does not address an existing container: {path}') from exc
    return merged
