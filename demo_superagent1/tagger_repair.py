"""Narrow Tagger repair permissions and observed directory identities."""


def update_visible_ids(visible_ids, result, index):
    known = {obj['id'] for obj in index}
    for call in result.tool_calls or []:
        response = call.get('result')
        key = {'object_children': 'children', 'object_lookup': 'matches'}.get(call.get('name'))
        if not key or not isinstance(response, dict) or response.get('error'):
            continue
        groups = response.get(key)
        if not isinstance(groups, dict):
            continue
        for entries in groups.values():
            if not isinstance(entries, list):
                continue
            visible_ids.update(entry['id'] for entry in entries
                               if isinstance(entry, dict) and isinstance(entry.get('id'), str)
                               and entry['id'] in known)


def repair_permissions(feedback, issues):
    paths = {path for path in feedback if path.startswith('/') and path not in issues}
    removable = set()
    kinds = set()
    for location, issue in issues.items():
        kinds.add(issue['kind'])
        paths.update(issue.get('paths', (location,)))
        removable.update(issue.get('remove', ()))
    kind = 'structure' if 'structure' in kinds else 'identity' if 'identity' in kinds else 'fields'
    return kind, sorted(paths), sorted(removable)
