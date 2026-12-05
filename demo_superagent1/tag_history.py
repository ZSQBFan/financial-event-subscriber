"""Ticket-scoped lookup of messages previously assigned to a tag or intersection."""
from .db import Database
from .output_repair import pointer, string_list_errors

HISTORY_TOOL = {'type': 'function', 'function': {
    'name': 'tag_history',
    'description': 'Read prior messages directly assigned all named active tags. Does not expand descendants. Excludes every message attached to this review ticket. Use canonical names from full_tag_index.',
    'parameters': {'type': 'object', 'properties': {
        'tag_names': {'type': 'array', 'items': {'type': 'string'}, 'minItems': 1, 'maxItems': 8}},
        'required': ['tag_names'], 'additionalProperties': False}}}


def tag_history(db: Database, ticket_id: str, tag_names) -> dict:
    if errors := string_list_errors('tag_names', tag_names, 8):
        return {'error': '。'.join(errors)}
    names = list(dict.fromkeys(tag_names))
    marks = ','.join('?' for _ in names)
    known = {row['name'] for row in db.all(f"SELECT name FROM tags WHERE status='active' AND name IN ({marks})", names)}
    if unknown := sorted(set(names) - known):
        return {'error': '。'.join(f'{pointer("tag_names", i)} 的 {tag!r} 不在有效目录中，请使用 full_tag_index 中的规范名'
                                  for i, tag in enumerate(tag_names) if tag in unknown),
                'unknown_tags': unknown}
    rows = db.all(f'''SELECT m.id AS message_id, m.origin, substr(m.title,1,250) AS title,
        substr(m.body,1,750) AS excerpt, count(*) OVER () AS total
        FROM message_tags mt JOIN messages m ON m.id=mt.message_id
        WHERE mt.tag_name IN ({marks}) AND NOT EXISTS (
            SELECT 1 FROM ticket_evidence e WHERE e.ticket_id=? AND e.message_id=m.id)
        GROUP BY m.id HAVING count(DISTINCT mt.tag_name)=?
        ORDER BY m.created_at DESC, m.id LIMIT 6''', (*names, ticket_id, len(names)))
    return {'tag_names': names, 'total': rows[0]['total'] if rows else 0,
            'messages': [{k: r[k] for k in ('message_id','origin','title','excerpt')} for r in rows]}
