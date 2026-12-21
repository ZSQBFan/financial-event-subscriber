"""Ground and persist external materials alongside each review ticket."""
from __future__ import annotations

import sqlite3
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from .db import now, stable_id


_SUCCESS_STATUSES = frozenset(str(code) for code in range(200, 300))


def _source_key(url: Any) -> str | None:
    if not isinstance(url, str) or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in url):
        return None
    try:
        parsed = urlsplit(url)
        host, port = parsed.hostname, parsed.port
        if parsed.scheme not in ('http', 'https') or not host or parsed.username is not None:
            return None
        root = host.rstrip('.')
        if (root in ('localhost', 'example', 'test', 'invalid', 'local')
                or root.endswith(('.localhost', '.example', '.test', '.invalid', '.local'))
                or any(root == domain or root.endswith('.' + domain)
                       for domain in ('example.com', 'example.net', 'example.org'))):
            return None
        authority = f'[{host}]' if ':' in host else host
        default = 443 if parsed.scheme == 'https' else 80
        if port is not None and port != default:
            authority += f':{port}'
        return urlunsplit((parsed.scheme, authority, parsed.path or '/', parsed.query, ''))
    except ValueError:
        return None


def _fetch_bodies(calls):
    for call in calls or ():
        if not isinstance(call, dict) or call.get('name') != 'web_fetch':
            continue
        args, result = call.get('arguments'), call.get('result')
        if not isinstance(args, dict) or not isinstance(result, dict) or result.get('error'):
            continue
        requested = _source_key(args.get('url'))
        actual = _source_key(result.get('final_url', result.get('url', args.get('url'))))
        body = result.get('content')
        if any(result.get(key) is not None and str(result[key]) not in _SUCCESS_STATUSES
               for key in ('status', 'status_code')):
            continue
        if requested and actual and isinstance(body, str) and body.strip():
            yield requested, body
            if actual != requested:
                yield actual, body


def external_citation_errors(citations, calls) -> dict[str, str]:
    """Return field feedback for live sources, using only fetched Markdown body text."""
    if not isinstance(citations, list):
        return {'/external_citations': '请填写由本轮 web_fetch 资料组成的数组，或留空。'}
    pages = {}
    for url, body in _fetch_bodies(calls):
        pages.setdefault(url, []).append(body)
    errors = {}
    for i, row in enumerate(citations):
        base = f'/external_citations/{i}'
        if not isinstance(row, dict):
            errors[base] = '请填写含 source_url 和 quote 的资料对象。'
            continue
        url, quote = row.get('source_url'), row.get('quote')
        bodies = pages.get(_source_key(url))
        if not bodies:
            errors[base + '/source_url'] = '请使用本轮成功 web_fetch 的资料 URL；搜索摘要及示例域名不算外引。'
        if (not isinstance(quote, str) or not quote.strip()
                or bodies is not None and not any(quote in body for body in bodies)):
            errors[base + '/quote'] = '请从同一 URL 的 web_fetch 正文原样复制连续片段，保留原大小写、空白和标点。'
    return errors


def store_citations(conn: sqlite3.Connection, ticket_id: str, citations: list[dict[str, Any]], *, verified: bool) -> None:
    for row in citations:
        stamp = now()
        conn.execute('''INSERT INTO external_citations
                          (id,ticket_id,source_url,quote,source_type,created_at,verified,fetch_status,verified_at)
                        VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
                          verified=excluded.verified,fetch_status=excluded.fetch_status,verified_at=excluded.verified_at
                          WHERE excluded.verified=1 AND COALESCE(external_citations.verified,0)=0''',
                     (stable_id('external-citation', ticket_id, row['source_url'], row['quote']),
                      ticket_id, row['source_url'], row['quote'], row.get('source_type') or 'external', stamp,
                      int(verified), 'web_fetch verified' if verified else None, stamp if verified else None))
