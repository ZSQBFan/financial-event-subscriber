"""Inspect an ordered fixture or replay it on the pure-object SQLite pipeline."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from functools import partial
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from demo_superagent1.config import (DEFAULT_MANIFEST, DEFAULT_MESSAGES, MODEL_STAGES,
                                      add_model_arguments, add_scheduler_arguments, model_api_key,
                                      model_overrides, positive_int, review_concurrency, review_retries,
                                      router_concurrency, router_window, stage_model_env,
                                      tagger_concurrency, window_multiplier)
from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter
from demo_superagent1.objects import apply_placement, ensure_object, load_object_index


def normalize_message(item):
    if not isinstance(item, dict):
        raise ValueError('expected a message object')
    row = {
        'id': item.get('id') or item.get('message_id'),
        'origin': item.get('origin') or item.get('source'),
        'etype': item.get('etype') or item.get('event_type') or item.get('type') or 'event',
        'title': item.get('title'),
        'body': item.get('body'),
    }
    for field, value in row.items():
        if not isinstance(value, str) or (field in {'id', 'origin', 'etype'} and not value.strip()):
            raise ValueError(f'missing or invalid message field: {field}')
    if not (row['title'].strip() or row['body'].strip()):
        raise ValueError('message requires a title or body')
    for field in ('source_url', 'url', 'urls', 'published_at', 'date', 'as_of', 't_event', 't_ingest',
                  'source_name', 'tickers', 'revision'):
        if field in item:
            row[field] = item[field]
    return row


def batch_sizes(ids, manifest, batch_size):
    if not isinstance(manifest, dict):
        raise ValueError('manifest must be a JSON object')
    if 'batches' in manifest:
        if batch_size is not None:
            raise ValueError('--batch-size cannot override manifest batches')
        batches = manifest['batches']
        if not isinstance(batches, list) or any(not isinstance(batch, dict) or
                not isinstance(batch.get('ids'), list) or not batch['ids'] for batch in batches):
            raise ValueError('manifest needs nonempty batches with ids lists')
        if [mid for batch in batches for mid in batch['ids']] != ids:
            raise ValueError('manifest batch IDs must match input order and membership')
        for key, actual in [('message_count', len(ids)), ('batch_count', len(batches))]:
            if key in manifest and (type(manifest[key]) != int or manifest[key] != actual):
                raise ValueError(f'manifest {key} does not match input ({actual})')
        return [len(batch['ids']) for batch in batches]
    expected = manifest.get('expected', manifest)
    if not isinstance(expected, dict) or set(expected) != set(ids):
        raise ValueError('manifest message IDs do not match input membership')
    return fixed_batch_sizes(len(ids), batch_size)


def fixed_batch_sizes(count, batch_size):
    size = batch_size or count
    return [min(size, count - start) for start in range(0, count, size)]


def load_input(path, manifest_path=None, batch_size=None, *, limit=None):
    source = path.read_bytes()
    rows, seen = [], set()
    for number, line in enumerate(source.decode('utf-8').split('\n'), 1):
        if not line.strip():
            continue
        try:
            row = normalize_message(json.loads(line))
            if row['id'] in seen:
                raise ValueError(f'duplicate message ID: {row["id"]}')
        except ValueError as exc:
            raise ValueError(f'{path}:{number}: {exc}') from exc
        seen.add(row['id'])
        rows.append(row)
    if not rows:
        raise ValueError(f'{path}: no messages')
    summary = dict(input_sha256=sha256(source).hexdigest())
    if manifest_path is not None:
        raw_manifest = manifest_path.read_bytes()
        manifest = json.loads(raw_manifest)
        sizes = batch_sizes([row['id'] for row in rows], manifest, batch_size)
        summary['manifest_sha256'] = sha256(raw_manifest).hexdigest()
    else:
        sizes = fixed_batch_sizes(len(rows), batch_size)
    if limit is not None:
        summary.update(source_message_count=len(rows), message_limit=limit)
        rows = rows[:limit]
        remaining = len(rows)
        selected_sizes = []
        for size in sizes:
            if remaining == 0:
                break
            selected_size = min(size, remaining)
            selected_sizes.append(selected_size)
            remaining -= selected_size
        sizes = selected_sizes
    normalized = ''.join(json.dumps(row, ensure_ascii=False, sort_keys=True) + '\n' for row in rows).encode('utf-8')
    summary.update(message_count=len(rows), ordered_normalized_sha256=sha256(normalized).hexdigest())
    return rows, normalized, dict(summary, batch_count=len(sizes), batch_sizes=sizes)


def write_summary(path, summary):
    pending = path.with_suffix('.tmp')
    pending.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    pending.replace(path)


def seed_catalogue(db, raw):
    nodes = json.loads(raw)
    if not isinstance(nodes, list) or not nodes:
        raise ValueError('catalogue must be a nonempty list')
    identifiers = {}
    with db.transaction() as conn:
        for node in nodes:
            if not isinstance(node, dict):
                raise ValueError('catalogue entries must be objects')
            name, scope = node.get('name'), node.get('scope')
            aliases, parents = node.get('aliases', []), node.get('parents', [])
            if (not isinstance(name, str) or not name.strip() or name in identifiers
                    or not isinstance(scope, str) or not scope.strip()
                    or any(not isinstance(values, list) or any(not isinstance(v, str) or not v.strip() for v in values)
                           for values in (aliases, parents))):
                raise ValueError('invalid or duplicate catalogue entry')
            conn.execute('''INSERT INTO tags(name,kind,aliases_json,one_liner,scope_hint,status,created_by,created_at)
                            VALUES (?,'object',?,?,?,'active','fixture','1970-01-01T00:00:00Z')''',
                         (name, json.dumps(aliases, ensure_ascii=False), scope, scope))
            identifiers[name] = ensure_object(conn, name)
        for node in nodes:
            parents = node.get('parents', [])
            if any(name not in identifiers for name in parents):
                raise ValueError(f'unknown catalogue parent for {node["name"]}')
            if parents:
                apply_placement(conn, identifiers[node['name']],
                                {'parent_ids': [identifiers[name] for name in parents]}, 'fixture')


def replay(args, rows, normalized, summary):
    model = ModelAdapter(args.mode, taxonomy=args.taxonomy, **model_overrides(args))
    stage_models = {stage: model.model_settings(stage) for stage in MODEL_STAGES} if args.mode == 'live' else None
    if stage_models is not None:
        missing = [] if model.base_url.strip() else ['LLM_BASE_URL']
        for stage, settings in stage_models.items():
            if not settings['model'].strip():
                missing.append(f'LLM_MODEL or {stage_model_env(stage, "model")}')
            if not model_api_key(stage).strip():
                missing.append(f'LLM_API_KEY or {stage_model_env(stage, "api_key")}')
        if missing:
            raise ValueError('missing live settings: ' + '; '.join(missing))
        stage_models = model.prepare_model_settings()
    taggers = positive_int(tagger_concurrency(args.taggers))
    reviewers = positive_int(review_concurrency(args.reviewers))
    routers = positive_int(router_concurrency(args.router_concurrency))
    max_re_reviews = review_retries(args.max_re_reviews)
    multiplier = window_multiplier(args.window_multiplier)
    routing_window = router_window(args.router_window)
    review_order = getattr(args, 'review_order', None) or 'fifo'
    catalogue = args.catalogue.read_bytes() if args.catalogue is not None else None
    output = args.output
    output.mkdir(parents=True, exist_ok=False)
    (output / 'messages.jsonl').write_bytes(normalized)
    summary.update(taxonomy=args.taxonomy, mode=args.mode, model=(model.model or None) if stage_models else None,
                   reasoning_effort=model.reasoning_effort if stage_models else None,
                   api=model.api if stage_models else None, stage_models=stage_models,
                   taggers=taggers, reviewers=reviewers, router_concurrency=routers,
                   window_multiplier=multiplier, review_order=review_order,
                   router_window=routing_window, batch_ordered=args.batch_ordered,
                   tool_concurrency=model.tool_concurrency,
                   max_re_reviews=max_re_reviews, delivery_attempts=args.delivery_attempts,
                   poll_interval=args.poll_interval, batches=[], status='running')
    report = output / 'run-manifest.json'
    write_summary(report, summary)
    offset = 0
    failed = False
    with closing(Database(output / 'sa1.sqlite')) as db:
        if catalogue is not None:
            seed_catalogue(db, catalogue)
            summary['catalogue_sha256'] = sha256(catalogue).hexdigest()
            (output / 'catalogue.json').write_bytes(catalogue)
        for number, size in enumerate(summary['batch_sizes'], 1):
            for row in rows[offset:offset + size]:
                enqueue(db, row)
            offset += size
            stats = run_pipeline(db, model, partial(sqlite_delivery, output / 'sink.sqlite'),
                                 taggers=taggers, reviewers=reviewers, batch_ordered=args.batch_ordered,
                                  delivery_limit=args.delivery_attempts, poll_interval=args.poll_interval,
                                  max_re_reviews=max_re_reviews, multiplier=multiplier, review_order=review_order,
                                  router_window=routing_window, router_concurrency=routers)
            failed |= any(stats[key] for key in ('intake_failed', 'review_failed', 'delivery_failed'))
            failed |= bool(stats.get('dual_ticket_failed_rows', 0))
            with closing(sqlite3.connect(output / f'batch-{number:03d}.sqlite')) as snapshot:
                db.conn.backup(snapshot)
            summary['batches'].append(dict(index=number, size=size, pipeline=stats))
            write_summary(report, summary)
        summary['message_statuses'] = dict(Counter(row['status'] for row in db.all('SELECT status FROM messages')))
        summary['formally_tagged'] = db.one('''SELECT count(DISTINCT mt.message_id)
            FROM message_tags mt JOIN object_nodes n ON n.tag_name=mt.tag_name''')[0]
        # Both legacy review and typed Final Gate persist committed article paths here.
        paths = db.one('''SELECT count(*), coalesce(sum(node_count > 1), 0) FROM (
            SELECT p.path_id, count(n.position) AS node_count
            FROM message_tag_paths p LEFT JOIN message_tag_path_nodes n ON n.path_id=p.path_id
            GROUP BY p.path_id)''')
        objects = load_object_index(db)
        summary.update(tag_path_count=paths[0], multi_node_tag_path_count=paths[1],
                       isolated_object_count=sum(not obj['parents'] and not obj['has_children'] for obj in objects),
                       intermediate_object_count=sum(bool(obj['parents']) and obj['has_children'] for obj in objects),
                       object_edge_count=db.one('SELECT count(*) FROM object_edges')[0])
    summary['status'] = 'pipeline_errors' if failed else 'finished'
    write_summary(report, summary)
    return int(failed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    input_commands = {name: commands.add_parser(name) for name in ('inspect', 'replay')}
    for command in input_commands.values():
        command.add_argument('--messages', type=Path, help='default: repository testdata/messages.jsonl')
        command.add_argument('--manifest', type=Path, help='default: repository manifest when --messages is omitted')
        command.add_argument('--batch-size', type=positive_int)
        command.add_argument('--limit', type=positive_int, help='select at most this many messages in input order')
    command = input_commands['replay']
    command.add_argument('--output', required=True, type=Path, help='new output directory')
    add_model_arguments(command)
    command.add_argument('--catalogue', type=Path, help='optional fixed object directory JSON')
    add_scheduler_arguments(command)
    command.add_argument('--batch-ordered', action='store_true',
                         help='wait for all routing in each batch before starting reviews')
    args = parser.parse_args()
    if args.messages is None:
        args.messages = DEFAULT_MESSAGES
        args.manifest = args.manifest or DEFAULT_MANIFEST
    try:
        rows, normalized, summary = load_input(args.messages, args.manifest, args.batch_size, limit=args.limit)
        code = replay(args, rows, normalized, summary) if args.command == 'replay' else 0
    except (OSError, ValueError) as exc:
        parser.exit(1, f'{parser.prog}: {exc}\n')
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return code


if __name__ == '__main__':
    raise SystemExit(main())
