from __future__ import annotations

import argparse
import json
from contextlib import ExitStack
from functools import partial
from pathlib import Path
from threading import Event

from .config import (DEFAULT_DB, add_model_arguments, add_review_retry_argument,
                     add_scheduler_arguments, model_overrides, positive_int)
from .db import Database
from .durable_pipeline import coordinator_lock, enqueue, run_pipeline, sqlite_delivery
from .model import ModelAdapter
from .object_tagging import DirectoryView
from .pipeline import (apply_worker_decision, ingest_batch, ingest_message, list_pending_tickets, list_tags,
                       receive_handoff, search_tags, review_pending, refresh_handoff)


def main() -> int:
    parser = argparse.ArgumentParser(description='Superagent-1 tag MVP')
    parser.add_argument('--db', default=DEFAULT_DB)
    add_model_arguments(parser)
    sub = parser.add_subparsers(dest='cmd', required=True)
    p = sub.add_parser('ingest'); p.add_argument('jsonl')
    p.add_argument('--concurrency', type=positive_int, help='override LLM_TAGGER_CONCURRENCY')
    sub.add_parser('tickets')
    p = sub.add_parser('tags'); p.add_argument('--search', default='')
    p = sub.add_parser('objects', help='browse the object directory')
    browse = p.add_mutually_exclusive_group()
    browse.add_argument('--children', metavar='PARENT_ID', nargs='+')
    browse.add_argument('--lookup', metavar='NAME', nargs='+')
    p = sub.add_parser('object-history', help='read original messages for an object')
    p.add_argument('object_id')
    p.add_argument('--include-descendants', action='store_true')
    p = sub.add_parser('message-paths', help='read an original message\'s approved tag paths')
    p.add_argument('message_id')
    p = sub.add_parser('path-history', help='read messages containing ordered objects on one tag path')
    p.add_argument('object_ids', metavar='OBJECT_ID', nargs='+')
    p.add_argument('--start', action='store_true', help='require the first object to start the path')
    p = sub.add_parser('worker'); p.add_argument('ticket_id'); p.add_argument('decision_json')
    p = sub.add_parser('review', help='review pending tickets')
    p.add_argument('--retry-failed', action='store_true')
    p.add_argument('--concurrency', type=positive_int, help='override LLM_REVIEW_CONCURRENCY')
    add_review_retry_argument(p)
    p = sub.add_parser('receipt'); p.add_argument('event_id')
    p = sub.add_parser('export'); p.add_argument('output')
    sub.add_parser('recover', help='resume intake and rebuild handoffs')
    p = sub.add_parser('enqueue', help='persist JSONL messages for the scheduler')
    p.add_argument('jsonl')
    p = sub.add_parser('pipeline', help='drain or watch the durable SQLite pipeline')
    p.add_argument('--sink-db', required=True)
    add_scheduler_arguments(p)
    schedule = p.add_mutually_exclusive_group()
    schedule.add_argument('--watch', action='store_true')
    schedule.add_argument('--batch-ordered', action='store_true', help='drain the current inbox before starting reviews')
    p.add_argument('--retry-failed', action='store_true')
    args = parser.parse_args()
    output, code, db = None, 0, None
    with ExitStack() as stack:
        try:
            if args.cmd in {'ingest', 'worker', 'review', 'receipt', 'recover'}:
                stack.enter_context(coordinator_lock(args.db))
            db = Database(args.db)
            stack.callback(db.close)
            output, code = dispatch(args, db)
        except (ValueError, KeyError) as exc:
            if db is not None:
                db.conn.rollback()
            print(json.dumps({'error': str(exc)}, ensure_ascii=False))
            return 1
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return code


def dispatch(args, db):
    model = ModelAdapter(args.mode, taxonomy=args.taxonomy, **model_overrides(args))
    if model.mode == 'live':
        if args.cmd == 'pipeline':
            model.prepare_model_settings()
        elif args.cmd in ('ingest', 'recover'):
            model.prepare_model_settings(('tagger', 'router'))
        elif args.cmd == 'review':
            model.prepare_model_settings(('worker',))
    output, code = None, 0
    if args.cmd == 'enqueue':
        with Path(args.jsonl).open(encoding='utf-8') as source:
            output = [enqueue(db, json.loads(line)) for line in source if line.strip()]
    elif args.cmd == 'pipeline':
        if Path(args.db).resolve() == Path(args.sink_db).resolve():
            raise ValueError('source and sink must be separate SQLite files')
        Path(args.sink_db).parent.mkdir(parents=True, exist_ok=True)
        stop = Event()
        import signal

        previous = signal.signal(signal.SIGINT, lambda *_: stop.set())
        try:
            output = run_pipeline(db, model, partial(sqlite_delivery, args.sink_db), taggers=args.taggers,
                                  reviewers=args.reviewers, delivery_limit=args.delivery_attempts,
                                  retry_failed=args.retry_failed, watch=args.watch,
                                  batch_ordered=args.batch_ordered, stop=stop, poll_interval=args.poll_interval,
                                  max_re_reviews=args.max_re_reviews, multiplier=args.window_multiplier,
                                  review_order=args.review_order, router_window=args.router_window,
                                  router_concurrency=args.router_concurrency)
        finally:
            signal.signal(signal.SIGINT, previous)
        code = int(any(output[key] for key in ('intake_failed', 'review_failed', 'delivery_failed')))
    else:
        if args.cmd == 'ingest':
            with Path(args.jsonl).open(encoding='utf-8') as source:
                output = list(ingest_batch(db, (json.loads(line) for line in source if line.strip()),
                                           model, concurrency=args.concurrency))
            code = int(any(x['status'] in ('model_failed','route_failed','needs_review') for x in output))
        elif args.cmd == 'tickets': output = list_pending_tickets(db)
        elif args.cmd == 'tags': output = search_tags(db,args.search) if args.search else list_tags(db)
        elif args.cmd == 'objects':
            from .objects import load_object_index

            directory = DirectoryView(load_object_index(db))
            if args.children:
                output = directory.invoke('object_children', {'parent_ids': args.children})
            elif args.lookup:
                output = directory.invoke('object_lookup', {'queries': args.lookup})
            else:
                output = {'root_objects': directory.roots()}
            code = int('error' in output)
        elif args.cmd == 'object-history':
            from .objects import load_object_index, query_messages

            directory = DirectoryView(load_object_index(db))
            if args.object_id not in directory.by_id:
                raise ValueError(f'unknown object: {args.object_id}')
            output = {'object_id': args.object_id,
                      'messages': query_messages(db, args.object_id, args.include_descendants)}
        elif args.cmd == 'message-paths':
            from .paths import load_paths

            if db.one('SELECT id FROM messages WHERE id=?', (args.message_id,)) is None:
                raise ValueError(f'unknown message: {args.message_id}')
            output = {'message_id': args.message_id, 'tag_paths': load_paths(db, args.message_id)}
        elif args.cmd == 'path-history':
            from .paths import query_path_messages

            for object_id in args.object_ids:
                if db.one('SELECT id FROM object_nodes WHERE id=?', (object_id,)) is None:
                    raise ValueError(f'unknown object: {object_id}')
            output = {'object_ids': args.object_ids, 'start': args.start,
                      'messages': query_path_messages(db, args.object_ids, start=args.start)}
        elif args.cmd == 'worker': output = apply_worker_decision(db,args.ticket_id,json.loads(args.decision_json))
        elif args.cmd == 'review':
            output = review_pending(db, model, args.retry_failed, concurrency=args.concurrency,
                                    max_re_reviews=args.max_re_reviews)
            code = int(any(x.get('status') == 'failed' for x in output))
        elif args.cmd == 'receipt': output = receive_handoff(db,args.event_id)
        elif args.cmd == 'recover':
            rows = db.all("SELECT * FROM messages WHERE status IN ('failed','needs_review') ORDER BY created_at")
            output = [ingest_message(db, json.loads(row['raw_json']), model) for row in rows]
            output += [refresh_handoff(db, r['id']) for r in db.all("SELECT id FROM messages WHERE status NOT IN ('failed','needs_review')")]
        elif args.cmd == 'export':
            # Exclude revoked ready events while retaining native needs_review payloads.
            rows = db.all("""SELECT payload_json FROM handoffs
                             WHERE status='ready' OR json_extract(payload_json, '$.status')='needs_review'
                             ORDER BY message_id,revision""")
            target = Path(args.output); target.parent.mkdir(parents=True,exist_ok=True)
            tmp = target.with_suffix(target.suffix+'.tmp'); tmp.write_text(''.join(r['payload_json']+'\n' for r in rows),encoding='utf-8'); tmp.replace(target)
            output = {'output':str(target),'records':len(rows)}
    return output, code


if __name__ == '__main__': raise SystemExit(main())
