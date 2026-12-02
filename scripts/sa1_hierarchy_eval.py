#!/usr/bin/env python3
"""Prepare and replay the SA1 hierarchy comparison, or audit a completed SQLite DB.

Prepare once and replay each arm against its source checkout. Use the same options
for comparable runs and give both fixed-catalogue arms the same snapshot. Select
--intake-only when the model route is available but external research is not.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
from functools import cache
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
BASELINE = 'e329b2b296eb44eac79d10b7e35259ae2f44f101'
TERRA_SHA = '00ffefd68753e5e419535227006e92e9818dee2e74f934c4cde2bbfdd1fc92c0'
MANIFEST_SHA = '31e80d205af64ff8917dd1785324da8437b4c46e1000ebd5ecf128cd7d92c301'
EXCLUDED = {'sim-a-12', 'sim-b-12', 'sim-c-11', 'sim-c-12'}
PHASES = {'cold': {'cold'}, 'follow': {'related'}, 'new-tag': {'new_tag', 'unrelated'}}
SUITES = {'cold': ('cold',), 'terra32': tuple(PHASES), 'boundary': ('boundary',),
          'fixed': ('fixed',), 'terra32+boundary': (*PHASES, 'boundary')}
FIXED_IDS = {'hier-01', 'hier-02', 'hier-03', 'hier-04', 'hier-05', 'hier-06', 'hier-07', 'hier-10'}
MODEL = 'gpt-6.1-terra'
CASES = Path(__file__).with_name('sa1_hierarchy_cases.json')
BASE_ENV = {'LLM_REASONING_EFFORT': 'low', 'LLM_API': 'openai-responses',
            'LLM_TOOL_CONCURRENCY': '1', 'LLM_REVIEW_CONCURRENCY': '1', 'LLM_TAGGER_CONCURRENCY': '1',
            'LLM_MAX_TOOL_CALLS_PER_TURN': '8', 'LLM_MAX_TOOL_TURNS': '0',
            'LLM_MAX_OUTPUT_TOKENS': '6000', 'LLM_TIMEOUT': '120'}


def json_read(path):
    return json.loads(path.read_bytes())


def json_write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')


def read_lines(data):
    return [json.loads(line) for line in data.splitlines() if line.strip()]


def encode_lines(rows):
    return ''.join(json.dumps(row, ensure_ascii=False) + '\n' for row in rows).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def prepare(output, source=ROOT):
    sys.path.insert(0, str(source.resolve()))
    from scripts.run_live import chronological, normalize_message

    fixture_source = source / 'demo_superagent1' / 'testdata'
    rows = [normalize_message(row) for row in read_lines((fixture_source / 'messages.jsonl').read_bytes())]
    rows = [row for row in rows if row['id'] not in EXCLUDED]
    source_manifest = json_read(fixture_source / 'manifest.json')
    manifest = {row['id']: source_manifest[row['id']] for row in rows}
    corpus_data = encode_lines(rows)
    manifest_data = (json.dumps(manifest, indent=2, ensure_ascii=False) + '\n').encode()
    if sha(corpus_data) != TERRA_SHA or sha(manifest_data) != MANIFEST_SHA:
        raise ValueError(f'fixture differs from pinned corpus; use source from {BASELINE}')
    assert len(rows) == 32 and sum(bool(row['prior_message_id']) for row in manifest.values()) == 18
    assert sum(row['sample'] for row in manifest.values()) == 12
    output.mkdir(parents=True, exist_ok=False)
    (output / 'messages.jsonl').write_bytes(corpus_data)
    (output / 'manifest.json').write_bytes(manifest_data)
    batches = {}
    for phase, categories in PHASES.items():
        selected = sorted((row for row in rows if manifest[row['id']]['category'] in categories), key=chronological)
        (output / f'{phase}.jsonl').write_bytes(encode_lines(selected))
        batches[phase] = [row['id'] for row in selected]
    assert list(map(len, batches.values())) == [6, 18, 8]
    cases = json_read(CASES)
    boundary = []
    for i, row in enumerate(cases['messages']):
        stamp = datetime(2026, 7, 1, tzinfo=timezone.utc) + timedelta(days=i)
        boundary.append({**row, 'origin': 'hierarchy-fixture', 'etype': 'event',
                         'published_at': stamp.isoformat(), 'url': f"https://hierarchy.example/{row['id']}"})
        for state in cases['expectations'][row['id']]['status']:
            assert state['quote'] in row['title'] or state['quote'] in row['body']
    assert {row['id'] for row in boundary} == cases['expectations'].keys()
    (output / 'boundary.jsonl').write_bytes(encode_lines(boundary))
    json_write(output / 'boundary-expectations.json', {k: v for k, v in cases.items() if k != 'messages'})
    batches['boundary'] = [row['id'] for row in boundary]
    fixed = [row for row in boundary if row['id'] in FIXED_IDS]
    (output / 'fixed.jsonl').write_bytes(encode_lines(fixed))
    batches['fixed'] = [row['id'] for row in fixed]
    json_write(output / 'fixture.json', {'terra_sha256': TERRA_SHA, 'manifest_sha256': MANIFEST_SHA,
                                         'boundary_sha256': sha(encode_lines(boundary)),
                                         'batch_sha256': {batch: sha((output / f'{batch}.jsonl').read_bytes())
                                                          for batch in batches}, 'batches': batches})


def read_db(path):
    if not path.is_file():
        raise ValueError('input database is not an existing file')
    connection = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute('PRAGMA query_only=ON')
    return closing(connection)


def seed_catalogue(source, output):
    sys.path.insert(0, str(source.resolve()))
    from demo_superagent1.db import Database
    from demo_superagent1.objects import apply_placement, ensure_object

    if output.exists():
        raise ValueError('snapshot target already exists')
    catalogue = json_read(CASES)['catalogue']
    seed_time = '2026-06-30T00:00:00+00:00'
    with closing(Database(output)) as db, db.transaction() as conn:
        identifiers = {}
        for node in catalogue:
            name, scope = node['name'], node['scope']
            conn.execute('''INSERT INTO tags (name,kind,aliases_json,one_liner,scope_hint,status,created_by,created_at)
                            VALUES (?,'object',?,?,?,'active','fixture',?)''',
                         (name, json.dumps(node.get('aliases', []), ensure_ascii=False), scope, scope, seed_time))
            identifiers[name] = ensure_object(conn, name)
        for node in catalogue:
            if node.get('parents'):
                apply_placement(conn, identifiers[node['name']],
                                {'parent_ids': [identifiers[parent] for parent in node['parents']]}, 'fixture')
    print(json.dumps({'objects': len(catalogue), 'snapshot_sha256': sha(output.read_bytes())}))


def path_valid(value):
    from urllib.parse import urlsplit
    parsed = urlsplit(value)
    return parsed.scheme in ('http', 'https') and parsed.hostname and not any(
        (parsed.username, parsed.password, parsed.query, parsed.fragment))


def run_stage(source, env, command, remaining, transport_attempts):
    # Keep on-disk source and the CLI entrypoint identical across comparison arms.
    python_args = ['-B', '-m', 'demo_superagent1.cli']
    if transport_attempts is not None:
        bootstrap = ('import runpy; from demo_superagent1 import tools; '
                     f'tools.MAX_TRANSPORT_ATTEMPTS = {transport_attempts}; '
                     'runpy.run_module("demo_superagent1.cli", run_name="__main__")')
        python_args = ['-B', '-c', bootstrap]
    # CLI output can include raw provider errors. The audit only emits allow-listed fields.
    started = time.monotonic()
    with open(os.devnull, 'wb') as sink:
        p = subprocess.Popen([sys.executable, *python_args, *command],
                             cwd=source, env=env, stdout=sink, stderr=sink, start_new_session=True)
        try:
            p.wait(timeout=max(0, remaining))
            return {'exit': p.returncode, 'elapsed_s': round(time.monotonic() - started, 3)}
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.wait()
            return {'exit': None, 'timeout': True, 'elapsed_s': round(time.monotonic() - started, 3)}


def replay(args):
    fixture = args.fixture.resolve()
    batches = SUITES[args.suite]
    fixture_info = json_read(fixture / 'fixture.json')
    for batch in batches:
        if sha((fixture / f'{batch}.jsonl').read_bytes()) != fixture_info['batch_sha256'][batch]:
            raise ValueError(f'input batch checksum mismatch: {batch}')
    if args.taxonomy == 'legacy':
        if args.source.resolve() == ROOT:
            raise ValueError('legacy replay requires --source pointing to an archived flat MVP1 checkout')
        if args.snapshot:
            raise ValueError('fixed catalogue experiment requires hierarchical taxonomy')
    seed_hash = None
    model_run_floor = 0
    env = dict(os.environ, **BASE_ENV)
    env['LLM_TIMEOUT'] = str(args.request_timeout)
    env.pop('LLM_TAGGING_PROMPT_PATH', None)
    env.pop('PYTHONPATH', None)
    if args.mode == 'live':
        required = ('LLM_BASE_URL', 'LLM_API_KEY') + (() if args.intake_only else ('DEEPSEEK_API_KEY',))
        missing = [k for k in required if not env.get(k, '').strip()]
        invalid = [k for k in ('LLM_BASE_URL', 'DEEPSEEK_BASE_URL') if env.get(k) and not path_valid(env[k])]
        if missing or invalid:
            raise ValueError(f'live preflight blocked; missing={missing}; invalid={invalid}')
        env['LLM_MODEL'] = MODEL
    else:
        for key in ('LLM_MODEL', 'LLM_API_KEY', 'LLM_BASE_URL', 'DEEPSEEK_API_KEY', 'DEEPSEEK_BASE_URL'):
            env.pop(key, None)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False, mode=0o700)
    target, sink = output / 'run.sqlite', output / 'sink.sqlite'
    if args.snapshot:
        with read_db(args.snapshot) as original, closing(sqlite3.connect(target)) as destination:
            original.backup(destination)
        seed_hash = sha(target.read_bytes())
        expected_ids = {mid for batch in batches for mid in fixture_info['batches'][batch]}
        with read_db(target) as db:
            if expected_ids.intersection(row['id'] for row in db.execute('SELECT id FROM messages')):
                raise ValueError('snapshot already contains replay message IDs')
            model_run_floor = db.execute('SELECT COALESCE(MAX(rowid),0) FROM model_runs').fetchone()[0]
    command = ['--mode', args.mode, '--db', str(target)]
    if args.taxonomy != 'legacy':
        command += ['--taxonomy', args.taxonomy]
    started = time.monotonic()
    provenance = 'real_llm_intake_only' if args.intake_only else 'configured_live'
    report = {'taxonomy': args.taxonomy, 'provenance': provenance if args.mode == 'live' else 'offline_fake',
              'source': str(args.source.resolve()), 'snapshot_backup_sha256': seed_hash,
              'model_run_floor': model_run_floor, 'model': MODEL if args.mode == 'live' else None,
              'suite': args.suite, 'settings': {**BASE_ENV, 'LLM_TIMEOUT': str(args.request_timeout)},
              'stages': [], 'deadline_s': args.timeout, 'transport_attempt_override': args.transport_attempts,
               'fixture': fixture_info}
    json_write(output / 'execution.json', report)
    for batch in batches:
        input_path = str(fixture / f'{batch}.jsonl')
        following = [('ingest', [input_path, '--concurrency', '1'])] if args.intake_only else [
            ('enqueue', [input_path]),
            ('pipeline', ['--sink-db', str(sink), '--batch-ordered', '--taggers', '1', '--reviewers', '1'])]
        for stage, options in following:
            item = {'batch': batch, 'stage': stage, **run_stage(
                args.source, env, command + [stage, *options], args.timeout - (time.monotonic() - started),
                args.transport_attempts)}
            report['stages'].append(item)
            report['elapsed_s'] = round(time.monotonic() - started, 3)
            json_write(output / 'execution.json', report)
            print(json.dumps(item), flush=True)
            if item.get('timeout') or (stage == 'enqueue' and item['exit'] != 0):
                return 2
    return int(any(row['exit'] != 0 for row in report['stages']))


def exact_quote(message, quote):
    return bool(isinstance(quote, str) and quote.strip()) and any(quote in message[field] for field in ('title', 'body'))


def parse_object(raw):
    obj = json.loads(raw or '{}')
    return obj if isinstance(obj, dict) else {}


def metric_fields(values):
    return {key: sum(row[key] for row in values if key in row) if any(key in row for row in values) else None
            for key in ('input_tokens', 'cached_input_tokens', 'output_tokens', 'total_tokens')}


def token_row(record):
    usage = record.get('usage') or {}
    details = usage.get('input_tokens_details', usage.get('prompt_tokens_details')) or {}
    fields = {'input_tokens': usage.get('input_tokens', usage.get('prompt_tokens')),
              'output_tokens': usage.get('output_tokens', usage.get('completion_tokens')),
              'cached_input_tokens': details.get('cached_tokens'), 'total_tokens': usage.get('total_tokens')}
    values = {k: v for k, v in fields.items() if type(v) is int and v >= 0}
    if 'total_tokens' not in values and {'input_tokens', 'output_tokens'} <= values.keys():
        values['total_tokens'] = values['input_tokens'] + values['output_tokens']
    return values


def metrics(db, model_run_floor=0):
    operations, errors, requests, request_errors, logical_turns = (Counter() for _ in range(5))
    tools, tools_errors, tool_attempts = (Counter() for _ in range(3))
    tokens, latency = defaultdict(list), defaultdict(list)
    modes = Counter()
    for row in db.execute('SELECT role,mode,response_json,elapsed_ms,error FROM model_runs WHERE rowid > ?',
                          (model_run_floor,)):
        role = row['role'].split(':', 1)[0]
        operations[role] += 1
        errors[role] += bool(row['error'])
        modes[row['mode']] += 1
        result = parse_object(row['response_json'])
        attempts = result.get('requests') or []
        requests[role] += len(attempts)
        request_errors[role] += sum(bool(req.get('error')) for req in attempts)
        logical_turns[role] += sum(req.get('attempt', 1) == 1 for req in attempts)
        tokens[role].extend(token_row(req) for req in attempts)
        latency[role].append(row['elapsed_ms'])
        for tool in result.get('tool_calls') or []:
            tools[tool['name']] += 1
            tools_errors[tool['name']] += not isinstance(tool.get('result'), dict) or bool(tool['result'].get('error'))
            tool_attempts[tool['name']] += len(tool.get('requests') or [])
    all_tokens = [value for rows in tokens.values() for value in rows]
    return {'operations': sum(operations.values()), 'model_modes': dict(modes),
            'transport_attempts': sum(requests.values()), 'logical_turns': sum(logical_turns.values()),
            'request_errors': sum(request_errors.values()),
            'usage_reported_requests': sum(bool(row) for row in all_tokens), 'tokens': metric_fields(all_tokens),
            'tools': dict(tools), 'tool_errors': dict(tools_errors), 'tool_transport_attempts': dict(tool_attempts),
            'by_role': {role: {'operations': n, 'errors': errors[role], 'transport_attempts': requests[role],
                               'logical_turns': logical_turns[role], 'tokens': metric_fields(tokens[role]),
                               'operation_ms_sum': sum(latency[role]), 'operation_ms_max': max(latency[role])}
                        for role, n in operations.items()}}


def assignment_audit(rows, assignments, manifest):
    tags = {mid: {a['identity'] for a in assignments[mid]} for mid in rows}
    pairs = [{'message': mid, 'prior': prior, 'shared': sorted(tags[mid] & tags[prior])}
             for mid, item in manifest.items() if mid in rows and (prior := item.get('prior_message_id')) in rows]
    focus = []
    for mid, item in manifest.items():
        if mid not in rows or not item['sample']:
            continue
        present = assignments[mid]
        names = {name for a in present for name in [a['name'], *a['aliases']]}
        expected = [{'name': item['expected_concept'], 'aliases': item.get('expected_aliases', [])},
                    *item.get('required_additional_tags', [])]
        focus.append({'id': mid, 'expected': expected, 'boundary': item['boundary'], 'observed': present,
                      'name_hits': [bool(names.intersection([e['name'], *e.get('aliases', [])])) for e in expected],
                      'forbidden_name_hits': sorted(names.intersection(item.get('forbidden_tags', [])))})
    all_tags = set().union(*tags.values())
    return {'messages': len(rows), 'tagged_messages': sum(bool(v) for v in tags.values()),
            'distinct_assignments': sum(len(v) for v in tags.values()), 'distinct_tags': len(all_tags),
            'exact_quote_assignments': sum(a['exact_quote'] for v in assignments.values() for a in v),
            'related_pairs': len(pairs), 'related_pairs_shared': sum(bool(p['shared']) for p in pairs),
            'pairs': pairs, 'focus': focus}


def proposal_audit(db, rows, manifest):
    proposals = {mid: [] for mid in rows}
    sql = '''SELECT e.message_id,e.ticket_id,e.quote,p.proposed_name,p.kind,p.status AS proposal_status,
                    t.status AS ticket_status,t.proposed_name AS ticket_name
             FROM ticket_evidence e JOIN tag_proposals p ON p.id=e.proposal_id
             JOIN tickets t ON t.id=e.ticket_id ORDER BY e.message_id,p.proposed_name'''
    for row in db.execute(sql):
        mid = row['message_id']
        if mid in proposals:
            proposals[mid].append({**dict(row), 'exact_quote': exact_quote(rows[mid], row['quote'])})
    ticket_ids = {mid: {p['ticket_id'] for p in records} for mid, records in proposals.items()}
    pairs = [{'message': mid, 'prior': prior, 'shared_ticket_ids': sorted(ticket_ids[mid] & ticket_ids[prior])}
             for mid, item in manifest.items() if mid in rows and (prior := item.get('prior_message_id')) in rows]
    focus = {mid: proposals[mid] for mid, item in manifest.items() if item['sample'] and mid in rows}
    return {'focus': focus, 'by_message': proposals, 'pair_count': len(pairs),
            'shared_ticket_pair_count': sum(bool(p['shared_ticket_ids']) for p in pairs), 'pair_details': pairs}


def object_audit(db, rows, assignments, manifest, boundary_expectations, source):
    sys.path.insert(0, str(source.resolve()))
    from demo_superagent1.db import Database
    from demo_superagent1.objects import load_object_index, query_messages

    view = Database.__new__(Database)
    view.conn = db
    index = {node['id']: node for node in load_object_index(view)}
    by_name = {node['name']: node['id'] for node in index.values() if node['assignable']}

    @cache
    def ancestors(identifier):
        parents = index[identifier]['parents']
        return {identifier, *(ancestor for parent in parents for ancestor in ancestors(parent))}

    @cache
    def paths(identifier):
        node = index[identifier]
        return [[node['name']]] if not node['parents'] else [
            [*prefix, node['name']] for parent in node['parents'] for prefix in paths(parent)]

    def observed_paths(identifier):
        return [' → '.join(path) for path in paths(identifier)]

    def matches_path(expected, identifier):
        if identifier is None:
            return False
        wanted = expected.split(' → ')
        node = index[identifier]
        if wanted[-1] not in [node['name'], *node['aliases']]:
            return False
        if len(wanted) == 1:
            return True
        for path in paths(identifier):
            remaining = iter(path[:-1])
            if all(part in remaining for part in wanted[:-1]):
                return True
        return False

    direct = {mid: {by_name[a['name']] for a in assignments[mid] if a['name'] in by_name} for mid in rows}
    aggregated = {mid: {ancestor for identifier in ids for ancestor in ancestors(identifier)} for mid, ids in direct.items()}
    pairs = [{'message': mid, 'prior': prior, 'direct_shared_ids': sorted(direct[mid] & direct[prior]),
              'aggregate_shared_ids': sorted(aggregated[mid] & aggregated[prior])}
             for mid, item in manifest.items() if mid in rows and (prior := item.get('prior_message_id')) in rows]
    checks = {}
    stored_messages = {row['id']: row for row in db.execute('SELECT id,title,body FROM messages')}
    for mid, expected in boundary_expectations['expectations'].items():
        if mid not in rows:
            continue
        checks[mid] = {'direct': {path: any(matches_path(path, identifier) for identifier in direct[mid])
                                  for path in expected['direct']},
                       'forbidden_direct': {path: any(matches_path(path, identifier) for identifier in direct[mid])
                                            for path in expected.get('exclude_direct', [])},
                       'observed_direct_paths': sorted(path for identifier in direct[mid] for path in observed_paths(identifier)),
                        'source_evidence': [
                            {'quote': quote, 'retained': mid in stored_messages and exact_quote(stored_messages[mid], quote)}
                            for quote in dict.fromkeys(item['quote'] for item in expected.get('status', []))
                        ]}
        if candidate := expected.get('candidate'):
            evidence = db.execute('''SELECT p.proposed_name,p.status,p.quote FROM tag_proposals p
                JOIN ticket_evidence e ON e.proposal_id=p.id WHERE e.message_id=?''', (mid,))
            checks[mid]['candidate_evidence'] = [dict(row) for row in evidence if candidate in row['proposed_name']]
    query_checks, skipped_queries = [], []
    if checks:
        for spec in boundary_expectations['queries']:
            if 'direction' in spec:
                skipped_queries.append(spec)
                continue
            identifier = by_name.get(spec['object'])
            hits = [] if identifier is None else [row['id'] for row in query_messages(view, identifier, spec['include_children'])
                                                   if row['id'] in checks]
            if 'ids' in spec:
                expected_ids = sorted(mid for mid in spec['ids'] if mid in checks)
                passed = sorted(hits) == expected_ids
            elif spec['distinct_message'] in checks:
                expected_ids = [spec['distinct_message']]
                passed = hits.count(spec['distinct_message']) == 1
            else:
                continue
            query_checks.append({'spec': spec, 'expected_ids': expected_ids, 'actual_ids': hits,
                                 'passed': bool(identifier) and passed})
    return {'catalogue_nodes': len(index), 'edges': sum(len(node['parents']) for node in index.values()),
            'direct_tagged': sum(bool(v) for v in direct.values()), 'direct_assignments': sum(len(v) for v in direct.values()),
            'direct_pairs_shared': sum(bool(p['direct_shared_ids']) for p in pairs),
            'aggregate_pairs_shared': sum(bool(p['aggregate_shared_ids']) for p in pairs),
            'related_pairs': pairs, 'boundary': checks, 'queries': query_checks,
            'skipped_state_queries': skipped_queries}


def audit(db_path, fixture, output, suite, source=ROOT):
    rows = {row['id']: row for batch in SUITES[suite]
            for row in read_lines((fixture / f'{batch}.jsonl').read_bytes())}
    manifest = json_read(fixture / 'manifest.json')
    with read_db(db_path) as db:
        assignments = defaultdict(list)
        sql = '''SELECT m.message_id,m.tag_name,m.quote,t.aliases_json,t.kind
                 FROM message_tags m JOIN tags t ON t.name=m.tag_name WHERE t.status='active'
                 ORDER BY m.message_id,m.tag_name'''
        for row in db.execute(sql):
            mid, name = row['message_id'], row['tag_name']
            if mid in rows:
                assignments[mid].append({'identity': name, 'name': name, 'kind': row['kind'],
                                         'aliases': json.loads(row['aliases_json']), 'quote': row['quote'],
                                         'exact_quote': exact_quote(rows[mid], row['quote'])})
        stored_rows = {row['id']: row for row in db.execute('SELECT id,status,raw_json FROM messages') if row['id'] in rows}
        observed_order = [row['id'] for row in db.execute('SELECT id FROM messages ORDER BY rowid') if row['id'] in rows]
        execution = db_path.parent / 'execution.json'
        if db_path.name == 'run.sqlite' and execution.is_file():
            meta = json_read(execution)
            if meta['suite'] != suite:
                raise ValueError('execution suite does not match audit suite')
        else:
            meta = {}
        batches = SUITES[suite]
        order_by_batch = json_read(fixture / 'fixture.json')['batches']
        expected_order = [mid for batch in batches for mid in order_by_batch[batch]]
        mismatch = []
        for mid, row in stored_rows.items():
            actual = parse_object(row['raw_json'])
            actual.pop('revision', None)
            if rows[mid] != actual:
                mismatch.append(mid)
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        report = {'suite': suite, 'provenance': meta.get('provenance', 'archived_database'),
                  'taxonomy': meta.get('taxonomy'), 'source_snapshot_sha256': meta.get('snapshot_backup_sha256'),
                  'settings': meta.get('settings'), 'configured_model': meta.get('model'),
                  'elapsed_s': meta.get('elapsed_s'), 'stages': meta.get('stages'),
                  'fixture': json_read(fixture / 'fixture.json'),
                  'input_match': {'expected_count': len(rows), 'stored_count': len(stored_rows),
                                  'order_matches': expected_order == observed_order, 'raw_mismatches': mismatch},
                  'foreign_key_error_count': len(db.execute('PRAGMA foreign_key_check').fetchall()),
                  'statuses': dict(Counter(row['status'] for row in stored_rows.values())),
                  'ticket_statuses': dict(db.execute('SELECT status,COUNT(*) FROM tickets GROUP BY status')),
                  'flat': assignment_audit(rows, assignments, manifest),
                  'focus_proposals': proposal_audit(db, rows, manifest),
                  'model': metrics(db, meta.get('model_run_floor', 0)),
                  'object_tables_present': sorted(name for name in tables if 'object' in name or 'observation' in name)}
        if 'object_nodes' in tables:
            report['objects'] = object_audit(db, rows, assignments, manifest,
                                             json_read(fixture / 'boundary-expectations.json'), source)
    json_write(output, report)
    print(json.dumps({'input_match': report['input_match'],
                      'flat': {k: v for k, v in report['flat'].items() if k not in ('pairs','focus')},
                      'model_attempts': report['model']['transport_attempts'], 'object_tables': report['object_tables_present']}))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(dest='command', required=True)
    prep = commands.add_parser('prepare')
    prep.add_argument('output', type=Path)
    prep.add_argument('--source', type=Path, default=ROOT)
    seed = commands.add_parser('seed')
    seed.add_argument('output', type=Path)
    seed.add_argument('--source', type=Path, default=ROOT)
    run = commands.add_parser('replay')
    run.add_argument('fixture', type=Path)
    run.add_argument('output', type=Path)
    run.add_argument('--source', type=Path, default=ROOT)
    run.add_argument('--mode', choices=('fake', 'live'), default='fake')
    run.add_argument('--taxonomy', choices=('legacy', 'hierarchical', 'hierarchical-full'), default='hierarchical')
    run.add_argument('--snapshot', type=Path)
    run.add_argument('--intake-only', action='store_true', help='run only ingest, without ticket review and delivery')
    run.add_argument('--transport-attempts', type=int, help='override the CLI adapter transport retry limit')
    run.add_argument('--request-timeout', type=float, default=120)
    run.add_argument('--timeout', type=float, default=1800)
    check = commands.add_parser('audit')
    check.add_argument('database', type=Path)
    check.add_argument('fixture', type=Path)
    check.add_argument('output', type=Path)
    check.add_argument('--source', type=Path, default=ROOT)
    for sub in (run, check):
        sub.add_argument('--suite', choices=SUITES, default='terra32')
    args = p.parse_args()
    if args.command == 'prepare':
        prepare(args.output, args.source)
        return 0
    if args.command == 'seed':
        seed_catalogue(args.source, args.output)
        return 0
    if args.command == 'audit':
        audit(args.database, args.fixture, args.output, args.suite, args.source)
        return 0
    if args.timeout <= 0 or args.request_timeout <= 0:
        p.error('timeouts must be positive')
    if args.transport_attempts is not None and args.transport_attempts <= 0:
        p.error('transport attempts must be positive')
    return replay(args)


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except ValueError as error:
        raise SystemExit(str(error)) from None
