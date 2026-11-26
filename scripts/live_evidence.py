"""Read acceptance evidence from the run's isolated SQLite database."""
from __future__ import annotations

from collections import Counter
from contextlib import closing
import json
import sqlite3

if __package__:
    from .live_report import STAGES
else:
    from live_report import STAGES


def backup_history(source, target):
    if not source.exists():
        return None
    with closing(sqlite3.connect(source.resolve().as_uri() + '?mode=ro', uri=True)) as original:
        with closing(sqlite3.connect(target)) as backup:
            original.backup(backup)
    return target.name


def read_json(raw, fallback=None):
    return json.loads(raw) if raw else fallback


def decoded(row, columns):
    item = dict(row)
    for name in columns:
        item[name.removesuffix('_json')] = read_json(item.pop(name))
    return item


def read_tags(db):
    return [decoded(row, ('aliases_json',)) for row in db.all('SELECT * FROM tags ORDER BY name')]


def read_handoffs(db):
    return [decoded(row, ('payload_json', 'covered_evidence_json', 'unresolved_json'))
            for row in db.all('SELECT * FROM handoffs ORDER BY message_id,revision')]


def read_tickets(db):
    return [{**decoded(row, ('decision_json',)), 'review_state': ticket_state(row, db), 'evidence': [dict(ev) for ev in db.all(
        '''SELECT e.*,p.proposed_name,p.kind,p.status AS proposal_status FROM ticket_evidence e
           JOIN tag_proposals p ON p.id=e.proposal_id WHERE ticket_id=? ORDER BY message_id,proposal_id''', (row['id'],))],
        'worker_decisions': [decoded(d, ('citations_json', 'raw_json')) for d in db.all(
            'SELECT * FROM worker_decisions WHERE ticket_id=? ORDER BY created_at,id', (row['id'],))]}
            for row in db.all('SELECT * FROM tickets ORDER BY created_at,id')]


def message_evidence(db, item, error=None):
    mid = item['id']
    message = db.one('SELECT status,revision,origin,etype FROM messages WHERE id=?', (mid,))
    stages = {row['stage']: decoded(row, ('result_json',)) for row in db.all(
        'SELECT * FROM stage_ledger WHERE message_id=?', (mid,))}
    stage_errors = [s['error'] for s in stages.values() if s.get('error')]
    issues = [error] if error else []
    route = stages.get('route', {})
    route_result = route.get('result') or {}
    if route.get('status') == 'failed' and not any(issue.get('stage') == 'route' for issue in issues):
        issues.append({'stage': 'route', 'kind': route_result.get('failure_kind', 'routing_request_error'),
                       'error': route.get('error')})
    worker = stages.get('worker', {})
    unresolved = (worker.get('result') or {}).get('unresolved_tickets') or []
    if unresolved:
        issues.append({'stage': 'worker', 'kind': 'worker_unresolved', 'error': worker.get('error'),
                       'ticket_ids': unresolved})
    audit = [decoded(row, ('input_json', 'output_json')) for row in db.all(
        'SELECT * FROM query_audit WHERE message_id=? ORDER BY created_at,id', (mid,))]
    tags = [decoded(row, ('aliases_json',)) for row in db.all(
        '''SELECT mt.*,t.kind,t.aliases_json,t.status AS tag_status FROM message_tags mt JOIN tags t ON t.name=mt.tag_name
           WHERE message_id=? ORDER BY tag_name''', (mid,))]
    proposals = [dict(row) for row in db.all(
        '''SELECT e.*,t.status AS ticket_status,p.proposed_name,p.kind,p.status AS proposal_status,
                  d.action AS worker_action,d.tag_name AS worker_tag FROM ticket_evidence e
           JOIN tag_proposals p ON p.id=e.proposal_id JOIN tickets t ON t.id=e.ticket_id
           LEFT JOIN worker_decisions d ON d.ticket_id=e.ticket_id
           WHERE message_id=? ORDER BY e.created_at,e.ticket_id''', (mid,))]
    return {'id': mid, 'origin': item['origin'], 'etype': item['etype'],
            'status': message['status'] if message else 'error' if error else 'not_ingested',
             'message_revision': message['revision'] if message else None,
            'errors': list(dict.fromkeys([*stage_errors, *(issue['error'] for issue in issues if issue.get('error'))])),
            'issues': issues,
            'stages': {name: stages.get(name, {'status': 'not_run', 'attempt': None, 'result': None, 'error': None})
                       for name in STAGES},
            'tags': tags, 'proposals': proposals, 'ticket_ids': sorted({r['ticket_id'] for r in proposals}),
            'query_audit': audit,
            'handoffs': [dict(row) for row in db.all(
                'SELECT event_id,status,revision,failure_reason FROM handoffs WHERE message_id=? ORDER BY revision', (mid,))]}


def ticket_state(ticket, db):
    from demo_superagent1 import pipeline

    return pipeline.ticket_review_state(ticket, db)


def message_disposition(message, tickets):
    """Classify final business state using evidence that predates delivery."""
    stages = message['stages']
    relationships = message['proposals']
    tags = [tag['tag_name'] for tag in message['tags'] if tag['tag_status'] == 'active']
    linked = [tickets[tid] for tid in message['ticket_ids']]
    rejects = [{'ticket_id': t['id'], 'reason': t['research_body'],
                'legacy_defer': (t['decision'] or {}).get('decision') == 'defer'}
               for t in linked if t['review_state'] == 'completed' and
               (t['decision'] or {}).get('decision') in ('reject', 'defer')]
    failed = [t for t in linked if t['review_state'] == 'failed']
    pending = [t['id'] for t in linked if t['review_state'] not in ('completed', 'failed')]
    assessments = [{'ticket_id': t['id'], 'applicability': row['applicability'], 'reason': row['reason']}
                   for t in linked if t['review_state'] == 'completed'
                   for row in (t['decision'] or {}).get('message_assessments', [])
                   if row['message_id'] == message['id']]
    reasons = list(message['errors'])
    failures = [{'ticket_id': t['id'], 'kind': (t['decision'] or {}).get('failure_kind', 'worker_error'),
                 'reason': t['research_body']} for t in failed]
    pre_delivery = ('intake', 'tagger', 'manifest', 'route')
    failed_stages = [stage for stage in pre_delivery if stages[stage]['status'] == 'failed']
    reasons.extend(f"{item['ticket_id']}: {item['reason'] or item['kind']}" for item in failures)
    planned = (stages['tagger']['result'] or {}).get('proposals')
    covered = {(p['proposed_name'], p['kind'], p['quote']) for p in relationships}
    missing_proposals = ([p for p in planned if (p['name'], p['kind'], p['quote']) not in covered]
                         if isinstance(planned, list) else None)
    legacy = {r['ticket_id'] for r in rejects if r['legacy_defer']}
    open_proposals = [p['proposal_id'] for p in relationships
                      if p['proposal_status'] not in ('approved', 'rejected') and p['ticket_id'] not in legacy]
    if failed or failed_stages or any(v['kind'] == 'unexpected_error' for v in message['issues']):
        disposition = ('routing_semantic_failure' if any(v['kind'] == 'routing_semantic' for v in message['issues'])
                       else 'technical_failure' if failed or message['status'] == 'failed' or
                       any(v['kind'] == 'unexpected_error' for v in message['issues']) else 'stage_failure')
        reasons.append('Processing failed: ' + ', '.join(failed_stages or ['worker or intake']))
    elif message['message_revision'] is None or any(stages[s]['status'] != 'completed' for s in pre_delivery):
        disposition = 'incomplete_processing'
        reasons.append('Intake, tagger, manifest and routing did not all complete')
    elif missing_proposals is None or missing_proposals:
        disposition = 'incomplete_proposal_routing'
        reasons.append('Tagger proposals are missing or lack linked ticket evidence')
    elif pending:
        disposition = 'pending_ticket_review'
        reasons.append('Pending ticket review: ' + ', '.join(pending))
    elif open_proposals or any(not (r['reason'] or '').strip() for r in rejects):
        disposition = 'incomplete_review'
        reasons.append('A routed proposal lacks a terminal review state or a documented reject reason')
    elif stages['worker']['status'] != 'completed' and not legacy:
        disposition = 'incomplete_review'
        reasons.append('Worker processing has no completed stage')
    elif tags:
        disposition = 'expects_handoff'
        reasons.append('Pre-delivery stages and proposal reviews are complete and active tags remain')
    else:
        disposition = 'no_effective_tags'
        reasons.append('Proposal reviews are complete and no active tag remains')
    return {'id': message['id'], 'message_status': message['status'], 'revision': message['message_revision'],
            'stage_statuses': {name: row['status'] for name, row in stages.items()}, 'effective_tags': tags,
            'disposition': disposition, 'expects_handoff': disposition == 'expects_handoff',
            'reasons': list(dict.fromkeys(reasons)), 'business_rejects': rejects,
            'ticket_failures': failures, 'pending_ticket_ids': pending, 'message_assessments': assessments,
            'unlinked_proposals': missing_proposals, 'open_proposal_ids': open_proposals,
            'issues': message['issues']}


def final_message_evidence(db, phases, errors, tickets):
    by_ticket = {row['id']: row for row in tickets}
    observations, dispositions = [], []
    for phase, inputs in phases.items():
        for item in inputs:
            row = message_evidence(db, item, errors.get(item['id']))
            observations.append(row)
            dispositions.append({**message_disposition(row, by_ticket), 'phase': phase})
    return observations, dispositions


def read_receipts(db):
    return [dict(row) for row in db.all('SELECT * FROM handoff_receipts ORDER BY event_id')]


def reconcile_first_run(dispositions, handoffs, receipts, replay, lifecycle_errors):
    expected = {row['id']: row for row in dispositions if row['expects_handoff']}
    ready = {row['event_id']: row for row in handoffs if row['status'] == 'ready'}
    ready_by_message, receipts_by_message = {}, {}
    for row in ready.values():
        ready_by_message.setdefault(row['message_id'], []).append(row['event_id'])
    for row in receipts:
        receipts_by_message.setdefault(row['message_id'], []).append(row['event_id'])
    matching = {}
    for eid, handoff in ready.items():
        message = expected.get(handoff['message_id'])
        payload = handoff['payload'] or {}
        if message and handoff['revision'] == message['revision'] and payload.get('message_id') == message['id'] and (
                payload.get('revision') == message['revision'] and payload.get('event_id') == eid and
                payload.get('status') == 'tagged' and payload.get('unresolved') == [] and
                sorted(tag['tag_name'] for tag in payload.get('tags', [])) == message['effective_tags']):
            matching[eid] = handoff
    matched_receipts = {}
    for row in receipts:
        event = matching.get(row['event_id'])
        if event and row['message_id'] == event['message_id'] and row['revision'] == event['revision'] and row['result'] == 'accepted':
            matched_receipts[row['event_id']] = row
    receipt_messages = {row['message_id'] for row in matched_receipts.values()}
    matched_messages = {row['message_id'] for row in matching.values()}
    gaps = {'missing_ready_message_ids': sorted(set(expected) - matched_messages),
            'unexpected_ready_event_ids': sorted(set(ready) - set(matching)),
            'duplicate_ready_message_ids': sorted(mid for mid, ids in ready_by_message.items() if len(ids) > 1),
            'missing_receipt_message_ids': sorted(set(expected) - receipt_messages),
            'unexpected_receipt_event_ids': sorted({row['event_id'] for row in receipts} - set(matched_receipts)),
            'duplicate_receipt_message_ids': sorted(mid for mid, ids in receipts_by_message.items() if len(ids) > 1)}
    good_replays = {row['event_id'] for row in replay['ready'] if row['passed']}
    for row in dispositions:
        mid = row['id']
        row['ready_event_ids'] = ready_by_message.get(mid, [])
        row['receipt_event_ids'] = receipts_by_message.get(mid, [])
        if row['expects_handoff']:
            ready_ids, receipt_ids = row['ready_event_ids'], row['receipt_event_ids']
            row['disposition'] = ('handed_off' if len(ready_ids) == len(receipt_ids) == 1 and
                                  ready_ids[0] == receipt_ids[0] and ready_ids[0] in matched_receipts and
                                  ready_ids[0] in good_replays else 'delivery_mismatch')
            if row['disposition'] == 'delivery_mismatch':
                row['reasons'].append('Expected one current Ready event and one accepted, replay-stable receipt')
    counts = Counter(row['disposition'] for row in dispositions)
    passed = (bool(dispositions) and not lifecycle_errors and not any(gaps.values()) and
              replay['status'] in ('passed', 'not_proven') and
              sum(counts[s] for s in ('handed_off', 'no_effective_tags')) == len(dispositions))
    return {'status': 'passed' if passed else 'failed', 'message_count': len(dispositions),
            'expected_handoff_count': len(expected), 'expected_handoff_message_ids': sorted(expected),
            'ready_count': len(ready), 'receipt_count': len(receipts), 'disposition_counts': dict(counts),
            'business_reject_ticket_count': len({r['ticket_id'] for m in dispositions for r in m['business_rejects']}),
            'pending_ticket_count': len({tid for m in dispositions for tid in m['pending_ticket_ids']}),
            'technical_failure_count': counts['technical_failure'], 'messages': dispositions, **gaps}


def model_evidence(db, phase_by_run):
    calls, tools = [], []
    for row in db.all('SELECT * FROM model_runs ORDER BY created_at,id'):
        response = read_json(row['response_json'], {})
        identity = {'model_run_id': row['id'], 'role': row['role'], 'phase': phase_by_run.get(row['id']),
                    'mode': row['mode'], 'configured_model': row['model'], 'prompt_version': row['prompt_version']}
        for index, req in enumerate(response.get('requests') or [], 1):
            calls.append({**identity, 'request_index': index, 'params': read_json(row['params_json'], {}),
                          **req, 'pipeline_error': row['error'], 'operation_elapsed_ms': row['elapsed_ms']})
        for index, tool in enumerate(response.get('tool_calls') or [], 1):
            tools.append({**identity, 'tool_index': index, 'source': 'model', **tool})
    return calls, tools


def snapshot(db, phase, inputs, prior_tags, worker_outcomes, errors, request_count, interrupted=False):
    ids = [item['id'] for item in inputs]
    messages = [message_evidence(db, item, errors.get(item['id'])) for item in inputs]
    status = Counter(m['status'] for m in messages)
    routes = Counter(a['output']['action'] for m in messages for a in m['query_audit']
                     if a['operation'] == 'proposal_plan' and isinstance(a['output'], dict) and a['output'].get('action'))
    operations = Counter(a['operation'] for m in messages for a in m['query_audit'])
    ticket_actions = Counter(o.get('action') or o.get('status', 'unknown') for o in worker_outcomes)
    tags, tickets, handoffs = read_tags(db), read_tickets(db), read_handoffs(db)
    ticket_status = Counter(t['review_state'] for t in tickets)
    handoff_status = Counter(h['status'] for h in handoffs)
    return {'phase': phase, 'status': 'partial' if interrupted else 'executed', 'input_ids': ids,
            'metrics': {'messages': db.one('SELECT count(*) FROM messages')[0], 'tags': len(tags),
                        'tickets': len(tickets), 'completed_tickets': ticket_status['completed'],
                        'failed_tickets': ticket_status['failed'], 'ready_handoffs': handoff_status['ready'],
                        'non_ready_handoffs': len(handoffs) - handoff_status['ready'], 'requests': request_count},
            'prior_tags': prior_tags, 'tag_snapshot': tags,
            'phase_metrics': {'message_statuses': dict(status), 'route_actions': dict(routes),
                              'all_seven_completed': sum(all(s['status'] == 'completed' for s in m['stages'].values())
                                                         for m in messages),
                              'query_operations': dict(operations), 'worker_actions': dict(ticket_actions),
                              'new_active_tags': sorted({r['name'] for r in tags if r['status'] == 'active'} - set(prior_tags)),
                              'ticket_statuses': dict(ticket_status), 'handoff_statuses': dict(handoff_status),
                              'gate_warnings': sum(len(a['output'].get('errors', [])) for m in messages for a in m['query_audit']
                                                   if a['operation'] == 'gate' and isinstance(a['output'], dict))},
            'worker_outcomes': worker_outcomes, 'messages': messages}


def populate_rubric(rubric, observations, phases):
    messages = {row['id']: row for phase in phases.values() for row in phase}
    observations = {row['id']: row for row in observations if row['message_revision'] is not None}
    for item in rubric:
        obs = observations.get(item['id'])
        if obs is None:
            continue
        message = messages[item['id']]
        expected_tags = [{'name': item['expected_concept'], 'kind': item.get('expected_kind'),
                          'aliases': item.get('expected_aliases', [])}, *item.get('required_additional_tags', [])]
        tags = [tag for tag in obs['tags'] if tag['tag_status'] == 'active']
        tag_checks = [{**expected, 'matched': any(
            (not expected.get('kind') or t['kind'] == expected['kind']) and
            {expected['name'], *expected.get('aliases', [])}.intersection([t['tag_name'], *t['aliases']])
            for t in tags)} for expected in expected_tags]
        judged = [({'name': t['tag_name'], 'aliases': t['aliases'], 'quote': t['quote'], 'evidence_type': 'tag'})
                  for t in tags] + [{'name': p['proposed_name'], 'aliases': [], 'quote': p['quote'], 'evidence_type': 'proposal'}
                                    for p in obs['proposals']]
        for row in judged:
            quote = row['quote']
            row['exact_quote'] = isinstance(quote, str) and bool(quote.strip()) and (
                quote in message['title'] or quote in message['body'])
            row['tag_anchor'] = isinstance(quote, str) and any(a and a in quote for a in [row['name'], *row['aliases']])
        plan_actions = [a['output'] for a in obs['query_audit'] if a['operation'] == 'proposal_plan']
        if any(t['source'] == 'superagent-1' for t in tags):
            plan_actions.insert(0, {'action': 'direct_reuse'})
        item.update(observed_tags=[t['tag_name'] for t in tags],
                    observed_actions={'routing': plan_actions,
                                      'worker': [{'ticket': p['ticket_id'], 'status': p['ticket_status'],
                                                  'action': p['worker_action']} for p in obs['proposals']]},
                    concept_hit=all(row['matched'] for row in tag_checks), expected_tag_checks=tag_checks,
                    exact_quote=all(r['exact_quote'] for r in judged) if judged else None,
                    tag_anchor=all(r['tag_anchor'] for r in judged) if judged else None,
                    quote_evidence=judged,
                    forbidden_clean=not any(set(item.get('forbidden_tags', [])).intersection([t['tag_name'], *t['aliases']])
                                            for t in tags), error=obs['errors'] or None)
    return rubric


def replay_handoffs(db, receive, handoffs):
    proof = {'status': 'not_proven', 'ready': [], 'non_ready': []}
    for row in handoffs:
        event = row['event_id']
        eligible = row['status'] == 'ready' and row['payload'].get('status') == 'tagged' and bool(row['payload'].get('tags'))
        check = {'event_id': event, 'message_id': row['message_id'], 'initial_status': row['status']}
        if eligible:
            try:
                before_first = read_receipts(db)
                first = receive(db, event)
                before_replay = read_receipts(db)
                second = receive(db, event)
                after_replay = read_receipts(db)
                receipt = next((item for item in after_replay if item['event_id'] == event), None)
                check.update(first=first, replay=second, receipt=receipt, replay_receipt_delta=len(after_replay) - len(before_replay),
                             passed=first.get('result') == second.get('result') == 'accepted' and
                             first.get('event_id') == second.get('event_id') == event and
                             first.get('idempotent') is False and second.get('idempotent') is True and
                             receipt is not None and receipt['result'] == 'accepted' and
                             receipt['message_id'] == row['message_id'] and receipt['revision'] == row['revision'] and
                             [item for item in before_replay if item['event_id'] != event] == before_first and
                             after_replay == before_replay)
            except (KeyError, ValueError) as exc:
                check.update(passed=False, error=str(exc))
            proof['ready'].append(check)
        elif row['status'] != 'ready':
            try:
                check['unexpected_response'] = receive(db, event)
            except ValueError as exc:
                check['rejection'] = str(exc)
            finally:
                after = db.one('SELECT status FROM handoffs WHERE event_id=?', (event,))
                receipt = db.one('SELECT 1 FROM handoff_receipts WHERE event_id=?', (event,))
                check.update(final_status=after['status'] if after else None, receipt_present=bool(receipt),
                             passed=bool(check.get('rejection')) and after is not None and
                             after['status'] == row['status'] and receipt is None)
            proof['non_ready'].append(check)
        else:
            proof['ready'].append({**check, 'passed': False, 'error': 'inconsistent ready payload; skipped'})
    proof['receipt_count'] = db.one('SELECT count(*) FROM handoff_receipts')[0]
    if any(not r['passed'] for r in proof['ready'] + proof['non_ready']) or proof['receipt_count'] != len(proof['ready']):
        proof['status'] = 'failed'
    elif proof['ready']:
        proof['status'] = 'passed'
    return proof


def ticket_materials(db):
    tickets = {row['id']: {**decoded(row, ('decision_json',)), 'review_state': ticket_state(row, db), 'materials': []}
               for row in db.all('SELECT id,proposed_name,status,research_body,decision_json FROM tickets ORDER BY id')}
    for row in db.all('SELECT id,ticket_id,source_url,quote,source_type,created_at FROM external_citations ORDER BY ticket_id,id'):
        tickets[row['ticket_id']]['materials'].append(dict(row))
    return {'status': 'recorded', 'material_count': sum(len(t['materials']) for t in tickets.values()),
            'tickets_with_materials': sum(bool(t['materials']) for t in tickets.values()), 'tickets': list(tickets.values())}


def tool_metrics(tools):
    counts = {name: {'success': 0, 'failed': 0} for name in ('web_search', 'web_fetch')}
    for call in tools:
        name, result = call.get('name'), call.get('result')
        if not isinstance(name, str):
            continue
        bucket = counts.setdefault(name, {'success': 0, 'failed': 0})
        success = isinstance(result, dict) and not result.get('error')
        bucket['success' if success else 'failed'] += 1
    return counts


def request_breakdown(calls, tools):
    def transport_summary(attempts):
        return {'attempts': len(attempts), 'retries': sum((row.get('attempt') or 1) > 1 for row in attempts),
                'exhausted': sum(bool(row.get('exhausted')) for row in attempts)}

    return {'model_transport': transport_summary(calls),
            'research_tool_transport': transport_summary([row for tool in tools for row in tool.get('requests') or []]),
            'material_supplement_model_requests': sum(row['role'].endswith(':citation-supplement') for row in calls),
            'format_repair_model_requests': sum(row['role'].endswith(':format-repair') for row in calls)}


def usage_metrics(calls, price):
    def tokens(value):
        return value if type(value) is int and value >= 0 else None

    def sum_field(values):
        present = [v for v in values if v is not None]
        return sum(present) if present else None

    def tally(rows):
        items = []
        for row in rows:
            usage = row.get('usage') or {}
            inp = tokens(usage.get('input_tokens', usage.get('prompt_tokens')))
            out = tokens(usage.get('output_tokens', usage.get('completion_tokens')))
            details = usage.get('input_tokens_details', usage.get('prompt_tokens_details')) or {}
            cache = tokens(details.get('cached_tokens'))
            if cache is not None and (inp is None or cache > inp):
                cache = None
            total = tokens(usage.get('total_tokens'))
            if total is None and inp is not None and out is not None:
                total = inp + out
            items.append((inp, cache, out, total))
        inp, cached, out, total = (sum_field(cell[i] for cell in items) for i in range(4))
        complete = sum(all(v is not None for v in cells[:3]) for cells in items)
        return {'request_count': len(rows), 'request_errors': sum(bool(r.get('error')) for r in rows),
                'usage_reported_count': sum(any(v is not None for v in c) for c in items),
                'pricing_complete_count': complete, 'input_tokens': inp, 'cached_input_tokens': cached,
                'output_tokens': out, 'total_tokens': total, 'elapsed_ms': sum_field(r.get('elapsed_ms') for r in rows),
                'estimated_cost_usd': price(inp, cached, out) if rows and complete == len(rows) else None}

    def role(row):
        prefix = row['role'].split(':', 1)[0]
        return {'superagent-1': 'tagger', 'proposal-plan': 'router'}.get(prefix, prefix)

    return {'total': tally(calls), 'by_role': {k: tally([r for r in calls if role(r) == k])
                                              for k in sorted({role(r) for r in calls})}}
