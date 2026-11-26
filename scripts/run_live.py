#!/usr/bin/env python3
"""Run the live Superagent-1 acceptance suite, or print its offline cost plan."""
from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from urllib.parse import urlsplit

# Direct CLI execution, including dry-run, must not create __pycache__ files.
sys.dont_write_bytecode = True
if __package__:
    from .live_report import emit, empty_evidence, empty_snapshot, scrub
else:
    from live_report import emit, empty_evidence, empty_snapshot, scrub


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / 'demo_superagent1' / 'testdata'
ARTIFACTS = ROOT / 'artifacts'
LEGACY_DB = ROOT / 'demo_superagent1' / 'artifacts' / 'live.sqlite'
DEFAULT_TAG_PROMPT = ROOT / 'demo_superagent1' / 'tagging-prompt.txt'
PHASES = ('cold', 'follow', 'new-tag')
MODEL = 'gpt-6.2sol'
MODEL_IDS = (MODEL, 'gpt-6.2-sol')
EFFORT = 'low'
PROTOCOLS = ('openai-responses', 'openai-chat')
RATE_NAMES = ('LLM_INPUT_USD_PER_1M', 'LLM_CACHED_INPUT_USD_PER_1M', 'LLM_OUTPUT_USD_PER_1M')


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    modes = p.add_mutually_exclusive_group(required=True)
    modes.add_argument('--dry-run', action='store_true', help='read fixture inputs and show estimates; no requests or writes')
    modes.add_argument('--yes', action='store_true', help='run the live acceptance phases')
    p.add_argument('--messages', type=Path, default=FIXTURES / 'messages.jsonl')
    p.add_argument('--cold', type=Path)
    p.add_argument('--follow', type=Path)
    p.add_argument('--new-tag', type=Path)
    p.add_argument('--manifest', type=Path, default=FIXTURES / 'manifest.json')
    p.add_argument('--output-root', type=Path, default=ARTIFACTS)
    p.add_argument('--historical-db', type=Path, help='default: artifacts/live.sqlite, then the demo legacy path')
    return p


def normalize_message(item: dict) -> dict:
    if not isinstance(item, dict):
        raise ValueError('expected an object')
    # Allow-list inputs so manifest expectations never appear in model context.
    row = {
        'id': item.get('id') or item.get('message_id'),
        'origin': item.get('origin') or item.get('source'),
        'etype': item.get('etype') or item.get('event_type') or item.get('type') or 'event',
        'title': item.get('title'),
        'body': item.get('body'),
    }
    for field, value in row.items():
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f'missing or invalid message field: {field}')
    for field in ('source_url', 'url', 'published_at', 'date', 'as_of'):
        if isinstance(item.get(field), str) and item[field].strip():
            row[field] = item[field]
    if 'tickers' in item:
        tickers = item['tickers']
        if not isinstance(tickers, list) or any(not isinstance(t, str) or not t.strip() for t in tickers):
            raise ValueError('tickers must be a list of nonblank strings')
        row['tickers'] = tickers
    return row


def chronological(row):
    stamp = row.get('published_at')
    if not stamp:
        return datetime.min.replace(tzinfo=timezone.utc)
    try:
        parsed = datetime.fromisoformat(stamp.replace('Z', '+00:00'))
    except ValueError as exc:
        raise ValueError(f"invalid published_at for {row['id']}") from exc
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def inputs(args):
    manifest = json.loads(args.manifest.read_text(encoding='utf-8'))
    if isinstance(manifest, dict) and isinstance(manifest.get('expected'), dict):
        manifest = manifest['expected']
    if not isinstance(manifest, dict):
        raise ValueError('manifest must be an object keyed by message ID')
    required = {'category', 'expected_concept', 'expected_behavior', 'boundary', 'sample'}
    for mid, row in manifest.items():
        if (not isinstance(row, dict) or not required.issubset(row) or not isinstance(row['sample'], bool) or
                any(not isinstance(row[k], str) or not row[k].strip() for k in required - {'sample'}) or
                any(k in row and (not isinstance(row[k], list) or any(not isinstance(v, str) for v in row[k]))
                    for k in ('expected_aliases', 'forbidden_tags'))):
            raise ValueError(f'invalid expectations for {mid}')
    phases, seen = {phase: [] for phase in PHASES}, set()
    staged = (args.cold, args.follow, args.new_tag)
    if any(staged) and not all(staged):
        raise ValueError('pass all of --cold, --follow and --new-tag, or use --messages')
    sources = zip(PHASES, staged) if all(staged) else [(None, args.messages)]
    categories = {'cold': 'cold', 'cold_start': 'cold', 'related': 'follow', 'unrelated': 'new-tag', 'new_tag': 'new-tag'}
    for fixed_phase, path in sources:
        for number, line in enumerate(path.read_text(encoding='utf-8').splitlines(), 1):
            if not line.strip():
                continue
            try:
                row = normalize_message(json.loads(line))
                mid = row['id']
                if mid in seen:
                    raise ValueError(f'duplicate message id: {mid}')
                phase = fixed_phase or categories.get(manifest.get(mid, {}).get('category'))
                if phase is None:
                    raise ValueError(f'missing or invalid manifest category for {mid}')
            except ValueError as exc:
                raise ValueError(f'{path.name}:{number}: {exc}') from exc
            seen.add(mid)
            phases[phase].append(row)
    for phase, rows in phases.items():
        if not rows:
            raise ValueError(f'phase {phase} has no messages')
        rows.sort(key=chronological)
    if not 6 <= len(phases['cold']) <= 8:
        raise ValueError('cold phase must contain 6–8 messages')
    if set(manifest) != seen:
        raise ValueError('manifest IDs must match all fixture message IDs exactly')
    samples = sum(i['sample'] for i in manifest.values())
    if not 10 <= samples <= 15:
        raise ValueError('manifest must mark 10–15 quality samples')
    return phases, manifest


def pricing(env):
    prices = {}
    for key in RATE_NAMES:
        if not env.get(key):
            prices[key] = None
            continue
        value = float(env[key])
        if not math.isfinite(value) or value < 0:
            raise ValueError(f'{key} must be a finite nonnegative number')
        prices[key] = value
    return prices


def price_usage(prices, input_tokens, cached_tokens, output_tokens):
    amounts = (input_tokens - cached_tokens, cached_tokens, output_tokens)
    if any(n and prices[k] is None for k, n in zip(RATE_NAMES, amounts)):
        return None
    return round(sum(n * (prices[k] or 0) for k, n in zip(RATE_NAMES, amounts)) / 1e6, 8)


def estimate(phases, prices, config):
    n = sum(len(m) for m in phases.values())
    # Planning heuristic, not a pricing quote or a hard API cap.
    tool_turns = config.get('llm_max_tool_turns')
    tool_calls_per_turn = config.get('llm_max_tool_calls_per_turn', 8)
    worker_turns = min(3, tool_turns) if tool_turns is not None else 3
    assumed_tickets = n * 2
    accounts = {'tagger': (n * 2, 2300, 500), 'router': (n * 2 * 3, 3200, 200),
                'worker': (assumed_tickets * worker_turns, 5500, 800)}
    inp = sum(calls * inp for calls, inp, _ in accounts.values())
    out = sum(calls * out for calls, _, out in accounts.values())
    return {
        'input_messages': n, 'phase_sizes': {k: len(v) for k, v in phases.items()},
        'assumptions': ['Each message: up to two tagger attempts, assumed two routed proposals.',
                        'Each proposal: assume three progressive router requests, excluding corrective requests.',
                        f'Each proposal assumed a distinct ticket and {worker_turns} worker requests (planning assumption; excludes format repair).',
                        'Per ticket, assume one research search and two research fetches.',
                         'No cached input assumed. Website tools have separate pricing.',
                        'This is a scenario estimate, not a hard bound; proposal volume, tool traffic, index size and reasoning usage vary.'],
        'roles': {k: dict(zip(('estimated_requests', 'input_tokens_per_request', 'output_tokens_per_request'), v))
                  for k, v in accounts.items()},
        'estimated_model_requests': sum(v[0] for v in accounts.values()),
        'estimated_input_tokens': inp, 'estimated_cached_input_tokens': 0, 'estimated_output_tokens': out,
        'estimated_cost_usd': price_usage(prices, inp, 0, out),
        'model_price_usd_per_1m_tokens': prices,
        'estimated_search_calls': assumed_tickets, 'estimated_fetch_calls': assumed_tickets * 2,
        'assumed_worker_requests_per_ticket': worker_turns,
        'configured_worker_model_turn_cap': tool_turns,
        'configured_worker_tool_call_cap': tool_turns * tool_calls_per_turn if tool_turns is not None else None,
        'configured_tool_calls_per_turn': tool_calls_per_turn,
        'external_tool_cost_usd': None,
    }


def valid_base(value):
    try:
        parts = urlsplit(value)
        _ = parts.port
        return (parts.scheme in ('https', 'http') and bool(parts.hostname) and
                not (parts.username or parts.password or parts.query or parts.fragment) and
                not any(c.isspace() for c in value))
    except ValueError:
        return False


def preflight(env):
    protocol = env.get('LLM_API', PROTOCOLS[0])
    provider_model = env.get('LLM_MODEL', MODEL)
    config = {'model': MODEL, 'provider_model': provider_model if provider_model in MODEL_IDS else 'invalid',
              'reasoning_effort': EFFORT, 'api': protocol,
              'database': None, 'historical_snapshot': None,
              'credentials_present': {k: bool(env.get(k, '').strip()) for k in ('LLM_API_KEY', 'DEEPSEEK_API_KEY')}}
    errors = []
    for name in ('LLM_BASE_URL', 'LLM_API_KEY', 'DEEPSEEK_API_KEY'):
        if not env.get(name, '').strip():
            errors.append(f'缺少环境变量 {name}')
    if env.get('LLM_CONCURRENCY', '1') != '1':
        errors.append('LLM_CONCURRENCY 必须为 1；请分别配置 Tagger 和审核并发度')
    config['llm_concurrency'] = 1
    prompt_path = Path(env.get('LLM_TAGGING_PROMPT_PATH') or DEFAULT_TAG_PROMPT).expanduser().resolve()
    try:
        prompt = prompt_path.read_bytes()
        if not prompt.decode('utf-8').strip():
            raise ValueError('empty prompt')
        config.update(tagging_prompt_path=str(prompt_path), tagging_prompt_sha256=hashlib.sha256(prompt).hexdigest())
    except (OSError, ValueError):
        errors.append('LLM_TAGGING_PROMPT_PATH 必须指向非空的 UTF-8 文本文件')
    if provider_model not in MODEL_IDS:
        errors.append(f'LLM_MODEL 必须是固定版本的模型 ID：{" 或 ".join(MODEL_IDS)}')
    if env.get('LLM_REASONING_EFFORT', EFFORT) != EFFORT:
        errors.append(f'LLM_REASONING_EFFORT 必须为 {EFFORT}')
    if protocol not in PROTOCOLS:
        errors.append('LLM_API 必须为 openai-responses 或 openai-chat')
        config['api'] = 'invalid'
    for name in ('LLM_BASE_URL', 'DEEPSEEK_BASE_URL'):
        value = env.get(name)
        if value and not valid_base(value):
            errors.append(f'{name} 必须为不带凭证、查询参数或片段的 HTTP(S) 基础 URL')
        elif value:
            config[name.lower()] = value.rstrip('/')
    config['llm_max_tool_turns'] = None
    try:
        turns = int(env.get('LLM_MAX_TOOL_TURNS') or '0')
        if turns < 0:
            raise ValueError
        config['llm_max_tool_turns'] = turns or None
    except (TypeError, ValueError):
        errors.append('LLM_MAX_TOOL_TURNS 须为非负整数，0 或留空表示关闭')
    for name, default, ceiling in (('LLM_TOOL_CONCURRENCY', 2, 8), ('LLM_REVIEW_CONCURRENCY', 1, 8),
                                    ('LLM_TAGGER_CONCURRENCY', 1, 8), ('LLM_MAX_TOOL_CALLS_PER_TURN', 8, 8),
                                    ('LLM_MAX_OUTPUT_TOKENS', 6000, 64000), ('LLM_TIMEOUT', 120, 600)):
        try:
            value = float(env.get(name, default)) if name == 'LLM_TIMEOUT' else int(env.get(name, default))
            if not 0 < value <= ceiling:
                raise ValueError
            config[name.lower()] = value
        except (TypeError, ValueError):
            errors.append(f'{name} 必须在 (0, {ceiling}] 内')
    return config, errors


def secrets_from(env):
    return sorted({env[k] for k in ('LLM_API_KEY', 'DEEPSEEK_API_KEY') if env.get(k)}, key=len, reverse=True)


def empty_rubric(manifest):
    fields = ('observed_tags', 'observed_actions', 'concept_hit', 'exact_quote', 'tag_anchor', 'forbidden_clean', 'error')
    return [{'id': mid, **item, **dict.fromkeys(fields), 'human_review': '未复核'}
            for mid, item in manifest.items() if item['sample']]


def create_run(output_root):
    output_root.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime('%Y%m%d')
    base = 'live-' + MODEL + '-' + stamp
    target = output_root.resolve() / base
    try:
        target.mkdir()
    except FileExistsError:
        return Path(mkdtemp(prefix=base + '-', dir=output_root.resolve()))
    return target


def is_loopback(base):
    host = urlsplit(base).hostname
    if host == 'localhost':
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def run_live(args, folder, config, phases, plan, snapshots, rubric, prices, secrets):
    sys.path.insert(0, str(ROOT))
    if __package__:
        from . import live_evidence as evidence
    else:
        import live_evidence as evidence
    from demo_superagent1.db import Database
    from demo_superagent1.model import ModelAdapter, PROMPT_VERSION
    from demo_superagent1.pipeline import ingest_batch, receive_handoff, review_pending
    from demo_superagent1.tools import DEEPSEEK_BASE_URL

    class RecordedModel(ModelAdapter):
        def request(self, *args, **kwargs):
            result = super().request(*args, **kwargs)
            fields = ('payload', 'prompt', 'usage', 'error', 'params', 'raw', 'tool_calls', 'requests')
            return replace(result, **{k: scrub(getattr(result, k), secrets) for k in fields})

    config.update(status='starting', provenance='not_run', prompt_version=PROMPT_VERSION,
                  started_at=datetime.now(timezone.utc).isoformat(), errors=[])
    report = empty_evidence(config, plan, snapshots)
    try:
        source = args.historical_db or (ARTIFACTS / 'live.sqlite')
        if args.historical_db is None and not source.exists():
            source = LEGACY_DB
        os.environ['LLM_TAGGING_PROMPT_PATH'] = config['tagging_prompt_path']
        config['historical_source'] = str(source.resolve()) if source.exists() else None
        config['historical_snapshot'] = evidence.backup_history(source, folder / 'historical-live.sqlite.bak')
        db = Database(folder / 'run.sqlite')
    except (OSError, evidence.sqlite3.Error) as exc:
        config.update(status='blocked', finished_at=datetime.now(timezone.utc).isoformat())
        config['blockers'].append(f'数据库准备失败：{exc}')
        return report, 2
    config['database'] = 'run.sqlite'
    os.environ.update(LLM_MODEL=config['provider_model'], LLM_REASONING_EFFORT=EFFORT, LLM_API=config['api'])
    config.setdefault('deepseek_base_url', DEEPSEEK_BASE_URL)
    endpoints = (config['llm_base_url'], config['deepseek_base_url'])
    candidate_provenance = 'local_mock' if any(is_loopback(url) for url in endpoints) else 'live'
    model = RecordedModel(mode='live')
    phase_by_run, message_errors = {}, {}
    lifecycle_errors = []
    try:
        for index, phase in enumerate(PHASES):
            prior_tags = [tag['name'] for tag in evidence.read_tags(db) if tag['status'] == 'active']
            errors, outcomes, interrupted = {}, [], False
            def on_intake_error(message, exc):
                errors[message['id']] = {'kind': 'unexpected_error', 'error': str(exc)}
                lifecycle_errors.append(f'{phase}/{message["id"]}：{exc}')
                return None

            for result in ingest_batch(db, phases[phase], model, concurrency=config.get('llm_tagger_concurrency', 1),
                                       on_error=on_intake_error):
                if result and (result['status'] in ('route_failed', 'model_failed') or result.get('errors')):
                    errors[result['message_id']] = {'kind': result.get('failure_kind', 'intake_failed'),
                                                    'stage': result.get('stage', 'tagger'),
                                                    'error': result.get('error') or '; '.join(result.get('errors', [])),
                                                    'proposal': result.get('proposal')}
            try:
                outcomes = review_pending(db, model, concurrency=config.get('llm_review_concurrency', 1))
            except Exception as exc:
                lifecycle_errors.append(f'{phase}/worker：{exc}')
                interrupted = True
            message_errors.update(errors)
            phase_by_run.update({row['id']: phase for row in db.all('SELECT id FROM model_runs') if row['id'] not in phase_by_run})
            calls, _ = evidence.model_evidence(db, phase_by_run)
            snapshots[index] = evidence.snapshot(db, phase, phases[phase], prior_tags, outcomes,
                                                 errors, len(calls), interrupted or bool(errors))
        report['ticket_materials.json'] = evidence.ticket_materials(db)
        report['tags.json'] = evidence.read_tags(db)
        report['tickets.json'] = evidence.read_tickets(db)
        observations, dispositions = evidence.final_message_evidence(db, phases, message_errors, report['tickets.json'])
        report['handoffs.jsonl'] = evidence.read_handoffs(db)
        report['replay.json'] = evidence.replay_handoffs(db, receive_handoff, report['handoffs.jsonl'])
        report['first_run.json'] = evidence.reconcile_first_run(dispositions, report['handoffs.jsonl'],
                                                                evidence.read_receipts(db), report['replay.json'],
                                                                lifecycle_errors)
        evidence.populate_rubric(rubric, observations, phases)
    except Exception as exc:
        lifecycle_errors.append(f'证据收集：{exc}')
    finally:
        calls, tools = evidence.model_evidence(db, phase_by_run)
        db.close()
    for row in calls:
        row['provenance'] = candidate_provenance
    for row in tools:
        row['provenance'] = candidate_provenance
    report['calls.jsonl'], report['tool_calls.jsonl'] = calls, tools
    report['cost.json'].update(tools=evidence.tool_metrics(tools), status='recorded' if calls else 'not_run',
                               request_breakdown=evidence.request_breakdown(calls, tools),
                               actual=evidence.usage_metrics(calls, lambda *v: price_usage(prices, *v)) if calls else None)
    config.update(provenance=candidate_provenance if calls else 'not_run',
                  finished_at=datetime.now(timezone.utc).isoformat(), errors=lifecycle_errors)
    if not calls or lifecycle_errors or report['replay.json']['status'] == 'failed':
        config['status'] = 'execution_failed'
    elif all(row.get('error') for row in calls):
        config['status'] = 'execution_failed'
    else:
        config['status'] = 'executed'
    return report, 0 if config['status'] == 'executed' else 1


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    config, blockers = preflight(os.environ)
    try:
        phases, manifest = inputs(args)
    except (OSError, ValueError) as exc:
        phases, manifest = {phase: [] for phase in PHASES}, {}
        blockers.append(f'语料或 manifest: {exc}')
    try:
        prices = pricing(os.environ)
    except ValueError:
        prices = dict.fromkeys(RATE_NAMES)
        blockers.append('价格设置必须为有限的非负数')
    plan = estimate(phases, prices, config) if manifest else None
    if args.dry_run:
        print(json.dumps(scrub({'status': 'dry_run' if plan else 'invalid_input', 'model': MODEL, 'reasoning_effort': EFFORT,
                                'api': config['api'], 'estimate': plan}, secrets_from(os.environ)), ensure_ascii=False, indent=2))
        return 0 if plan else 2
    folder = create_run(args.output_root)
    config.update(run_id=folder.name, blockers=blockers, mode='live', phase_sizes={k: len(v) for k, v in phases.items()})
    snapshots = [empty_snapshot(phase, [row['id'] for row in phases[phase]]) for phase in PHASES]
    rubric = empty_rubric(manifest)
    secrets = secrets_from(os.environ)
    if blockers:
        config.update(status='blocked', provenance='not_run')
        emit(folder, empty_evidence(config, plan, snapshots), rubric, secrets)
        print(json.dumps(scrub({'status': 'blocked', 'run_dir': str(folder), 'blockers': blockers}, secrets), ensure_ascii=False))
        return 2
    report, code = run_live(args, folder, config, phases, plan, snapshots, rubric, prices, secrets)
    emit(folder, report, rubric, secrets)
    print(json.dumps(scrub({'status': config['status'], 'provenance': config['provenance'],
                            'first_run_status': report['first_run.json']['status'],
                            'run_dir': str(folder)}, secrets), ensure_ascii=False))
    return code


if __name__ == '__main__':
    raise SystemExit(main())
