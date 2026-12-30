"""Defaults and command-line options shared by the SA1 entry points."""
from math import isfinite
import os
from pathlib import Path

DEFAULT_DB = 'demo_superagent1/artifacts/demo.sqlite'
TESTDATA = Path(__file__).resolve().with_name('testdata')
DEFAULT_MESSAGES = TESTDATA / 'messages.jsonl'
DEFAULT_MANIFEST = TESTDATA / 'manifest.json'

MODES = ('fake', 'live')
DEFAULT_MODE = 'fake'
OBJECT_TAXONOMIES = ('hierarchical', 'hierarchical-full')
DEFAULT_TAXONOMY = 'hierarchical'
ANTHROPIC_MESSAGES = 'anthropic-messages'
APIS = ('openai-chat', 'openai-responses', ANTHROPIC_MESSAGES)
MODEL_STAGES = ('tagger', 'router', 'worker')
STAGE_MODEL_FIELDS = ('model', 'api', 'reasoning_effort', 'max_output_tokens', 'chat_output_token_field')
CHAT_OUTPUT_TOKEN_FIELDS = ('max_completion_tokens', 'max_tokens')
DEFAULT_API = 'openai-responses'
DEFAULT_REASONING_EFFORT = 'low'
DEFAULT_FAKE_MODEL = 'fake-superagent-1'
DEEPSEEK_BASE_URL = 'https://api.deepseek.com'

TAGGER_CONCURRENCY = 4
REVIEW_CONCURRENCY = 4
ROUTER_CONCURRENCY = 4
WINDOW_MULTIPLIER = 2
ROUTER_WINDOW = 4
TOOL_CONCURRENCY = 8
MAX_RE_REVIEWS = 2
DELIVERY_ATTEMPTS = 4
POLL_INTERVAL = 0.1
REPAIR_LIMIT = 3
CONCLUDED_TICKET_REUSE_DAYS = 7
MAX_TRANSPORT_ATTEMPTS = 4
WEB_TIMEOUT = 30
SEARCH_RESULT_COUNT = 5


def configured_value(value, key, default):
    return os.getenv(key, default) if value is None else value


def tagger_concurrency(value=None):
    return int(configured_value(value, 'LLM_TAGGER_CONCURRENCY', TAGGER_CONCURRENCY))


def review_concurrency(value=None):
    return int(configured_value(value, 'LLM_REVIEW_CONCURRENCY', REVIEW_CONCURRENCY))


def router_concurrency(value=None):
    return positive_int(configured_value(value, 'LLM_ROUTER_CONCURRENCY', ROUTER_CONCURRENCY))


def router_task_window(concurrency, multiplier):
    return positive_int(concurrency) * positive_int(multiplier)


def window_multiplier(value=None):
    return positive_int(configured_value(value, 'LLM_WINDOW_MULTIPLIER', WINDOW_MULTIPLIER))


def dual_model_concurrency(value=None, *, fallback=None):
    """Resolve the global transport cap without eagerly parsing unused defaults.

    An explicit value wins over the environment. Otherwise the dedicated
    environment setting wins over a caller-provided fallback, which in turn
    wins over the normal review-concurrency default.
    """
    default = (lambda: fallback) if fallback is not None else review_concurrency
    return _configured_positive_int(value, 'LLM_DUAL_MODEL_CONCURRENCY', default)


def _configured_positive_int(value, key, default):
    if value is not None:
        return positive_int(value)
    configured = os.getenv(key)
    if configured is not None:
        return positive_int(configured)
    return positive_int(default())


def dual_queue_windows(*, aw=None, cw_router=None, cw_worker=None,
                       aw_fallback=None, cw_router_fallback=None, cw_worker_fallback=None):
    """Independent claim windows, not per-role model request limits."""
    multiplier = window_multiplier()
    return {
        'AW_QUEUE': _configured_positive_int(
            aw, 'LLM_AW_WINDOW',
            (lambda: aw_fallback) if aw_fallback is not None else lambda: review_concurrency() * multiplier),
        'CW_ROUTER_QUEUE': _configured_positive_int(
            cw_router, 'LLM_CW_ROUTER_WINDOW',
            (lambda: cw_router_fallback) if cw_router_fallback is not None else lambda: router_concurrency() * multiplier),
        'CW_WORKER_QUEUE': _configured_positive_int(
            cw_worker, 'LLM_CW_WORKER_WINDOW',
            (lambda: cw_worker_fallback) if cw_worker_fallback is not None else lambda: review_concurrency() * multiplier),
    }


def router_window(value=None):
    return positive_int(configured_value(value, 'LLM_ROUTER_WINDOW', ROUTER_WINDOW))


def review_retries(value=None):
    count = int(configured_value(value, 'LLM_MAX_RE_REVIEWS', MAX_RE_REVIEWS))
    if count < 0:
        raise ValueError('max re-reviews must be nonnegative')
    return count


def positive_int(value):
    count = int(value)
    if count < 1:
        raise ValueError('expected a positive integer')
    return count


def nonnegative_int(value):
    count = int(value)
    if count < 0:
        raise ValueError('expected a nonnegative integer')
    return count


def concluded_ticket_reuse_days(value=None):
    return nonnegative_int(configured_value(value, 'LLM_CONCLUDED_TICKET_REUSE_DAYS',
                                            CONCLUDED_TICKET_REUSE_DAYS))


def positive_float(value):
    seconds = float(value)
    if not isfinite(seconds) or seconds <= 0:
        raise ValueError('expected a positive finite number')
    return seconds


def add_model_arguments(parser):
    parser.add_argument('--mode', choices=MODES, default=DEFAULT_MODE)
    parser.add_argument('--taxonomy', choices=OBJECT_TAXONOMIES, default=DEFAULT_TAXONOMY)
    parser.add_argument('--model', help='override LLM_MODEL')
    parser.add_argument('--base-url', help='override LLM_BASE_URL')
    parser.add_argument('--api', choices=APIS, help='override LLM_API')
    parser.add_argument('--reasoning-effort', help='override LLM_REASONING_EFFORT')
    parser.add_argument('--tool-concurrency', type=positive_int, help='override LLM_TOOL_CONCURRENCY')
    parser.add_argument('--max-output-tokens', type=positive_int, help='override LLM_MAX_OUTPUT_TOKENS')
    parser.add_argument('--chat-output-token-field', choices=CHAT_OUTPUT_TOKEN_FIELDS,
                        help='override LLM_CHAT_OUTPUT_TOKEN_FIELD')
    field_options = {'api': {'choices': APIS}, 'max_output_tokens': {'type': positive_int},
                     'chat_output_token_field': {'choices': CHAT_OUTPUT_TOKEN_FIELDS}}
    for stage in MODEL_STAGES:
        for field in STAGE_MODEL_FIELDS:
            parser.add_argument(f'--{stage}-{field.replace("_", "-")}',
                                help=f'override {stage_model_env(stage, field)}', **field_options.get(field, {}))


def stage_model_env(stage, field):
    return f'LLM_{stage.upper()}_{field.upper()}'


def model_api_key(stage=None):
    key = os.getenv(stage_model_env(stage, 'api_key')) if stage else None
    return key or os.getenv('LLM_API_KEY', '')


def model_overrides(args):
    stages = {stage: {field: getattr(args, f'{stage}_{field}', None) for field in STAGE_MODEL_FIELDS}
              for stage in MODEL_STAGES}
    return dict(model=args.model, base_url=args.base_url, api=args.api,
                reasoning_effort=args.reasoning_effort, tool_concurrency=args.tool_concurrency,
                 stage_overrides=stages, max_output_tokens=getattr(args, 'max_output_tokens', None),
                 chat_output_token_field=getattr(args, 'chat_output_token_field', None))


def add_scheduler_arguments(parser):
    parser.add_argument('--taggers', type=positive_int,
                        help=f'override LLM_TAGGER_CONCURRENCY (default: {TAGGER_CONCURRENCY})')
    parser.add_argument('--reviewers', type=positive_int,
                        help=f'override LLM_REVIEW_CONCURRENCY (default: {REVIEW_CONCURRENCY})')
    parser.add_argument('--router-concurrency', type=positive_int,
                        help=f'override LLM_ROUTER_CONCURRENCY (default: {ROUTER_CONCURRENCY})')
    parser.add_argument('--window-multiplier', type=positive_int,
                        help=f'override LLM_WINDOW_MULTIPLIER (default: {WINDOW_MULTIPLIER})')
    parser.add_argument('--router-window', type=positive_int,
                        help=f'override LLM_ROUTER_WINDOW (default: {ROUTER_WINDOW})')
    parser.add_argument('--review-order', choices=('ready', 'fifo'),
                        help='Worker commit order (default: ready; batch-ordered replay: fifo)')
    parser.add_argument('--delivery-attempts', type=positive_int, default=DELIVERY_ATTEMPTS)
    parser.add_argument('--poll-interval', type=positive_float, default=POLL_INTERVAL, metavar='SECONDS')
    add_review_retry_argument(parser)


def add_review_retry_argument(parser):
    parser.add_argument('--max-re-reviews', type=nonnegative_int, help='override LLM_MAX_RE_REVIEWS')
