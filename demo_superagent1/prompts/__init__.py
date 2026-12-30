"""Load editable prompt text and compose shared templates for SA1."""
from pathlib import Path

PROMPT_VERSION = 'tagging-paths-20261228-single-verdict-v8'
_PROMPT_DIR = Path(__file__).parent


def load_prompt(name: str) -> str:
    # The final newline is an editor convention; callers own the separators.
    return (_PROMPT_DIR / f'{name}.txt').read_text(encoding='utf-8').removesuffix('\n')


def worker_prompt(ticket, *, include_output=True):
    is_object = ticket['kind'] == 'object'
    intro = load_prompt('worker-object-intro' if is_object else 'worker-legacy-intro')
    rules = load_prompt('worker-review-rules')
    output = load_prompt('worker-review-output') if include_output else ''
    return '\n'.join(part for part in (intro, rules, output) if part) + ('' if is_object else '\n')


def aw_prompt():
    return load_prompt('aw-prompt')


def cw_prompt():
    return load_prompt('cw-prompt')


def repair_prompt(*, draft):
    return load_prompt('repair-regenerate' if draft is None else 'repair-fields')


def tagger_prompt(*, include_output=True):
    rules = load_prompt('object-tagging-prompt')
    if include_output:
        return rules + '\n\n' + load_prompt('object-tagging-output')
    return rules
