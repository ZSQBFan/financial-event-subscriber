"""Load editable prompt text and compose shared templates for SA1."""
from pathlib import Path

PROMPT_VERSION = 'tagging-followable-20261127'
_PROMPT_DIR = Path(__file__).parent


def load_prompt(name: str) -> str:
    # The final newline is an editor convention; callers own the separators.
    return (_PROMPT_DIR / f'{name}.txt').read_text(encoding='utf-8').removesuffix('\n')


def worker_prompt(ticket):
    is_object = ticket['kind'] == 'object'
    intro = load_prompt('worker-object-intro' if is_object else 'worker-legacy-intro')
    rules = load_prompt('worker-review-rules')
    return intro + '\n' + rules + ('' if is_object else '\n')


def repair_prompt(*, draft):
    return load_prompt('repair-regenerate' if draft is None else 'repair-fields')


def tagger_prompt():
    # The existing standalone Tagger template includes its final newline.
    return (_PROMPT_DIR / 'object-tagging-prompt.txt').read_text(encoding='utf-8')
