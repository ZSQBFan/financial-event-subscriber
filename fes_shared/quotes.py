"""Resolve evidence to a continuous excerpt of its original message."""
import re

_QUOTES = str.maketrans({'‘': "'", '’': "'", '“': '"', '”': '"'})
_SENTENCE_START = re.compile(r"(?:\A|[.!?。！？]\s+|\n\s*)[ \t“‘\"'(]*$")


def _word_character(char):
    # Chinese excerpts need no whitespace at either side of a word.
    return char.isdecimal() or (char.isascii() and (char.isalpha() or char == '_'))


def _whole_excerpt(text, start, end):
    left = text[start - 1] if start else ''
    right = text[end] if end < len(text) else ''
    first, last = text[start], text[end - 1]
    if _word_character(left) and _word_character(first):
        return False
    if _word_character(right) and _word_character(last):
        return False
    if first.isdecimal() and left and left in '+-−.,':
        return False
    if last.isdecimal() and right and right in '.%,％' and (
            right in '%％' or (end + 1 < len(text) and text[end + 1].isdecimal())):
        return False
    return True


def _matches(text, pattern):
    for match in re.finditer(f'(?=({pattern}))', text):
        start, end = match.span(1)
        if _whole_excerpt(text, start, end):
            yield start, end, match[1]


def find_quote(message, quote):
    if not isinstance(quote, str) or not quote.strip():
        return None
    sources = [message.get(field) or '' for field in ('title', 'body')]
    if any(next(_matches(text, re.escape(quote)), None) for text in sources):
        return quote
    normalized = quote.translate(_QUOTES)
    first = re.search(r"^[ \t\"'(]*([A-Za-z])", normalized)
    pattern = re.escape(normalized)
    if first:
        i = first.start(1)
        letter = first[1]
        pattern = re.escape(normalized[:i]) + f'[{letter.lower()}{letter.upper()}]' + re.escape(normalized[i+1:])
    matches = []
    for text in sources:
        for start, end, matched in _matches(text.translate(_QUOTES), pattern):
            if matched != normalized and not _SENTENCE_START.search(text[:start]):
                continue
            matches.append(text[start:end])
            if len(matches) > 1:
                return None
    return matches[0] if matches else None
