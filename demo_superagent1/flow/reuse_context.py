"""Present title/quote links as review evidence, never infer equivalence by spelling."""
import re


def _words(text):
    words = re.findall(r'[a-z0-9]+', str(text).casefold())
    return {w[:-1] if len(w) > 3 and w.endswith('s') else w for w in words if len(w) > 1}


def comparison_candidates(evidence, visible):
    result = []
    for ev in evidence:
        message = ev.get('message') or {}
        title = message.get('title') or ''
        quote = ev.get('quote') or ''
        if not isinstance(quote, str) or not quote or quote in title or quote not in (message.get('body') or ''):
            continue
        title_terms = _words(title)
        for obj in visible:
            if not isinstance(obj, dict) or not obj.get('id'):
                continue
            for alias in [obj.get('name'), *(obj.get('aliases') or [])]:
                if not isinstance(alias, str):
                    continue
                # A category suffix often disappears in a headline. Do not
                # drop qualifiers such as "insurance" or match just one word.
                terms = _words(alias)
                if not terms <= title_terms:
                    terms = terms - {'component', 'index', 'subindex', 'category'}
                if (len(terms) >= 2 and terms <= title_terms) or (len(alias) >= 4 and alias.casefold() in title.casefold()):
                    result.append(dict(message_id=ev.get('message_id'), title=title, proposal_quote=quote,
                                       object_id=obj['id'], name=obj.get('name'), matched_alias=alias,
                                       scope_hint=obj.get('scope_hint')))
                    break
    return result
