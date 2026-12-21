"""Keep whole independent Tagger paths after local validation repair exhaustion."""
from __future__ import annotations

from copy import deepcopy
import re

from ..object_tagging import gate_objects


def isolate_tagger_paths(message, draft, index, feedback, *, visible_ids=None):
    """Revalidate the unchanged draft; never trim nodes or infer replacement evidence.

    Only indexed path-local validation failures are eligible. Envelope, sibling
    fields, duplicate-path/global failures, and stale feedback remain failures.
    The caller must separately ensure repair exhaustion and no patch error.
    """
    if not isinstance(draft, dict) or not isinstance(draft.get('paths'), list) or not feedback:
        return None, {}
    paths = draft['paths']

    def local_index(location):
        match = re.match(r'^/paths/(0|[1-9][0-9]*)(?:/|$)', location) if isinstance(location, str) else None
        position = int(match[1]) if match else -1
        return position if 0 <= position < len(paths) else None

    if not isinstance(feedback, dict) or any(local_index(key) is None for key in feedback):
        return None, {}
    verified = {}
    gated, _ = gate_objects(message, draft, index, feedback=verified, visible_ids=visible_ids)
    if (set(verified) != set(feedback)
            or any(local_index(key) is None for key in verified)):
        return None, {}
    rejected = sorted({local_index(key) for key in verified})
    for position in rejected:
        _, independent_errors = gate_objects(message, {'paths': [paths[position]]}, index,
                                             visible_ids=visible_ids)
        if not independent_errors:
            # A path valid by itself failed only in relation to another path
            # (for example a duplicate identity). That is not local isolation.
            return None, {}
    retained = [position for position in range(len(paths)) if position not in rejected]
    diagnostics = {
        'reason': 'local_path_validation_repair_exhausted',
        'retained_path_indices': retained,
        'rejected_paths': [
            {'index': position, 'path': deepcopy(paths[position]),
             'feedback': {key: value for key, value in verified.items() if local_index(key) == position}}
            for position in rejected
        ],
    }
    return (gated if retained else None), diagnostics
