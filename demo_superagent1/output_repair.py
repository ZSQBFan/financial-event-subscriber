"""Compatibility imports plus SA1-specific Worker field rules."""
from fes_shared.llm.repair.patches import (
    MISSING,
    _index,
    _key_errors,
    apply_field_patches,
    apply_repair_response,
    describe_value,
    format_error,
    json_error,
    legacy_pointer,
    pointer,
    string_list_errors,
)

WORKER_FIELDS = frozenset({
    'decision', 'kind', 'research_body', 'tag_name', 'change', 'merge_to_existing',
    'aliases', 'one_liner', 'scope_hint', 'citations', 'external_citations',
    'message_assessments', 'reject_reason',
})


def worker_fields(kind):
    return sorted(WORKER_FIELDS | ({'placement', 'used_root_ids', 'path_review', 'path_adjustments', 'edge_reviews', 'withdrawn_edges'} if kind == 'object' else set()))


def evidence_repair_paths(feedback):
    """Only scalar evidence defects permit the dual Worker's field-patch mode."""
    if feedback and all(path.startswith('/') and path.rsplit('/', 1)[-1] in ('reason', 'source', 'quote')
                        for path in feedback):
        return sorted(feedback)
    return []


def evidence_repair_context(draft, paths):
    return {'repair_kind': 'fields', 'draft': draft, 'allowed_paths': list(paths),
            'revision_instructions': '仅修复 allowed_paths 中的字段，保留其余判决与证据。'
            '输出 {"patches":[{"path":"待修字段路径","value":"修正值"}]}。'}
