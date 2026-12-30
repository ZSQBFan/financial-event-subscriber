"""Source-bound, strictly backward-only identities inside one AW commit group."""
from collections import Counter
from collections.abc import Mapping

from ..quotes import find_quote
from .validation import ValidationIssues


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _new_ref(value):
    return _text(value) and value.startswith('new:') and bool(value[4:].strip())


def _output(dependency):
    envelope = dependency.get('result')
    return envelope.get('cw_output') if isinstance(envelope, Mapping) else dependency.get('cw_output')


def bound_create_request(dependency, *, message, path_id, aw_ticket_id):
    from .dual_worker import DualWorkerContractError, catalog_request_fingerprint

    if not isinstance(dependency, Mapping) or not isinstance(message, Mapping):
        return None
    kind = dependency.get('ticket_type'), dependency.get('parent_ticket_id')
    if (kind not in (('TAGGER_CW', None), ('AW_CHILD_CW', aw_ticket_id))
            or not _text(dependency.get('ticket_id')) or dependency.get('state') != 'PROVISIONAL_SNAPSHOT'
            or (dependency.get('message_id'), dependency.get('path_id')) != (message.get('id'), path_id)):
        return None
    request = dependency.get('request')
    if (not isinstance(request, dict) or request.get('operation') != 'create'
            or not _new_ref(request.get('object_ref')) or not _text(request.get('name'))
            or not _text(request.get('reason')) or request.get('path_id') != path_id
            or request.get('source') != message.get('id') or request.get('message_id') != message.get('id')
            or not find_quote(message, request.get('quote'))):
        return None
    try:
        if catalog_request_fingerprint(request) != dependency.get('request_fingerprint'):
            return None
    except DualWorkerContractError:
        return None
    return request


def verified_formal_reuse(dependency, *, message, path_id, aw_ticket_id):
    """Resolve only a frozen create request that CW bound to an existing object."""
    request = bound_create_request(dependency, message=message, path_id=path_id, aw_ticket_id=aw_ticket_id)
    if request is None:
        return None
    cw = _output(dependency)
    if (isinstance(cw, Mapping) and cw.get('decision') == 'reuse'
            and cw.get('object_ref') == request['object_ref'] and _text(cw.get('reason'))
            and _text(cw.get('object_id')) and not cw['object_id'].startswith('new:')):
        # The final gate independently checks the catalog snapshot and live object.
        return cw['object_id']
    return None


def provisional_create_summary(dependency, *, message, path_id, aw_ticket_id, include_aliases=False):
    """Project one earlier successful direct create, never a chain of aliases."""
    from .dual_worker import DualWorkerContractError, validate_cw_output

    request = bound_create_request(dependency, message=message, path_id=path_id, aw_ticket_id=aw_ticket_id)
    if request is None:
        return None
    output = _output(dependency)
    if (not isinstance(output, dict) or output.get('decision') != 'create'
            or output.get('object_ref') != request['object_ref'] or 'object_id' in output):
        return None
    envelope = dependency.get('result')
    catalog = envelope.get('catalog_context') if isinstance(envelope, Mapping) else None
    validation = {}
    if isinstance(catalog, Mapping):
        try:
            validation = {'existing_edges': {(row['child_id'], row['parent_id']) for row in catalog['edges']},
                          'allowed_object_ids': {row['id'] for row in catalog['object_index']}}
        except (KeyError, TypeError):
            return None
    else:
        # The AW projection intentionally carries no directory or edge
        # snapshots. Verify only the producer identity and its definition.
        output = {key: value for key, value in output.items() if key in (
            'decision', 'reason', 'object_ref', 'name', 'one_liner', 'scope_hint', 'aliases')}
    try:
        output = validate_cw_output(output, request=request, **validation)
    except DualWorkerContractError:
        return None
    return {'ticket_id': dependency['ticket_id'], 'object_ref': request['object_ref'],
            **{key: output[key] for key in ('name', 'one_liner', 'scope_hint')},
            **({'aliases': output['aliases']} if include_aliases and output.get('aliases') else {}),
            'source': request['source'], 'quote': request['quote']}


def preceding_provisional_creates(dependencies, *, message, path_id, aw_ticket_id, include_aliases=False):
    """Keep identity validation independent of the prompt display window."""
    rows = [row for dep in dependencies if (row := provisional_create_summary(
        dep, message=message, path_id=path_id, aw_ticket_id=aw_ticket_id,
        include_aliases=include_aliases)) is not None]
    counts = Counter(row['object_ref'] for row in rows)
    return [row for row in rows if counts[row['object_ref']] == 1]


def _name_values(row, *, distinct=False):
    seen = set()
    if _text(name := row.get('name')):
        seen.add(name.strip().casefold())
        yield '/name', name, '规范名'
    if isinstance(aliases := row.get('aliases'), list):
        for i, alias in enumerate(aliases):
            if _text(alias) and (not distinct or alias.strip().casefold() not in seen):
                seen.add(alias.strip().casefold())
                yield f'/aliases/{i}', alias, '别名'


def validate_create_names(output, catalog_context, *, errors=None):
    """Find occupied create names without changing the draft or any catalog row."""
    from .dual_worker import DualWorkerContractError

    if not isinstance(output, Mapping) or output.get('decision') != 'create':
        return
    standalone = errors is None
    if standalone:
        errors = ValidationIssues()
    proposed = [(path, value, kind, value.strip().casefold())
                for path, value, kind in _name_values(output, distinct=True)
                if not errors.under(path) and not (path.startswith('/aliases/') and '/aliases' in errors)]
    if not proposed:
        return
    keys = {key for _, _, _, key in proposed}
    occupied = {}
    for row in catalog_context.get('object_index', ()):
        identity = row['id']
        choices = (f'若来源与范围证实是同一对象，使用 reuse 并指定 object_id={identity}。'
                   if row.get('assignable') else '')
        for _, value, kind in _name_values(row):
            if (key := value.strip().casefold()) in keys:
                occupied.setdefault(key, []).append((
                    f"正式目录对象 {row['name']!r}（{identity}）的{kind} {value!r}", choices, False))
    visible = catalog_context.get('provisional_creates', ())
    visible_refs = {row['object_ref'] for row in visible}
    for row in catalog_context.get('name_checks', {}).get('prior_creates', visible):
        ref = row['object_ref']
        if ref == output.get('object_ref'):
            continue
        choices = (f'若来源与范围证实是同一对象且无需目录边判决，使用 reuse_provisional 并指定 target_ref={ref}。'
                   if ref in visible_refs else '')
        for path, value, kind in _name_values(row):
            # A later canonical name can be an independent object. Let the
            # final gate return the earlier alias producer for explicit review.
            alias_only = path != '/name'
            if (key := value.strip().casefold()) in keys:
                occupied.setdefault(key, []).append((
                    f"同路径前序 CW {row['ticket_id']} 已核验对象 {row['name']!r}（{ref}）的{kind} {value!r}",
                    choices, alias_only))
    for path, value, kind, key in proposed:
        owners = [(desc, choice) for desc, choice, alias_only in occupied.get(key, ())
                  if path != '/name' or not alias_only]
        if owners:
            descriptions = '；'.join(desc for desc, _ in owners)
            choices = ''.join(dict.fromkeys(choice for _, choice in owners))
            errors[path] = (f'当前{kind} {value!r} 与{descriptions}冲突。{choices}'
                            '不同对象须保留各自范围并使用未被占用的名称或真实别名；不要仅凭同名合并。')
    if standalone and errors:
        raise DualWorkerContractError(errors)


def verified_provisional_bindings(dependencies, *, message, path_id, aw_ticket_id):
    """Map each explicit source ref to a verified earlier create; used by AW validation."""
    from .dual_worker import DualWorkerContractError, validate_cw_output

    bindings = {}
    for position, dependency in enumerate(dependencies):
        request = bound_create_request(dependency, message=message, path_id=path_id, aw_ticket_id=aw_ticket_id)
        if request is None:
            continue
        output = _output(dependency)
        if not isinstance(output, dict) or output.get('decision') != 'reuse_provisional':
            continue
        source = request['object_ref']
        target = output.get('target_ref')
        if (target == source or not _new_ref(target) or not _text(output.get('reason'))
                or output.get('object_ref', source) != source):
            continue
        prior = preceding_provisional_creates(dependencies[:position], message=message,
                                               path_id=path_id, aw_ticket_id=aw_ticket_id)
        summary = next((row for row in prior if row['object_ref'] == target), None)
        if summary is not None:
            try:
                validate_cw_output(output, request=request, provisional_creates=[summary])
            except DualWorkerContractError:
                continue
            bindings[source] = summary
    return bindings
