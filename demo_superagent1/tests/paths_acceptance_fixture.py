"""Deterministic model boundary for article-path business acceptance."""
from __future__ import annotations

from copy import deepcopy

from demo_superagent1.db import now
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import apply_placement, ensure_object


def seed_object(db, name, parents=()):
    with db.transaction() as conn:
        conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                     (name, 'object', '[]', name, name, 'active', 'paths-fixture', now(), None))
        identity = ensure_object(conn, name)
        if parents:
            apply_placement(conn, identity, {'parent_ids': list(parents)}, 'paths-fixture')
    return identity


def article(mid, *names):
    return {'id': mid, 'title': ' '.join(names), 'body': ' '.join(names)}


def path(*nodes):
    return {'why': 'The article explicitly discusses these objects in this order.',
            'nodes': [dict(node) for node in nodes]}


def existing(identity, name):
    return {'object_id': identity, 'quote': name}


def proposed(name):
    return {'name': name, 'scope_hint': name, 'quote': name}


class PathsAcceptanceModel(ModelAdapter):
    """Only LLM answers are synthetic; ingest, review and persistence stay real."""

    def __init__(self, paths_by_mid, review=None, route=None):
        super().__init__('fake', taxonomy='hierarchical-full')
        self.paths_by_mid = paths_by_mid
        self.review_hook = review
        self.route_hook = route
        self.reviews = []
        self.routes = []

    def tag(self, incoming, index, feedback=None):
        return ModelResult({'paths': deepcopy(self.paths_by_mid[incoming['id']])},
                           'fake', self.model, 'article-path acceptance tagger', 0)

    def plan_proposal(self, item, incoming, context, *, previous_result=None):
        self.routes.append((deepcopy(item), deepcopy(incoming), deepcopy(context)))
        payload = self.route_hook(item, incoming, context) if self.route_hook else {'action': 'new'}
        return ModelResult(payload, 'fake', self.model, 'article-path acceptance router', 0)

    def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
        self.reviews.append((deepcopy(ticket), deepcopy(evidence)))
        if self.review_hook is None:
            raise AssertionError('unexpected Worker invocation for a complete existing root path')
        payload = self.review_hook(ticket, evidence, index)
        return ModelResult(payload, 'fake', self.model, 'article-path acceptance worker', 0)


def approve_article(message):
    return {'decision': 'approve', 'message_assessments': [
        {'message_id': message['id'], 'applicability': 'applies',
         'reason': 'The source explicitly discusses this path.'},
    ]}


class TypedPathsAcceptanceModel(PathsAcceptanceModel):
    """Stub only AW/CW/Router answers; never submit paths to the old Worker."""

    def __init__(self, paths_by_mid, *, aw=None, cw=None):
        super().__init__(paths_by_mid)
        self.aw_hook = aw
        self.cw_hook = cw
        self.article_reviews = []
        self.catalog_reviews = []
        self.catalog_routes = []

    def review_aw(self, ticket, message, context, previous_result=None):
        self.article_reviews.append((ticket, deepcopy(message), deepcopy(context)))
        payload = self.aw_hook(ticket, message, context) if self.aw_hook else approve_article(message)
        return ModelResult(payload, 'fake', self.model, 'article-path acceptance AW', 0)

    def plan_cw_research(self, request, message, routing, *, local_tool):
        self.catalog_routes.append((deepcopy(request), deepcopy(message), deepcopy(routing)))
        return super().plan_cw_research(request, message, routing, local_tool=local_tool)

    def review_cw(self, ticket, request, message, catalog_context, previous_result=None):
        self.catalog_reviews.append((ticket, deepcopy(request), catalog_context.context()))
        if self.cw_hook is None:
            raise AssertionError(f'unexpected CW request: {request}')
        payload = self.cw_hook(ticket, request, message, catalog_context)
        return ModelResult(payload, 'fake', self.model, 'article-path acceptance CW', 0)


def reuse_decision(ticket, evidence, index):
    objects = {row['name']: row for row in index}
    target = objects[ticket['proposed_name']]
    decision = {
        'decision': 'approve_with_changes', 'change': 'merge_to_existing',
        'merge_to_existing': target['name'], 'kind': 'object', 'aliases': [],
        'one_liner': target['name'], 'scope_hint': target['scope_hint'],
        'research_body': 'The catalogue object has the same stable business scope.',
        'external_citations': [{'source_url': 'https://fixture.example/path-scope',
                                'quote': 'Catalogue scope definition'}],
        'path_review': [],
    }
    for row in evidence:
        candidate_path = row['candidate']['path']
        for position, node in enumerate(candidate_path['nodes'][:-1]):
            decision['path_review'].append({
                'path_id': candidate_path['path_id'], 'position': position,
                'action': 'reuse', 'object_id': node['object_id'],
                'reason': 'The existing object matches this explicitly quoted article node.',
            })
    return decision


def approve_existing_path(ticket, evidence, index, *, actions=None, placement=None):
    """Approve a known terminal while explicitly judging each source prefix."""
    objects = {row['name']: row for row in index}
    target = objects[ticket['proposed_name']]
    decision = {
        'decision': 'approve_with_changes', 'change': 'merge_to_existing',
        'merge_to_existing': target['name'], 'kind': 'object', 'aliases': [],
        'one_liner': target['name'], 'scope_hint': target['scope_hint'],
        'research_body': 'The catalogue object has the same stable business scope.',
        'external_citations': [{'source_url': 'https://fixture.example/path-scope',
                                'quote': 'Catalogue scope definition'}],
        'path_review': [],
    }
    for row in evidence:
        candidate_path = row['candidate']['path']
        path_id = candidate_path['path_id']
        for position, node in enumerate(candidate_path['nodes'][:-1]):
            action = (actions or {}).get((path_id, position),
                                        (actions or {}).get(position,
                                                            'new' if node.get('object_id') is None else 'reuse'))
            review = {'path_id': path_id, 'position': position, 'action': action,
                      'reason': 'This prefix judgment is specific to the quoted article node.'}
            if action == 'reuse':
                review['object_id'] = node['object_id']
            elif action == 'new':
                review.update({'ref': f'new:path-prefix-{position}', 'name': node['name'],
                               'one_liner': f'Independent tracking scope for {node["name"]}.',
                               'scope_hint': f'Articles specifically concerning {node["name"]}.'})
            decision['path_review'].append(review)
    if placement is not None:
        decision['placement'] = placement
    return decision
