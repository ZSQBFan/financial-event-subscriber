"""Current multi-parent directory graph shared by dispatch and review scope."""
from collections import defaultdict
from collections import Counter
import json

from ..objects import load_object_index


class DirectoryTrees:
    def __init__(self, index):
        self.nodes = {node['id']: node for node in index}
        self.parents = {key: frozenset(p for p in node.get('parents', ()) if p in self.nodes)
                        for key, node in self.nodes.items()}
        children = defaultdict(set)
        for child, parents in self.parents.items():
            for parent in parents:
                children[parent].add(child)
        self.children = {key: frozenset(children[key]) for key in self.nodes}
        self._sizes = {}

    def roots_for_nodes(self, ids):
        roots, seen, todo = set(), set(), list(ids)
        while todo:
            node = todo.pop()
            if node in seen or node not in self.nodes:
                continue
            seen.add(node)
            parents = self.parents[node]
            if parents:
                todo.extend(parents)
            else:
                roots.add(node)
        return frozenset(roots)

    def descendants(self, ids):
        seen, todo = set(), list(ids)
        while todo:
            node = todo.pop()
            if node in seen or node not in self.nodes:
                continue
            seen.add(node)
            todo.extend(self.children[node])
        return frozenset(seen)

    def tree_size(self, root):
        if root not in self._sizes:
            self._sizes[root] = sum(bool(self.nodes[key].get('assignable')) for key in self.descendants([root]))
        return self._sizes[root]


def _candidate_roots(candidate):
    return {*candidate.get('suggested_parent_ids', ()),
            *(node['object_id'] for node in (candidate.get('path') or {}).get('nodes', ())
              if node.get('object_id'))}


def _root_inputs(db, tickets):
    parents, nodes = defaultdict(set), defaultdict(set)
    ids = list(dict.fromkeys(ticket['id'] for ticket in tickets))
    for offset in range(0, len(ids), 500):
        chunk = ids[offset:offset + 500]
        marks = ','.join('?' for _ in chunk)
        for row in db.all(f'''SELECT e.ticket_id,p.raw_json FROM ticket_evidence e
                JOIN tag_proposals p ON p.id=e.proposal_id WHERE e.ticket_id IN ({marks})''', chunk):
            candidate = json.loads(row['raw_json'])
            parents[row['ticket_id']].update(_candidate_roots(candidate))
        for row in db.all(f'''SELECT DISTINCT e.ticket_id,n.id FROM ticket_evidence e
                JOIN message_tags mt ON mt.message_id=e.message_id
                JOIN object_nodes n ON n.tag_name=mt.tag_name
                WHERE e.ticket_id IN ({marks}) AND mt.source='superagent-1' ''', chunk):
            nodes[row['ticket_id']].add(row['id'])
        for row in db.all(f'''SELECT DISTINCT current.id AS ticket_id,n.id FROM tickets current
                JOIN tickets prior ON prior.group_id=current.group_id AND prior.id!=current.id
                JOIN worker_decisions w ON w.ticket_id=prior.id JOIN object_nodes n ON n.tag_name=w.tag_name
                WHERE current.id IN ({marks}) AND current.group_id IS NOT NULL AND current.group_id!=''
                  AND prior.status='completed' AND prior.kind='object'
                  AND w.decision IN ('approve','approve_with_changes')''', chunk):
            nodes[row['ticket_id']].add(row['id'])
    # Explicit snapshot details have the candidate fields used by review preparation.
    for ticket in tickets:
        if 'evidence' in ticket:
            parents[ticket['id']] = {parent for evidence in ticket['evidence']
                for parent in _candidate_roots(evidence.get('candidate', {}))}
    return parents, nodes


def ticket_roots_many(db, tickets, trees):
    """Resolve a scheduling round without loading full evidence/research bodies."""
    objects = [ticket for ticket in tickets if ticket.get('kind') == 'object']
    parents, nodes = _root_inputs(db, objects)
    output = {ticket['id']: frozenset() for ticket in tickets}
    for ticket in objects:
        valid = parents[ticket['id']] & trees.nodes.keys()
        if valid:
            output[ticket['id']] = trees.roots_for_nodes(valid)
            continue
        votes = Counter(root for node in nodes[ticket['id']]
                        if node in trees.nodes and trees.nodes[node].get('assignable')
                        for root in trees.roots_for_nodes([node]))
        if votes:
            best = max(votes.values())
            tied = [root for root, count in votes.items() if count == best]
            winner = min(tied, key=lambda root: (-trees.tree_size(root), root)) if len(tied) > 1 else tied[0]
            output[ticket['id']] = frozenset([winner])
    return output


def ticket_roots(db, ticket, trees=None):
    """Predict dispatch roots from valid parents or deduplicated current votes.

    Predictions never become directory writes or review dependencies themselves.
    Explicit detail may be supplied by the review snapshot's read connection.
    """
    if ticket.get('kind') != 'object':
        return frozenset()
    trees = trees if trees is not None else DirectoryTrees(load_object_index(db))
    return ticket_roots_many(db, [ticket], trees)[ticket['id']]
