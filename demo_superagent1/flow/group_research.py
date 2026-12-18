"""Sharing research across independent ticket decisions."""
from collections import defaultdict


def inspection_links(db, ticket_ids) -> dict[str, set[str]]:
    """Read both directions of detail inspections, including terminal tickets.

    Chunk the dispatch round rather than looking up each candidate separately.
    A directed persisted inspection becomes a symmetric scheduling relation.
    """
    ids = list(dict.fromkeys(ticket_ids))
    links = {tid: set() for tid in ids}
    for offset in range(0, len(ids), 400):
        chunk = ids[offset:offset + 400]
        marks = ','.join('?' for _ in chunk)
        for row in db.all(
                f'SELECT ticket_id,inspected_ticket_id FROM ticket_inspections WHERE ticket_id IN ({marks}) '
                f'UNION ALL SELECT ticket_id,inspected_ticket_id FROM ticket_inspections '
                f'WHERE inspected_ticket_id IN ({marks})', [*chunk, *chunk]):
            left, right = row['ticket_id'], row['inspected_ticket_id']
            if left in links:
                links[left].add(right)
            if right in links:
                links[right].add(left)
    return links


def review_identities(db, tickets):
    """Load one dispatch round's groups/evidence with bounded SQL parameters."""
    ids = list(dict.fromkeys(ticket['id'] for ticket in tickets))
    groups, messages = {}, defaultdict(set)
    for offset in range(0, len(ids), 500):
        chunk = ids[offset:offset + 500]
        marks = ','.join('?' for _ in chunk)
        groups.update((row['id'], row['group_id']) for row in db.all(
            f'SELECT id,group_id FROM tickets WHERE id IN ({marks})', chunk))
        for row in db.all(f'SELECT ticket_id,message_id FROM ticket_evidence WHERE ticket_id IN ({marks})', chunk):
            messages[row['ticket_id']].add(row['message_id'])
    return {tid: (groups.get(tid), frozenset(messages[tid])) for tid in ids}


def eligible_group_review(ticket, active, *, db=None, identities=None):
    if db is not None:
        from .chains import review_eligible
        if not review_eligible(db, ticket['id'], active_ids=[other['id'] for other in active]):
            return False
    if identities is None and db is not None:
        identities = review_identities(db, [ticket, *active])
    if identities is not None:
        group_id, messages = identities[ticket['id']]
        for other in active:
            other_group, other_messages = identities[other['id']]
            if (group_id and group_id == other_group) or messages & other_messages:
                return False
        return True
    group_id = ticket.get('group_id')
    return not group_id or all(other.get('group_id') != group_id for other in active)
