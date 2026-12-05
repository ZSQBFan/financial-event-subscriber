"""Sharing research across independent ticket decisions."""


def eligible_group_review(ticket, active):
    group_id = ticket.get('group_id')
    return not group_id or all(other.get('group_id') != group_id for other in active)
