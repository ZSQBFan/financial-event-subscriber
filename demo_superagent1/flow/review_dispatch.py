"""Coordinator-owned Worker selection and asynchronous commit progression."""
from dataclasses import dataclass

from .group_research import eligible_group_review, inspection_links, review_identities
from .model_wait import PendingModelWork
from .review_trees import DirectoryTrees, ticket_roots
from ..objects import load_object_index


MAX_TREE_BYPASSES = 8


def select_review(db, tickets, active, *, trees=None, bypasses=None, fifo=False, roots=None, identities=None,
                  links=None, stats=None):
    """Hard exclusions, bounded FIFO boost, then soft inspection/tree spread.

    Detail inspection is only a priority: linked work runs when it is the only
    eligible work, and a starved linked ticket still receives the FIFO boost.
    """
    if identities is None and db is not None:
        identities = review_identities(db, [*tickets, *active])
    eligible = [ticket for ticket in tickets if eligible_group_review(ticket, active, db=db, identities=identities)]
    if not eligible:
        return None
    if fifo:
        return eligible[0]
    if links is None:
        links = inspection_links(db, [ticket['id'] for ticket in [*tickets, *active]]) if db is not None else {}
    active_ids = {ticket['id'] for ticket in active}
    trees = trees if trees is not None else DirectoryTrees(load_object_index(db))
    roots = roots if roots is not None else {}

    def relevant(ticket):
        if ticket['id'] not in roots:
            roots[ticket['id']] = ticket_roots(db, ticket, trees)
        return roots[ticket['id']]

    occupied = [relevant(ticket) for ticket in active]
    def tree_rank(ticket):
        if bypasses is not None and bypasses.get(ticket['id'], 0) >= MAX_TREE_BYPASSES:
            return (-1, 0)
        own = relevant(ticket)
        overlap = sum(bool(own & other) for other in occupied)
        return (0 if own and not overlap else 1 if not own else 2, overlap)

    def rank(ticket):
        spread = tree_rank(ticket)
        return (-1 if spread[0] < 0 else int(bool(links.get(ticket['id'], set()) & active_ids)), *spread)

    selected = min(eligible, key=rank)
    if stats is not None and selected is not min(eligible, key=tree_rank):
        # Count actual changed selections, never claim this avoided duplicate work.
        stats['inspection_dispatch_deferrals'] = stats.get('inspection_dispatch_deferrals', 0) + 1
    if bypasses is not None:
        # Only eligible work accrues bypass credit: hard conflicts are never bypassed.
        for ticket in eligible:
            if ticket is selected:
                bypasses.pop(ticket['id'], None)
            else:
                bypasses[ticket['id']] = bypasses.get(ticket['id'], 0) + 1
    return selected


@dataclass
class ReviewJob:
    claim: object
    future: object
    work: PendingModelWork | None = None

    @property
    def waiting(self):
        return self.work.future if self.work is not None else self.future


class ReviewQueue:
    """Hold ownership from claim through the terminal commit, including model waits.

    Only advance() executes generators; callers run it on the SQLite writer thread.
    Futures and their results are scoped to one job and never shared between claims.
    """
    def __init__(self, coordinator, *, fifo=False):
        self.coordinator = coordinator
        self.fifo = fifo
        self.jobs = []

    def __len__(self):
        return len(self.jobs)

    def add(self, claim, future):
        self.jobs.append(ReviewJob(claim, future))

    def waiting(self):
        jobs = self._progressible()
        # Keep completed futures: completion may race with the preceding advance.
        # FIRST_COMPLETED then immediately re-enters the coordinator instead of
        # mistaking an active job for a drained queue.
        return [job.waiting for job in jobs if job.waiting is not None]

    def _progressible(self):
        if self.fifo:
            return self.jobs[:1]
        db = getattr(self.coordinator, 'db', None)
        if db is None:
            return self.jobs
        identities = review_identities(db, [job.claim.ticket for job in self.jobs])
        active, eligible = [], []
        for job in self.jobs:
            if eligible_group_review(job.claim.ticket, active, identities=identities):
                eligible.append(job)
            # Even blocked jobs retain ownership until their terminal state.
            active.append(job.claim.ticket)
        return eligible

    def advance(self, executor):
        progressed, results = False, []
        for job in list(self._progressible()):
            if job.waiting is not None and not job.waiting.done():
                continue
            if job.work is None:
                job.work = PendingModelWork(self.coordinator.commit_steps(job.claim, job.future.result()))
            changed, result = job.work.advance(executor.submit)
            progressed |= changed
            if result is not None:
                self.jobs.remove(job)
                results.append(result)
        return progressed, results
