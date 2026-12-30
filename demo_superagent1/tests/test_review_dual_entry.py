from unittest import TestCase
from unittest.mock import patch

from demo_superagent1.flow.review import ReviewCoordinator


class DualReviewEntryTests(TestCase):
    def test_coordinator_delegates_typed_commit_to_dual_gate(self):
        db, store, model = object(), object(), object()
        coordinator = ReviewCoordinator(db, model)
        expected = {'ticket_id': 'dual-1', 'status': 'committed'}
        with patch('demo_superagent1.flow.dual_final_gate.commit_dual_review', return_value=expected) as commit:
            result = coordinator.commit_dual_review(store, 'dual-1', 'claim-token', evidence=[{'message_id': 'm-1'}])
        self.assertIs(result, expected)
        commit.assert_called_once_with(db, store, 'dual-1', 'claim-token', evidence=[{'message_id': 'm-1'}])
