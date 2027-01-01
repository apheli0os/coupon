import unittest
from copy import deepcopy
from unittest.mock import Mock, patch

import cloud_expiry as expiry


def cohort():
    final = dict(orders=4, records=4, charges=2, postings=2, wallet=5, issues=5, received=5, settlements=3,
                 sold=4, contributions=4, stock=5, quota=5, quarantine=0)
    state = dict(ledger=dict(locked=1, settled=2, cancelled=0, refunded=0),
                 wallet=dict(locked=1, used=2, unused=2, expired=0), invalid_links=0)
    return dict(activity='22', template='33', first=520000000, planned=5,
                expiry_confirmed=True, template_closed=True, verified_payments=2,
                final_counts=final, settlement_states=state)


class UnpaidRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.row = cohort()
        self.counts = dict(self.row['final_counts'], sold=2, contributions=2)
        self.settled = deepcopy(self.row['settlement_states'])
        self.settled['ledger'].update(locked=0, cancelled=1)
        self.settled['wallet'].update(locked=0, unused=3)
        self.expected = {('one',), ('two',)}
        self.locked = {('520000001', '21', '12')}
        self.runner = Mock()
        self.runner.data = dict(stages=[self.row])
        self.runner.accounting.return_value = self.counts
        self.runner.settlement_states.return_value = self.settled
        self.runner.verified_payments.return_value = list(self.expected)

    def test_waits_for_cancelled_orders_stock_and_original_coupon_ownership(self):
        self.runner.sql.side_effect = ['0', '520000001 21 12', '1 2', '520000001 21 13',
                                       '2 3', '520000001 21 12']
        with patch.object(expiry.time, 'sleep') as sleep:
            expiry.observe_returns(self.runner)
            sleep.assert_called_once()
        result = self.row['unpaid_recovery']
        self.assertTrue(result['complete'])
        self.assertEqual((2, 3, 1), (result['returned'], result['available'], result['unlocked']))
        self.assertNotIn('520000001', str(result))

    def test_recovery_never_promotes_an_unqualified_run_or_downgrades_a_valid_run(self):
        for qualified in (False, True):
            self.runner.data.update(passed=qualified, measurement_valid=qualified)
            self.runner.sql.side_effect = ['0', '520000001 21 12', '2 3', '520000001 21 12']
            expiry.observe_returns(self.runner)
            self.assertTrue(self.row['unpaid_recovery']['complete'])
            self.assertIs(self.runner.data['passed'], qualified)

    def test_rejects_changed_payments_and_partial_returns(self):
        self.runner.sql.side_effect = ['2 3', '520000001 21 12']
        self.runner.verified_payments.return_value = [('one',), ('other',)]
        self.assertFalse(expiry.snapshot(self.runner, self.row, self.expected, self.locked)['complete'])
        for key in ('orders', 'records', 'charges', 'postings', 'issues', 'contributions', 'quarantine'):
            changed = {**self.counts, key: self.counts[key] + 1}
            self.assertFalse(expiry.completed_returns(self.row, changed, self.settled, 2, 3, 1))
        self.assertFalse(expiry.completed_returns(self.row, self.counts, self.settled, 1, 3, 1))
        self.assertFalse(expiry.completed_returns(self.row, self.counts, self.settled, 2, 2, 1))
        self.assertFalse(expiry.completed_returns(self.row, self.counts, self.settled, 2, 3, 0))

    def test_cannot_wait_forever_or_accept_orders_without_their_original_bindings(self):
        self.runner.sql.side_effect = ['0', '']
        with self.assertRaisesRegex(RuntimeError, 'ownership'):
            expiry.observe_returns(self.runner)
        self.runner.sql.side_effect = ['0', '520000001 21 12', '0 1', '']
        with patch.object(expiry.time, 'monotonic', side_effect=[0, 0, 1, 152]):
            with self.assertRaisesRegex(RuntimeError, 'deadline'):
                expiry.observe_returns(self.runner)

    def test_validates_cohort_and_leaves_fully_paid_runs_alone(self):
        for key, value in [('activity', '1 or 2'), ('template', 'invalid'), ('first', 0), ('planned', -1)]:
            with self.assertRaises(RuntimeError):
                expiry.cohort({**self.row, key: value})
        self.row['verified_payments'] = 4
        expiry.observe_returns(self.runner)
        self.runner.sql.assert_not_called()

    def test_plain_cost_expiry_is_scoped_to_cost_experiment_and_checks_zero_coupon_returns(self):
        plain_row = cohort()
        plain_row['cost_case'] = 'plain'
        plain_row['final_counts'].update(wallet=0, issues=0, received=0, settlements=0)
        plain_row['settlement_states'] = dict(
            ledger=dict(locked=0, settled=0, cancelled=0, refunded=0),
            wallet=dict(locked=0, used=0, unused=0, expired=0),
            invalid_links=0,
        )
        counts = dict(plain_row['final_counts'], sold=2, contributions=2)
        with self.assertRaisesRegex(RuntimeError, 'component-wallet-cost'):
            expiry.completed_returns(plain_row, counts, plain_row['settlement_states'], 2, 3, 0)
        self.assertTrue(expiry.completed_returns(
            plain_row, counts, plain_row['settlement_states'], 2, 3, 0, allow_plain=True))
        self.assertFalse(expiry.completed_returns(
            plain_row, dict(counts, wallet=1), plain_row['settlement_states'], 2, 3, 0, allow_plain=True))
        self.runner.data = dict(experiment='component-wallet-p0', stages=[plain_row])
        with self.assertRaisesRegex(RuntimeError, 'component-wallet-cost'):
            expiry.observe_returns(self.runner)
        self.runner.data = dict(experiment='component-wallet-cost', stages=[plain_row], passed=True, measurement_valid=True)
        self.runner.accounting.return_value = counts
        self.runner.settlement_states.return_value = plain_row['settlement_states']
        self.runner.sql.side_effect = ['0', '', '2 3', '']
        expiry.observe_returns(self.runner)
        self.assertTrue(plain_row['unpaid_recovery']['complete'])
        self.assertEqual((2, 3, 0), (plain_row['unpaid_recovery']['returned'],
                                     plain_row['unpaid_recovery']['available'],
                                     plain_row['unpaid_recovery']['unlocked']))
