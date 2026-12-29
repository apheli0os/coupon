import unittest

import cloud_wallet as wallet


class WalletTest(unittest.TestCase):
    def test_same_snapshot_excludes_posting_before_charge(self):
        self.assertEqual(wallet.sample_summary([[1, 8, 5, 4], [2, 10, 10, 10]]),
                         dict(pending_post_peak=3, pending_use_peak=1, pending_end=0))
        for invalid in [[[1, 5, 6, 1]], [[1, 5, 4, 5]], [[1, 5, 4, 2], [2, 6, 6, 1]]]:
            with self.assertRaises(RuntimeError):
                wallet.sample_summary(invalid)

    def test_only_individual_steps_may_claim_single_request(self):
        totals = dict(total_paid=1, final_inflight=0, total_calls=1)
        report = dict(first=1, planned=1, launched=1, completed=1, failures={}, late=0, dropped=0,
                      per_second=dict(totals=totals))
        row = dict(scope='stages', first=1, planned=1, reports=dict.fromkeys(wallet.PLANS['stages'], report))
        wallet.verify_steps(row, 'stages')
        totals['total_calls'] = 2
        with self.assertRaises(RuntimeError):
            wallet.verify_steps(row, 'stages')
