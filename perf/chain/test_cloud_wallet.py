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

    def test_immediate_comparison_verifies_remote_reads_and_denies_hidden_queries(self):
        times = dict.fromkeys(('ready', 'quote', 'bind', 'pay', 'buyer'), dict(count=2))
        split = dict(snapshot=dict(times=times, forwarded=2, expedited=1, throttled=0),
                     lookup=dict(times=times, forwarded=0, expedited=0, throttled=0))
        delta = dict(quote_used=1, quote_fallback=3, quote_issued=4, remote_order_reads=3,
                     green_disabled=0, green_quarantined=0, green_failed=0, green_order_validations=0)
        calls = dict(claim=4, buy=4, quote=4, apply=4, pay=4, expedite=1, result=4)
        checkout = dict(per_second=dict(totals=dict(total_calls=25)))
        row = dict(planned=4, calls=calls, path_delta=delta, split=split, interrupted=False, reports=dict(checkout=checkout))
        wallet.check_instant(row)
        self.assertTrue(row['measured_reuse'])
        wallet.check_instant(row | dict(path_delta=delta | dict(remote_order_reads=4, green_order_validations=1)))
        for fields in [dict(path_delta=delta | dict(remote_order_reads=1)),
                       dict(path_delta=delta | dict(remote_order_reads=4)),
                       dict(path_delta=delta | dict(remote_order_reads=3, green_order_validations=1)),
                       dict(path_delta=delta | dict(remote_order_reads=5, green_order_validations=2)),
                       dict(calls=calls | dict(result=3, payment_lookup=1)),
                       dict(path_delta=delta | dict(quote_used=3, quote_fallback=1, remote_order_reads=1))]:
            with self.assertRaises(RuntimeError):
                wallet.check_instant(row | fields)

    def test_instant_ladder_has_short_and_long_windows_without_cohort_overlap(self):
        steps = wallet.wallet_schedule('instant')
        self.assertEqual(steps[:4], [(1, 1), (1, 20), (3, 20), (5, 20)])
        self.assertEqual(len(set(steps)), len(steps))
        self.assertTrue(all(rate * seconds < 100000 for rate, seconds in steps))
        for rate in (200, 500, 1000):
            self.assertIn((rate, 30), steps)
            self.assertIn((rate, 60), steps)

    def test_delivery_and_quote_mixes_have_the_same_size_and_cover_pending_reads(self):
        group = dict(launched=10, snapshots=5, expedited=5, throttled=0, reads=1, ready=dict(count=10), buyer=dict(count=10))
        accounts = dict(wait=group | dict(wait=True), immediate=group | dict(wait=False))
        row = dict(planned=20, launched=20, delivery=accounts, interrupted=False, calls=dict(expedite=10, receipt=2),
                   path_delta=dict(receipt_direct=1, receipt_notified=3, receipt_timeout=6))
        wallet.verify_delivery(row)
        for field in ['launched', 'snapshots', 'expedited', 'reads']:
            other = row | dict(delivery=accounts | dict(wait=accounts['wait'] | {field: 0}))
            with self.assertRaises(RuntimeError):
                wallet.verify_delivery(other)
        with self.assertRaises(RuntimeError):
            wallet.verify_delivery(row | dict(path_delta=dict(receipt_direct=1, receipt_notified=2, receipt_timeout=7)))
