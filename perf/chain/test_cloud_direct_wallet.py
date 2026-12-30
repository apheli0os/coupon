import unittest
from contextlib import ExitStack
from unittest.mock import patch

import cloud_direct_wallet as trial


def frame(rate=10, seconds=30):
    n = rate * seconds
    samples = [[800000000 + i, i * 1000 / rate, i * 1000 / rate + 10, str(1001 + i)] for i in range(n)]
    row = dict(kind='warmup', rate=rate, seconds=seconds, planned=n, audited=True, wallet_rows=n)
    driver = dict(samples=samples, client_limit=1536, peak=5, port=trial.lab.PORTS['coupon'], quota_headers=0,
                  pending=0, polls=0, http_calls=n, delay_ms=0, failures={}, stop='', stop_at=None, client_cpu_cores=.3,
                  http_bins=[rate] * seconds, post_bins=[rate] * seconds, poll_bins=[0] * seconds,
                  writes=dict(pacing='tick', observed=n, early=0, past_end=0, max_delay_us=22, end_margin_us=52))
    return row, driver


class DirectWalletTest(unittest.TestCase):
    def test_observed_receipt_clock_counts_polls_without_inflating_credits(self):
        row, driver = frame()
        driver.update(pending=2, polls=3, http_calls=303)
        driver['http_bins'][7] += 3
        driver['poll_bins'][7] += 3
        observed = trial.summarize(row, driver, 800000000)
        self.assertEqual(300, len(observed))
        self.assertEqual(1001, observed[800000000])
        self.assertEqual(10, row['delivered_tps'])
        self.assertEqual(10.125, row['http_qps'])
        self.assertEqual(300, row['scheduled_within_500ms'])
        self.assertTrue(trial.qualified(row))
        with patch.dict(row, scheduled_within_500ms=296):
            self.assertFalse(trial.qualified(row))
        with patch.dict(row, within_500ms=296):
            self.assertFalse(trial.qualified(row))
        with patch.dict(row, drain_ms=1001):
            self.assertFalse(trial.qualified(row))

    def test_aborted_driver_never_claims_stable_tps(self):
        row, driver = frame()
        driver['samples'] = driver['samples'][:100]
        driver['writes']['observed'] = 100
        driver.update(http_calls=100, http_bins=[10] * 10 + [0] * 20, post_bins=[10] * 10 + [0] * 20, stop='scheduler')
        trial.summarize(row, driver, 800000000)
        self.assertIsNone(row['http_qps'])
        self.assertIsNone(row['delivered_tps'])
        self.assertFalse(trial.qualified(row))

    def test_growth_blocks_even_when_everyone_receives_a_coupon(self):
        row, driver = frame()
        for i in [99, 109, 119]:
            driver['samples'][i][2] = 29300 + i
        trial.summarize(row, driver, 800000000)
        self.assertEqual(3, row['net_backlog'])
        self.assertEqual(3, row['longest_growth'])
        self.assertTrue(row['sustained_growth'])
        self.assertFalse(trial.qualified(row))

    def test_identity_and_window_tampering_are_rejected(self):
        row, driver = frame()
        for key, value in [('quota_headers', 1), ('client_limit', 100), ('peak', 1537), ('polls', 1),
                           ('http_calls', 400), ('post_bins', driver['post_bins'][1:])]:
            with patch.dict(driver, {key: value}), self.assertRaises(RuntimeError):
                trial.summarize(row, driver, 800000000)
        driver['samples'][1][3] = driver['samples'][0][3]
        with self.assertRaisesRegex(RuntimeError, 'Duplicate'):
            trial.summarize(row, driver, 800000000)
        for token in (None, '-9', '1.1', str(2**63), '0'):
            with self.assertRaises(RuntimeError):
                trial.identity(token)

    def test_no_ledger_or_redis_debit_permitted_for_direct_delivery(self):
        for direct in (True, False):
            expected = {10: 100, 11: 101}
            db = [7, 2, 0 if direct else 2, 2]
            redis = ['7', '0', '0'] if direct else ['5', '2', '0']
            trial.verify_accounts(direct, 7, expected, expected, db, [], redis)
            for bad in ({11: 100, 10: 101}, {10: 100, 11: 100}, {10: 100}):
                with self.assertRaises(RuntimeError):
                    trial.verify_accounts(direct, 7, expected, bad, db, [], redis)
            with self.assertRaises(RuntimeError):
                trial.verify_accounts(not direct, 7, expected, expected, db, [], redis)
            with self.assertRaises(RuntimeError):
                trial.verify_accounts(direct, 7, expected, expected, db, [], redis[:2] + ['1'])

    @patch.dict(trial.os.environ, GITHUB_SHA='a' * 40, GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1',
                RUNNER_OS='Linux', RUNNER_ENVIRONMENT='github-hosted', GITHUB_ACTIONS='true')
    @patch.object(trial.os, 'sched_getaffinity', create=True, return_value={0, 1, 2, 3})
    @patch.object(trial.Path, 'read_bytes', return_value=b'ephemeral-test-boot')
    def test_arm_configuration_only_overrides_isolated_direct_profile(self, boot, affinity):
        matches = []
        for arm in trial.ARMS:
            with ExitStack() as stack:
                runner = trial.WalletTrial(stack, arm)
                options = runner.service_options('coupon', 'coupon', trial.lab.PORTS['coupon'])
                active = '--spring.profiles.active=dev' + (',direct-wallet-trial' if arm == 'direct' else '')
                self.assertEqual([active], [arg for arg in options if arg.startswith('--spring.profiles.active=')])
                self.assertTrue(runner.data['await_delivery'])
                self.assertEqual(128, runner.servlet_limit)
                self.assertEqual(1, runner.data['buckets'])
                self.assertIn('--mall.coupon.issue.batch-wake-size=8', options)
                self.assertIn('--mall.coupon.reconcile-initial-delay-ms=3600000', options)
                self.assertIn('--mall.coupon.issue.fetch-min-bytes=32768', options)
                self.assertNotIn('ephemeral-test-boot', runner.data['single_host'])
                matches.append([arg for arg in options if not arg.startswith('--spring.profiles.active=')])
        self.assertEqual(*matches)

