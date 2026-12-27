import unittest
from unittest.mock import Mock

import cloud_claims as claims
import cloud_issuer_threads as driver


class ThreadComparisonTest(unittest.TestCase):
    def test_overlap_only_counts_full_batches_with_evidence(self):
        payload = ('mall_coupon_issue_ahead_enabled 1\n'
                   'mall_coupon_issue_ahead_total{outcome="started"} 128\n'
                   'mall_coupon_issue_ahead_total{outcome="used"} 64\n'
                   'mall_coupon_issue_ahead_total{outcome="skipped"} 0\n'
                   'mall_coupon_issue_ahead_total{outcome="unavailable"} 0')
        self.assertEqual({}, driver.ahead_counters('', 'inline'))
        with self.assertRaises(RuntimeError):
            driver.ahead_counters(payload, 'inline')
        with self.assertRaises(RuntimeError):
            driver.ahead_counters('', 'ahead')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 256, preflight='separate', ahead='ahead')
        delta = dict(driver.ahead_counters(payload, 'ahead'), preflight_fresh=87)
        timers = {'mall_coupon_issue_wait:admission_ahead': dict(count=1)}
        driver.verify_ahead(dict(delta=delta, timers=timers))
        for key, bad in [('ahead_started', 0), ('ahead_used', 65), ('ahead_unavailable', 1), ('preflight_fresh', 63)]:
            with self.assertRaises(RuntimeError):
                driver.verify_ahead(dict(delta={**delta, key: bad}, timers=timers))
        with self.assertRaises(RuntimeError):
            driver.verify_ahead(dict(delta=delta, timers={}))

    def test_preflight_proves_first_time_coverage_without_silent_fallback(self):
        payload = ('mall_coupon_issue_preflight_enabled 1.0\n'
                   'mall_coupon_reconcile_page_size 1024.0\n'
                   'mall_coupon_issue_preflight_requests_total{outcome="fresh"} 99\n'
                   'mall_coupon_issue_preflight_requests_total{outcome="history"} 0\n'
                   'mall_coupon_issue_preflight_requests_total{outcome="failed"} 0')
        observed = driver.preflight_counters(payload, 'combined')
        delta = dict(observed, admission_sum=100, admission_count=4, ledger_lookups=0)
        timers = {'mall_coupon_issue_wait:admission_prelock': dict(count=3, mean_ms=1)}
        driver.verify_preflight(dict(delta=delta, timers=timers), 'combined')
        with self.assertRaises(RuntimeError):
            driver.verify_preflight(dict(delta=delta, timers={}), 'combined')
        for field, invalid in [('preflight_failed', 1), ('preflight_history', 1), ('ledger_lookups', 1),
                               ('preflight_fresh', 0), ('preflight_fresh', 101)]:
            with self.assertRaises(RuntimeError):
                driver.verify_preflight(dict(delta={**delta, field: invalid}, timers=timers), 'combined')
        with self.assertRaises(RuntimeError):
            driver.verify_preflight(dict(delta=delta, timers=timers), 'separate')
        with self.assertRaises(RuntimeError):
            driver.preflight_counters(payload, 'separate')
        for invalid in (payload.splitlines()[0], payload.replace('1024', '256'), payload.replace('99', '-1')):
            with self.assertRaises(RuntimeError):
                driver.preflight_counters(invalid, 'combined')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 256, 'reuse', 'combined')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 512, preflight='separate')

    def test_observed_snapshot_source_and_recovery_are_distinct(self):
        payload = ('mall_coupon_issue_reuse_verified 1.0\n'
                   'mall_coupon_issue_wallet_snapshot_total{source="verified"} 300\n'
                   'mall_coupon_issue_wallet_snapshot_total{source="decoded"} 0')
        observed = driver.snapshot_counters(payload, 'reuse')
        delta = dict(observed, retry=0, dispatch_failed=0)
        row = dict(delta=delta, delivered=300, stop='')
        driver.verify_source(row, 'reuse')
        with self.assertRaises(RuntimeError):
            driver.verify_source(row, 'decode')
        with self.assertRaises(RuntimeError):
            driver.snapshot_counters(payload, 'decode')
        with self.assertRaises(RuntimeError):
            driver.snapshot_counters(payload.splitlines()[0], 'reuse')
        delta.update(snapshot_decoded=1, snapshot_verified=299)
        with self.assertRaises(RuntimeError):
            driver.verify_source(row, 'reuse')
        delta['retry'] = 1
        driver.verify_source(row, 'reuse')
        delta.update(snapshot_decoded=300, snapshot_verified=0, retry=0)
        driver.verify_source(row, 'decode')
        with self.assertRaises(RuntimeError):
            driver.verify_source(row, 'reuse')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 1536, 'reuse')


    def test_observation_is_scoped_to_the_driver_window_and_not_cumulative(self):
        path = Mock()
        path.read_text.return_value = "VmRSS: 3072 kB\nName: java\nThreads: 42\n"
        sample = driver.read_process(path)
        stop = Mock()
        stop.wait.side_effect = [False, True]
        self.assertEqual(sample, driver.observe(stop, path)[0][1])
        outside = dict(threads=2000, rss_kib=1000000)
        records = [(99, outside), (100, sample), (109, dict(threads=12, rss_kib=4096)), (110, outside)]
        self.assertEqual(dict(samples=2, peak_threads=42, peak_rss_mib=4), driver.summarize(records, 100, 110))
        self.assertEqual(dict(samples=0), driver.summarize(records, 101, 103))
        for text in ('VmRSS: 3 kB', 'Threads: 4', 'Threads: 4\nVmRSS: 123 MB'):
            path.read_text.return_value = text
            with self.assertRaises(RuntimeError):
                driver.read_process(path)

    def test_actual_servlet_budget_is_verified_separately_from_clients_and_admission(self):
        cap = claims.UNREACHABLE_LIMIT
        for width in driver.THREAD_LIMITS:
            payload = (f'mall_coupon_claim_local_concurrency {cap}\nmall_coupon_issue_admission_capacity {cap}\n'
                       f'mall_coupon_issue_admission_active 0\nmall_coupon_issue_admission_peak 123\n'
                       f'tomcat_threads_config_max_threads{{name="http-nio"}} {width}')
            observed = claims.admission_snapshot(payload, cap, width)
            self.assertEqual(width, observed['threads'])
            with self.assertRaises(RuntimeError):
                claims.admission_snapshot(payload, cap, width + 1)
            with self.assertRaises(RuntimeError):
                claims.admission_snapshot(payload, width, width)
        self.assertEqual(1536, claims.WIDE_CLIENT)
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 4096)

    def test_schedule_delay_includes_time_before_actual_launch_and_treats_the_boundary_as_inclusive(self):
        rows = [(101, 55, 10100, 10502), (100, 56, 10200, 10500)]
        stats = claims.schedule_evidence(100, 1000, rows, 10000)
        self.assertEqual(1, stats['scheduled_within_500ms'])
        self.assertEqual(501, stats['scheduled_to_confirm_ms']['p99'])
        self.assertEqual(500, stats['scheduled_to_confirm_ms']['p50'])
