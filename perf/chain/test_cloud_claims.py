import unittest
from unittest.mock import Mock

import cloud_claims as claims


class ClaimTest(unittest.TestCase):
    def setUp(self):
        self.driver = dict(epoch=100000, samples=[[1, 5000, 5010, '9'], [2, 28900, 28910, '8']], failures={}, stop='')
        self.entries = [[1, 9, 105004, 105040], [2, 8, 128905, 130100]]
        self.row = dict(planned=2, launched=2, seconds=30, audited=True, stop='', failures={})

    def test_window_and_confirmation_differ(self):
        self.assertTrue(claims.reconcile(1, self.row, self.driver, self.entries))
        self.assertEqual(self.row['window_accepts'], 2)
        self.assertEqual(self.row['window_deliveries'], 1)
        self.assertEqual(self.row['send_to_confirm_ms']['p99'], 1200)
        self.assertEqual(self.row['register_to_confirm_ms']['p99'], 1195)
        self.assertEqual(self.row['tail_ms'], 100)
        self.assertFalse(claims.qualified(self.row))

    def test_issued_without_reply_cannot_qualify(self):
        self.driver['samples'][1][3] = None
        self.driver.update(failures={'timeout': 1}, stop='request_failed')
        self.assertTrue(claims.reconcile(1, self.row, self.driver, self.entries))
        self.assertEqual(self.row['unacknowledged'], 1)
        self.assertNotIn('accepted_tps', self.row)
        self.assertFalse(claims.qualified(self.row))

    def test_mismatched_identity_fails(self):
        for invalid in (self.entries[:1], self.entries * 2, [self.entries[0], [2, 4, 2, 3]],
                        [self.entries[0], [2, 8, 128910, 128905]]):
            self.assertFalse(claims.reconcile(1, self.row, self.driver, invalid))

    def test_quota_and_owner_check(self):
        good = [[0, 2, 1, 1], [1, 1, 1, 1]]
        self.assertTrue(claims.buckets_match(2, 3, self.entries, good))
        self.assertFalse(claims.buckets_match(2, 2, self.entries, good))
        self.assertFalse(claims.buckets_match(2, 3, self.entries, [[0, 2, 2, 2], [1, 1, 0, 0]]))

    def test_redis_and_sql_totals_are_both_required(self):
        runner = object.__new__(claims.ClaimRunner)
        runner.lanes = 1
        runner.redis = 'isolated'
        sql = ['1 9 105004 105040\n2 8 128905 128999', '2 2 2 2', '']
        with unittest.mock.patch.object(claims.lab, 'execute', side_effect=['0\n2\n0', '0\n2\n1']):
            runner.sql = Mock(side_effect=sql * 2)
            self.assertTrue(runner.audit_claims(self.row, 1, self.driver, 100))
            self.assertTrue(claims.qualified(self.row))
            self.assertFalse(runner.audit_claims(self.row, 1, self.driver, 100))

    def test_repeat_descends_after_missing_the_latency_budget(self):
        seen = []

        def run(kind, rate, seconds):
            seen.append((kind, rate, seconds))
            return rate <= (50 if kind == 'probe' else 25)

        self.assertEqual(25, claims.confirm_capacity(run, lambda _: None))
        self.assertEqual([('probe', 100, 30), ('repeat', 50, 60), ('repeat', 25, 60)], seen[-3:])
        self.assertIsNone(claims.confirm_capacity(lambda *_: False, lambda _: None))

    def test_issuance_consumer_assignment_ignores_other_groups(self):
        group = 'coupon-issue-v2-group'
        report = 'kafka_consumer_coordinator_assigned_partitions{client_id="consumer-%s-%s"} %s'
        payload = '\n'.join(report % record for record in [(group, 1, 4), (group, 2, 4), ('other', 3, 8)])
        self.assertEqual([4, 4], claims.lab.assignments(payload, group))
        self.assertEqual([8], claims.lab.assignments(report % (group, 7, 8), group))

    def test_single_switch_and_runtime_metrics(self):
        flags = claims.read_flags(1, True)
        self.assertEqual({'batch_quota_read': 1, 'optimistic_confirm': 0}, flags)
        self.assertEqual({'batch_quota_read': 0, 'optimistic_confirm': 1}, claims.read_flags(8, True))
        report = ('mall_coupon_issue_batch_quota_read 1\nmall_coupon_issue_optimistic_confirm 0\n'
                  'mall_checkout_optimization_hits_total{path="batch_quota_read"} 17\n'
                  'mall_checkout_optimization_hits_total{path="optimistic_confirm"} 0')
        self.assertEqual(17, claims.read_counters(report, flags)['hits_batch_quota_read'])
        with self.assertRaises(RuntimeError):
            claims.read_counters(report, claims.read_flags(1, False))
        with self.assertRaises(RuntimeError):
            claims.read_counters(report.split('mall_checkout')[0], flags)

    def test_control_does_not_enable_a_second_factor(self):
        claims.validate_arm(2, False, 0, False)
        claims.validate_arm(2, False, 24, True)
        for invalid in [(2, True, 24, True), (1, False, 24, True), (2, False, 24, False), (2, False, 0, True)]:
            with self.assertRaises(RuntimeError):
                claims.validate_arm(*invalid)

    def test_linger_requires_both_runtime_setting_and_counter(self):
        report = ('mall_coupon_issue_batch_linger_ms 24\n'
                  'mall_coupon_issue_wait_seconds_count{phase="admission_linger"} 17\n'
                  'mall_coupon_issue_wait_seconds_count{phase="admission_gate"} 50')
        self.assertEqual(17, claims.linger_observation(report, 24))
        for payload in (report.replace(' 24', ' 0'), report.replace('admission_linger', 'other'), report.replace('17', '17.2')):
            with self.assertRaises(RuntimeError):
                claims.linger_observation(payload, 24)

    def test_one_thousand_requires_both_complete_windows(self):
        steps = []

        def drive(kind, rate, seconds):
            steps.append((kind, rate, seconds))
            return rate <= 1000

        self.assertEqual(1000, claims.confirm_capacity(drive, lambda _: None))
        self.assertIn(('probe', 1000, 30), steps)
        self.assertEqual(('repeat', 1000, 60), steps[-1])

    def test_wake_reasons_account_for_all_waits(self):
        counters = dict(linger_target=7, linger_deadline=8, linger_interrupted=1, admission_linger=16)
        claims.verify_wakes(counters)
        for bad in (dict(linger_target=None), dict(linger_deadline=-1), dict(admission_linger=15)):
            with self.assertRaises(RuntimeError):
                claims.verify_wakes(counters | bad)
