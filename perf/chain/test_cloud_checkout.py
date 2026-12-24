import unittest

from cloud_checkout import broker_settings, busy_pct, compilation_flags, eligible, flags, match_receipts, reconcile_postings, stage_summary, value


class CloudCheckoutTest(unittest.TestCase):
    def test_reject_duplicate_offset_wrong_buyer_and_partition_skew(self):
        receipts = [(i, i + 100, i + 900, (i + 3) % 8, 0, '1:1:1') for i in range(8)]
        def valid(rows):
            return match_receipts([tuple(map(str, row)) for row in rows], rows, 8, 0, 8)
        self.assertTrue(valid(receipts))
        self.assertFalse(valid(receipts[:-1] + [receipts[0]]))
        self.assertFalse(valid(receipts[:-1] + [(7, 107, 907, 3, 0, '1:1:1')]))
        self.assertFalse(valid(receipts[:-1] + [(8, 107, 907, 2, 0, '1:1:1')]))

    def test_replication_and_peer_ownership(self):
        env = broker_settings('bench', 2, 'cluster')
        self.assertEqual('3', env['KAFKA_DEFAULT_REPLICATION_FACTOR'])
        self.assertEqual('2', env['KAFKA_MIN_INSYNC_REPLICAS'])
        for service in ('seckill', 'order'):
            self.assertIn('--mall.seckill.kafka-durable.activity-partitions=8', flags(service, 8))
            self.assertIn('--spring.kafka.producer.acks=all', flags(service, 8))
        self.assertIn('--mall.coupon.issue.bucket-count=8', flags('coupon', 8))

    def test_cpu_excludes_idle_and_io_wait(self):
        self.assertEqual({'cpu': 30.0}, busy_pct({'cpu': [0] * 8}, {'cpu': [20, 0, 10, 50, 20, 0, 0, 0]}))
        self.assertIsNone(value('lag NaN', 'lag'))

    def test_metrics_match_names_and_tags(self):
        data = 'lag_other 99\nlag{group="old"} 44\nlag{group="new"} 2.0\n'
        self.assertEqual(2, value(data, 'lag', 'group="new"'))
        self.assertIsNone(value(data, 'lag', 'group="absent"'))

    def test_late_posting_does_not_raise_client_tps_or_pass_a_failed_stage(self):
        row = dict(paid=1, captured=1, first=1, planned=2, kind='probe', status='incomplete',
                   final_counts=dict(charges=2, postings=2, orders=2))
        first = ('1', '11', '21', '0', '1', '1:1:1')
        other = ('2', '12', '22', '0', '2', '1:2:1')
        self.assertTrue(reconcile_postings(row, [first, other], [first]))
        self.assertEqual(1, row['posted_without_client_confirmation'])
        self.assertEqual(1, row['paid'])
        self.assertFalse(eligible(row))
        self.assertFalse(reconcile_postings(row, [first, other], [other, first]))
        self.assertFalse(reconcile_postings(row, [first, first], [first]))
        self.assertFalse(reconcile_postings(row, [first], [first]))
        row['final_counts']['charges'] = 3
        self.assertFalse(reconcile_postings(row, [first, other], [first]))

    def test_summary_separates_client_completion_from_final_posting_and_requires_expiry(self):
        row = dict(kind='probe', status='completed', paid=199, planned=200, launched=200, late=0, dropped=0,
                   rate=10, lag_peak=3, verified_payments=200, posted_without_client_confirmation=1,
                   steady=dict(eligible=True, effective_inflight=11.5), template_closed=True,
                   audit_passed=True, missed_lag_samples=0, expiry_confirmed=True)
        self.assertFalse(stage_summary(row)['accepted'])
        self.assertEqual(199, stage_summary(row)['paid'])
        self.assertEqual(200, stage_summary(row)['posted'])
        row.update(paid=200, posted_without_client_confirmation=0, expiry_confirmed=False)
        self.assertFalse(stage_summary(row)['accepted'])
        row['expiry_confirmed'] = True
        self.assertTrue(stage_summary(row)['accepted'])
        row.pop('steady')
        self.assertFalse(stage_summary(row)['accepted'])

    def test_smoke_compiler_settings_are_excluded_from_the_capacity_profile(self):
        self.assertEqual([], compilation_flags('capacity'))
        self.assertEqual(['-XX:TieredStopAtLevel=1', '-XX:CICompilerCount=1'], compilation_flags('smoke'))
        with self.assertRaises(RuntimeError):
            compilation_flags('other')
