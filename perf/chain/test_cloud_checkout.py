import unittest

from cloud_checkout import broker_settings, busy_pct, flags, match_receipts, value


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
