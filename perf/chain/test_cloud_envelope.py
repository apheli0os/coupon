import unittest

import cloud_envelope as envelope


class EnvelopeTest(unittest.TestCase):
    def setUp(self):
        self.row = dict(seconds=30, rate=100, planned=3000, launched=3000, accepted=3000, delivered=3000,
                        audited=True, failures={}, stop='', peak=50, client_limit=1536, delay_ms=3, tail_ms=40,
                        within_500ms=2969, scheduled_within_500ms=2971, window_calls=2400, window_deliveries=2400,
                        timeline=[dict(second=i, sent=100, credited=100) for i in range(30)])

    def test_missed_latency_does_not_manufacture_success_or_stop_a_healthy_flow(self):
        self.assertTrue(envelope.classify(self.row))
        self.assertFalse(self.row['half_second'])
        self.row['within_500ms'] = 2970
        self.assertTrue(envelope.classify(self.row))
        self.assertTrue(self.row['half_second'])

    def test_stop_on_debt_driver_pressure_or_unbalanced_ledger(self):
        for fields in [dict(audited=False), dict(stop='inflight'), dict(peak=1536), dict(delay_ms=101),
                       dict(failures={'timeout': 1}), dict(accepted=2999), dict(tail_ms=1001)]:
            self.assertFalse(envelope.classify(self.row | fields))
        for i in [10, 11, 12]:
            self.row['timeline'][i]['credited'] -= 1
        self.row['window_deliveries'] -= 3
        self.row['timeline'][29]['credited'] += 3
        self.assertFalse(envelope.classify(self.row))

    def test_http_replies_can_cross_window_boundaries(self):
        self.row['window_calls'] -= 5
        self.assertTrue(envelope.classify(self.row))
        self.assertEqual(self.row['middle_sent'], 2400)

    def test_pool_evidence_reconciles_unused_and_new_connections(self):
        pool = dict(requested=256, used=151, unused=100, expired=5, cold=49, reused=800, free=195, setup_ms=65)
        writes = dict(pool=pool, observed=1000, connections=dict(fresh=dict(count=200), reused=dict(count=800)))
        envelope.validate_pool(dict(writes=writes), 256)
        for change in [dict(requested=0), dict(expired=0), dict(used=-1), dict(reused=799), dict(cold=50)]:
            with self.assertRaises(RuntimeError):
                envelope.validate_pool(dict(writes=writes | dict(pool=pool | change)), 256)

    def test_invalid_time_buckets(self):
        self.row['timeline'][10]['second'] = 9
        with self.assertRaises(RuntimeError):
            envelope.classify(self.row)
