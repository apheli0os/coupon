import unittest

import cloud_component as module


class CaptureTest(unittest.TestCase):
    def test_lost_response_not_counted_as_user_success(self):
        row = dict(planned=10, launched=9, captured=8, failures=dict(timeout=1))
        self.assertEqual(module.verify_totals(row, [10, 9, 9, 1], 9), 1)
        self.assertEqual(module.verify_totals(row, [10, 8, 8, 2], 8), 0)
        for totals, matched in [([10, 9, 8, 1], 8), ([10, 9, 9, 1], 8), ([10, 10, 10, 0], 10),
                                ([10, 9, 9, 2], 9), ([10, 7, 7, 3], 7)]:
            with self.assertRaises(RuntimeError):
                module.verify_totals(row, totals, matched)

    def test_increasing_merchant_debt_blocks_next_rate(self):
        growing = [[n, 100 * n, 60 * n] for n in range(1, 10)]
        self.assertTrue(module.posting_pressure(growing, 1000)['overloaded'])
        self.assertIsNone(module.posting_pressure([], 100)['overloaded'])
        spike = [[i, 100*i, 100*i - (80 if i == 5 else 0)] for i in range(1, 10)]
        self.assertTrue(module.posting_pressure(spike, 1000)['overloaded'])
        self.assertFalse(module.posting_pressure([[n, 100*n, 100*n - 10] for n in range(1, 10)], 1000)['overloaded'])
        with self.assertRaises(RuntimeError):
            module.posting_pressure([[1, 10, 11]], 12)

    def test_bounded_distinct_orders(self):
        self.assertTrue(all(0 < rate * seconds <= 80000 for rate, seconds in module.PLAN))
        self.assertLessEqual(len(module.PLAN), 11)
