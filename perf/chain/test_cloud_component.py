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

    def test_bounded_distinct_orders(self):
        self.assertTrue(all(0 < rate * seconds <= 80000 for rate, seconds in module.PLAN))
        self.assertLessEqual(len(module.PLAN), 11)
