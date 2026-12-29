import unittest

import cloud_orders as orders


class DirectOrderTest(unittest.TestCase):
    def test_exact_kafka_identity_and_unique_slots(self):
        receipts = [[1, '21', 2, '4', '1:1:1'], [2, '22', 2, '5', '1:2:1']]
        rows = [tuple(map(str, r)) for r in receipts]
        self.assertTrue(orders.matches(rows, receipts[::-1], 1, 2))
        self.assertFalse(orders.matches(rows, receipts, 2, 2))
        self.assertFalse(orders.matches(rows[:1], receipts, 1, 2))
        for pos in [0, 1, 3, 4]:
            duplicate = [rows[0], tuple(rows[0][i] if i == pos else v for i, v in enumerate(rows[1]))]
            self.assertFalse(orders.matches(duplicate, duplicate, 1, 2))

    def test_schedule_has_bounded_independent_cohorts(self):
        self.assertLessEqual(max(rate*seconds for rate, seconds in orders.schedule()), 19200)
