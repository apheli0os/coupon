import unittest
from unittest.mock import MagicMock, patch

import cloud_orders as orders


class DirectOrderTest(unittest.TestCase):
    def test_hosted_preflight_reaches_isolated_dependencies_before_running(self):
        runner = object.__new__(orders.Orders)
        runner.dependencies = MagicMock(side_effect=RuntimeError('dependency marker'))
        values = dict(GITHUB_EVENT_NAME='workflow_dispatch', MODE='component-orders', SUITE='component-create')
        with patch.dict(orders.os.environ, values), patch.object(orders.lab, 'check_host'), \
                patch.object(orders.lab, 'SECOND_STACK', False), patch.object(orders.lab, 'check_loopback'), \
                patch.object(orders.Path, 'read_text', return_value='32768 60999'):
            with self.assertRaisesRegex(RuntimeError, 'dependency marker'):
                runner.run()

    def test_exact_kafka_identity_and_unique_slots(self):
        receipts = [[1, '21', 2, '4', '1:1:1'], [2, '22', 2, '5', '1:2:1']]
        rows = [tuple(map(str, r)) for r in receipts]
        self.assertTrue(orders.matches(rows, receipts[::-1], 1, 2))
        self.assertFalse(orders.matches(rows, receipts, 2, 2))
        self.assertFalse(orders.matches(rows[:1], receipts, 1, 2))
        for pos in [0, 1, 3, 4]:
            duplicate = [rows[0], tuple(rows[0][i] if i == pos else v for i, v in enumerate(rows[1]))]
            self.assertFalse(orders.matches(duplicate, duplicate, 1, 2))

    def test_exact_sku_closure_across_different_table_collations(self):
        runner = object.__new__(orders.Orders)
        runner.sql = MagicMock(return_value='2 7 10 3 10 1')
        row = dict(activity='11', first=560000000, launched=7, planned=10)
        self.assertTrue(runner.closing(row))
        self.assertEqual(runner.sql.call_args.args[0].count("BINARY "), 3)
        runner.sql.return_value = '2 7 10 2 10 1'
        self.assertFalse(runner.closing(row))
        with self.assertRaises(RuntimeError):
            runner.closing(dict(row, activity='bad'))

    def test_schedule_has_bounded_independent_cohorts(self):
        self.assertLessEqual(max(rate*seconds for rate, seconds in orders.schedule()), 19200)
