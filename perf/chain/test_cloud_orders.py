import unittest
from unittest.mock import MagicMock, patch

import cloud_orders as orders


class DirectOrderTest(unittest.TestCase):
    def test_cancellation_requires_applied_credit_and_preserves_paid_identity(self):
        receipts = [[1, '11'], [2, '12'], [3, '13']]
        actual = [['1', '11', '2', '1', '0', 'RELEASED', '0', 'NULL', 'NULL', 'NULL'],
                  ['2', '12', '0', '0', '0', 'CREATED', '1', 'NULL', 'NULL', 'NULL'],
                  ['3', '13', '1', '0', '0', 'CREATED', '1', '1.00', '1.00', 'PAID']]
        self.assertTrue(orders.lifecycle_orders_match(receipts, actual, [2, 0, 1]))
        self.assertFalse(orders.lifecycle_orders_match(receipts, actual, [2, 2, 1]))
        for i, j, value in [(0, 3, '0'), (1, 6, '0'), (2, 1, '99'), (2, 8, '0.00')]:
            broken = [r.copy() for r in actual]
            broken[i][j] = value
            self.assertFalse(orders.lifecycle_orders_match(receipts, broken, [2, 0, 1]))

    def test_hosted_preflight_reaches_isolated_dependencies_before_running(self):
        runner = object.__new__(orders.Orders)
        runner.dependencies = MagicMock(side_effect=RuntimeError('dependency marker'))
        values = dict(GITHUB_EVENT_NAME='workflow_dispatch', MODE='component-orders', SUITE='component-create')
        with patch.dict(orders.os.environ, values), patch.object(orders.lab, 'check_host'), \
                patch.object(orders.lab, 'SECOND_STACK', False), patch.object(orders.lab, 'check_loopback'), \
                patch.object(orders.Path, 'read_text', return_value='32768 60999'):
            with self.assertRaisesRegex(RuntimeError, 'dependency marker'):
                runner.run()

    def test_separates_buy_requests_from_committed_batch_timings(self):
        times = {'order': {}, 'seckill': {}}
        end = {'order': {}, 'seckill': {}}
        for app, key in [('order', 'mall_order_kafka_durable_batch_phase:finish'),
                         ('seckill', orders.profile.FENCE_TIMER + ':purchase:redis_reserve:ok'),
                         ('seckill', orders.profile.FENCE_TIMER + ':recovery:redis_reserve:ok')]:
            times[app][key] = {'count': 1, 'sum': 0.1}
            end[app][key] = {'count': 3, 'sum': 0.11}
        evidence = orders.transaction_phases(times, end)
        self.assertEqual({'redis_reserve:ok'}, set(evidence['seckill']))
        self.assertEqual(5, evidence['order']['finish']['mean_ms'])

    def test_exact_kafka_identity_and_unique_slots(self):
        receipts = [[1, '21', 2, '4', '1:1:1'], [2, '22', 2, '5', '1:2:1']]
        rows = [tuple(map(str, r)) for r in receipts]
        self.assertTrue(orders.matches(rows, receipts[::-1], 1, 2))
        self.assertFalse(orders.matches(rows, receipts, 2, 2))
        self.assertFalse(orders.matches(rows[:1], receipts, 1, 2))
        for pos in [0, 1, 3, 4]:
            duplicate = [rows[0], tuple(rows[0][i] if i == pos else v for i, v in enumerate(rows[1]))]
            self.assertFalse(orders.matches(duplicate, duplicate, 1, 2))

    def test_reconcile_only_known_requests_and_never_credit_a_new_capture(self):
        row = dict(first=1, launched=3, completed=1, recovered=1, calls={'pay': 2}, failures={'timeout': 2})
        uncertain = dict(missing=[2], lostCaptures=[3])
        self.assertEqual(({1}, {1, 3}), orders.payment_bounds(row, uncertain))
        for buyers in (dict(missing=[1], lostCaptures=[1]), dict(missing=[4], lostCaptures=[3])):
            with self.assertRaises(RuntimeError):
                orders.payment_bounds(row, buyers)
        for error in (dict(recovered=0), dict(completed=2), dict(calls={'pay': 3}), dict(failures={'other': 2})):
            with self.assertRaises(RuntimeError):
                orders.payment_bounds(dict(row, **error), uncertain)

    def test_timeout_reconciliation_requires_the_same_paid_orders_through_expiry(self):
        runner = object.__new__(orders.Orders)
        row = dict(activity='12', first=1, planned=4, launched=3, completed=1)
        runner.receipts = {'12': [[i, str(10+i), 0, str(i), f'1:{i}:1'] for i in range(1, 4)]}
        runner.bounds = {'12': ({1}, {1, 3})}
        def verify(states, released=False):
            facts = '\n'.join('\t'.join(map(str, [*rec, state]))
                              for rec, state in zip(runner.receipts['12'], states))
            paid = states.count(1)
            totals = f'4 {paid if released else 3} 3 3 0 {paid} {paid} 0'
            runner.sql = MagicMock(side_effect=[facts, totals])
            return runner.verify(row, True, released)
        self.assertFalse(verify([0, 0, 1]))
        self.assertFalse(verify([1, 1, 0]))
        self.assertTrue(verify([1, 0, 1]))
        self.assertEqual((1, 2), (row['completed'], row['verified_payments']))
        self.assertFalse(verify([1, 2, 2], True))
        self.assertFalse(verify([1, 1, 2], True))
        self.assertTrue(verify([1, 2, 1], True))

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

    def test_port_reuse_wait_rechecks_every_binding_and_propagates_unrelated_errors(self):
        busy = OSError(orders.errno.EADDRINUSE, 'occupied')
        with patch.object(orders.lab, 'check_loopback', side_effect=[None, busy, None, None]) as bind, patch.object(
                orders.lab.time, 'sleep') as pause:
            orders.wait_for_reuse([23182, 23183], (32768, 60999))
            self.assertEqual([args.args[0] for args in bind.call_args_list], [23182, 23183, 23182, 23183])
            pause.assert_called_once_with(1)
        with patch.object(orders.lab, 'check_loopback', side_effect=PermissionError()), patch.object(
                orders.lab.time, 'sleep') as pause:
            with self.assertRaisesRegex(RuntimeError, 'unavailable'):
                orders.wait_for_reuse([23182], (32768, 60999))
            with self.assertRaisesRegex(RuntimeError, 'overlaps'):
                orders.wait_for_reuse([23182], (23180, 60999))
            pause.assert_not_called()

    def test_serial_comparison_reverses_order_without_changing_regular_experiments(self):
        self.assertEqual(orders.fetch_arms('component-poll'), ('default', 'long'))
        self.assertEqual(orders.fetch_arms('component-poll-reverse'), ('long', 'default'))
        self.assertEqual(orders.fetch_arms('component-plain'), (None,))
        self.assertEqual(orders.fetch_arms('component-create'), (None,))
        with self.assertRaises(RuntimeError):
            orders.fetch_arms('component-unknown')
        self.assertEqual(orders.fetch_schedule()[2:4], [(10, 20), (20, 20)])
        self.assertLessEqual(max(r*s for r, s in orders.fetch_schedule()), 19200)

    def test_visibility_reconciles_initial_requests_and_repeated_reads(self):
        raw = '\n'.join(f'mall_seckill_creation_read_total{{outcome="{k}"}} {v}'
                        for k, v in zip(('direct', 'signalled', 'timeout', 'skipped'), (3, 5, 7, 1)))
        raw += '\nmall_seckill_creation_read_extended_percent 100'
        for key in ('selected', 'granted', 'timeout'):
            raw += f'\nmall_seckill_creation_read_extended_{key}_total 1'
        after = orders.visibility_counters(raw)
        start = dict.fromkeys(after, 1)
        row = dict(launched=12, awaited_orders=12, calls=dict(result=16))
        self.assertEqual(orders.visibility_delta(start, after, row),
                         dict(direct=2, signalled=4, timeout=6, skipped=0, without_wait=0, repeat_reads=4))
        pending = row | dict(launched=13, calls=dict(result=16, admission=1))
        self.assertEqual(orders.visibility_delta(start, after, pending)['without_wait'], 1)
        with self.assertRaises(RuntimeError):
            orders.visibility_delta(start, after, row | dict(launched=13))
        with self.assertRaises(RuntimeError):
            orders.visibility_delta(start, after, row | dict(calls=dict(result=11)))
        with self.assertRaises(RuntimeError):
            orders.visibility_counters(raw.splitlines()[0])

    def test_missing_result_before_initial_order_lookup_keeps_the_failure_visible(self):
        before = dict(direct=0, signalled=0, timeout=0, skipped=0)
        with self.assertRaisesRegex(RuntimeError, 'Missing or duplicate'):
            orders.visibility_delta(before, before, dict(launched=1, awaited_orders=0, calls=dict(buy=1)))

    def test_schedule_has_bounded_independent_cohorts(self):
        self.assertLessEqual(max(rate*seconds for rate, seconds in orders.schedule()), 19200)
