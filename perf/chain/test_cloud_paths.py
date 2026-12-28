import os
import unittest
from contextlib import ExitStack
from unittest.mock import patch

import cloud_checkout as lab
import cloud_paths as paths


class PathTests(unittest.TestCase):
    def setUp(self):
        self.stack = self.enterContext(ExitStack())
        self.enterContext(patch.dict(os.environ, GITHUB_SHA='b' * 40, RUNNER_ENVIRONMENT='github-hosted', RUNNER_OS='Linux'))
        self.enterContext(patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True))

    def runner(self, route, experiment='checkout-paths'):
        second = route == 'gateway'
        self.enterContext(patch.object(lab, 'SECOND_STACK', second))
        self.enterContext(patch.object(lab, 'PORTS', lab.listener_ports(second)[0]))
        instance = paths.PathRunner(self.stack, route, experiment)
        instance.jwt = 'test'
        return instance

    def test_first_stack_only_for_direct(self):
        for second, label in [(True, 'direct'), (False, 'gateway'), (False, 'elsewhere')]:
            with patch.object(lab, 'SECOND_STACK', second), self.assertRaises(RuntimeError):
                paths.PathRunner(self.stack, label)

    def test_paths_share_transaction_config_and_double_duration_schedule(self):
        direct = self.runner('direct')
        env = direct.driver_environment()
        self.assertEqual('direct', env['CHECKOUT_ROUTE'])
        self.assertEqual('23180', env['CHECKOUT_GATEWAY_PORT'])
        self.assertEqual({'order', 'coupon', 'seckill'}, set(direct.ports))
        self.assertFalse(direct.data['gateway_observation'])
        self.assertEqual({}, direct.gateway_counters())
        paired = self.runner('gateway')
        self.assertEqual('24180', paired.driver_environment()['CHECKOUT_GATEWAY_PORT'])
        self.assertTrue(paired.data['gateway_observation'])
        self.assertIn('gateway', paired.ports)
        for key in ('mode', 'buckets', 'partitions', 'guarded_capture_percent', 'await_delivery',
                    'await_posting', 'merge_merchant_poll', 'inflight_limit', 'service_limits'):
            self.assertEqual(direct.data[key], paired.data[key])
        schedule = paired.schedule()
        self.assertEqual(schedule, direct.schedule())
        self.assertEqual([30, 60], [s for k, r, s in schedule if k == 'probe' and r == 40])
        self.assertLessEqual(max(r * s for _, r, s in schedule), 60000)

    def test_coupon_wait_rollout_preserves_the_order_path(self):
        for route in ('direct', 'gateway'):
            control = self.runner(route)
            candidate = self.runner(route, 'checkout-grace')
            env = candidate.driver_environment()
            self.assertEqual('true', env['CHECKOUT_COUPON_TRIAL'])
            self.assertEqual('false', env['CHECKOUT_CREATION_PAIR'])
            self.assertEqual('false', env['CHECKOUT_DELIVERY_PAIR'])
            self.assertEqual(control.schedule(), candidate.schedule())
            for service, port in control.ports.items():
                options = control.service_options(service, service, port)
                if service == 'coupon':
                    options.append('--mall.coupon.issue.delivery-grace-percent=50')
                self.assertEqual(options, candidate.service_options(service, service, port))
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'unknown')

    def test_coupon_calls_are_accounted_without_an_order_wait(self):
        group = dict(launched=1, paid=1, lookups=1, retried=1, coupon_ms=dict(count=1), checkout_ms=dict(count=1))
        delta = dict(grace_selected=1, grace_extended=1, grace_delivered=1)
        row = dict(launched=2, planned=2, first=510000001, paid=2, requests=dict(receipt=1), delta=delta,
                   delivery_groups=dict(standard=group, extended=dict(group, lookups=0, retried=0)))
        lab.verify_coupon_groups(row)
        for bad in (dict(delta=dict(delta, grace_selected=0)), dict(requests=dict(receipt=2))):
            with self.assertRaises(RuntimeError):
                lab.verify_coupon_groups(dict(row, **bad))

    def test_delivery_requires_live_consumers_and_both_service_guards(self):
        runner = self.runner('direct')
        runner.apps = dict.fromkeys(runner.ports)
        sale = 'mall_seckill_admission_backlog_healthy 1\nmall_seckill_kafka_durable_protection_healthy 1'
        with patch.object(runner, 'check_apps'), patch.object(lab, 'fetch', return_value=sale) as fetch, patch.object(
                runner, 'delivery', side_effect=[None, {'ready': False}, {'ready': True}, {'ready': True}]):
            self.assertFalse(runner.ready())
            self.assertFalse(runner.ready())
            self.assertTrue(runner.ready())
            fetch.assert_called_with(23182, 'prometheus')
            fetch.return_value = ''
            self.assertFalse(runner.ready())
            runner.apps['gateway'] = object()
            with self.assertRaises(RuntimeError):
                runner.ready()

    def test_missing_lag_is_not_a_zero_sample(self):
        for line in ('unavailable', '-1 0 true false', '0 -1 true false', '0 0 false false'):
            self.assertIsNone(paths.parse_delivery(line))
        self.assertEqual(dict(orders=5, sales=3, ready=False), paths.parse_delivery('5 3 true false'))
        with self.assertRaises(RuntimeError):
            paths.parse_delivery('0 0')

    def test_protected_samples_observe_sales_and_orders(self):
        runner = self.runner('gateway')
        with patch.object(lab, 'fetch') as fetch:
            fetch.return_value = ('mall_gateway_adaptive_kafka_lag 4\n'
                                  'mall_gateway_delivery_ready{group="order-kafka-durable-v1-group"} 1\n'
                                  'mall_gateway_delivery_ready{group="seckill-sold-counter-group"} 0\n'
                                  'mall_gateway_delivery_lag{group="seckill-sold-counter-group"} 1\n'
                                  'mall_gateway_delivery_covered{group="order-kafka-durable-v1-group"} 1\n'
                                  'mall_gateway_delivery_covered{group="seckill-sold-counter-group"} 1')
            self.assertEqual((4, dict(ready=False, orders=4, sales=1, covered=True)), runner.delivery_sample())
            fetch.return_value = 'mall_gateway_adaptive_kafka_lag 0'
            with self.assertRaises(RuntimeError):
                runner.delivery_sample()

    @staticmethod
    def canary():
        ready = dict(orders=0, sales=0, covered=True, ready=True)
        return dict(kind='single', first=510000000, planned=1, paid=1, status='completed', audit_passed=True,
                    template_closed=True, failures={}, late=0, dropped=0, missed_lag_samples=0,
                    delivery_overdue_samples=1, admission_samples=[dict(ready, orders=1, ready=False)] + [ready] * 3)

    def test_only_one_fully_drained_cold_sample_can_trigger_recheck(self):
        row = self.canary()
        self.assertTrue(paths.cold_canary_recovered(row))
        for change in (dict(kind='probe'), dict(kind='warmup'), dict(paid=0), dict(missed_lag_samples=1),
                       dict(audit_passed=False), dict(delivery_overdue_samples=2), dict(failures={'timeout': 1}),
                       dict(late=1), dict(dropped=1), dict(template_closed=False)):
            self.assertFalse(paths.cold_canary_recovered(dict(row, **change)))
        for index, change in [(0, dict(covered=False)), (0, dict(orders=2)), (2, dict(sales=1)), (3, dict(ready=False))]:
            row = self.canary()
            row['admission_samples'][index] = dict(row['admission_samples'][index], **change)
            self.assertFalse(paths.cold_canary_recovered(row))

    def test_recheck_requires_closed_payment_and_cannot_loop(self):
        runner = self.runner('direct')
        first = self.canary()
        first.update(verified_payments=1, recovery=dict(confirmed=1, reads=2, replay=True))
        second = dict(self.canary(), first=540000000)
        with patch.object(runner, 'measure_stage', side_effect=[first, second]) as measure, patch.object(
                runner, 'closed', return_value=True) as closed, patch.object(runner, 'settle') as settle, patch.object(
                runner, 'save'):
            self.assertIs(second, runner.measure(0, 'single', 1, 1))
            closed.assert_called_once_with(first)
            settle.assert_called_once_with('recovered canary')
            self.assertTrue(first['expiry_confirmed'])
            self.assertFalse(runner.data['cold_recheck']['passed'])
            self.assertEqual(2, measure.call_count)
            measure.assert_called_with(len(runner.schedule()), 'single', 1, 1)
        with patch.object(runner, 'measure_stage', return_value=first) as measure, patch.object(
                runner, 'closed', return_value=True), patch.object(runner, 'save'):
            first['verified_payments'] = 0
            with self.assertRaisesRegex(RuntimeError, 'payment replay'):
                runner.measure(0, 'single', 1, 1)
            measure.assert_called_once()

    def test_limits_must_be_unambiguous(self):
        self.assertEqual({'qps': 0, 'concurrency': 128},
                         paths.local_rule('c_concurrency 128\nc_qps 0', 'c', 'qps'))
        for payload in ('', 'c_concurrency 1', 'c_concurrency 0\nc_qps 0', 'c_concurrency 1\nc_qps 100'):
            with self.assertRaises(RuntimeError):
                paths.local_rule(payload, 'c', 'qps')
