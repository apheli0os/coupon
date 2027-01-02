import os
import sqlite3
import tempfile
import unittest
from contextlib import ExitStack, closing
from pathlib import Path
from unittest.mock import patch

import cloud_checkout as lab
import cloud_paths as paths


class PathTests(unittest.TestCase):
    def setUp(self):
        self.stack = self.enterContext(ExitStack())
        self.enterContext(patch.dict(os.environ, GITHUB_SHA='b' * 40, RUNNER_ENVIRONMENT='github-hosted', RUNNER_OS='Linux'))
        self.enterContext(patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True))

    def runner(self, route, experiment='checkout-paths', second=None):
        if second is None:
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

    def test_priority_uses_the_gateway_for_both_stacks(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-intake')
        for second, mode in ((False, 'shadow'), (True, 'enforce')):
            runner = self.runner('gateway', 'checkout-intake', second)
            self.assertIn('gateway', runner.ports)
            self.assertTrue(runner.data['coupon_trial'] and runner.data['gateway_observation'])
            self.assertEqual((1, 1), (runner.lanes, runner.data['buckets']))
            self.assertEqual(mode, runner.data['payment_priority'])
            self.assertEqual('gateway', runner.driver_environment()['CHECKOUT_ROUTE'])
            self.assertEqual(lab.gateway_flags('target') + ['--mall.gateway.payment-priority.mode=' + mode],
                             lab.gateway_flags(runner.gateway_mode))

    def test_crossed_readiness_requires_protected_route_and_both_signals(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-ready')
        with self.assertRaises(RuntimeError):
            self.runner('gateway', 'checkout-ready', False)
        arm = self.runner('gateway', 'checkout-ready')
        env = arm.driver_environment()
        self.assertEqual('true', env['CHECKOUT_CREATION_PAIR'])
        self.assertEqual('true', env['CHECKOUT_COUPON_TRIAL'])
        self.assertEqual('false', env['CHECKOUT_DELIVERY_PAIR'])
        self.assertEqual('gateway', env['CHECKOUT_ROUTE'])
        self.assertEqual('off', arm.data['payment_priority'])

    def test_readiness_requires_all_four_joint_assignments(self):
        counts = dict(count=100)
        cells = {a + '_' + b: dict(launched=100, paid=100, reads=100, waited=100 if b == 'signal' else 0,
                                   lookups=20, order_ms=counts, ready_ms=counts, checkout_ms=counts,
                                   coupon_ms=counts, stages_ms=dict(samples=100))
                 for a in ('standard', 'extended') for b in ('poll', 'signal')}
        row = dict(first=510000000, planned=400, launched=400, paid=400, kind='probe',
                   readiness_groups=cells, creation_wait_reads=200,
                   delivery_groups={k: dict(launched=200, paid=200, lookups=40) for k in ('standard', 'extended')},
                   creation_groups={k: dict(launched=200, paid=200, reads=200, waited=w)
                                    for k, w in [('poll', 0), ('signal', 200)]})
        lab.verify_readiness_groups(row)
        for change in (dict(creation_wait_reads=1), dict(readiness_groups={}),
                       dict(readiness_groups=dict(cells, standard_poll=dict(cells['standard_poll'], lookups=21))),
                       dict(readiness_groups=dict(cells, extended_signal=dict(cells['extended_signal'], ready_ms=None)))):
            with self.assertRaises(RuntimeError):
                lab.verify_readiness_groups(dict(row, **change))
        for key, bump in zip(cells, (1, -1, -1, 1)):
            cells[key]['launched'] += bump
            cells[key]['paid'] = 90
            cells[key]['waited'] = 0
            cells[key]['stages_ms'] = dict(samples=90)
        counts['count'] = 90
        row.update(paid=360, creation_wait_reads=0)
        for group in (*row['creation_groups'].values(), *row['delivery_groups'].values()):
            group.update(paid=180, waited=0)
        with self.assertRaisesRegex(RuntimeError, 'assignment mismatch'):
            lab.verify_readiness_groups(row)

    def test_order_wait_window_is_independent_of_coupon_and_order_selection(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-window')
        runner = self.runner('gateway', 'checkout-window')
        self.assertIn('--mall.seckill.result.extended-wait-percent=50',
                      runner.service_options('seckill', 'seckill', 24182))
        self.assertTrue(runner.data['creation_pair'] and runner.data['coupon_trial'])
        self.assertEqual('true', runner.driver_environment()['CHECKOUT_ORDER_WAIT_TRIAL'])
        self.assertEqual('false', self.runner('gateway', 'checkout-ready').driver_environment()['CHECKOUT_ORDER_WAIT_TRIAL'])

    def test_order_wait_cells_respect_counts_and_server_selection(self):
        sizes = dict(standard_short=0, standard_long=0, extended_short=0, extended_long=1)
        def cell(n):
            return dict(launched=n, paid=n, reads=n, waited=n, lookups=0, stages_ms=dict(samples=n),
                        order_ms=dict(count=n), coupon_ms=dict(count=n), ready_ms=dict(count=n), checkout_ms=dict(count=n))
        delta = dict(wait_timeout=0, wait_granted=1, wait_selected=1, creation_timeout=0)
        row = dict(order_wait_groups={k: cell(v) for k, v in sizes.items()}, kind='single', first=510000000,
                   planned=1, launched=1, paid=1, delta=delta,
                   readiness_groups=dict(standard_signal=cell(0), extended_signal=cell(1)))
        lab.verify_wait_groups(row)
        for change in (dict(delta=dict(delta, wait_timeout=1)), dict(delta=dict(delta, wait_selected=2)),
                       dict(order_wait_groups=dict(row['order_wait_groups'], extended_short=cell(1))),
                       dict(order_wait_groups={}), dict(first=510000004)):
            with self.assertRaises(RuntimeError):
                lab.verify_wait_groups(dict(row, **change))

    def test_protected_comparison_keeps_all_services_and_the_same_checkout_contract(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-tuned', False)
        baseline = self.runner('gateway', 'checkout-tuned', False)
        candidate = self.runner('gateway', 'checkout-tuned', True)
        self.assertEqual(baseline.schedule(), candidate.schedule())
        for runner, second in ((baseline, False), (candidate, True)):
            self.assertEqual({'gateway', 'order', 'coupon', 'seckill'}, set(runner.ports))
            self.assertEqual('off', runner.data['payment_priority'])
            self.assertEqual(1, runner.data['partitions'])
            self.assertEqual(1, runner.data['buckets'])
            self.assertEqual('redis-kafka-durable', runner.data['mode'])
            self.assertEqual('gateway', runner.driver_environment()['CHECKOUT_ROUTE'])
            self.assertEqual('target', runner.gateway_mode)
            self.assertTrue(runner.data['await_posting'] and runner.data['gateway_observation'])
            self.assertFalse(runner.data['creation_pair'] or runner.data['order_wait_trial'])
            self.assertTrue(runner.data['coupon_trial'])
            self.assertEqual(second, runner.data['local_session_state'])
            self.assertEqual(second, runner.data['optimized_pricing'])
            for name, port in runner.ports.items():
                options = runner.service_options(name, name, port)
                options.extend(lab.pricing_flags(name, 'target', profile=runner.data))
                self.assertIn('--spring.kafka.producer.acks=all', options)
                self.assertIn('--mall.kafka.topic.replicas=3', options)
                self.assertTrue(all('mall.sentinel.' not in option for option in options))
                if name == 'order':
                    self.assertIn('--mall.order.payment.merchant-batch-size=' + ('16' if second else '8'), options)
                    self.assertIn('--mall.order.outbox-wake-delay-ms=' + ('25' if second else '0'), options)
                    self.assertIn('--mall.order.coupon.guarded-bind=' + str(second).lower(), options)
                if name == 'coupon':
                    self.assertIn('--mall.coupon.lock.combined-prefetch=' + str(second).lower(), options)
                    self.assertIn('--mall.coupon.issue.optimistic-confirm=' + str(second).lower(), options)
        with self.assertRaisesRegex(RuntimeError, 'merchant batch limit'):
            candidate.observed_order_counters('mall_order_payment_merchant_batch_limit 8')

    def test_protected_profile_rejects_mismatched_durability_duplicate_inputs_and_ignores_unmatched_rates(self):
        a = self.runner('gateway', 'checkout-tuned', False).data
        b = self.runner('gateway', 'checkout-tuned', True).data
        row = dict(kind='probe', scope='journey', rate=20, seconds=30, planned=600, first=510000000,
                   paid=595, status='incomplete', buyer_outcomes=dict(paid=595), consumer_seconds=30,
                   consumer_activity=dict(legacy=dict(fetch=20), sql=dict(fetch=40)), latency_ms={},
                   delta=dict(poll_calls=300, bulk_orders=500, hits_batch_quota_read=0,
                              hits_optimistic_confirm=0, **{'order-confirmed-pay_concurrency': 5}),
                   sql_statements={'mall_order:SELECT:session_readonly': dict(count=40),
                                   'mall_order:COMMIT:other': dict(count=12)},
                   steady=dict(paid_tps=19), including_tail_tps=18)
        for data in (a, b):
            data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={}, stages=[row])
        b['stages'].append(dict(row, rate=40, planned=1200))
        result, = paths.compare_profiles(a, b)
        self.assertFalse(result['tuned']['eligible'])
        self.assertEqual(2, result['tuned']['fetch_per_second'])
        self.assertEqual(52, result['reference']['sql'])
        self.assertEqual(40, result['reference']['sessions'])
        self.assertEqual(12, result['reference']['commits'])
        for change in (dict(route='direct'), dict(revision='foreign'), dict(merchant_batch_limit=8),
                       dict(observed_limits=dict(buy=512)), dict(durability=dict(acks='1')),
                       dict(stages=[row, row]), dict(stages=[]), dict(stages=[dict(row, first=590000000)])):
            with self.assertRaises(RuntimeError):
                paths.compare_profiles(a, dict(b, **change))

    def test_dispatch_changes_only_the_dedicated_producer_and_checks_the_live_setting(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-dispatch', False)
        for second, linger in ((False, 1), (True, 48)):
            runner = self.runner('gateway', 'checkout-dispatch', second)
            settings = self.runner('gateway', 'checkout-tuned', True)
            self.assertEqual(runner.schedule(), settings.schedule())
            self.assertEqual(linger, runner.data['capture_linger_ms'])
            for role, port in runner.ports.items():
                reference = settings.service_options(role, role, port)
                candidate = runner.service_options(role, role, port)
                if role == 'order':
                    reference[reference.index('--mall.order.payment.capture-linger-ms=1')] = (
                        '--mall.order.payment.capture-linger-ms=' + str(linger))
                self.assertEqual(reference, candidate)
                self.assertEqual(lab.pricing_flags(role, 'target', profile=settings.data),
                                 lab.pricing_flags(role, 'target', profile=runner.data))
            payload = 'mall_order_payment_merchant_batch_limit 16\nmall_order_payment_dispatch_linger_ms '
            with self.assertRaisesRegex(RuntimeError, 'dispatch linger'):
                runner.observed_order_counters(payload + '0')
            with patch('cloud_background.counters', return_value={'tag': 1}):
                self.assertEqual({'tag': 1}, runner.observed_order_counters(payload + str(linger)))

    def test_dispatch_evidence_distinguishes_replay_from_unique_merchant_postings(self):
        a, b = [self.runner('gateway', 'checkout-dispatch', arm).data for arm in (False, True)]
        row = dict(kind='probe', scope='journey', rate=20, seconds=30, planned=600, first=510000000,
                   status='completed', paid=600, verified_payments=600, expiry_confirmed=True,
                   audit_passed=True, template_closed=True, missed_lag_samples=0, consumer_seconds=30,
                   consumer_activity=dict(legacy=dict(fetch=45), sql=dict(fetch=40)),
                   buyer_outcomes=dict(paid=600), latency_ms=dict(posting=dict(p99=85)),
                   requests=dict(payment_lookup=601), steady=dict(eligible=True, effective_inflight=13, paid_tps=20),
                   delta=dict(poll_calls=300, poll_records=603, poll_merged=210, bulk_orders=500, read_timeout=1,
                              hits_batch_quota_read=40, hits_optimistic_confirm=30, **{'order-confirmed-pay_concurrency': 0}),
                   timers=dict(order=dict(mall_order_payment_merchant_transaction=dict(count=301))),
                   sql_statements={'mall_order:INSERT:order_payment_ledger': dict(count=299)}, including_tail_tps=19)
        for data in (a, b):
            data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={}, stages=[row])
        observed, = paths.compare_profiles(a, b)
        self.assertEqual(600, observed['tuned']['paid'])
        self.assertEqual(2.01, observed['reference']['records_per_poll'])
        self.assertEqual(301, observed['tuned']['transactions'])
        self.assertEqual(299, observed['tuned']['ledger_inserts'])
        self.assertEqual(85, observed['tuned']['posting_p99'])
        for change in (dict(capture_linger_ms=1), dict(merge_merchant_poll=False), dict(optimized_pricing=False),
                       dict(await_posting=False), dict(stages=[dict(row, timers=dict(order={}))])):
            with self.assertRaises(RuntimeError):
                paths.compare_profiles(a, dict(b, **change))
        for change in (dict(poll_records=599), dict(poll_merged=301), dict(poll_calls=0)):
            with self.assertRaises(RuntimeError):
                paths.dispatch_evidence(dict(row, delta=dict(row['delta'], **change)))
        empty = dict(row, status='incomplete', paid=0, timers=dict(order={}),
                     delta=dict(row['delta'], poll_records=0, poll_calls=0, poll_merged=0))
        self.assertIsNone(paths.dispatch_evidence(empty)['records_per_poll'])

    def test_payment_sampling_preserves_missing_rate_and_requires_finite_timing(self):
        route = 'route="order-confirmed-pay"'
        payload = [f'mall_gateway_adaptive_threshold_ms{{{route}}} 250',
                   f'mall_gateway_adaptive_success_rate{{{route}}} NaN',
                   f'mall_gateway_adaptive_saturated_total{{{route},scope="route"}} 22']
        payload.extend(f'mall_gateway_payment_stage_seconds_{field}{{phase="{phase}"}} {value}'
                       for phase in ('admission_headers', 'write', 'total')
                       for field, value in (('count', 80), ('sum', 3.2)))
        text = '\n'.join(payload)
        sample = paths.payment_sample(text)
        self.assertIsNone(sample['success_rate'])
        self.assertEqual(22, sample['denied'])
        self.assertEqual(80, sample['total_count'])
        self.assertEqual(3.2, sample['write_sum'])
        for invalid in (text.replace('3.2', 'NaN'), text.replace('250', '0'), text.replace('22', '-1')):
            with self.assertRaises(RuntimeError):
                paths.payment_sample(invalid)

    def test_sampling_uses_optimized_protected_settings_and_no_reference_stack(self):
        for route in ('direct', 'gateway'):
            with self.assertRaises(RuntimeError):
                self.runner(route, 'checkout-hotspots', False)
        runner = self.runner('gateway', 'checkout-hotspots', True)
        reference = self.runner('gateway', 'checkout-tuned', True)
        self.assertTrue(runner.profiling)
        self.assertFalse(reference.profiling)
        self.assertEqual(runner.schedule(), [s for s in reference.schedule() if s[1] <= 60])
        for name, port in runner.ports.items():
            self.assertEqual(reference.service_options(name, name, port), runner.service_options(name, name, port))
        self.assertEqual('middle-probe-window', runner.data['sample_scope'])

    def test_profiler_uses_the_same_middle_interval_and_requires_accounted_weights(self):
        row = dict(kind='probe', steady=dict(from_second=5, to_second=29), seconds=30)
        self.assertEqual((6200, 30200), paths.sample_interval(row, [1200, 31200]))
        with self.assertRaises(RuntimeError):
            paths.sample_interval(row, [1200, 30199])
        sample = dict(java_total=dict(all=23), java_area=dict(jdbc=10, kafka=12, other=1),
                      allocated_total=dict(all=200), allocated_area=dict(metrics=200))
        row['jfr'] = dict(order=sample)
        self.assertEqual(dict(order=dict(java=23, allocated=200)), paths.sample_totals(row, {'order'}))
        with self.assertRaises(RuntimeError):
            paths.sample_totals(row, {'coupon', 'order'})
        for broken in ({}, dict(sample, java_area={'jdbc': 22}), dict(sample, allocated_area={'other': 201})):
            with self.assertRaises(RuntimeError):
                paths.sample_totals(dict(row, jfr=dict(order=broken)), {'order'})

    def test_incomplete_profiling_marks_diagnostics_invalid_without_interrupting_accounting(self):
        runner = self.runner('gateway', 'checkout-hotspots', True)
        runner.data['stages'] = [dict(kind='single')]
        runner.sample_windows = [[100, 1100]]
        with patch.object(lab.Runner, 'capture_profiles', side_effect=RuntimeError('recording unavailable')), \
                patch.object(runner, 'save'):
            runner.capture_profiles()
        self.assertFalse(runner.data['recording_complete'])
        self.assertEqual('RuntimeError', runner.data['recording_error'])

    def test_capture_comparison_changes_only_the_guarded_capture_queue(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-capture', False)
        reference = self.runner('gateway', 'checkout-tuned', False)
        for second in (False, True):
            runner = self.runner('gateway', 'checkout-capture', second)
            self.assertEqual(reference.schedule(), runner.schedule())
            self.assertEqual(100, runner.data['guarded_capture_percent'])
            self.assertEqual(second, runner.data['guarded_batches'])
            self.assertFalse(runner.profiling)
            for name, port in runner.ports.items():
                options = reference.service_options(name, name, port)
                if name == 'order':
                    options += ['--mall.order.payment.capture-batches=' + str(second).lower(),
                                '--mall.order.payment.guarded-batches=' + str(second).lower(),
                                '--mall.order.payment.capture-workers=1']
                self.assertEqual(options, runner.service_options(name, name, port))
                self.assertEqual(lab.pricing_flags(name, 'target', profile=reference.data),
                                 lab.pricing_flags(name, 'target', profile=runner.data))
        settings = dict(enabled=1, workers=1, guarded_batches_enabled=1, singles_total=3,
                        batched_total=2, batches_total=1, failures_total=0, bypass_total=0, fallback_total=0)
        payload = '\n'.join('mall_order_payment_capture_' + k + ' ' + str(v) for k, v in settings.items())
        self.assertEqual(2, paths.capture_counters(payload, True)['capture_batched'])
        with self.assertRaises(RuntimeError):
            paths.capture_counters(payload, False)
        with self.assertRaises(RuntimeError):
            paths.capture_counters(payload.replace('workers 1', 'workers 2'), True)

    def test_two_workers_require_explicit_batch_mode_and_queue_counters_are_individually_verified(self):
        flags = dict(enabled=1, workers=2, guarded_batches_enabled=1, singles_total=4, batched_total=8,
                     batches_total=2, failures_total=0, bypass_total=3, fallback_total=0, queue_seconds_count=12)
        exits = ['queue_exit_total{reason="capacity",} 1', 'queue_exit_total{reason="timeout",} 2',
                 'queue_exit_total{reason="interrupted",} 0']
        text = '\n'.join('mall_order_payment_capture_' + item
                         for item in [*(f'{k} {v}' for k, v in flags.items()), *exits])
        delta = paths.capture_counters(text, True, workers=2, observe_queue=True)
        self.assertEqual((1, 2, 0, 12), tuple(delta[f'capture_{k}'] for k in
                                             ('queue_capacity', 'queue_timeout', 'queue_interrupted', 'queued')))
        for bad in (text.replace('timeout', 'capacity'), text.replace('interrupted', 'invalid'),
                    text.replace('} 1', '} -1'), text.replace('} 2', '} 2.5'),
                    text.replace('queue_seconds_count', 'unknown'), text.replace('workers 2', 'workers 1'),
                    text + '\nmall_order_payment_capture_' + exits[0]):
            with self.assertRaises(RuntimeError):
                paths.capture_counters(bad, True, workers=2, observe_queue=True)
        for enabled, workers in [(False, 2), (True, 1), (True, 3), (True, True)]:
            with self.assertRaisesRegex(RuntimeError, 'guarded batch'):
                paths.capture_counters(text, enabled, workers=workers)

    def test_width_trial_requires_the_runtime_limit_and_committed_large_batch_counters(self):
        metrics = dict(enabled=1, guarded_batches_enabled=1, workers=1, singles_total=1, batches_total=1,
                       batched_total=17, failures_total=0, bypass_total=0, fallback_total=0,
                       guarded_batch_limit=32, large_batches_total=1, large_rows_total=17)
        payload = '\n'.join(f'mall_order_payment_capture_{key} {n}' for key, n in metrics.items())
        counts = paths.capture_counters(payload, True, batch_limit=32)
        self.assertEqual((1, 17), (counts['capture_large_batches'], counts['capture_large_rows']))
        for bad in (payload.replace('limit 32', 'limit 16'), payload.replace('large_rows', 'unknown'),
                    payload.replace('large_batches_total 1', 'large_batches_total 0.5')):
            with self.assertRaises(RuntimeError):
                paths.capture_counters(bad, True, batch_limit=32)
        with self.assertRaises(RuntimeError):
            paths.capture_counters(payload.replace('limit 32', 'limit 16'), True, batch_limit=16)
        with self.assertRaises(RuntimeError):
            paths.capture_counters(payload.replace('workers 1', 'workers 2'), True, workers=2, batch_limit=32)

    def test_capture_pair_requires_disjoint_committed_rows_and_reports_missed_batches(self):
        a, b = [self.runner('gateway', 'checkout-capture', second).data for second in (False, True)]
        row = dict(kind='probe', scope='journey', rate=20, seconds=30, planned=600, first=510000000,
                   status='completed', paid=600, verified_payments=600, expiry_confirmed=True,
                   audit_passed=True, template_closed=True, missed_lag_samples=0, consumer_seconds=30,
                   consumer_activity=dict(legacy=dict(fetch=45), sql=dict(fetch=40)),
                   buyer_outcomes=dict(paid=600), latency_ms=dict(pay=dict(p99=110)),
                   steady=dict(eligible=True, effective_inflight=10, paid_tps=20),
                   delta=dict(poll_calls=550, bulk_orders=100, hits_batch_quota_read=0,
                              hits_optimistic_confirm=0, guarded_committed=600, capture_batched=0,
                              capture_singles=600, capture_batches=0, capture_failures=0, capture_fallback=0,
                              capture_bypass=0, **{'order-confirmed-pay_concurrency': 0}),
                   timers=dict(order={}), sql_statements={}, including_tail_tps=19)
        for data in (a, b):
            data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={}, stages=[row])
        self.assertEqual(0, paths.compare_profiles(a, b)[0]['tuned']['batch_rows'])
        changed = dict(row['delta'], capture_batched=256, capture_singles=344, capture_batches=16)
        b['stages'] = [dict(row, delta=changed)]
        result, = paths.compare_profiles(a, b)
        self.assertEqual(16, result['tuned']['batch_commits'])
        self.assertEqual(256, result['tuned']['batch_rows'])
        self.assertEqual(110, result['reference']['pay_p99'])
        for bad in (dict(capture_singles=345), dict(capture_batches=15), dict(capture_failures=1)):
            with self.assertRaises(RuntimeError):
                paths.capture_evidence(dict(row, delta=dict(changed, **bad)), True)
        with self.assertRaises(RuntimeError):
            paths.compare_profiles(a, dict(b, guarded_batches=False))
        with self.assertRaises(RuntimeError):
            paths.capture_evidence(dict(row, delta=changed), False)

    def test_notification_coverage_keeps_deadlines_and_the_reference_transaction_path(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-notify', False)
        reference = self.runner('gateway', 'checkout-tuned', False)
        for second, percent in ((False, 50), (True, 100)):
            runner = self.runner('gateway', 'checkout-notify', second)
            self.assertEqual(reference.schedule(), runner.schedule())
            self.assertEqual(str(percent), runner.driver_environment()['CHECKOUT_GRACE_PERCENT'])
            self.assertFalse(runner.profiling or runner.data['creation_pair'])
            for name, port in runner.ports.items():
                options = reference.service_options(name, name, port)
                if name == 'coupon':
                    key = '--mall.coupon.issue.delivery-grace-percent='
                    options[options.index(key + '50')] = key + str(percent)
                self.assertEqual(options, runner.service_options(name, name, port))
                self.assertEqual(lab.pricing_flags(name, 'target', profile=reference.data),
                                 lab.pricing_flags(name, 'target', profile=runner.data))

    def test_notification_assignment_and_actual_extended_slots_are_distinct(self):
        def cohort(count):
            return dict(launched=count, paid=count, retried=0, lookups=0,
                        checkout_ms=dict(count=count), coupon_ms=dict(count=count))

        def row(percent):
            return dict(kind='probe', scope='journey', rate=20, seconds=30, planned=600, first=510000000,
                        launched=600, status='completed', paid=600, verified_payments=600,
                        expiry_confirmed=True, audit_passed=True, template_closed=True, missed_lag_samples=0,
                        delivery_groups=dict(standard=cohort(600 - 6 * percent), extended=cohort(6 * percent)),
                        consumer_seconds=30, consumer_activity=dict(legacy=dict(fetch=45), sql=dict(fetch=40)),
                        buyer_outcomes=dict(paid=600), latency_ms=dict(ready=dict(p99=411)),
                        steady=dict(eligible=True, effective_inflight=10, paid_tps=20), requests={},
                        delta=dict(poll_calls=550, bulk_orders=100, hits_batch_quota_read=0, hits_optimistic_confirm=0,
                                   grace_extended=209, grace_delivered=209, grace_selected=6 * percent,
                                   delivery_timeout=0, signal_saturated=0, signal_late_near=0, signal_late_far=0,
                                   **{'order-confirmed-pay_concurrency': 0, 'coupon-claim_concurrency': 0}),
                        sql_statements={}, including_tail_tps=19)

        a, b = [self.runner('gateway', 'checkout-notify', second).data for second in (False, True)]
        for data in (a, b):
            data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={},
                        stages=[row(data['grace_coverage'])])
        comparison, = paths.compare_profiles(a, b)
        self.assertEqual(209, comparison['tuned']['extended'])
        self.assertEqual(411, comparison['reference']['ready_p99'])
        for change in (dict(grace_coverage=50), dict(stages=[row(50)]), dict(first_coupon_read_ms=800)):
            with self.assertRaises(RuntimeError):
                paths.compare_profiles(a, dict(b, **change))
        incomplete = row(100)
        incomplete['delta']['grace_selected'] -= 1
        with self.assertRaises(RuntimeError):
            lab.verify_coupon_groups(incomplete, 100)
        with self.assertRaises(RuntimeError):
            lab.verify_coupon_groups(row(100), 101)

    def test_direct_wallet_binding_keeps_the_reference_ledger_and_protected_checkout(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-wallet', False)
        reference = self.runner('gateway', 'checkout-tuned', False)
        payload = 'mall_coupon_issue_wallet_prepared 1\nmall_coupon_issue_wallet_bound_total 600'
        for second in (False, True):
            runner = self.runner('gateway', 'checkout-wallet', second)
            self.assertEqual(runner.schedule(), reference.schedule())
            self.assertEqual(second, runner.data['prepared_wallet'])
            self.assertEqual({'wallet_bound': 600} if second else {},
                             runner.observed_coupon_counters(payload if second else ''))
            for invalid in ('' if second else payload, payload + '\nmall_coupon_issue_ledger_prepared 1'):
                with self.assertRaises(RuntimeError):
                    runner.observed_coupon_counters(invalid)
            for name, port in runner.ports.items():
                expected = reference.service_options(name, name, port)
                if name == 'coupon':
                    expected.append('--mall.coupon.issue.prepared-wallet=' + str(second).lower())
                self.assertCountEqual(expected, runner.service_options(name, name, port))
                self.assertEqual(lab.pricing_flags(name, 'target', profile=reference.data),
                                 lab.pricing_flags(name, 'target', profile=runner.data))

    def test_wallet_bindings_cannot_replace_verified_payments(self):
        a, b = [self.runner('gateway', 'checkout-wallet', second).data for second in (False, True)]
        row = dict(kind='probe', scope='journey', rate=20, seconds=30, planned=600, first=510000000,
                   paid=598, verified_payments=599, status='incomplete', buyer_outcomes=dict(paid=599), consumer_seconds=30,
                   consumer_activity=dict(legacy=dict(fetch=20), sql=dict(fetch=40)), latency_ms={}, requests={},
                   delta=dict(poll_calls=300, bulk_orders=500, hits_batch_quota_read=0,
                              hits_optimistic_confirm=0, **{'order-confirmed-pay_concurrency': 0}),
                   sql_statements={}, cores=dict(coupon=0.5), timers=dict(coupon={}),
                   steady=dict(paid_tps=19), including_tail_tps=18)
        for data in (a, b):
            data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={}, stages=[row])
        with self.assertRaises(RuntimeError):
            paths.compare_profiles(a, b)
        for count in (598, 604):
            b['stages'] = [dict(row, delta=dict(row['delta'], wallet_bound=count))]
            if count < row['verified_payments']:
                with self.assertRaises(RuntimeError):
                    paths.compare_profiles(a, b)
            else:
                result, = paths.compare_profiles(a, b)
                self.assertEqual(604, result['tuned']['bound'])
                self.assertFalse(result['tuned']['eligible'])
                self.assertEqual(598, result['tuned']['paid'])
                self.assertEqual(599, result['tuned']['buyers']['paid'])

    def test_bound_charges_separate_preparation_from_the_measurement_and_target(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-charges', False)
        expected = [('bound', n, 20) for n in (10, 40, 160, 200)]
        for second in (False, True):
            run = self.runner('gateway', 'checkout-charges', second)
            self.assertEqual(lab.boot_plan('bound-capture') + expected, run.schedule())
            self.assertEqual(second, run.data['guarded_batches'])
            self.assertEqual(512, run.data['inflight_limit'])
            self.assertFalse(run.data['posting_pair'] or run.data['coupon_trial'] or run.profiling)
            self.assertEqual(lab.gateway_flags('target'), lab.gateway_flags(run.gateway_mode))
            env = run.driver_environment()
            self.assertEqual('true', env['CHECKOUT_BOUND_CAPTURE'])
            self.assertEqual('false', env['CHECKOUT_SCALE'])
            self.assertEqual('true', env['CHECKOUT_AWAIT_POSTING'])
            self.assertEqual('100', env['CHECKOUT_CAPTURE_PERCENT'])
            self.assertIn('--mall.order.payment.guarded-batches=' + str(second).lower(),
                          run.service_options('order', 'order', run.ports['order']))
        for _, rate, seconds in expected:
            pace = lab.preparation_rate('bound-capture', rate * seconds)
            self.assertEqual(8, pace)
            self.assertLessEqual(rate * seconds / pace + seconds, 540)
        with self.assertRaises(RuntimeError):
            lab.preparation_rate('bound-capture', 4008)
        samples = [dict(scope='bound-payment', rate=160, seconds=20), dict(scope='journey', rate=5, seconds=30)]
        self.assertEqual({160}, lab.qualifying_rates('bound-capture', samples))
        self.assertEqual({5}, lab.qualifying_rates('target', samples))
        self.assertIsNone(lab.repeated_input(samples))

    def test_prebound_audit_preserves_cancelled_unlaunched_orders(self):
        row = dict(activity=20, template=30, first=510000000, scope='bound-payment', planned=6,
                   launched=5, verified_payments=4, final_counts=dict(orders=6, wallet=6), expiry_confirmed=True,
                   settlement_states=dict(ledger=dict(locked=2)),
                   unpaid_recovery=dict(complete=True, returned=2, unlocked=2, still_locked=0))
        outcomes = paths.buyer_outcomes(lambda _: '6 6 6 6 0', row)
        self.assertEqual(dict(paid=4, both_unpaid=1, order_only=0, coupon_only=0, neither=0, not_launched=1), outcomes)
        with self.assertRaises(RuntimeError):
            paths.buyer_outcomes(lambda _: '5 5 5 5 0', dict(row, final_counts=dict(orders=5, wallet=5)))
        with self.assertRaises(RuntimeError):
            paths.buyer_outcomes(lambda _: '6 6 6 6 0', dict(row, scope='journey'))

    def test_prepared_timing_rejects_mixed_traffic_and_unmatched_preparation(self):
        a, b = [self.runner('gateway', 'checkout-charges', second).data for second in (False, True)]
        row = dict(kind='probe', scope='bound-payment', rate=10, seconds=20, planned=200, launched=200, first=510200000,
                   status='completed', paid=200, verified_payments=200, expiry_confirmed=True,
                   audit_passed=True, template_closed=True, missed_lag_samples=0, consumer_seconds=20,
                   consumer_activity=dict(legacy=dict(fetch=45), sql=dict(fetch=40)),
                   buyer_outcomes=dict(paid=200), latency_ms=dict(pay=dict(p99=88)),
                   requests=dict(pay=200, payment_lookup=201), final_counts=dict(orders=200, wallet=200),
                   steady=dict(eligible=True, effective_inflight=3, paid_tps=10),
                   delta=dict(poll_calls=181, bulk_orders=38, hits_batch_quota_read=0,
                              hits_optimistic_confirm=0, guarded_committed=200, capture_batched=0,
                              capture_singles=200, capture_batches=0, capture_failures=0, capture_fallback=0,
                              capture_bypass=0, **{'order-confirmed-pay_concurrency': 0}),
                   timers=dict(order={}), sql_statements={}, including_tail_tps=9)
        row.update(template='83', activity='91')
        prep = dict(prepared=200, matched=200, pace=8, rate=10, requests=dict(apply=200),
                    first=510200000, template='83', activity='91')
        for data in (a, b):
            data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={},
                        preparation=[prep], stages=[row])
        self.assertEqual(200, paths.compare_profiles(a, b)[0]['reference']['singles'])
        for change in (dict(stages=[dict(row, scope='journey')]), dict(preparation=[]),
                       dict(preparation=[dict(prep, requests=dict(pay=1, apply=200))]),
                       dict(preparation=[dict(prep, first=511200000)]), dict(preparation=[dict(prep, activity='82')]),
                       dict(preparation=[dict(prep, matched=199)]),
                       dict(stages=[dict(row, requests=dict(pay=200, apply=200))]), dict(posting_pair=True)):
            with self.assertRaises(RuntimeError):
                paths.compare_profiles(a, dict(b, **change))

    def test_bound_receipts_check_charge_owner_wallet_and_kafka_identity_without_exposing_rows(self):
        runner = self.runner('gateway', 'checkout-charges', False)
        prepared = dict(activity='7', template='9', rows=[[510000000, '91', '42', 7, '12', '1:1:0'],
                                                           [510000001, '92', '43', 7, '13', '1:2:0']])
        raw = '510000000 91 42 7 12 1:1:0\n510000001 92 43 7 13 1:2:0'
        with patch.object(runner, 'sql', return_value=raw) as query:
            runner.check_bound_receipts(prepared, 510000000, 2)
            self.assertNotIn('rows', runner.data)
            for invalid in (raw.replace('91', '92'), raw.replace('42', '99'), raw.replace('13', '12'),
                            raw.replace('1:1:0', '1:1:1'), raw.splitlines()[0]):
                query.return_value = invalid
                with self.assertRaises(RuntimeError):
                    runner.check_bound_receipts(prepared, 510000000, 2)
        with self.assertRaises(RuntimeError):
            runner.check_bound_receipts(dict(prepared, template='bad'), 510000000, 2)

    def test_preparation_requires_locked_owned_wallet_recent_order_and_matching_discount(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.create_function('CONCAT', -1, lambda *args: ''.join(map(str, args)))
        db.executescript("""
            ATTACH DATABASE ':memory:' AS mall_coupon;
            ATTACH DATABASE ':memory:' AS mall_order;
            CREATE TABLE mall_order.seckill_order(user_id,order_id,coupon_id,activity_id,status,stock_bucket,
                                                   total_amount,pay_amount,discount_amount,create_time);
            CREATE TABLE mall_order.seckill_kafka_durable_record(user_id,order_id,activity_id,state,request_key,
                                                                 kafka_partition,kafka_offset,admission_epoch,
                                                                 allocation_slot,allocation_version);
            CREATE TABLE mall_coupon.user_coupon(user_id,id,order_id,template_id,status);
            CREATE TABLE mall_coupon.coupon_settlement(user_id,user_coupon_id,order_id,template_id,status,
                                                       pay_amount,discount_amount);
            CREATE TABLE mall_coupon.coupon_claim_issue(claim_id,user_id,template_id,request_key,delivered_at);
            INSERT INTO mall_order.seckill_order VALUES (510000000,91,42,7,0,-3,1,0.90,0.10,1);
            INSERT INTO mall_order.seckill_kafka_durable_record VALUES
                (510000000,91,7,'CREATED','checkout-9-510000000',7,12,1,1,0);
            INSERT INTO mall_coupon.user_coupon VALUES (510000000,42,91,9,3);
            INSERT INTO mall_coupon.coupon_settlement VALUES (510000000,42,91,9,0,0.90,0.10);
            INSERT INTO mall_coupon.coupon_claim_issue VALUES (42,510000000,9,'checkout-9-510000000',1);
        """)

        def read(sql):
            rows = db.execute(sql.replace('NOW() - INTERVAL 12 MINUTE', '0'))
            return '\n'.join(' '.join(map(str, row)) for row in rows)

        runner = self.runner('gateway', 'checkout-charges', False)
        runner.sql = read
        prepared = dict(activity='7', template='9', rows=[[510000000, '91', '42', 7, '12', '1:1:0']])
        runner.check_bound_receipts(prepared, 510000000, 1)
        for update in ('mall_coupon.coupon_settlement SET pay_amount=1',
                       'mall_coupon.coupon_settlement SET status=1',
                       'mall_coupon.user_coupon SET status=0',
                       'mall_coupon.user_coupon SET user_id=510000001',
                       'mall_order.seckill_order SET create_time=0',
                       "mall_order.seckill_kafka_durable_record SET request_key='other'",
                       'mall_coupon.coupon_claim_issue SET delivered_at=NULL'):
            db.execute('UPDATE ' + update)
            with self.assertRaises(RuntimeError):
                runner.check_bound_receipts(prepared, 510000000, 1)
            db.rollback()

    def test_invalid_measurement_preserves_failure_and_recovers_unpaid_orders_for_both_checkout_arms(self):
        for second in (False, True):
            runner = self.runner('gateway', 'checkout-node', second)
            runner.data.update(measurement_valid=False, passed=False)
            with patch.object(lab.Runner, 'run', side_effect=RuntimeError('No verified measurement')), \
                    patch.object(paths.cloud_expiry, 'observe_returns') as recover:
                with self.assertRaisesRegex(RuntimeError, 'No verified measurement'):
                    runner.run()
                recover.assert_called_once_with(runner)
                self.assertFalse(runner.data['passed'])

    def test_partial_startup_with_no_closed_cohort_does_not_enter_recovery(self):
        runner = self.runner('gateway', 'checkout-node', False)
        with patch.object(lab.Runner, 'run', side_effect=RuntimeError('preflight failed')), \
                patch.object(paths.cloud_expiry, 'observe_returns') as recover:
            with self.assertRaisesRegex(RuntimeError, 'preflight failed'):
                runner.run()
            recover.assert_not_called()

    def test_claim_pressure_distinguishes_sentinel_queue_timeout_and_overflow(self):
        payload = '\n'.join(f'mall_coupon_issue_operations_total{{outcome="{reason}",}} {number}'
                            for reason, number in (('sentinel_rejected', 1), ('admission_overflow', 2),
                                                   ('admission_timeout', 3), ('throttled', 6)))
        self.assertEqual(dict(claim_sentinel_rejected=1, claim_admission_overflow=2, claim_admission_timeout=3,
                              claim_throttled=6), paths.claim_pressure(payload))
        for invalid in ('', payload.replace(' 3', ' -1'), payload.replace(' 3', ' 1.5')):
            with self.assertRaises(RuntimeError):
                paths.claim_pressure(invalid)

    def test_failed_first_payment_probe_still_requires_unpaid_recovery_and_fails(self):
        runner = self.runner('gateway', 'checkout-charges', False)
        runner.data['measurement_valid'] = False
        with patch.object(lab.Runner, 'run', side_effect=RuntimeError('No verified measurement')), \
                patch.object(paths.cloud_expiry, 'observe_returns') as recover:
            with self.assertRaisesRegex(RuntimeError, 'No verified measurement'):
                runner.run()
            recover.assert_called_once_with(runner)

    def test_discovery_isolation_changes_only_the_query_policy_and_reports_empty_selection(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-query', False)
        with self.assertRaises(RuntimeError):
            self.runner('gateway', 'checkout-query', False)
        baseline = self.runner('gateway', 'checkout-fence', True)
        active = self.runner('gateway', 'checkout-query', True)
        self.assertEqual(active.schedule(), baseline.schedule())
        self.assertEqual(active.driver_environment(), baseline.driver_environment())
        for name, port in active.ports.items():
            options = baseline.service_options(name, name, port)
            if name == 'gateway':
                options.append('--mall.gateway.seckill.isolate-query-discovery=true')
            self.assertEqual(options, active.service_options(name, name, port))
        self.assertTrue(active.fence_trial and active.query_trial)
        self.assertFalse(baseline.query_trial)

    def test_serving_node_keeps_both_protected_arms_identical_except_for_redis_identity(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-node', False)
        reference = self.runner('gateway', 'checkout-node', False)
        candidate = self.runner('gateway', 'checkout-node', True)
        self.assertEqual(reference.schedule(), candidate.schedule())
        self.assertEqual(reference.driver_environment(), candidate.driver_environment())
        for runner, second in ((reference, False), (candidate, True)):
            self.assertTrue(runner.time_admission and runner.wallet_trial and runner.data['prepared_wallet'])
            self.assertEqual(second, runner.data['check_serving_node'])
            self.assertFalse(runner.fence_trial or runner.query_trial or runner.ledger_trial)
        for name, port in reference.ports.items():
            a = reference.service_options(name, name, port)
            b = candidate.service_options(name, name, port)
            if name == 'seckill':
                flag = '--mall.seckill.kafka-durable.check-serving-node='
                a.remove(flag + 'false')
                b.remove(flag + 'true')
            self.assertEqual(a, b)
        delta = dict(activity_denied_local=1, activity_denied_reserve=0, activity_denied_both=0)
        delta['seckill-buy_saturated_activity'] = 1
        row = dict(paid=3, delta=delta, admission_times=dict(
            redis_reserve=dict(count=3, outcomes=dict(ok=3), mean_ms=7)))
        self.assertEqual(0, paths.node_evidence(row, True)['identity_requests'])
        with self.assertRaises(RuntimeError):
            paths.node_evidence(row, False)
        row['admission_times']['redis_run_id'] = dict(count=3, mean_ms=5)
        self.assertEqual(3, paths.node_evidence(row, False)['identity_requests'])
        with self.assertRaises(RuntimeError):
            paths.node_evidence(row, True)
        row['admission_times']['redis_reserve']['count'] = 2
        with self.assertRaises(RuntimeError):
            paths.node_evidence(row, False)

    def test_lean_checkout_changes_only_session_queries_and_compatibility_fetches(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-lean', False)
        control = self.runner('gateway', 'checkout-lean', False)
        treatment = self.runner('gateway', 'checkout-lean', True)
        reference = self.runner('gateway', 'checkout-node', True)
        self.assertEqual(control.schedule(), treatment.schedule())
        self.assertEqual(control.schedule(), reference.schedule())
        for arm, enabled in ((control, False), (treatment, True)):
            self.assertTrue(arm.data['check_serving_node'] and arm.data['prepared_wallet'])
            self.assertFalse(arm.data['optimized_pricing'] or arm.query_trial or arm.dispatch_trial)
            self.assertEqual(enabled, arm.data['local_session_state'])
            self.assertEqual(arm.driver_environment(), dict(reference.driver_environment(), CHECKOUT_TRACK_READY='true'))
            for name, port in arm.ports.items():
                expected = reference.service_options(name, name, port)
                if enabled and name in ('seckill', 'coupon', 'order'):
                    key = '--spring.datasource.hikari.data-source-properties[useLocalSessionState]='
                    expected[expected.index(key + 'false')] = key + 'true'
                if enabled and name == 'order':
                    for old, new in zip(paths.cloud_background.settings(False), paths.cloud_background.settings(True)):
                        expected[expected.index(old)] = new
                self.assertEqual(expected, arm.service_options(name, name, port))

    def test_event_relay_pair_preserves_delivery_and_measures_commits_per_stack(self):
        control = self.runner('gateway', 'checkout-relay', False)
        candidate = self.runner('gateway', 'checkout-relay', True)
        self.assertEqual(control.schedule(), candidate.schedule())
        self.assertEqual(control.driver_environment(), candidate.driver_environment())
        for runner, enabled in ((control, False), (candidate, True)):
            self.assertIs(runner.data['mixed_ack'], enabled)
            self.assertEqual('off', runner.data['payment_priority'])
            self.assertEqual(25 if enabled else 0, runner.data['outbox_wake_delay_ms'])
            self.assertEqual('control', runner.data['retry_pacing'])
            self.assertIn('--mall.order.outbox-combined-ack=' + str(enabled).lower(),
                          runner.service_options('order', 'order', runner.ports['order']))
            self.assertIn('--mall.order.outbox-wake-delay-ms=' + ('25' if enabled else '0'),
                          lab.pricing_flags('order', runner.data['workload'], profile=runner.data))
        payload = 'mall_order_outbox_combined_enabled 1'
        for key, value in (('rounds', 2), ('groups', 5), ('rows', 14)):
            payload += f'\nmall_order_outbox_combined_{key}_total {value}'
        delta = paths.mixed_ack_counts(payload, True)
        row = dict(delta=delta, timers=dict(order={'mall_order_db_connection_commit:outbox:ok': dict(count=9)}))
        self.assertEqual(dict(rounds=2, groups=5, affected=14, commits=9), paths.verify_mixed_ack(row, True))
        with self.assertRaises(RuntimeError):
            paths.mixed_ack_counts(payload, False)
        with self.assertRaises(RuntimeError):
            paths.verify_mixed_ack(row, False)
        for bad in (dict(delta, mixed_ack_rows=129), dict(delta, mixed_ack_groups=3), dict(delta, mixed_ack_rounds=-1)):
            with self.assertRaises(RuntimeError):
                paths.verify_mixed_ack(dict(row, delta=bad), True)

    def test_payment_priority_keeps_the_same_protected_checkout_in_both_stacks(self):
        left = self.runner('gateway', 'checkout-protect', False)
        right = self.runner('gateway', 'checkout-protect', True)
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-protect', False)
        self.assertEqual(left.schedule(), right.schedule())
        self.assertEqual(left.driver_environment(), right.driver_environment())
        self.assertEqual('control', left.driver_environment()['CHECKOUT_RETRY_PACING'])
        self.assertEqual('true', left.driver_environment()['CHECKOUT_PRIORITY_TRIAL'])
        for name, port in left.ports.items():
            self.assertEqual(left.service_options(name, name, port), right.service_options(name, name, port))
        for runner, mode in ((left, 'shadow'), (right, 'enforce')):
            self.assertEqual(mode, runner.data['payment_priority'])
            self.assertTrue(runner.data['combined_binding'] and runner.data['quote_context'])
            self.assertFalse(runner.signal_trial)
            self.assertEqual(lab.gateway_flags('target') + ['--mall.gateway.payment-priority.mode=' + mode],
                             lab.gateway_flags(runner.gateway_mode))

    def test_payment_impact_never_counts_a_buyer_twice_or_equates_a_timeout_with_a_success(self):
        delta = {'coupon-claim_priority_shed': 3, 'seckill-buy_priority_shed': 4, 'order-confirmed-pay_concurrency': 1,
                 'coupon-claim_priority_observed': 0, 'seckill-buy_priority_observed': 0}
        outcomes = dict(order_only=1, coupon_only=2, neither=2, paid=4, both_unpaid=1, not_launched=0)
        responses = dict(both=2, claim_only=1, buy_only=2, neither=5)
        row = dict(intake_decisions=responses, launched=10, buyer_outcomes=outcomes, delta=delta,
                   final_counts=dict(orders=6))
        result = paths.intake_impact(row, True)
        self.assertEqual((5, 5, 7, 3, 2), tuple(result[k] for k in
                         ('lower_buyers', 'upper_buyers', 'deferred_requests', 'split_buyers', 'outstanding')))
        missing = dict(row, intake_decisions=dict(both=1, claim_only=1, buy_only=2, neither=6))
        result = paths.intake_impact(missing, True)
        self.assertEqual((5, 6, 2), (result['lower_buyers'], result['upper_buyers'], result['unobserved']))
        for bad in (dict(row, intake_decisions=dict(responses, both=1)), dict(row, buyer_outcomes=dict(outcomes, neither=1)),
                    dict(row, delta=dict(delta, **{'seckill-buy_priority_shed': 1}))):
            with self.assertRaises(RuntimeError):
                paths.intake_impact(bad, True)
        with self.assertRaises(RuntimeError):
            paths.intake_impact(row, False)
        shadow = dict(row, delta={'coupon-claim_priority_shed': 0, 'seckill-buy_priority_shed': 0,
                                   'order-confirmed-pay_concurrency': 1, 'coupon-claim_priority_observed': 1,
                                   'seckill-buy_priority_observed': 2},
                      intake_decisions=dict(both=0, claim_only=0, buy_only=0, neither=10))
        self.assertEqual(3, paths.intake_impact(shadow, False)['shadow_requests'])
        self.assertEqual(0, paths.intake_impact(shadow, False)['upper_buyers'])

    def test_first_signal_uses_the_same_server_and_only_changes_the_initial_lookup(self):
        reference = self.runner('gateway', 'checkout-signal', False)
        candidate = self.runner('gateway', 'checkout-signal', True)
        for runner in (reference, candidate):
            self.assertEqual(runner.data['retry_pacing'], 'earlier')
            self.assertTrue(runner.data['quote_context'])
            self.assertFalse(runner.data['creation_pair'])
            options = runner.service_options('seckill', 'seckill', runner.ports['seckill'])
            self.assertIn('--mall.seckill.result.await-creation=true', options)
            self.assertIn('--mall.seckill.result.extended-wait-percent=100', options)
        self.assertFalse(reference.data['first_signal'])
        self.assertTrue(candidate.data['first_signal'])
        self.assertEqual(reference.schedule(), candidate.schedule())
        self.assertEqual(dict(reference.driver_environment(), CHECKOUT_FIRST_SIGNAL='true'), candidate.driver_environment())
        for name, port in reference.ports.items():
            self.assertEqual(reference.service_options(name, name, port), candidate.service_options(name, name, port))

    def test_waited_calls_match_real_listener_observations_and_pending_ack_recovery(self):
        payload = ['mall_seckill_creation_read_extended_percent 100']
        for name, number in (('selected', 3), ('granted', 2), ('timeout', 1)):
            payload.append(f'mall_seckill_creation_read_extended_{name}_total {number}')
        for name, number in (('direct', 1), ('skipped', 0), ('timeout', 1), ('signalled', 1)):
            payload.append(f'mall_seckill_creation_read_total{{outcome="{name}"}} {number}')
        counts = paths.first_signal_counters('\n'.join(payload))
        row = dict(kind='probe', paid=4, launched=4, requests=dict(result=5, admission=1), audit_passed=True,
                   creation_wait_reads=3, delta=counts)
        paths.verify_first_signal(row, True)
        with self.assertRaises(RuntimeError):
            paths.verify_first_signal(row, False)
        for bad in (dict(row, creation_wait_reads=4), dict(row, requests=dict(result=4)),
                    dict(row, delta=dict(counts, first_extended_granted=4)),
                    dict(row, delta=dict(counts, first_signal_direct=0))):
            with self.assertRaises(RuntimeError):
                paths.verify_first_signal(bad, True)
        with self.assertRaises(RuntimeError):
            paths.first_signal_counters('\n'.join(payload[1:]))

    def test_retry_pacing_only_changes_the_buyer_delay_policy(self):
        reference = self.runner('gateway', 'checkout-quote', True)
        for second in (False, True):
            runner = self.runner('gateway', 'checkout-recheck', second)
            self.assertTrue(runner.data['quote_context'] and runner.data['combined_binding'])
            self.assertEqual(reference.schedule(), runner.schedule())
            self.assertEqual(dict(reference.driver_environment(), CHECKOUT_RETRY_PACING='earlier' if second else 'control'),
                             runner.driver_environment())
            for name, port in runner.ports.items():
                self.assertEqual(reference.service_options(name, name, port), runner.service_options(name, name, port))

    def test_failed_buyers_do_not_count_as_timing_samples_and_successful_arms_reconcile(self):
        ready = dict(ready=13, checkout=25)
        timing = dict(**ready, timer=8, http=4, other=1, both=3, coupon=6, order=8, requested=14)
        split = dict(quick=True, count=3, slow_count=1, mean=timing, slow=timing, receipt_reads=2, result_reads=4,
                     repeated_receipts=1, repeated_results=1, earlier_receipts=1, earlier_results=1)
        row = dict(paid=3, audit_passed=True, requests=dict(receipt=2, result=4),
                   journey_ms=dict(mean=ready, slowest_one_percent_mean=ready), retry_times=split)
        paths.verify_retry_times(row, True)
        for bad in (dict(split, quick=False), dict(split, count=4), dict(split, earlier_receipts=2),
                    dict(split, slow_count=2), dict(split, result_reads=3), dict(split, mean=dict(timing, timer=9)),
                    dict(split, slow=dict(timing, both=7)), dict(split, slow=dict(timing, checkout=100))):
            with self.assertRaises(RuntimeError):
                paths.verify_retry_times(dict(row, retry_times=bad), True)
        partial = dict(row, requests=dict(receipt=4, result=6))
        with self.assertRaises(RuntimeError):
            paths.verify_retry_times(partial, True)
        paths.verify_retry_times(dict(partial, audit_passed=False), True)
        with self.assertRaises(RuntimeError):
            paths.verify_retry_times(dict(row, retry_times=dict(split, quick=False)), False)

    def test_quote_context_secret_is_scoped_and_the_order_value_never_comes_from_the_driver(self):
        for enabled in (False, True):
            arm = self.runner('gateway', 'checkout-quote', enabled)
            arm.app_environment = {'PATH': os.environ['PATH']}
            self.assertEqual(enabled, arm.data['quote_context'])
            self.assertTrue(arm.data['combined_binding'])
            self.assertNotIn('MALL_QUOTE_CONTEXT_KEY', arm.driver_environment())
            self.assertEqual(str(enabled).lower(), arm.driver_environment()['CHECKOUT_QUOTE_CONTEXT'])
            for name in ('coupon', 'seckill', 'gateway', 'order'):
                options = arm.service_options(name, name, arm.ports[name])
                self.assertEqual(name in ('coupon', 'seckill'),
                                 '--mall.checkout.quote-context.enabled=' + str(enabled).lower() in options)
                self.assertEqual(enabled and name in ('coupon', 'seckill'),
                                 'MALL_QUOTE_CONTEXT_KEY' in arm.service_environment(name))
                if enabled:
                    self.assertNotIn(arm.context_key, str(options) + str(arm.data) + str(arm.driver_environment()))
            if enabled:
                self.assertEqual(arm.service_environment('coupon'), arm.service_environment('seckill'))

    def test_quote_lookup_timing_accounts_for_first_registration_and_rejects_lost_evidence(self):
        runner = self.runner('gateway', 'checkout-quote', False)
        timer = 'mall_internal_http:mall-order-service:getOrder:200'
        def sample(count, total):
            return {'coupon': {timer: dict(count=count, sum=total)}}
        with patch.object(lab.Runner, 'read_timers', side_effect=[
                {'coupon': {}}, sample(1, 0.05), sample(1, 0.05), sample(3, 0.12),
                {'coupon': {}}, sample(2, 0.12), sample(3, 0.1), {'coupon': {timer: {'count': 3}}}]):
            before = runner.read_timers()['coupon']
            after = runner.read_timers()['coupon']
            first = lab.profile.timer_delta(before, after)
            self.assertEqual(dict(count=1, total_ms=50, mean_ms=50), first[timer])
            self.assertEqual(2, lab.profile.timer_delta(runner.read_timers()['coupon'], runner.read_timers()['coupon'])[timer]['count'])
            for _ in range(4):
                with self.assertRaises(RuntimeError):
                    runner.read_timers()
        control = self.runner('gateway', 'checkout-bind', True)
        with patch.object(lab.Runner, 'read_timers', return_value={'coupon': {}}):
            self.assertEqual({'coupon': {}}, control.read_timers())

    def test_quote_validation_rejects_missing_or_contradictory_evidence(self):
        field = 'mall_internal_http:mall-order-service:getOrder:200'
        metric = 'mall_checkout_quote_context_total{outcome="issued"} 3'
        self.assertEqual({'quote_issued': 3}, paths.quote_counters(metric, True, ('issued',)))
        with self.assertRaises(RuntimeError):
            paths.quote_counters(metric, False, ('issued',))
        row = dict(audit_passed=True, paid=3, requests=dict(quote=3), timers={'coupon': {field: dict(count=3)}},
                   delta=dict(quote_issued=0, quote_used=0, quote_fallback=0))
        self.assertEqual(3, paths.check_quote_path(row, False)['rpc'])
        row['delta'].update(quote_issued=3, quote_used=2, quote_fallback=1)
        with self.assertRaises(RuntimeError):
            paths.check_quote_path(row, True)
        row['timers']['coupon'][field]['count'] = 1
        self.assertEqual(2, paths.check_quote_path(row, True)['used'])
        row['delta']['quote_issued'] = 1
        with self.assertRaises(RuntimeError):
            paths.check_quote_path(row, True)

    def test_binding_comparison_keeps_wallet_and_payment_paths_constant(self):
        original = self.runner('gateway', 'checkout-budget', True)
        for second in (False, True):
            subject = self.runner('gateway', 'checkout-bind', second)
            self.assertIs(second, subject.data['combined_binding'])
            self.assertEqual(subject.schedule(), original.schedule())
            self.assertEqual(subject.driver_environment(), original.driver_environment())
            self.assertFalse(subject.data['optimized_pricing'])
            for name, port in subject.ports.items():
                self.assertEqual(original.service_options(name, name, port), subject.service_options(name, name, port))
                expected = lab.pricing_flags(name, original.data['workload'], profile=original.data)
                if second and name in ('order', 'coupon'):
                    flag = '--mall.order.coupon.guarded-bind=' if name == 'order' else '--mall.coupon.lock.combined-prefetch='
                    expected[expected.index(flag + 'false')] = flag + 'true'
                self.assertEqual(expected, lab.pricing_flags(name, subject.data['workload'], profile=subject.data))

    def test_binding_digest_counts_affected_rows_and_excludes_other_mutations(self):
        with closing(sqlite3.connect(':memory:')) as db:
            db.execute("ATTACH DATABASE ':memory:' AS performance_schema")
            db.execute("CREATE TABLE performance_schema.events_statements_summary_by_digest "
                       "(SCHEMA_NAME TEXT, DIGEST_TEXT TEXT, SUM_ROWS_AFFECTED INTEGER)")
            db.create_function('IF', 3, lambda test, yes, no: yes if test else no)
            db.create_function('LOCATE', 2, lambda text, sql: sql.find(text) + 1)
            def query(statement):
                return '\n'.join(f'{key}\t{value}' for key, value in db.execute(statement))
            self.assertEqual(dict(bind_plain=0, bind_guarded=0), paths.binding_updates(query))
            raw = 'UPDATE ' + chr(96) + 'seckill_order' + chr(96) + ' SET coupon_id = ?, discount_amount = ?, pay_amount = ? WHERE user_id = ?'
            protected = raw + ' AND NOT EXISTS ( SELECT ? FROM local_channel_charge WHERE order_id = ? )'
            db.executemany('INSERT INTO performance_schema.events_statements_summary_by_digest VALUES (?,?,?)', [
                ('mall_order', raw, 2), ('mall_order', protected, 3), ('mall_order', protected, 0),
                ('mall_order', raw.replace('coupon_id = ?', 'coupon_id = CASE order_id END'), 7),
                ('mall_coupon', raw, 9), ('mall_order', 'UPDATE seckill_order SET status = ?', 11)])
            self.assertEqual(dict(bind_plain=2, bind_guarded=3), paths.binding_updates(query))
        for invalid in ('other 3', 'plain -1', 'guarded 1\nguarded 1'):
            with self.assertRaises(RuntimeError):
                paths.binding_updates(lambda _: invalid)

    def test_binding_evidence_requires_real_prefetch_hits_and_price_updates(self):
        arms = [('combined_prefetch', 'hit'), ('combined_prefetch', 'miss'),
                ('lookup_existing', 'miss'), ('load_coupon', 'hit')]
        for second in (False, True):
            payload = '\n'.join(f'mall_coupon_lock_stage_calls_total{{result="{r}",stage="{s}"}} {value}'
                                for (s, r), value in zip(arms, [3, 0, 0, 0] if second else [0, 0, 3, 3]))
            delta = paths.binding_lookups(payload)
            delta.update(bind_plain=0 if second else 3, bind_guarded=3 if second else 0,
                         hits_batch_quota_read=0, hits_optimistic_confirm=0)
            row = dict(planned=3, paid=3, audit_passed=True, delta=delta)
            paths.check_binding_reads(row, second)
            for bad in (dict(delta, bind_plain=0, bind_guarded=0), dict(delta, combined_prefetch_miss=1),
                        dict(delta, hits_optimistic_confirm=1), dict(delta, combined_prefetch_hit=0,
                                                                     lookup_existing_miss=0, load_coupon_hit=0)):
                with self.assertRaises(RuntimeError):
                    paths.check_binding_reads(dict(row, delta=bad), second)
            with self.assertRaises(RuntimeError):
                paths.binding_lookups(payload.replace(' 3', ' -1'))

    def test_deadline_comparison_changes_only_the_budget_for_the_same_buyers(self):
        reference = self.runner('gateway', 'checkout-lean', True)
        for second in (False, True):
            active = self.runner('gateway', 'checkout-budget', second)
            self.assertEqual(350 if second else 250, active.data['grace_deadline_ms'])
            self.assertEqual(active.driver_environment(), reference.driver_environment())
            self.assertEqual(active.schedule(), reference.schedule())
            for name, port in active.ports.items():
                options = active.service_options(name, name, port)
                if name == 'coupon':
                    options.remove('--mall.coupon.issue.extended-delivery-budget=' + str(second).lower())
                self.assertEqual(reference.service_options(name, name, port), options)
            with patch.object(paths.cloud_claims, 'ledger_measurements', return_value={}):
                with self.assertRaisesRegex(RuntimeError, 'Unexpected coupon wait budget'):
                    active.observed_coupon_counters('mall_coupon_issue_receipt_grace_deadline_ms '
                                                    + ('250' if second else '350'))

    def test_parallel_readiness_excludes_failures_and_counts_overlapping_time_once(self):
        paths.check_ready_split(dict(paid=0, parallel_ready=None))
        order = dict(count=2, p50=100, p95=200, p99=200)
        split = dict(count=2, order_last=1, coupon_last=1, tied=0, coupon_ms=order, order_ms=order,
                     mean_ms=dict(overlap=100, coupon_tail=45, order_tail=5, dispatch=1))
        row = dict(paid=2, journey_ms=dict(samples=2, mean=dict(ready=151)), parallel_ready=split)
        paths.check_ready_split(row)
        for invalid in (None, dict(split, count=3), dict(split, order_last=2), dict(split, tied=-1),
                        dict(split, mean_ms=dict(split['mean_ms'], overlap=101)),
                        dict(split, coupon_ms=dict(order, p50=250))):
            with self.assertRaises(RuntimeError):
                paths.check_ready_split(dict(row, parallel_ready=invalid))

    def test_node_comparison_requires_matched_stacks_and_evidence_from_both_arms(self):
        control = self.runner('gateway', 'checkout-node', False).data
        candidate = self.runner('gateway', 'checkout-node', True).data
        for data, inline in ((control, False), (candidate, True)):
            delta = dict(activity_denied_local=0, activity_denied_reserve=0, activity_denied_both=0)
            delta["seckill-buy_saturated_activity"] = 0
            times = dict(redis_reserve=dict(count=300, outcomes=dict(ok=300), mean_ms=8))
            if not inline:
                times['redis_run_id'] = dict(count=300, mean_ms=3)
            delta.update(poll_calls=3, bulk_orders=10, hits_batch_quota_read=0, hits_optimistic_confirm=0,
                         **{'order-confirmed-pay_concurrency': 0})
            row = dict(kind='probe', scope='journey', rate=10, seconds=30, planned=300, first=510000000,
                       delta=delta, paid=300, admission_times=times, status='completed', expiry_confirmed=True,
                       audit_passed=True, template_closed=True, missed_lag_samples=0, verified_payments=300,
                       steady=dict(eligible=True, effective_inflight=5, paid_tps=10), including_tail_tps=9.8,
                       sql_statements={'mall_order:COMMIT:other': dict(count=220)}, consumer_seconds=30,
                       consumer_activity=dict(legacy=dict(fetch=30), sql=dict(fetch=30)),
                       buyer_outcomes=dict(paid=300), latency_ms={})
            data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={}, stages=[row])
        compared, = paths.compare_profiles(control, candidate)
        self.assertEqual(300, compared['reference']['identity_requests'])
        self.assertEqual(0, compared['tuned']['identity_requests'])
        self.assertTrue(compared['reference']['eligible'])
        candidate['stages'][0]['audit_passed'] = False
        unmatched, = paths.compare_profiles(control, candidate)
        self.assertFalse(unmatched['tuned']['eligible'])
        with tempfile.TemporaryDirectory() as directory:
            summary = Path(directory) / 'summary.md'
            with patch.dict(os.environ, GITHUB_STEP_SUMMARY=str(summary)):
                lab.publish_summary(dict(stages=[], profile_comparison=[unmatched]))
            text = summary.read_text(encoding='utf8')
            self.assertIn('| reference | True | 300 | 220 | 0 | 220 | 2.0 | 0 |', text)
            self.assertIn('| tuned | False | 300 | 220 | 0 | 220 | 2.0 | 0 |', text)
        candidate['check_serving_node'] = False
        with self.assertRaises(RuntimeError):
            paths.compare_profiles(control, candidate)

    def test_rejection_breakdown_reconciles_the_activity_counter_without_counting_route_misses(self):
        payload = '\n'.join(f'mall_gateway_adaptive_activity_rejected_total{{reason="{key}",route="seckill-buy",}} {n}'
                            for key, n in (('local', 4), ('both', 2), ('reserve', 3)))
        counts = self.runner('gateway', 'checkout-fence', True).observed_gateway_counters(payload)
        self.assertEqual({}, self.runner('gateway', 'checkout-wallet', True).observed_gateway_counters(''))
        self.assertEqual({'held': None, 'local': None, 'allowance': None}, paths.activity_snapshot(payload))
        counts.update({'seckill-buy_saturated_activity': 9, 'seckill-buy_saturated_route': 23})
        self.assertEqual(dict(local=4, reserve=3, both=2), paths.activity_totals(dict(delta=counts)))
        counts['seckill-buy_saturated_activity'] += 1
        with self.assertRaises(RuntimeError):
            paths.activity_totals(dict(delta=counts))
        with self.assertRaises(RuntimeError):
            paths.activity_counters(payload.replace('local', 'unknown'))
        with self.assertRaises(RuntimeError):
            paths.activity_counters(payload.replace(' 4', ' -1'))

    def test_query_pressure_samples_preserve_missing_discovery_and_distinguish_buyer_rejections(self):
        payload = [f'mall_gateway_result_unavailable_total{{reason="{reason}"}} {i}'
                   for i, reason in enumerate(lab.RESULT_FAILURES)]
        payload.extend(['mall_gateway_adaptive_saturated_total{route="seckill-buy",scope="route"} 2',
                        'mall_gateway_adaptive_saturated_total{route="seckill-buy",scope="activity"} 7',
                        'mall_gateway_adaptive_limit{route="seckill-read"} 128',
                        'mall_gateway_adaptive_inflight{route="seckill-read"} 12',
                        'mall_gateway_discovery_selection_total{client="mall-seckill-service",outcome="empty"} 60'])
        first = paths.query_sample('\n'.join(payload))
        self.assertIsNone(first['empty'])
        self.assertEqual((128, 12, 7, 2), tuple(first[k] for k in ('limit', 'inflight', 'buy_activity', 'buy_route')))
        self.assertEqual(1, first['result_503']['result_503_breaker_open'])
        payload.append('mall_gateway_discovery_selection_total{client="mall-seckill-query",outcome="empty"} 3')
        current = paths.query_sample('\n'.join(payload))
        self.assertEqual(3, current['empty'])
        self.assertIsNone(current['isolated'])
        counted = paths.query_sample('\n'.join(payload + [
            'mall_gateway_discovery_selection_total{client="mall-seckill-query",outcome="isolated"} 1']))
        self.assertEqual(1, counted['isolated'])
        with self.assertRaises(RuntimeError):
            paths.query_sample('\n'.join(payload).replace('activity"} 7', 'activity"} -1'))

    def test_fence_observation_keeps_a_single_protected_stack_without_changing_wallet_or_polling(self):
        for route in ('direct', 'gateway'):
            with self.assertRaises(RuntimeError):
                self.runner(route, 'checkout-fence', False)
        reference = self.runner('gateway', 'checkout-wallet', True)
        runner = self.runner('gateway', 'checkout-fence', True)
        self.assertEqual(reference.schedule(), runner.schedule())
        self.assertFalse(runner.profiling or runner.sales_trial or runner.ledger_trial)
        self.assertTrue(runner.data['prepared_wallet'] and runner.data['coupon_trial'])
        self.assertEqual(reference.driver_environment(), runner.driver_environment())
        for name, port in runner.ports.items():
            self.assertEqual(reference.service_options(name, name, port), runner.service_options(name, name, port))

    def test_admission_timers_match_shared_reads_and_exclude_unknown_tags_or_recovery(self):
        def snapshot(n):
            pairs = [('fence_pre_lock_wait', 'shared', 2), ('fence_pre_lock_wait', 'sync', 1),
                     ('fence_pre_sync', 'shared', 2), ('fence_pre_sync', 'sync', 1),
                     ('redis_reserve', 'ok', 3), ('kafka_produce', 'ok', 3),
                     ('fence_arbitrate_lock_wait', 'ok', 3), ('fence_arbitrate_sync', 'ok', 3),
                     ('unknown', 'ok', 100), ('kafka_produce', 'unbounded', 100)]
            samples = [f'{lab.profile.FENCE_TIMER}_seconds_{op}{{flow="{flow}",stage="{stage}",outcome="{status}"}} {value}'
                       for stage, status, size in pairs for flow in ('purchase', 'recovery')
                       for op, value in (('sum', n * size * 0.01), ('count', n * size))]
            return lab.profile.timer_snapshot('\n'.join(samples))

        times = lab.profile.timer_delta(snapshot(1), snapshot(2))
        row = dict(paid=3, audit_passed=True, timers=dict(seckill=times))
        stages = paths.admission_times(row)
        self.assertEqual(8, len(times))
        self.assertEqual(dict(shared=2, sync=1), stages['fence_pre_sync']['outcomes'])
        self.assertEqual(10.0, stages['kafka_produce']['mean_ms'])
        times[lab.profile.FENCE_TIMER + ':purchase:fence_pre_sync:sync']['count'] += 1
        with self.assertRaisesRegex(RuntimeError, 'Inconsistent pre-reservation'):
            paths.admission_times(row)
        times.clear()
        with self.assertRaisesRegex(RuntimeError, 'Missing purchase'):
            paths.admission_times(row)
        self.assertEqual({}, paths.admission_times(dict(row, audit_passed=False)))

    def test_ledger_uses_direct_wallets_on_both_sides_and_requires_real_inserts(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-ledger', False)
        baseline = self.runner('gateway', 'checkout-wallet', True)
        payload = 'mall_coupon_issue_wallet_prepared 1\nmall_coupon_issue_wallet_bound_total 600'
        extra = '\nmall_coupon_issue_ledger_prepared 1\nmall_coupon_issue_ledger_lookups_total 601'
        extra += '\nmall_coupon_issue_ledger_inserts_total 600'
        arms = []
        for second in (False, True):
            runner = self.runner('gateway', 'checkout-ledger', second)
            self.assertEqual(runner.schedule(), baseline.schedule())
            self.assertTrue(runner.data['prepared_wallet'])
            self.assertFalse(runner.sales_trial or runner.profiling or runner.data['optimized_pricing'])
            self.assertEqual(second, runner.data['prepared_ledger'])
            active = payload + extra if second else payload
            counts = runner.observed_coupon_counters(active)
            self.assertEqual(600, counts['wallet_bound'])
            self.assertEqual(601 if second else None, counts.get('ledger_lookups'))
            with self.assertRaises(RuntimeError):
                runner.observed_coupon_counters(payload if second else payload + extra)
            for role, port in runner.ports.items():
                expected = baseline.service_options(role, role, port)
                if role == 'coupon':
                    expected.append('--mall.coupon.issue.prepared-ledger=' + str(second).lower())
                self.assertCountEqual(expected, runner.service_options(role, role, port))
            row = dict(kind='probe', scope='journey', rate=20, seconds=30, planned=600, first=510000000,
                       paid=600, verified_payments=600, status='completed', buyer_outcomes=dict(paid=600),
                       expiry_confirmed=True, template_closed=True, audit_passed=True, missed_lag_samples=0,
                       consumer_seconds=30, consumer_activity=dict(legacy=dict(fetch=20), sql=dict(fetch=45)),
                       latency_ms={}, requests={}, timers=dict(coupon={}), cores=dict(coupon=0.3),
                       delta=dict(poll_calls=530, bulk_orders=120, hits_batch_quota_read=0, hits_optimistic_confirm=0,
                                  **counts, **{'order-confirmed-pay_concurrency': 0}), sql_statements={},
                       steady=dict(eligible=True, effective_inflight=12, paid_tps=20), including_tail_tps=19)
            runner.data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={}, stages=[row])
            arms.append(runner.data)
        result, = paths.compare_profiles(*arms)
        self.assertIsNone(result['reference']['inserted'])
        self.assertEqual(600, result['tuned']['inserted'])
        arms[1]['stages'][0]['delta']['ledger_inserts'] = 599
        with self.assertRaises(RuntimeError):
            paths.compare_profiles(*arms)

    def test_sales_probe_changes_one_writer_and_checks_usage_on_paid_orders(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-sales', False)
        control, candidate = [self.runner('gateway', 'checkout-sales', arm) for arm in (False, True)]
        for runner, enabled in ((control, False), (candidate, True)):
            self.assertEqual(runner.schedule(), paths.path_schedule())
            self.assertEqual(enabled, runner.data['fast_sales'])
            self.assertTrue(runner.data['prepared_wallet'])
            self.assertFalse(runner.data['optimized_pricing'])
            self.assertFalse(runner.prebound)
            self.assertIn('--mall.coupon.issue.prepared-wallet=true',
                          runner.service_options('coupon', 'coupon', runner.ports['coupon']))
            sales = runner.service_options('seckill', 'seckill', runner.ports['seckill'])
            self.assertIn('--mall.seckill.sales.fast-insert=' + str(enabled).lower(), sales)
        row = dict(kind='probe', scope='journey', rate=20, seconds=30, planned=600, first=510000000,
                   paid=600, verified_payments=600, status='completed', buyer_outcomes=dict(paid=600),
                   expiry_confirmed=True, template_closed=True, audit_passed=True, missed_lag_samples=0,
                   consumer_seconds=30, consumer_activity=dict(legacy=dict(fetch=20), sql=dict(fetch=45)),
                   latency_ms={}, requests={}, sales_links=dict(orders=600, paid=600, released=0),
                   delta=dict(poll_calls=530, bulk_orders=120, hits_batch_quota_read=0, hits_optimistic_confirm=0,
                              sales_batches=0, sales_rows=0, sales_rereads=0, blocked_sales_overdue=0, wallet_bound=600,
                              **{'order-confirmed-pay_concurrency': 0}),
                   timers=dict(coupon={}), cores=dict(coupon=0.3, seckill=0.2),
                   sql_statements={'mall_seckill:SELECT:seckill_sold_contribution': dict(count=310)},
                   steady=dict(eligible=True, effective_inflight=12, paid_tps=20), including_tail_tps=19)
        for runner in (control, candidate):
            runner.data.update(passed=True, phase='checkout path reconciled', observed_limits={}, durability={}, stages=[row])
        with self.assertRaisesRegex(RuntimeError, 'fast path coverage'):
            paths.compare_profiles(control.data, candidate.data)
        candidate.data['stages'] = [dict(row, delta=dict(row['delta'], sales_rows=600, sales_batches=310),
                                         sql_statements={})]
        result, = paths.compare_profiles(control.data, candidate.data)
        self.assertEqual(310, result['reference']['reads_contribution'])
        self.assertEqual(0, result['tuned']['reads_contribution'])
        self.assertEqual(600, result['tuned']['fast'])
        with self.assertRaises(RuntimeError):
            paths.compare_profiles(control.data, dict(candidate.data, prepared_wallet=False))

    def test_sales_gauges_and_exact_per_order_postings(self):
        payload = '\n'.join('mall_seckill_sales_fast_' + key + ' ' + str(n) for key, n in
                            [('enabled', 1), ('batches_total', 2), ('rows_total', 5), ('rereads_total', 1)])
        self.assertEqual(5, paths.sales_counters(payload, True)['sales_rows'])
        for invalid in (payload.replace('enabled 1', 'enabled 0'), payload.replace('rows_total', 'other')):
            with self.assertRaises(RuntimeError):
                paths.sales_counters(invalid, True)
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript("""
            ATTACH DATABASE ':memory:' AS mall_order;
            ATTACH DATABASE ':memory:' AS mall_seckill;
            CREATE TABLE mall_order.seckill_order(activity_id,order_id,user_id,quantity,status,stock_restored,event_flags);
            CREATE TABLE mall_seckill.seckill_sold_contribution(activity_id,order_id,quantity);
            INSERT INTO mall_order.seckill_order VALUES (7,'A',510000000,1,1,0,0),(7,'B',510000001,1,2,1,0);
            INSERT INTO mall_seckill.seckill_sold_contribution VALUES (7,'A',1),(7,'B',0);
        """)

        def sql(query):
            return ' '.join(map(str, db.execute(query.replace(' AS BINARY)', ' AS BLOB)')).fetchone()))

        row = dict(activity=7, template=9, first=510000000, planned=2)
        self.assertEqual(dict(orders=2, paid=1, released=1), paths.verify_sales_links(sql, row, 2, 1))
        for change in ("UPDATE mall_seckill.seckill_sold_contribution SET quantity=1-quantity",
                       "UPDATE mall_seckill.seckill_sold_contribution SET order_id='a' WHERE order_id='A'",
                       "UPDATE mall_order.seckill_order SET stock_restored=0 WHERE order_id='B'",
                       "UPDATE mall_order.seckill_order SET event_flags=1",
                       "UPDATE mall_order.seckill_order SET user_id=510000002"):
            db.execute(change)
            with self.assertRaises(RuntimeError):
                paths.verify_sales_links(sql, row, 2, 1)
            db.rollback()

    def test_jdbc_session_changes_only_the_database_driver_flag(self):
        with self.assertRaises(RuntimeError):
            self.runner('direct', 'checkout-jdbc', False)
        for second in (False, True):
            runner = self.runner('gateway', 'checkout-jdbc', second)
            self.assertIn('gateway', runner.ports)
            self.assertTrue(runner.data['coupon_trial'])
            self.assertFalse(runner.data['creation_pair'] or runner.data['order_wait_trial'])
            for name, port in runner.ports.items():
                active = runner.service_options(name, name, port)
                driver = [flag for flag in active if 'useLocalSessionState' in flag]
                self.assertEqual([] if name == 'gateway' else [
                    '--spring.datasource.hikari.data-source-properties[useLocalSessionState]=' + str(second).lower()], driver)

    def test_buyer_counts_verify_ownership_and_unpaid_release(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript("""
            ATTACH DATABASE ':memory:' AS mall_coupon;
            ATTACH DATABASE ':memory:' AS mall_order;
            CREATE TABLE mall_order.seckill_order(user_id INTEGER, activity_id INTEGER);
            CREATE TABLE mall_coupon.user_coupon(user_id INTEGER, template_id INTEGER);
            INSERT INTO mall_order.seckill_order VALUES (510000000,2),(510000001,2),(510000002,2),(510000015,7);
            INSERT INTO mall_coupon.user_coupon VALUES (510000000,4),(510000001,4),(510000003,4),(510000017,9);
        """)

        def sql(query):
            return ' '.join(map(str, db.execute(query).fetchone()))

        row = dict(activity=2, template=4, planned=6, launched=5, first=510000000,
                   final_counts=dict(orders=3, wallet=3), expiry_confirmed=True, verified_payments=1,
                   settlement_states=dict(ledger=dict(locked=1)),
                   unpaid_recovery=dict(complete=True, returned=2, unlocked=1, still_locked=0))
        self.assertEqual(dict(paid=1, both_unpaid=1, order_only=1, coupon_only=1, neither=1, not_launched=1),
                         paths.buyer_outcomes(sql, row))
        with self.assertRaises(RuntimeError):
            paths.buyer_outcomes(sql, dict(row, unpaid_recovery=dict(complete=False)))
        db.execute('UPDATE mall_coupon.user_coupon SET user_id=510000000 WHERE user_id=510000003')
        with self.assertRaises(RuntimeError):
            paths.buyer_outcomes(sql, row)
        db.execute('UPDATE mall_coupon.user_coupon SET user_id=510000006 WHERE user_id=510000000')
        with self.assertRaises(RuntimeError):
            paths.buyer_outcomes(sql, row)

    def test_compare_only_matched_inputs_and_keep_rejected_stages(self):
        def sample(rate, paid, rejects, shed):
            delta = {'coupon-claim_priority_shed': shed, 'seckill-buy_priority_shed': shed,
                     'seckill-buy_priority_observed': 0, 'coupon-claim_priority_observed': 0,
                     'order-confirmed-pay_concurrency': rejects}
            return dict(kind='probe', scope='journey', rate=rate, seconds=30, planned=rate * 30, first=510000000,
                        status='incomplete', delta=delta, requests=dict(pay=paid + rejects), paid=paid,
                        buyer_outcomes=dict(paid=paid), steady=dict(paid_tps=paid / 30), including_tail_tps=paid / 31,
                        delivery_overdue_samples=0, admission_samples=[dict(intake_percent=75)])
        a = self.runner('gateway', 'checkout-intake', False).data
        b = self.runner('gateway', 'checkout-intake', True).data
        for data in a, b:
            data.update(passed=True, phase='checkout path reconciled', durability={}, observed_limits={})
        a['stages'] = [sample(40, 1080, 120, 0)]
        b['stages'] = [sample(40, 1100, 10, 90), sample(60, 1150, 200, 450)]
        result, = paths.compare_intake(a, b)
        self.assertTrue(result['exercised'])
        self.assertEqual((20, -110), (result['paid_delta'], result['pay_rejection_delta']))
        self.assertFalse(result['enforce']['eligible'])
        self.assertEqual(180, result['enforce']['intake_rejected'])
        b['stages'] = [sample(40, 1100, 10, 0)]
        self.assertFalse(paths.compare_intake(a, b)[0]['exercised'])
        for change in (dict(revision='other'), dict(partitions=8), dict(stages=[]), dict(route='direct'),
                       dict(stages=[dict(b['stages'][0], first=540000000)])):
            with self.assertRaises(RuntimeError):
                paths.compare_intake(a, dict(b, **change))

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

    def test_short_single_gets_three_fresh_empty_samples_without_sending_more_traffic(self):
        runner = self.runner('gateway')
        row = self.canary()
        row['admission_samples'][1] = dict(orders=0, sales=1, covered=True, ready=True)
        previous = row['admission_samples'].copy()
        self.assertFalse(paths.cold_canary_recovered(row))
        with patch.object(paths.time, 'sleep'), patch.object(runner, 'check_apps'), patch.object(runner, 'save'), patch.object(
                runner, 'delivery_sample', return_value=(0, previous[-1])) as sample, patch.object(runner, 'measure_stage') as measure:
            self.assertTrue(runner.check_cold_drain(row))
            self.assertEqual(3, sample.call_count)
            self.assertEqual(3, len(row['post_canary_samples']))
            self.assertEqual(previous, row['admission_samples'])
            measure.assert_not_called()

    def test_cold_drain_refuses_missing_or_renewed_lag_and_never_extends_probes(self):
        runner = self.runner('direct')
        for lag, bad in ((None, dict(covered=False)), (0, dict(orders=0, sales=1, ready=True, covered=True)),
                         (1, dict(orders=1, sales=0, ready=False, covered=True))):
            row = self.canary()
            row['admission_samples'].pop()
            with patch.object(paths.time, 'sleep'), patch.object(runner, 'check_apps'), patch.object(runner, 'save'), patch.object(
                    runner, 'delivery_sample', return_value=(lag, bad)) as sample:
                self.assertFalse(runner.check_cold_drain(row))
                self.assertFalse(runner.check_cold_drain(dict(row, kind='probe')))
                sample.assert_called_once()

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

    def test_cost_case_buyer_outcomes_are_scoped_to_cost_experiment(self):
        plain_row = dict(
            activity='20', template='30', first=510000000, cost_case='plain', planned=6, launched=5,
            verified_payments=3, final_counts=dict(orders=4, wallet=0), expiry_confirmed=True,
            settlement_states=dict(ledger=dict(locked=0)),
            unpaid_recovery=dict(complete=True, returned=1, unlocked=0, still_locked=0),
        )
        with self.assertRaisesRegex(RuntimeError, 'component-wallet-cost'):
            paths.buyer_outcomes(lambda _: '4 4 0 0 0', plain_row)
        self.assertEqual(
            dict(paid=3, both_unpaid=0, order_only=1, coupon_only=0, neither=1, not_launched=1),
            paths.buyer_outcomes(lambda _: '4 4 0 0 0', plain_row, experiment='component-wallet-cost'),
        )
        with self.assertRaises(RuntimeError):
            paths.buyer_outcomes(lambda _: '4 4 1 1 0', plain_row, experiment='component-wallet-cost')

        held_row = dict(
            activity='20', template='30', first=510000000, cost_case='held', planned=6, launched=5,
            verified_payments=3, final_counts=dict(orders=4, wallet=6), expiry_confirmed=True,
            settlement_states=dict(ledger=dict(locked=1)),
            unpaid_recovery=dict(complete=True, returned=1, unlocked=1, still_locked=0),
        )
        with self.assertRaisesRegex(RuntimeError, 'component-wallet-cost'):
            paths.buyer_outcomes(lambda _: '6 4 6 4 0', held_row)
        self.assertEqual(
            dict(paid=3, both_unpaid=1, order_only=0, coupon_only=1, neither=0, not_launched=1),
            paths.buyer_outcomes(lambda _: '6 4 6 4 0', held_row, experiment='component-wallet-cost'),
        )
        with self.assertRaises(RuntimeError):
            paths.buyer_outcomes(lambda _: '5 4 5 4 0', held_row, experiment='component-wallet-cost')
