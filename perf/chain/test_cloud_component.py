import json
import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch

import cloud_component as module


class CaptureTest(unittest.TestCase):
    @staticmethod
    def delta(n, **changes):
        return dict(capture_singles=n, capture_batches=0, capture_batched=0, capture_queued=n, capture_failures=0,
                    capture_fallback=0, capture_bypass=0, capture_queue_capacity=0, capture_queue_timeout=0,
                    capture_queue_interrupted=0, guarded_committed=n) | changes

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
        for suite in ('component-pay', *module.POLL_ARMS):
            self.assertEqual(module.payment_plan(suite), module.PLAN)
        for suite in module.CAPTURE_TRIALS:
            self.assertEqual(module.payment_plan(suite), (*module.PLAN[:-2], (1500, 20), (2000, 20)))

    def test_capture_arms_change_only_the_selected_setting_from_long_polling(self):
        for suite, workers, limits in [('component-pay-workers', (1, 2), None),
                                       ('component-pay-workers-reverse', (2, 1), None),
                                       ('component-pay-width', (1, 1), (16, 32)),
                                       ('component-pay-width-reverse', (1, 1), (32, 16))]:
            for second in (False, True):
                port = module.lab.listener_ports(second)[0]['order']
                long_poll = 'component-pay-poll' if second else 'component-pay-poll-reverse'
                runner = object.__new__(module.DirectPayment)
                runner.lanes = 1
                base = dict(workload='component-pay', batch_limit=16, buckets=1)
                with patch.object(module.lab, 'PORTS', module.lab.listener_ports(second)[0]):
                    runner.data = base | module.payment_arm(long_poll, second)
                    reference = runner.service_options('order', 'order', port)
                    runner.data = base | module.payment_arm(suite, second)
                    options = runner.service_options('order', 'order', port)
                expected = [flag.replace('capture-workers=1', f'capture-workers={workers[second]}') for flag in reference]
                if limits:
                    expected.append(f'--mall.order.payment.guarded-batch-limit={limits[second]}')
                self.assertCountEqual(expected, options)
                self.assertEqual((runner.data['capture_workers'], runner.data['capture_batch_limit'],
                                  runner.data['capture_queue_limit'], runner.data['capture_wait_ms']),
                                 (workers[second], limits[second] if limits else 16, 64, 120))
                runner.data['capture_workers'] = 3 - workers[second]
                with self.assertRaises(RuntimeError):
                    runner.service_options('order', 'order', port)

    def test_merchant_pair_retains_capture_limit_and_distinguishes_committed_wide_rows(self):
        for suite, limits in module.MERCHANT_ARMS.items():
            first = self.simulate(suite)
            second = self.simulate(suite, first)
            for report, limit in zip((first, second), limits):
                self.assertEqual(limit, report['batch_limit'])
                self.assertTrue(report['capture_assist'])
                self.assertEqual(16, report['capture_batch_limit'])
                self.assertEqual(2, report['capture_workers'])
                item = second['comparison'][f'merchant-{limit}'][-1]['posting']
                self.assertEqual(32 if limit == 32 else 0, item['large_rows'])
                last = report['stages'][-1]
                for changed in (dict(merchant_large_rows=33), dict(merchant_large_batches=2), dict(bulk_orders=1)):
                    with self.assertRaises(RuntimeError):
                        module.merchant_evidence(last | dict(delta=last['delta'] | changed), limit)
            with self.assertRaises(RuntimeError):
                module.verify_reference(first | dict(batch_limit=limits[1]), second)

    def test_assist_arms_retain_one_or_two_workers_and_verify_actual_promotions(self):
        for suite, maxima in module.ASSIST_ARMS.items():
            first = self.simulate(suite)
            second = self.simulate(suite, first)
            for index, report in enumerate((first, second)):
                enabled = maxima[index] == 2
                self.assertEqual(enabled, report['capture_assist'])
                self.assertEqual(maxima[index], report['capture_workers'])
                key = 'assist' if enabled else 'single'
                self.assertEqual(int(enabled), second['comparison'][key][-1]['assist']['starts'])
                trial = object.__new__(module.DirectPayment)
                trial.data = report | dict(buckets=1)
                trial.lanes = 1
                with patch.object(module.lab, 'PORTS', module.lab.listener_ports(bool(index))[0]):
                    flags = trial.service_options('order', 'order', report['order_port'])
                self.assertIn('--mall.order.payment.capture-assist=' + str(enabled).lower(), flags)
                self.assertIn('--mall.order.payment.capture-workers=' + str(maxima[index]), flags)
                last = report['stages'][-1]
                for invalid in (-1, last['planned'] + 1):
                    with self.assertRaises(RuntimeError):
                        module.assist_evidence(last | dict(delta=dict(assist_starts=invalid)), enabled)
                if enabled:
                    with self.assertRaises(RuntimeError):
                        module.assist_evidence(last, False)

    def test_payment_submit_modes_change_only_guard_on_identically_observed_orders(self):
        for suite, expected in module.SUBMIT_ARMS.items():
            for second in (False, True):
                runner = object.__new__(module.DirectPayment)
                runner.lanes = 1
                port = module.lab.listener_ports(second)[0]['order']
                base = dict(workload='component-pay', batch_limit=16, buckets=1)
                control = 'component-pay-poll' if second else 'component-pay-poll-reverse'
                with patch.object(module.lab, 'PORTS', module.lab.listener_ports(second)[0]):
                    runner.data = base | module.payment_arm(control, second)
                    fixed = runner.service_options('order', 'order', port)
                    runner.data = base | module.payment_arm(suite, second)
                    actual = runner.service_options('order', 'order', port)
                self.assertCountEqual(fixed + ['--mall.order.checkout-observation.enabled=true',
                                              '--mall.submit.local-inflight=' + str(expected[second] == 'local').lower()], actual)
            first = self.simulate(suite)
            second = self.simulate(suite, first)
            self.assertEqual(tuple(second['comparison']), expected)
            last = first['stages'][-1]
            with self.assertRaises(RuntimeError):
                module.submit_evidence(last, expected[1])
            with self.assertRaises(RuntimeError):
                module.submit_evidence(last | dict(timers={}), expected[0])
            with self.assertRaises(RuntimeError):
                module.verify_reference(first | dict(submit_scope=expected[1]), second)

    def test_both_poll_orders_change_only_compatibility_settings(self):
        for suite, arms in [('component-pay-poll', ('default', 'long')),
                            ('component-pay-poll-reverse', ('long', 'default')),
                            ('component-pay', (None, None))]:
            for second in (False, True):
                runner = object.__new__(module.DirectPayment)
                runner.lanes = 1
                runner.data = dict(module.payment_arm(suite, second), workload='component-pay', batch_limit=16, buckets=1)
                port = 24183 if second else 23183
                self.assertEqual((arms[second], port), (runner.data['fetch_arm'], runner.data['order_port']))
                with patch.object(module.lab, 'PORTS', module.lab.listener_ports(second)[0]):
                    options = runner.service_options('order', 'order', port)
                self.assertIn(f'--server.port={port}', options)
                for flag in ('merchant-workers=2', 'merchant-batch-size=16', 'capture-workers=1'):
                    self.assertEqual(options.count('--mall.order.payment.' + flag), 1)
                self.assertIn('--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true', options)
                batched = str(arms[second] is not None or second).lower()
                for flag in ('capture-batches=', 'guarded-batches='):
                    self.assertIn('--mall.order.payment.' + flag + batched, options)
                expected = module.background.settings(arms[second] == 'long') if arms[second] else []
                self.assertEqual(expected, [v for v in options if v.startswith('--mall.order.kafka.')])
        with self.assertRaises(RuntimeError):
            module.payment_arm('component-poll', True)

    @staticmethod
    def payload(step):
        groups = module.background.GROUPS | {'merchant': module.merchant.GROUP}
        lines = ['mall_order_payment_merchant_batch_limit 16']
        for kind, group in groups.items():
            assigned = 4 if kind == 'merchant' else 1
            for n in range(8 // assigned):
                tags = f'client_id="consumer-{group}-{n}"'
                count = step * dict(legacy=10, sql=5, current=1, merchant=1000)[kind]
                lines.append(f'kafka_consumer_coordinator_assigned_partitions{{{tags}}} {assigned}')
                lines.append(f'kafka_consumer_fetch_manager_fetch_total{{{tags}}} {count}')
        return '\n'.join(lines)

    def test_order_fetch_rates_exclude_payment_topic_and_detect_reassignments(self):
        before, after = [module.order_fetches(self.payload(i)) for i in (1, 2)]
        values = module.fetch_activity(before, after, 4)
        self.assertEqual(dict(legacy=80, sql=40, current=8), {k: v['fetch'] for k, v in values.items()})
        self.assertEqual(values['current']['per_second'], 2)
        for bad in [dict(after, consumer_legacy_fetch_5=1), dict(after, consumer_current_fetch_15=0), before]:
            with self.assertRaises(RuntimeError):
                module.fetch_activity(before, bad, 4)
        for group in (module.merchant.GROUP, *module.background.GROUPS.values()):
            with self.assertRaises(RuntimeError):
                module.order_fetches(self.payload(2).replace(group + '-0', 'other-0'))

    def test_stop_reasons_preserve_warmup_and_merchant_limits(self):
        row = dict(planned=100, captured=100, settled_on_time=True, seconds=5, debt=dict(overloaded=None),
                   steady=dict(eligible=False, reasons=['stage_too_short']))
        self.assertEqual([], module.stop_reasons(row))
        self.assertEqual(['merchant_settlement_deadline'], module.stop_reasons(dict(row, settled_on_time=False)))
        row.update(seconds=20, steady=dict(eligible=True, reasons=[]))
        self.assertEqual(['insufficient_ledger_samples'], module.stop_reasons(row))
        self.assertEqual(['merchant_backlog'], module.stop_reasons(dict(row, debt=dict(overloaded=True))))
        row.update(debt=dict(overloaded=False))
        self.assertEqual([], module.stop_reasons(row))
        row.update(captured=80, stop_at=dict(reason='late'), steady=dict(eligible=False, reasons=['incomplete_launch']))
        self.assertEqual(['late', 'incomplete_launch'], module.stop_reasons(row))

    def test_capture_queue_distinguishes_bounded_single_fallback_from_overload_and_failure(self):
        row = dict(planned=100, launched=100, posted=100, captured=100, unknown_confirmed=0, seconds=20,
                   settled_on_time=True, steady=dict(eligible=True), debt=dict(overloaded=False))
        delta = self.delta(100, capture_singles=20, capture_batched=80, capture_batches=5,
                           capture_bypass=5, capture_queue_capacity=3, capture_queue_timeout=2)
        row['capture_evidence'] = module.capture_evidence(row | dict(delta=delta), 2)
        self.assertEqual([], module.stop_reasons(row, True))
        self.assertEqual(row['capture_evidence']['warnings'], ['capture_queue_capacity', 'capture_queue_timeout'])
        self.assertEqual(0.05, row['capture_evidence']['bypass_ratio'])
        high = dict(delta, capture_bypass=6, capture_queue_timeout=3)
        row['capture_evidence'] = module.capture_evidence(row | dict(delta=high), 2)
        self.assertEqual(['capture_bypass_over_5pct'], module.stop_reasons(row, True))
        self.assertEqual([], module.stop_reasons(row))
        for change in [dict(capture_bypass=4), dict(capture_queue_timeout=-1), dict(capture_batched=81),
                       dict(capture_singles=19), dict(capture_queued=99), dict(capture_queued=101),
                       dict(capture_fallback=16), dict(guarded_committed=99), dict(capture_failures=1)]:
            with self.assertRaises(RuntimeError):
                module.capture_evidence(row | dict(delta=delta | change), 2)
        for changed in (dict(timers={}), dict(timers=dict(mall_order_payment_capture_queue=dict(count=99)))):
            with self.assertRaisesRegex(RuntimeError, 'timing'):
                module.capture_evidence(row | changed | dict(delta=delta), 2)
        failed = self.delta(97, capture_queued=100, capture_failures=2, capture_bypass=1, capture_queue_interrupted=1)
        row.update(delta=failed, posted=97, captured=97, stop_at=dict(reason='failure'))
        row['capture_evidence'] = module.capture_evidence(row, 1)
        self.assertEqual(['failure', 'capture_queue_interrupted', 'capture_failures'], module.stop_reasons(row, True))

    def test_commit_and_poll_evidence_keeps_records_separate_from_paid_orders(self):
        timers = {f'mall_order_db_payment_commit:{phase}:ok': dict(count=n, mean_ms=2, total_ms=n*2)
                  for phase, n in [('capture', 1), ('capture_batch', 3), ('apply', 4)]}
        delta = dict(poll_calls=4, poll_records=52, poll_merged=2, capture_singles=1, capture_batches=3)
        row = dict(delta=delta, timers=timers, rate=80, captured=48, unknown_confirmed=1, posted=49, capture_evidence={},
                   steady=dict(eligible=False, paid_tps=76, http_qps=80, effective_inflight=None, steady_seconds=10),
                   planned=1600, launched=49, client_to_cutoff={}, consumer_seconds=11,
                   capture_ms=dict(p99=16), statements={'mall_order:COMMIT:other': dict(count=9)},
                   fetches={}, cores={}, cpu_busy_pct={}, debt=dict(peak=7), settle_observed_ms=34,
                   stop_reasons=['failure'])
        evidence = module.poll_evidence(row)
        self.assertEqual(76, evidence['middle_paid_tps'])
        self.assertFalse(evidence['clean'])
        self.assertEqual((48, 49, 52), (evidence['captured'], evidence['merchant']['posted'], evidence['merchant']['records']))
        self.assertEqual((3, 9), (evidence['commits']['capture_batch']['count'], evidence['mysql_commits']))
        actual = delta | dict(bulk_batches=2, bulk_orders=48, merchant_large_batches=1, merchant_large_rows=32)
        ledger = 'mall_order_db_payment_commit:apply:ok'
        timer = 'mall_order_payment_merchant_transaction'
        observed = timers | {ledger: dict(count=3), timer: dict(count=3)}
        batch = row | dict(delta=actual, timers=observed)
        self.assertEqual(3, module.poll_evidence(batch, 32)['commits']['apply']['count'])
        with self.assertRaises(RuntimeError):
            module.poll_evidence(batch, 16)
        for changed in ({ledger: dict(count=2)}, {timer: dict(count=2)}, {timer: dict(count=4)}):
            with self.assertRaises(RuntimeError):
                module.poll_evidence(batch | dict(timers=observed | changed), 32)
        overloaded = row | dict(posted=1945, delta=delta | dict(poll_records=1945, bulk_batches=96, bulk_orders=1934,
                                                               merchant_large_batches=57, merchant_large_rows=1671),
                                timers=timers | {ledger: dict(count=107), timer: dict(count=107)})
        self.assertEqual(107, module.poll_evidence(overloaded, 32)['commits']['apply']['count'])
        with self.assertRaises(RuntimeError):
            module.poll_evidence(overloaded | dict(timers=overloaded['timers'] | {ledger: dict(count=106)}), 32)
        for bad in [dict(row, delta=dict(delta, poll_records=48)), dict(row, delta=dict(delta, poll_merged=5)),
                    dict(row, timers={}), dict(row, delta=dict(delta, capture_batches=4))]:
            with self.assertRaises(RuntimeError):
                module.poll_evidence(bad)

    def test_width_needs_committed_large_batches_and_valid_remaining_small_batches(self):
        def evidence(width, sizes, count, rows):
            n = sum(sizes)
            delta = self.delta(n, capture_singles=0, capture_batches=len(sizes), capture_batched=n,
                               capture_large_batches=count, capture_large_rows=rows)
            row = dict(planned=n, launched=n, captured=n, posted=n, unknown_confirmed=0, delta=delta)
            return module.capture_evidence(row, 1, width)

        for limit in (16, 32):
            self.assertFalse(evidence(limit, (2, 16), 0, 0)['path_exercised'])
        large = evidence(32, (17, 32, 2, 16), 2, 49)
        self.assertTrue(large['path_exercised'])
        self.assertEqual((large['large_batches'], large['large_rows'], large['batch_limit']), (2, 49, 32))
        for count, rows in ((1, 16), (1, 33), (1, 31), (2, 36), (0, 0), (1, None), (-1, -17)):
            with self.assertRaises(RuntimeError):
                evidence(32, (32, 16), count, rows)
        with self.assertRaises(RuntimeError):
            evidence(16, (16, 16), 1, 17)

    def test_early_stop_reports_cutoff_costs_and_late_posting_without_counting_a_lost_receipt(self):
        runner = object.__new__(module.DirectPayment)
        runner.ports = dict(order=24183)
        runner.client, runner.pids = '3', {}
        runner.data = dict(stages=[], fetch_arm='long', experiment='component-pay-workers', capture_workers=2,
                           observed_capture_workers=2)
        runner.phase = runner.save = runner.seed = runner.check_apps = Mock()
        runner.driver_environment = Mock(return_value={})
        runner.totals = Mock(return_value=[1600, 2, 2, 1598])
        runner.check = Mock(return_value=2)
        counters = self.delta(2, posted=2, invalid=0, quarantined=0, failed=0, split=0, poll_calls=1, poll_records=2,
                              poll_merged=1, capture_singles=0, capture_batches=1, capture_batched=2)
        runner.order_counters = Mock(side_effect=[dict.fromkeys(counters, 0), counters, counters])
        totals = dict(total_calls=2, total_arrivals=2, total_paid=1, total_failures=1, final_inflight=0)
        output = dict(first=871200000, rate=80, seconds=20, planned=1600, launched=2, captured=1, completed=1,
                      failures=dict(timeout=1), stop_at=dict(reason='failure'), capture_ms=dict(p99=17),
                      client_to_cutoff=dict(cpu_cores=.12), per_second=dict(totals=totals), http_trace=dict(bucket_ms=100))
        steady = dict(eligible=False, reasons=['incomplete_launch'], paid_tps=None, http_qps=None,
                      effective_inflight=None, steady_seconds=0)

        def timers(n):
            return '\n'.join(f'mall_order_db_payment_commit_seconds_{metric}{{phase="{phase}",outcome="ok"}} {n}'
                             for phase in ('capture_batch', 'apply') for metric in ('sum', 'count')) + (
                f'\nmall_order_payment_capture_queue_seconds_count {2*n}\nmall_order_payment_capture_queue_seconds_sum {n}')

        with ExitStack() as stack:
            popen = stack.enter_context(patch.object(module.subprocess, 'Popen'))
            proc = popen.return_value.__enter__.return_value
            proc.communicate.return_value = (json.dumps(output), None)
            proc.returncode = 0
            stack.enter_context(patch.object(module.lab, 'execute', return_value=json.dumps(steady)))
            stack.enter_context(patch.object(module.lab, 'cpu_ticks', return_value={}))
            stack.enter_context(patch.object(module.lab, 'until', side_effect=lambda check, *args: self.assertTrue(check())))
            stack.enter_context(patch.object(module.profile, 'statement_snapshot', return_value={}))
            stack.enter_context(patch.object(module.profile, 'cpu_snapshot', side_effect=[(0, {'order': 0}), (2, {'order': 1})]))
            stack.enter_context(patch.object(module.time, 'monotonic', side_effect=[0, .1, 2.1, 2.2, 2.4]))
            stack.enter_context(patch.object(module.lab, 'fetch', side_effect=[self.payload(1) + '\n' + timers(0),
                                                                             self.payload(2), timers(1)]))
            trace = stack.enter_context(patch.object(module, 'verify_http_trace',
                                                    side_effect=lambda row: self.assertTrue(row['audit_passed'])))
            stack.enter_context(patch('builtins.print'))
            self.assertFalse(runner.stage(output['first'], 80, 20))
        row = runner.data['stages'][0]
        trace.assert_called_once_with(row)
        self.assertEqual('2', popen.call_args.kwargs['env']['CHECKOUT_CAPTURE_WORKERS'])
        self.assertEqual(row['http_trace'], output['http_trace'])
        self.assertEqual(row['poll_evidence']['capture']['workers'], 2)
        self.assertEqual(row['poll_evidence']['cutoff'], output['stop_at'])
        self.assertTrue(row['audit_passed'])
        self.assertEqual((1, 2, 1), (row['captured'], row['posted'], row['unknown_confirmed']))
        self.assertEqual((2.2, 300, .5), (row['consumer_seconds'], row['settle_observed_ms'], row['cores']['order']))
        self.assertEqual(1, row['poll_evidence']['commits']['capture_batch']['count'])
        self.assertEqual(['failure', 'incomplete_launch', 'insufficient_ledger_samples'], row['stop_reasons'])

    def simulate(self, suite, reference=None, stop_rate=160):
        second = reference is not None
        env = dict(MODE='component-pay', SUITE=suite, GITHUB_EVENT_NAME='workflow_dispatch',
                   GITHUB_RUN_ID='42', GITHUB_RUN_ATTEMPT='2', CHECKOUT_SECOND_STACK=str(second).lower())
        runner = object.__new__(module.DirectPayment)
        runner.name = 'checkout-0123456789ab'
        runner.ports = module.lab.listener_ports(second)[0]
        runner.data = dict(revision='a'*40, stages=[], cpu_set=dict(client='3', services='0,1,2'),
                           cpus=4, machine='x86_64', mode='redis-kafka-durable', workers=2, partitions=8,
                           inflight_limit=512, guarded_capture_percent=100, await_posting=True, merge_merchant_poll=True)
        runner.save = runner.application_environment = runner.check_apps = Mock()
        runner.dependencies = Mock(side_effect=lambda: runner.data.update(durability=dict(acks='all')))
        runner.start_service = Mock()
        runner.check = lambda first, count, paid: count
        runner.totals = lambda first, count: [count, count, count, 0]

        def stage(first, rate, seconds):
            stop = rate == stop_rate
            row = dict(first=first, rate=rate, seconds=seconds, planned=rate*seconds, posted=rate*seconds,
                       replay_checked=rate == 1, settled_on_time=True, audit_passed=True,
                       steady=dict(eligible=seconds >= 16), debt=dict(overloaded=stop),
                       stop_reasons=['merchant_backlog'] if stop else [], poll_evidence=dict(rate=rate))
            if suite in module.CAPTURE_TRIALS:
                workers = runner.data['capture_workers']
                runner.data['observed_capture_workers'] = workers
                row.update(observed_capture_workers=workers, delta=self.delta(rate*seconds), launched=rate*seconds,
                           captured=rate*seconds, unknown_confirmed=0)
                width = None
                if suite in module.WIDTH_ARMS:
                    width = runner.data['capture_batch_limit']
                    runner.data['observed_capture_batch_limit'] = row['observed_capture_batch_limit'] = width
                    size = 17 if width == 32 and rate >= 1000 else 0
                    row['delta'].update(capture_singles=rate*seconds-size, capture_batches=int(size > 0),
                                        capture_batched=size, capture_large_batches=int(size > 0), capture_large_rows=size)
                row['capture_evidence'] = module.capture_evidence(row, workers, width)
                row['poll_evidence']['capture'] = row['capture_evidence']
                if suite in module.MERCHANT_ARMS:
                    limit = runner.data['batch_limit']
                    large = int(limit == 32 and row['posted'] >= 32)
                    batches = int(row['posted'] >= limit)
                    row['delta'].update(merchant_large_batches=large, merchant_large_rows=large * 32,
                                        bulk_batches=batches, bulk_orders=batches * limit)
                    row['poll_evidence']['posting'] = module.merchant_evidence(row, limit)
                if suite in module.ASSIST_TRIALS:
                    row['delta']['assist_starts'] = int(runner.data['capture_assist'] and rate >= 80)
                    row['poll_evidence']['assist'] = module.assist_evidence(row, runner.data['capture_assist'])
                if suite in module.SUBMIT_ARMS:
                    scope = runner.data['submit_scope']
                    row['delta'].update(submit_local=0, submit_redis=0)
                    row['delta']['submit_' + scope] = row['launched']
                    row['timers'] = {'mall_checkout_phase:' + k: dict(count=row['launched'], total_ms=1)
                                     for k in module.profile.PAY_PHASES}
                    row['timers']['mall_checkout_phase:pay_total'] = dict(count=row['launched'], total_ms=len(module.profile.PAY_PHASES))
                    row['timers']['mall_order_payment_capture_queue'] = dict(count=row['delta']['capture_queued'])
                    row['poll_evidence']['submit'] = module.submit_evidence(row, scope)
            runner.data['stages'].append(row)
            return not stop

        runner.stage = stage
        output = Mock()
        output.read_text.return_value = json.dumps(reference)
        offsets = {key: [0] * 8 for key in module.background.TOPICS}
        with ExitStack() as stack:
            stack.enter_context(patch.dict(module.os.environ, env))
            stack.enter_context(patch.object(module.Path, 'read_text', return_value='32768 60999'))
            stack.enter_context(patch.object(module.lab, 'SECOND_STACK', second))
            stack.enter_context(patch.object(module.lab, 'OUTPUT', output))
            stack.enter_context(patch.object(module.lab, 'check_host'))
            stack.enter_context(patch.object(module.lab, 'check_loopback'))
            stack.enter_context(patch.object(module.lab, 'until', side_effect=lambda check, *args: self.assertTrue(check())))
            limit = module.MERCHANT_ARMS.get(suite, (16, 16))[second]
            samples = [self.payload(i).replace('merchant_batch_limit 16', f'merchant_batch_limit {limit}')
                       for i in (1, 1, 1, 1, 2)]
            stack.enter_context(patch.object(module.lab, 'fetch', side_effect=samples))
            stack.enter_context(patch.object(module.time, 'monotonic', side_effect=[0, 4]))
            stack.enter_context(patch.object(module.time, 'sleep'))
            stack.enter_context(patch('builtins.print'))
            probe = stack.enter_context(patch.object(module.background, 'observe_offsets', return_value=offsets))
            runner.run()
        runner.start_service.assert_called_once_with('order', 'order', 24183 if second else 23183, [])
        self.assertEqual([(runner.name,), (runner.name,)] if suite != 'component-pay' else [],
                         [c.args for c in probe.call_args_list])
        rows = runner.data['stages']
        self.assertEqual(rows[-1]['rate'], runner.data['highest_capture_input'])
        self.assertEqual(rows[-2 if stop_rate else -1]['rate'], runner.data['highest_clean_input'])
        return runner.data

    def test_serial_runs_keep_the_first_arm_and_audit_empty_order_topics_on_both_stacks(self):
        for suite in (*module.POLL_ARMS, 'component-pay'):
            first = self.simulate(suite)
            self.assertNotIn('reference', first)
            pair = self.simulate(suite, first)
            self.assertEqual(first, pair['reference'])
            self.assertEqual(['merchant_backlog'], pair['stop_reasons'])
            if suite in module.POLL_ARMS:
                self.assertEqual(tuple(pair['comparison']), module.POLL_ARMS[suite])
                self.assertEqual([80, 160], [r['rate'] for r in pair['comparison']['default']])
            else:
                self.assertNotIn('comparison', pair)

    def test_worker_comparisons_keep_distinct_arm_evidence_after_independent_cutoffs(self):
        for suite, arms in module.WORKER_ARMS.items():
            first = self.simulate(suite, stop_rate=1500)
            second = self.simulate(suite, first, stop_rate=None)
            self.assertEqual(1500, first['stop_rate'])
            self.assertEqual(1000, first['highest_clean_input'])
            self.assertNotIn('stop_rate', second)
            self.assertEqual(2000, second['highest_clean_input'])
            self.assertEqual(second['reference'], first)
            self.assertEqual(list(second['comparison']), [f'workers-{n}' for n in arms])
            for n, last in zip(arms, (1500, 2000)):
                evidence = second['comparison'][f'workers-{n}']
                self.assertTrue(all(item['capture']['workers'] == n for item in evidence))
                self.assertEqual(last, evidence[-1]['rate'])
            last = first['stages'][-1]
            for invalid in (dict(observed_capture_workers=3), dict(capture_workers=arms[1]), dict(capture_wait_ms=150),
                            dict(capture_queue_limit=128), dict(capture_batch_limit=8), dict(inflight_limit=2048),
                            dict(stop_rate=1000), dict(stop_reasons=[]), dict(fetch_arm='default')):
                with self.assertRaises(RuntimeError):
                    module.verify_reference(first | invalid, second)
            for invalid in (dict(observed_capture_workers=arms[1]), dict(poll_evidence={}), dict(stop_reasons=[]),
                            dict(delta=last['delta'] | dict(capture_bypass=1)),
                            dict(capture_evidence=last['capture_evidence'] | dict(workers=arms[1]))):
                with self.assertRaises(RuntimeError):
                    module.verify_reference(first | dict(stages=[*first['stages'][:-1], last | invalid]), second)

    def test_unrelated_partial_or_wrong_order_report_cannot_start_the_second_arm(self):
        suite = 'component-pay-poll-reverse'
        first = self.simulate(suite)
        second = self.simulate(suite, first)
        for change in [dict(run_id='41'), dict(run_attempt='1'), dict(revision='b'*40), dict(cpu_set={}),
                       dict(passed=False), dict(phase='starting order'), dict(reference={}), dict(batched=False),
                       dict(workers=3), dict(order_port=24183), dict(fetch_arm='default'), dict(fetch_options=[]),
                       dict(final_offsets={}), dict(merchant_assignment=[8]), dict(stages=first['stages'][:-1]),
                       dict(stages=[dict(first['stages'][0], replay_checked=False), *first['stages'][1:]])]:
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                module.verify_reference(first | change, second)
        for other in ['component-pay', 'component-pay-poll']:
            with self.assertRaises(RuntimeError):
                self.simulate(other, first)

    def test_width_trials_keep_actual_width_and_exercised_windows_in_both_orders(self):
        for suite, widths in module.WIDTH_ARMS.items():
            first = self.simulate(suite, stop_rate=1500)
            second = self.simulate(suite, first, stop_rate=None)
            self.assertEqual(list(second['comparison']), [f'width-{n}' for n in widths])
            for width in widths:
                for stage in second['comparison'][f'width-{width}']:
                    self.assertEqual(stage['capture']['workers'], 1)
                    self.assertEqual(stage['capture']['batch_limit'], width)
                    self.assertEqual(stage['capture']['path_exercised'], width == 32 and stage['rate'] >= 1000)
            last = first['stages'][-1]
            for bad in (dict(observed_capture_batch_limit=widths[1]), dict(capture_workers=2),
                        dict(capture_batch_limit=widths[1]), dict(fetch_arm='default'),
                        dict(stages=[*first['stages'][:-1], last | dict(observed_capture_batch_limit=widths[1])])):
                with self.assertRaises(RuntimeError):
                    module.verify_reference(first | bad, second)
