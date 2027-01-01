import json
import os
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import Mock, patch

import cloud_wallet_capacity as cap


def base_env():
    return dict(
        GITHUB_SHA='a' * 40,
        GITHUB_ACTIONS='true',
        RUNNER_OS='Linux',
        RUNNER_ENVIRONMENT='github-hosted',
        GITHUB_EVENT_NAME='workflow_dispatch',
        MODE='smoke',
        CHECKOUT_SECOND_STACK='false',
        SUITE=cap.CAPACITY,
        PATH=os.environ.get('PATH', ''),
    )


def probe_row(
    rate,
    seconds=30,
    *,
    kind='probe',
    eligible=True,
    cost_complete=True,
    committed_complete=True,
    cpu=42.0,
    rejected=0,
    backlog_blocked=0,
    order_overdue=0,
    sales_overdue=0,
    late=0,
    dropped=0,
    peak=12,
    inflight_limit=512,
    launched=None,
    paid=None,
    audit_passed=None,
    template_closed=True,
    expiry_confirmed=True,
    missed_lag_samples=0,
    result_503_client=0,
    result_503_gateway=0,
    failures=None,
):
    planned = rate * seconds
    if launched is None:
        launched = planned
    if paid is None:
        paid = planned if eligible else max(0, planned - 1)
    if audit_passed is None:
        audit_passed = eligible
    status = 'completed' if (audit_passed and paid == planned and not failures) else 'incomplete'
    selected = paid if committed_complete else max(0, paid - 1)
    return dict(
        kind=kind,
        scope='journey',
        rate=rate,
        seconds=seconds,
        first=510000000,
        planned=planned,
        launched=launched,
        paid=paid,
        verified_payments=paid,
        status=status,
        audit_passed=audit_passed,
        template_closed=template_closed,
        expiry_confirmed=expiry_confirmed,
        late=late,
        dropped=dropped,
        peak=peak,
        inflight_limit=inflight_limit,
        missed_lag_samples=missed_lag_samples,
        delivery_overdue_samples=0,
        failures=dict(failures) if failures else {},
        requests=dict(claim=launched, buy=launched, result=paid, quote=paid, apply=paid, pay=paid, payment_lookup=paid),
        delta=dict(owner_first_extended_selected=selected),
        timers=dict(seckill={}, gateway={}, order={}, coupon={}),
        steady=dict(
            eligible=eligible if kind == 'probe' else False,
            paid_tps=rate,
            http_qps=rate * 7,
            effective_inflight=3.5,
        ),
        latency_ms=dict(checkout=dict(p99=120)),
        journey_ms=dict(mean=dict(checkout=80)),
        service_cpu_ms=dict(gateway=100.0, coupon=50.0, seckill=80.0, order=200.0),
        measured_seconds=seconds + 0.25,
        mean_service_cores=dict(gateway=0.003, coupon=0.002, seckill=0.003, order=0.007),
        host_cpu=dict(cpu0=dict(user=cpu)),
        cpu_busy_pct=dict(cpu0=cpu, cpu1=cpu, cpu2=cpu),
        gateway_evidence=dict(
            rejections={
                route: dict(concurrency=rejected if route == 'seckill-buy' else 0, backlog=0, payment_pressure=0)
                for route in cap.wallet_checkout.GATE_ROUTES
            },
            backlog_blocks={
                **{cause: (backlog_blocked if cause == 'order_overdue' else 0) for cause in cap.lab.BLOCK_CAUSES},
                'probes_allow': 0,
                'probes_reject': 0,
            },
            delivery_lag=dict(
                sales_policy='observe',
                order_lag_peak=1,
                sales_lag_peak=sales_overdue,
                order_overdue_samples=order_overdue,
                sales_overdue_samples=sales_overdue,
            ),
            payment_protection=dict(
                mode='enforce',
                min_intake_percent=100,
                intake_shed_total=0,
                pay_concurrency_rejected=0,
                payment_reserve_used_delta=0,
                payment_reserve_status='not_triggered',
            ),
            result_503=dict(client=result_503_client, gateway=result_503_gateway),
        ),
        result_503=dict(client=result_503_client, gateway=result_503_gateway),
        payment_reserve_used=dict(delta=0, present=True, triggered=False, status='not_triggered'),
        partition_evidence=dict(activity_partitions=4, verified_records=paid),
        cost_evidence=dict(complete=cost_complete, cost_case='live'),
        result_read='committed',
        owner_result_reads=selected,
        committed_read_evidence=dict(
            result_read='committed',
            owner_result_reads=selected,
            relay_result_rpc=0,
            relay_result_rpc_total=0,
            result_requests=paid,
            complete=committed_complete,
        ),
        settlement_states=dict(
            ledger=dict(locked=0, settled=paid, cancelled=0, refunded=0),
            wallet=dict(locked=0, used=paid, unused=0, expired=0),
            invalid_links=0,
        ),
        final_counts=dict(orders=paid, charges=paid, postings=paid, wallet=paid, sold=paid),
    )


class WalletCapacityCheckoutTest(unittest.TestCase):
    def test_background_fetch_arm_keeps_event_writers_unchanged(self):
        for target in ('order', 'seckill', 'coupon', 'gateway'):
            self.assertEqual(cap.batch_profile_options('baseline', target),
                             cap.batch_profile_options('idle', target))
        with patch.dict(os.environ, dict(CHECKOUT_BATCH_PROFILE='idle'), clear=True):
            with self.assertRaises(RuntimeError):
                cap.resolve_batch_profile()

    def test_require_mode_schedule_and_batch_profile_validation(self):
        self.assertEqual(
            [
                ('single', 1, 1),
                ('warmup', 5, 20),
                ('probe', 10, 30),
                ('probe', 20, 30),
                ('probe', 40, 30),
                ('probe', 80, 30),
                ('probe', 160, 30),
                ('probe', 320, 30),
            ],
            cap.capacity_schedule(),
        )
        env = base_env()
        with patch.object(cap.lab, 'SECOND_STACK', False), patch.object(cap.lab, 'check_host') as check:
            with patch.dict(os.environ, env, clear=True):
                cap.require_mode()
                self.assertEqual('baseline', cap.resolve_batch_profile())
            with patch.dict(os.environ, env | dict(CHECKOUT_BATCH_PROFILE=''), clear=True):
                cap.require_mode()
                self.assertEqual('baseline', cap.resolve_batch_profile())
            for profile in ('baseline', 'batch'):
                with patch.dict(os.environ, env | dict(CHECKOUT_BATCH_PROFILE=profile), clear=True):
                    cap.require_mode()
                    self.assertEqual(profile, cap.resolve_batch_profile())
            self.assertEqual(4, check.call_count)
            for change in (
                dict(SUITE='component-wallet-cost'),
                dict(SUITE='component-wallet-trade'),
                dict(GITHUB_EVENT_NAME='pull_request'),
                dict(MODE='capacity'),
                dict(CHECKOUT_SECOND_STACK='true'),
                dict(CLAIM_DIRECT='true'),
                dict(CHECKOUT_ROUTE='direct'),
                dict(WALLET_P0_ARM='p0'),
                dict(CHECKOUT_COST_CASE='live'),
                dict(CHECKOUT_RESULT_READ='relay'),
                dict(CHECKOUT_BATCH_PROFILE='other'),
                dict(CHECKOUT_BATCH_PROFILE='BATCH'),
            ):
                with patch.dict(os.environ, env | change, clear=True), self.assertRaises(RuntimeError):
                    cap.require_mode()

    def test_init_flags_batch_hook_environment_and_counters_preserve_cost_protection(self):
        env = base_env()
        with ExitStack() as stack, patch.object(cap.lab, 'SECOND_STACK', False), \
                patch.object(cap.lab, 'check_host'), \
                patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True):
            with patch.dict(os.environ, env, clear=True):
                for bad_lanes, bad_mode in ((1, 'smoke'), (8, 'smoke'), (4, 'capacity')):
                    with self.assertRaises(RuntimeError):
                        cap.WalletCapacityCheckout(stack, bad_lanes, bad_mode)
                runner = cap.WalletCapacityCheckout(stack, 4, 'smoke')
                runner.jwt = 'test-secret'
                runner.app_environment = dict(BASE='1')
                self.assertEqual('baseline', runner.batch_profile)
                self.assertEqual('baseline', runner.data['batch_profile'])
                self.assertEqual(cap.CAPACITY, runner.data['experiment'])
                self.assertEqual(4, runner.lanes)
                self.assertEqual(1, runner.data['buckets'])
                self.assertEqual('enforce', runner.data['payment_priority'])
                self.assertEqual('observe', runner.data['sales_policy'])
                self.assertEqual('committed', runner.data['result_read'])
                self.assertTrue(runner.data['committed_result'])
                self.assertTrue(runner.data['fast_order_recheck'])
                self.assertTrue(runner.data['gateway_payment_observation'])
                self.assertTrue(runner.data['order_checkout_observation'])
                self.assertEqual(cap.capacity_schedule(), runner.schedule())
                self.assertEqual(['--mall.order.outbox-combined-ack=false'], runner.batch_service_options('order'))

                key = runner.service_environment('order')['MALL_QUOTE_CONTEXT_KEY']
                self.assertRegex(key, r'^[0-9a-f]{64}$')
                self.assertEqual(key, runner.service_environment('coupon')['MALL_QUOTE_CONTEXT_KEY'])
                self.assertEqual(key, runner.service_environment('seckill')['MALL_QUOTE_CONTEXT_KEY'])
                self.assertNotIn('MALL_QUOTE_CONTEXT_KEY', runner.service_environment('gateway'))
                self.assertNotIn(key, json.dumps(runner.data))
                self.assertNotIn('test-secret', json.dumps(runner.data))

                gw_opts = runner.service_options('gateway', 'gateway', 23180)
                self.assertIn('--mall.gateway.payment-priority.mode=enforce', gw_opts)
                self.assertIn('--mall.gateway.adaptive.kafka.sales-policy=observe', gw_opts)
                self.assertIn('--mall.gateway.payment-observation.enabled=true', gw_opts)
                self.assertIn('--mall.gateway.committed-result.enabled=true', gw_opts)
                order_opts = runner.service_options('order', 'order', 23183)
                self.assertIn('--mall.order.checkout-observation.enabled=true', order_opts)
                self.assertIn('--mall.checkout.quote-context.enabled=true', order_opts)
                self.assertIn('--mall.order.result.await-creation=true', order_opts)
                self.assertIn('--mall.seckill.kafka-durable.activity-partitions=4', order_opts)
                self.assertIn('--mall.order.payment.merchant-batch-size=16', order_opts)

                driver_env = runner.driver_environment()
                self.assertEqual(cap.CAPACITY, driver_env['SUITE'])
                self.assertEqual('committed', driver_env['CHECKOUT_RESULT_READ'])
                self.assertEqual('true', driver_env['CHECKOUT_REDIS_ISSUANCE'])
                self.assertEqual('true', driver_env['CHECKOUT_QUOTE_CONTEXT'])
                self.assertEqual('true', driver_env['CHECKOUT_FAST_ORDER_RECHECK'])
                self.assertNotIn('CHECKOUT_COST_CASE', driver_env)
                self.assertNotIn('CHECKOUT_ROUTE', driver_env)
                self.assertNotIn('CLAIM_DIRECT', driver_env)

                base_counts = dict(quote_issued=0, first_extended_selected=0)
                with patch.object(cap.wallet_checkout.WalletCheckout, 'counters', return_value=base_counts), \
                        patch.object(cap.cost, 'add_committed_result_counters', return_value=base_counts) as add_counters:
                    self.assertIs(base_counts, runner.counters())
                    add_counters.assert_called_once_with(base_counts, runner.ports['order'])

            with patch.dict(os.environ, env | dict(CHECKOUT_BATCH_PROFILE='batch'), clear=True):
                batch_runner = cap.WalletCapacityCheckout(stack, 4, 'smoke')
                self.assertEqual('batch', batch_runner.batch_profile)
                self.assertEqual('batch', batch_runner.data['batch_profile'])
                for target, delay, flag in ((runner, 25, 'false'), (batch_runner, 75, 'true')):
                    options = target.service_options('order', 'order', 23183)
                    self.assertIn(f'--mall.order.outbox-wake-delay-ms={delay}', options)
                    self.assertIn('--mall.order.outbox-combined-ack=' + flag, options)
                    self.assertIn('--mall.seckill.sales.fast-insert=' + flag, target.batch_service_options('seckill'))

    def test_subclass_can_override_fixed_schedule_mode_and_batch_service_options(self):
        class FixedBatchCapacity(cap.WalletCapacityCheckout):
            experiment = 'component-wallet-batch-fixed'
            arm = 'batch-ab'

            def check_mode(self):
                pass

            def schedule(self):
                return [('single', 1, 1), ('warmup', 5, 20), ('probe', 20, 30)]

            def batch_service_options(self, service):
                if self.batch_profile == 'batch' and service == 'order':
                    return ['--mall.order.batch.profile=batch']
                return []

        env = base_env() | dict(CHECKOUT_BATCH_PROFILE='batch')
        with ExitStack() as stack, patch.dict(os.environ, env, clear=True), \
                patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True):
            sub = FixedBatchCapacity(stack)
            self.assertEqual('component-wallet-batch-fixed', sub.data['experiment'])
            self.assertEqual('batch-ab', sub.data['arm'])
            self.assertEqual('batch', sub.batch_profile)
            self.assertEqual([('single', 1, 1), ('warmup', 5, 20), ('probe', 20, 30)], sub.schedule())
            order_opts = sub.service_options('order', 'order', 23183)
            self.assertIn('--mall.order.checkout-observation.enabled=true', order_opts)
            self.assertIn('--mall.order.result.await-creation=true', order_opts)
            self.assertIn('--mall.order.batch.profile=batch', order_opts)
            self.assertNotIn('--mall.order.batch.profile=batch', sub.service_options('gateway', 'gateway', 23180))

            calls = []
            sub.phase = Mock()
            sub.dependencies = Mock()
            sub.launch = Mock()
            sub.settle = Mock()
            sub.check_apps = Mock()
            sub.save = Mock()
            sub.sql = Mock()
            sub.closed = Mock(return_value=True)

            def fake_measure(index, kind, rate, seconds):
                calls.append((kind, rate, seconds))
                row = probe_row(
                    rate,
                    seconds=seconds,
                    kind=kind,
                    cost_complete=(kind == 'probe'),
                    committed_complete=(kind == 'probe'),
                    expiry_confirmed=False,
                )
                sub.data['stages'].append(row)
                return row

            sub.measure = Mock(side_effect=fake_measure)
            with patch.object(cap.lab, 'Path') as path_cls, \
                    patch.object(cap.lab, 'check_lab_ports'), \
                    patch.object(cap.cloud_expiry, 'observe_returns'), \
                    patch.object(cap.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)), \
                    patch.object(cap.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
                path_cls.return_value.read_text.return_value = '32768 60999'
                sub.run()
            self.assertEqual([('single', 1, 1), ('warmup', 5, 20), ('probe', 20, 30)], calls)
            self.assertEqual(20, sub.data['highest_clean_input'])
            self.assertTrue(sub.data['passed'])

    def test_run_driver_and_collect_stage_evidence_preserve_cpu_timing_and_committed_reads(self):
        runner = cap.WalletCapacityCheckout.__new__(cap.WalletCapacityCheckout)
        runner.data = dict(experiment=cap.CAPACITY, payment_priority='enforce', sales_policy='observe')
        runner.ports = dict(order=23183)
        measured = dict(scope='journey')
        cap.lab.record_service_cost(measured,
                                    dict(gateway=10, coupon=20, seckill=30, order=40),
                                    dict(gateway=25, coupon=35, seckill=50, order=90), 100, 30.5)
        with patch.object(cap.lab.Runner, 'run_driver', return_value=measured):
            result = runner.run_driver(510000000, 10, 30)
            self.assertEqual(dict(gateway=150.0, coupon=150.0, seckill=200.0, order=500.0), result['service_cpu_ms'])
            self.assertEqual(30.5, result['measured_seconds'])
        with self.assertRaises(RuntimeError):
            runner.run_driver(510000000, 10, 30, prepared=dict(rows=[]))
        with self.assertRaises(RuntimeError):
            runner.run_driver(510000000, 10, 30, setup_payload='{}')

        row = dict(
            kind='probe', paid=300, planned=300, audit_passed=True,
            requests=dict(result=302),
            delta=dict(owner_first_extended_selected=300),
            timers=dict(seckill={'mall_internal_http:mall-order-service:findByActivity:200': dict(count=2)}),
        )
        seen_cases = []

        def fake_cost_evidence(candidate):
            seen_cases.append(candidate.get('cost_case'))
            return dict(complete=True, cost_case='live')

        with patch.object(cap.wallet_checkout.WalletCheckout, 'collect_stage_evidence'), \
                patch.object(cap.lab.profile, 'checkout_cost_evidence', side_effect=fake_cost_evidence):
            runner.collect_stage_evidence(row)
        self.assertEqual(['live'], seen_cases)
        self.assertNotIn('cost_case', row)
        self.assertEqual('committed', row['result_read'])
        self.assertEqual(300, row['owner_result_reads'])
        self.assertTrue(row['committed_read_evidence']['complete'])
        self.assertEqual(2, row['committed_read_evidence']['relay_result_rpc'])

        non_200 = dict(
            row,
            timers=dict(seckill={
                'mall_internal_http:mall-order-service:findByActivity:200': dict(count=2),
                'mall_internal_http:mall-order-service:findByActivity:500': dict(count=1),
            }),
        )
        self.assertFalse(cap.committed_read_evidence(non_200)['complete'])
        missing_direct = dict(row, delta=dict(owner_first_extended_selected=299))
        self.assertFalse(cap.committed_read_evidence(missing_direct)['complete'])
        unaccounted = dict(row, requests=dict(result=305))
        self.assertFalse(cap.committed_read_evidence(unaccounted)['complete'])

    def test_escalation_does_not_stop_on_95_cpu_alone_and_stops_on_overload_saturation_backlog_or_incomplete_evidence(self):
        high_cpu_clean = probe_row(40, cpu=99.2, sales_overdue=12)
        self.assertEqual([], cap.stage_stop_reasons(high_cpu_clean))

        single_row = probe_row(1, seconds=1, kind='single', eligible=True, cost_complete=False, committed_complete=False)
        self.assertEqual([], cap.stage_stop_reasons(single_row))
        warmup_row = probe_row(5, seconds=20, kind='warmup', eligible=True, cost_complete=False, committed_complete=False)
        self.assertEqual([], cap.stage_stop_reasons(warmup_row))

        for bad_row, expected_reason in (
            (probe_row(40, late=1, launched=1199, paid=1199, eligible=False), 'driver_saturated'),
            (probe_row(40, dropped=1, launched=1199, paid=1199, eligible=False), 'driver_saturated'),
            (probe_row(40, peak=512, inflight_limit=512), 'driver_saturated'),
            (probe_row(40, launched=1199), 'under_launched'),
            (probe_row(40, missed_lag_samples=1), 'missed_lag_samples'),
            (probe_row(40, order_overdue=1), 'order_overdue'),
            (probe_row(40, rejected=1), 'gateway_overload'),
            (probe_row(40, backlog_blocked=1), 'gateway_overload'),
            (probe_row(40, result_503_gateway=1), 'gateway_overload'),
            (probe_row(40, eligible=False, paid=1200, audit_passed=True), 'steady_ineligible'),
            (probe_row(40, cost_complete=False), 'timing_incomplete'),
            (probe_row(40, committed_complete=False), 'committed_read_incomplete'),
            (probe_row(40, audit_passed=False, paid=1200), 'audit_failed'),
            (probe_row(40, template_closed=False), 'template_unclosed'),
        ):
            self.assertIn(expected_reason, cap.stage_stop_reasons(bad_row))

    def test_run_escalates_past_95_cpu_stops_on_overload_and_keeps_valid_lower_tiers_and_expiry_evidence(self):
        def make_runner(stage_factory):
            runner = cap.WalletCapacityCheckout.__new__(cap.WalletCapacityCheckout)
            runner.servers = '0,1,2'
            runner.data = dict(experiment=cap.CAPACITY, workload='smoke', stages=[], passed=False)
            runner.phase = Mock()
            runner.dependencies = Mock()
            runner.launch = Mock()
            runner.settle = Mock()
            runner.check_apps = Mock()
            runner.save = Mock()
            runner.sql = Mock()
            runner.closed = Mock(return_value=True)
            calls = []

            def fake_measure(index, kind, rate, seconds):
                calls.append((kind, rate, seconds))
                row = stage_factory(kind, rate, seconds)
                runner.data['stages'].append(row)
                return row

            runner.measure = Mock(side_effect=fake_measure)
            return runner, calls

        def overload_at_40(kind, rate, seconds):
            if kind in ('single', 'warmup'):
                return probe_row(rate, seconds=seconds, kind=kind, cost_complete=False, committed_complete=False, expiry_confirmed=False)
            if rate == 10:
                return probe_row(10, cpu=65.0, expiry_confirmed=False)
            if rate == 20:
                return probe_row(20, cpu=98.4, expiry_confirmed=False)
            return probe_row(40, eligible=False, cost_complete=False, committed_complete=False, cpu=99.0, rejected=5, expiry_confirmed=False)

        runner, calls = make_runner(overload_at_40)
        with patch.object(cap.lab, 'Path') as path_cls, \
                patch.object(cap.lab, 'check_lab_ports'), \
                patch.object(cap.cloud_expiry, 'observe_returns') as observe_returns, \
                patch.object(cap.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)) as buyer_outcomes, \
                patch.object(cap.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
            path_cls.return_value.read_text.return_value = '32768 60999'
            runner.run()
        self.assertEqual(
            [('single', 1, 1), ('warmup', 5, 20), ('probe', 10, 30), ('probe', 20, 30), ('probe', 40, 30)],
            calls,
        )
        self.assertEqual(20, runner.data['highest_clean_input'])
        self.assertEqual(40, runner.data['highest_observed_input'])
        self.assertEqual(40, runner.data['stop_stage']['rate'])
        self.assertIn('gateway_overload', runner.data['stop_stage']['reasons'])
        self.assertTrue(runner.data['measurement_valid'])
        self.assertTrue(runner.data['passed'])
        self.assertEqual([True, True, False], [item['qualified'] for item in runner.data['capacity_summary']])
        self.assertEqual([65.0, 98.4, 99.0], [item['service_cpu_busy_pct'] for item in runner.data['capacity_summary']])
        observe_returns.assert_called_once_with(runner)
        self.assertEqual(5, buyer_outcomes.call_count)

        def broken_timing_at_20(kind, rate, seconds):
            if kind in ('single', 'warmup'):
                return probe_row(rate, seconds=seconds, kind=kind, cost_complete=False, committed_complete=False, expiry_confirmed=False)
            return probe_row(rate, cost_complete=(rate != 20), expiry_confirmed=False)

        runner2, calls2 = make_runner(broken_timing_at_20)
        with patch.object(cap.lab, 'Path') as path_cls, \
                patch.object(cap.lab, 'check_lab_ports'), \
                patch.object(cap.cloud_expiry, 'observe_returns') as observe2, \
                patch.object(cap.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)), \
                patch.object(cap.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
            path_cls.return_value.read_text.return_value = '32768 60999'
            with self.assertRaisesRegex(RuntimeError, 'Incomplete checkout timing'):
                runner2.run()
        self.assertEqual([('single', 1, 1), ('warmup', 5, 20), ('probe', 10, 30), ('probe', 20, 30)], calls2)
        observe2.assert_called_once_with(runner2)

        def broken_committed_at_20(kind, rate, seconds):
            if kind in ('single', 'warmup'):
                return probe_row(rate, seconds=seconds, kind=kind, cost_complete=False, committed_complete=False, expiry_confirmed=False)
            return probe_row(rate, committed_complete=(rate != 20), expiry_confirmed=False)

        runner3, calls3 = make_runner(broken_committed_at_20)
        with patch.object(cap.lab, 'Path') as path_cls, \
                patch.object(cap.lab, 'check_lab_ports'), \
                patch.object(cap.cloud_expiry, 'observe_returns') as observe3, \
                patch.object(cap.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)), \
                patch.object(cap.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
            path_cls.return_value.read_text.return_value = '32768 60999'
            with self.assertRaisesRegex(RuntimeError, 'Committed read coverage'):
                runner3.run()
        self.assertEqual([('single', 1, 1), ('warmup', 5, 20), ('probe', 10, 30), ('probe', 20, 30)], calls3)
        observe3.assert_called_once_with(runner3)

        def overload_at_10(kind, rate, seconds):
            if kind in ('single', 'warmup'):
                return probe_row(rate, seconds=seconds, kind=kind, cost_complete=False, committed_complete=False, expiry_confirmed=False)
            return probe_row(10, eligible=False, cost_complete=False, committed_complete=False, rejected=2, expiry_confirmed=False)

        runner4, _ = make_runner(overload_at_10)
        with patch.object(cap.lab, 'Path') as path_cls, \
                patch.object(cap.lab, 'check_lab_ports'), \
                patch.object(cap.cloud_expiry, 'observe_returns') as observe4, \
                patch.object(cap.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)), \
                patch.object(cap.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
            path_cls.return_value.read_text.return_value = '32768 60999'
            with self.assertRaisesRegex(RuntimeError, 'No verified capacity tier'):
                runner4.run()
        self.assertIsNone(runner4.data['highest_clean_input'])
        self.assertEqual(10, runner4.data['highest_observed_input'])
        self.assertFalse(runner4.data['passed'])
        self.assertFalse(runner4.data['measurement_valid'])
        observe4.assert_called_once_with(runner4)

        diagnostic, activity = make_runner(overload_at_10)
        diagnostic.experiment = cap.JIT_PAIR
        with patch.object(cap.lab, 'Path') as resource, patch.object(cap.lab, 'check_lab_ports'), \
                patch.object(cap.cloud_expiry, 'observe_returns') as recovery, \
                patch.object(cap.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)), \
                patch.object(cap.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
            resource.return_value.read_text.return_value = '32768 60999'
            diagnostic.run()
        self.assertEqual(10, activity[-1][1])
        self.assertFalse(diagnostic.data['measurement_valid'])
        self.assertFalse(diagnostic.data['passed'])
        recovery.assert_called_once_with(diagnostic)

        def unreconciled_full_cohort(kind, rate, seconds):
            if kind in ('single', 'warmup'):
                return probe_row(rate, seconds=seconds, kind=kind, cost_complete=False, committed_complete=False, expiry_confirmed=False)
            return probe_row(rate, paid=rate * seconds, audit_passed=(rate != 20), expiry_confirmed=False)

        runner5, calls5 = make_runner(unreconciled_full_cohort)
        with patch.object(cap.lab, 'Path') as path_cls, \
                patch.object(cap.lab, 'check_lab_ports'), \
                patch.object(cap.cloud_expiry, 'observe_returns') as observe5, \
                patch.object(cap.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)), \
                patch.object(cap.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
            path_cls.return_value.read_text.return_value = '32768 60999'
            with self.assertRaisesRegex(RuntimeError, 'Unresolved full-cohort accounting'):
                runner5.run()
        self.assertEqual([('single', 1, 1), ('warmup', 5, 20), ('probe', 10, 30), ('probe', 20, 30)], calls5)
        observe5.assert_called_once_with(runner5)

    def test_save_writes_only_desensitized_checkout_cloud_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / 'checkout-cloud.json'
            runner = cap.WalletCapacityCheckout.__new__(cap.WalletCapacityCheckout)
            runner.data = dict(
                experiment=cap.CAPACITY,
                workload='smoke',
                batch_profile='baseline',
                stages=[],
                passed=False,
            )
            with patch.object(cap.lab, 'OUTPUT', target):
                runner.save()
            written = sorted(p.name for p in Path(tmp).iterdir())
            self.assertEqual(['checkout-cloud.json'], written)
            payload = json.loads(target.read_text(encoding='utf8'))
            self.assertEqual(cap.CAPACITY, payload['experiment'])
            self.assertEqual('baseline', payload['batch_profile'])
