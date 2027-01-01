import json
import os
import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch

import cloud_wallet_cost as cost


def base_env():
    return dict(
        GITHUB_SHA='a' * 40,
        GITHUB_ACTIONS='true',
        RUNNER_OS='Linux',
        RUNNER_ENVIRONMENT='github-hosted',
        GITHUB_EVENT_NAME='workflow_dispatch',
        CHECKOUT_SECOND_STACK='false',
        SUITE=cost.COST,
        PATH=os.environ.get('PATH', ''),
    )


def probe_row(case, rate, seconds=20, complete=True, eligible=True, cpu=42.0, rejected=0):
    planned = rate * seconds
    paid = planned if eligible else planned - 1
    return dict(
        kind='probe',
        scope='journey',
        cost_case=case,
        rate=rate,
        seconds=seconds,
        first=510000000,
        planned=planned,
        launched=planned,
        paid=paid,
        verified_payments=paid,
        status='completed' if eligible else 'incomplete',
        audit_passed=eligible,
        template_closed=True,
        expiry_confirmed=True,
        late=0,
        dropped=0,
        missed_lag_samples=0,
        steady=dict(eligible=eligible, paid_tps=rate, http_qps=rate * 4, effective_inflight=2.5),
        latency_ms=dict(checkout=dict(p99=120)),
        journey_ms=dict(total=dict(p99=120)),
        service_cpu_ms=dict(gateway=100.0, coupon=50.0, seckill=80.0, order=200.0),
        measured_seconds=20.25,
        mean_service_cores=dict(gateway=0.005, coupon=0.002, seckill=0.004, order=0.01),
        host_cpu=dict(cpu0=dict(user=cpu)),
        cpu_busy_pct=dict(cpu0=cpu, cpu1=cpu, cpu2=cpu),
        gateway_evidence=dict(
            rejections={
                route: dict(concurrency=rejected if route == 'seckill-buy' else 0, backlog=0, payment_pressure=0)
                for route in cost.wallet_checkout.GATE_ROUTES
            },
            result_503=dict(client=0, gateway=0),
        ),
        payment_reserve_used=dict(delta=0, present=True, triggered=False, status='not_triggered'),
        cost_evidence=dict(complete=complete, cost_case=case),
    )


class WalletCostCheckoutTest(unittest.TestCase):
    def test_pairing_rotates_read_owner_with_identical_cohorts_and_rejects_missing_arms(self):
        first = cost.paired_schedule(cost.CASES, 0)
        second = cost.paired_schedule(cost.CASES, 1)
        self.assertEqual(first[::2], second[1::2])
        self.assertEqual(first[1::2], second[::2])
        rows = [dict(probe_row(case, 10), result_read=source, pair_round=n)
                for n, series in enumerate((first, second), start=1) for case, source in series]
        groups = cost.build_cost_comparison(rows)
        self.assertEqual(2, len(groups))
        self.assertTrue(all(t['complete_tier'] for t in groups))
        self.assertFalse(cost.build_cost_comparison(rows[:-1])[-1]['complete_tier'])
        with self.assertRaisesRegex(RuntimeError, 'Duplicate'):
            cost.build_cost_comparison(rows + rows[:1])

    def test_require_mode_and_schedule_keep_warmup_and_reject_invalid_scopes(self):
        self.assertEqual((5, 4), cost.WARMUP)
        self.assertEqual(((10, 20, ('plain', 'held', 'live')), (20, 20, ('live', 'held', 'plain'))), cost.TIERS)
        self.assertEqual(
            [
                ('single', 'plain', 1, 1), ('single', 'held', 1, 1), ('single', 'live', 1, 1),
                ('warmup', 'plain', 5, 4), ('warmup', 'held', 5, 4), ('warmup', 'live', 5, 4),
                ('probe', 'plain', 10, 20), ('probe', 'held', 10, 20), ('probe', 'live', 10, 20),
                ('probe', 'live', 20, 20), ('probe', 'held', 20, 20), ('probe', 'plain', 20, 20),
            ],
            cost.cost_schedule(),
        )
        env = base_env()
        with patch.object(cost.lab, 'SECOND_STACK', False), patch.object(cost.lab, 'check_host') as check:
            with patch.dict(os.environ, env, clear=True):
                cost.require_mode()
                check.assert_called_once()
            for change in (
                dict(SUITE='component-wallet-p0'),
                dict(GITHUB_EVENT_NAME='push'),
                dict(CHECKOUT_SECOND_STACK='true'),
                dict(CLAIM_DIRECT='true'),
                dict(CHECKOUT_ROUTE='direct'),
                dict(WALLET_P0_ARM='p0'),
            ):
                with patch.dict(os.environ, env | change, clear=True), self.assertRaises(RuntimeError):
                    cost.require_mode()

    def test_init_flags_and_driver_environment_enable_p0_and_observation_for_cost_only(self):
        env = base_env()
        with ExitStack() as stack, patch.dict(os.environ, env, clear=True), \
                patch.object(cost.lab, 'SECOND_STACK', False), \
                patch.object(cost.lab, 'check_host'), \
                patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True):
            for bad_lanes, bad_mode in ((1, 'smoke'), (8, 'smoke'), (4, 'capacity')):
                with self.assertRaises(RuntimeError):
                    cost.WalletCostCheckout(stack, bad_lanes, bad_mode)
            runner = cost.WalletCostCheckout(stack, 4, 'smoke')
            runner.jwt = 'test-secret'
            self.assertEqual(4, runner.lanes)
            self.assertEqual(cost.COST, runner.data['experiment'])
            self.assertEqual(1, runner.data['buckets'])
            self.assertEqual('enforce', runner.data['payment_priority'])
            self.assertEqual('observe', runner.data['sales_policy'])
            self.assertTrue(runner.data['fast_order_recheck'])
            self.assertTrue(runner.data['gateway_payment_observation'])
            self.assertTrue(runner.data['order_checkout_observation'])
            gw_opts = runner.service_options('gateway', 'gateway', 23180)
            self.assertIn('--mall.gateway.payment-priority.mode=enforce', gw_opts)
            self.assertIn('--mall.gateway.adaptive.kafka.sales-policy=observe', gw_opts)
            self.assertIn('--mall.gateway.payment-observation.enabled=true', gw_opts)
            order_opts = runner.service_options('order', 'order', 23183)
            self.assertIn('--mall.order.checkout-observation.enabled=true', order_opts)
            self.assertIn('--mall.seckill.kafka-durable.activity-partitions=4', order_opts)
            with self.assertRaises(RuntimeError):
                runner.driver_environment()
            for case in cost.CASES:
                runner.current_cost_case = case
                driver_env = runner.driver_environment()
                self.assertEqual(cost.COST, driver_env['SUITE'])
                self.assertEqual(case, driver_env['CHECKOUT_COST_CASE'])
                self.assertEqual('true', driver_env['CHECKOUT_FAST_ORDER_RECHECK'])
                self.assertEqual('true', driver_env['CHECKOUT_QUOTE_CONTEXT'])
                self.assertEqual('true', driver_env['CHECKOUT_REDIS_ISSUANCE'])
                self.assertNotIn('CHECKOUT_ROUTE', driver_env)
                self.assertNotIn('CLAIM_DIRECT', driver_env)
            runner.current_cost_case = 'live'
            recover_env = runner.driver_environment_for(dict(cost_case='plain'))
            self.assertEqual('plain', recover_env['CHECKOUT_COST_CASE'])
            self.assertEqual('live', runner.current_cost_case)

    def test_parse_cost_setup_enforces_case_specific_coupon_cohorts(self):
        for case in ('plain', 'live'):
            parsed = cost.parse_cost_setup(json.dumps(dict(template='11', activity='22', coupons={})), case, 510000000, 2)
            self.assertEqual(('11', '22', {}), (parsed['template'], parsed['activity'], parsed['coupons']))
            with self.assertRaises(RuntimeError):
                cost.parse_cost_setup(
                    json.dumps(dict(template='11', activity='22', coupons={'510000000': '901'})),
                    case, 510000000, 1,
                )
        held_payload = dict(template='11', activity='22', coupons={'510000000': '901', '510000001': '902'})
        parsed_held = cost.parse_cost_setup(json.dumps(held_payload), 'held', 510000000, 2)
        self.assertEqual({'510000000': '901', '510000001': '902'}, parsed_held['coupons'])
        for bad in (
            dict(template='11', activity='22', coupons={'510000000': '901'}),
            dict(template='11', activity='22', coupons={'510000000': '901', '510000002': '902'}),
            dict(template='11', activity='22', coupons={'510000000': '901', '510000001': '901'}),
            dict(template='11', activity='22', coupons={'510000000': '0', '510000001': '902'}),
            dict(template='bad', activity='22', coupons={'510000000': '901', '510000001': '902'}),
            dict(template='11', activity='22', coupons=['901', '902']),
        ):
            with self.assertRaises(RuntimeError):
                cost.parse_cost_setup(json.dumps(bad), 'held', 510000000, 2)
        with self.assertRaises(RuntimeError):
            cost.parse_cost_setup(json.dumps(dict(template='11', activity='22', coupons={})), 'other', 510000000, 1)

    def test_verify_open_redis_template_and_verify_plain_closed_wallet(self):
        runner = cost.WalletCostCheckout.__new__(cost.WalletCostCheckout)
        runner.redis = 'isolated'
        epoch = 'a' * 40 + ':' + 'b' * 40
        open_held = [
            'epoch', epoch, 'total', '1', 'remaining', '0', 'limit', '1', 'state', 'open',
            'g:510000000:checkout-12-510000000', '501:1001', 'u:510000000', '1', 'pending',
        ]
        with patch.object(cost.claims.ClaimRunner, 'template_evidence', return_value=([], [1, 0, 0, 1], [], ['missing', '0', '0'])), \
                patch.object(cost.lab, 'execute', return_value='\n'.join(open_held)) as exec_mock:
            runner.sql = Mock(side_effect=['510000000 501 1001', epoch, '0'])
            cost.verify_open_redis_template(runner, '12', 1, {'510000000': '501'}, 510000000)
            exec_mock.return_value = '\n'.join(open_held + ['510000000:checkout-12-510000000'])
            runner.sql = Mock(side_effect=['510000000 501 1001', epoch, '0'])
            with self.assertRaises(RuntimeError):
                cost.verify_open_redis_template(runner, '12', 1, {'510000000': '501'}, 510000000)
            exec_mock.return_value = '\n'.join(open_held).replace('open', 'closed')
            runner.sql = Mock(side_effect=['510000000 501 1001', epoch, '0'])
            with self.assertRaises(RuntimeError):
                cost.verify_open_redis_template(runner, '12', 1, {'510000000': '501'}, 510000000)
        closed_plain = ['epoch', epoch, 'total', '2', 'remaining', '2', 'limit', '1', 'state', 'closed', 'pending']
        row = dict(planned=2, template='12', cost_case='plain')
        receipts = [(510000000, '70', '0'), (510000001, '71', '0')]
        with patch.object(cost.claims.ClaimRunner, 'template_evidence', return_value=([], [2, 0, 0, 0], [], ['missing', '0', '0'])), \
                patch.object(cost.lab, 'execute', return_value='\n'.join(closed_plain)) as exec_mock:
            runner.sql = Mock(side_effect=[epoch, '0', '0', '0'])
            cost.verify_plain_closed_wallet(runner, row, receipts)
            self.assertEqual((0, 0, 0, 2), (row['wallet_rows'], row['redis_grants'], row['pending_grants'], row['redis_remaining']))
            with self.assertRaises(RuntimeError):
                cost.verify_plain_closed_wallet(runner, row, [(510000000, '70', '501')])
            runner.sql = Mock(side_effect=[epoch, '1', '0', '0'])
            with self.assertRaises(RuntimeError):
                cost.verify_plain_closed_wallet(runner, row, receipts)
            exec_mock.return_value = '\n'.join(closed_plain[:-1] + ['g:510000000:checkout-12-510000000', '501:1001', 'pending'])
            runner.sql = Mock(side_effect=[epoch, '0', '0', '0'])
            with self.assertRaises(RuntimeError):
                cost.verify_plain_closed_wallet(runner, row, receipts)

    def test_check_plain_quote_unused_rejects_any_quote_activity(self):
        row = dict(
            delta=dict(quote_issued=0, quote_used=0, quote_fallback=0),
            requests=dict(buy=2, result=2, pay=2),
            timers=dict(coupon={}),
        )
        self.assertEqual(dict(issued=0, used=0, fallback=0, rpc=0, requests=0), cost.check_plain_quote_unused(row))
        for bad in (
            dict(row, delta=dict(quote_issued=0, quote_used=1, quote_fallback=0)),
            dict(row, delta=dict(quote_issued=0, quote_used=0, quote_fallback=1)),
            dict(row, requests=dict(quote=1)),
            dict(row, timers=dict(coupon={'mall_internal_http:mall-order-service:getOrder:200': dict(count=1)})),
        ):
            with self.assertRaises(RuntimeError):
                cost.check_plain_quote_unused(bad)

    def test_measure_case_keeps_setup_in_memory_enforces_isolation_and_records_cost_evidence(self):
        runner = cost.WalletCostCheckout.__new__(cost.WalletCostCheckout)
        runner.data = dict(workload='smoke', experiment=cost.COST, payment_priority='enforce', sales_policy='observe')
        runner.expected_receipts = {}
        runner.pending_setup_payload = None
        runner.current_cost_case = None
        runner.phase = Mock()
        runner.save = Mock()
        runner.ready = Mock(return_value=True)
        runner.driver_command = Mock(return_value=['node', 'cost-setup'])
        runner.driver_environment = Mock(return_value=dict(SUITE=cost.COST))
        runner.check_partitions = Mock(return_value=dict(verified_records=1))
        events = []
        runner.settle = Mock(side_effect=lambda label: events.append(('settle', label)))
        raw_held = json.dumps(dict(template='15', activity='25', coupons={'510000000': '901'}))
        held_row = dict(
            kind='single', cost_case='held', activity='25', template='15', first=510000000,
            planned=1, paid=1, status='completed', audit_passed=True, template_closed=True,
            requests=dict(buy=1, result=1, quote=1, apply=1, pay=1, payment_lookup=1),
            delta=dict(quote_issued=1, quote_used=1, quote_fallback=0),
            timers=dict(gateway={}, order={}, coupon={}),
        )
        runner.expected_receipts['25'] = [(510000000, '70', '901')]
        seen_payloads = []

        def fake_measure(subject, index, kind, rate, seconds):
            self.assertIs(subject, runner)
            seen_payloads.append(subject.pending_setup_payload)
            return dict(held_row)

        with patch.object(cost.lab, 'until'), \
                patch.object(cost.lab, 'execute', return_value=raw_held), \
                patch.object(cost, 'verify_open_redis_template', side_effect=lambda *a: events.append(('verify_open', a[1]))), \
                patch.object(cost.lab.Runner, 'measure', side_effect=fake_measure), \
                patch.object(cost.wallet_checkout, 'gateway_evidence', return_value=dict(rejections={})), \
                patch.object(cost.wallet_checkout, 'payment_reserve_evidence', return_value=dict(delta=0, present=True, triggered=False, status='not_triggered')), \
                patch.object(cost.wallet_checkout, 'notification_evidence', return_value={}), \
                patch.object(cost.wallet_checkout, 'arrival_evidence', return_value={}), \
                patch.object(cost.cloud_paths, 'check_quote_path', return_value=dict(used=1)), \
                patch.object(cost.wallet, 'verify_queue') as verify_queue, \
                patch.object(cost.lab.profile, 'checkout_cost_evidence', return_value=dict(complete=True, cost_case='held'), create=True) as evidence_fn:
            result = runner.measure_case(0, 'single', 'held', 1, 1)
            self.assertEqual([('settle', 'cost-setup-held'), ('verify_open', '15')], events)
            self.assertEqual([raw_held], seen_payloads)
            self.assertIsNone(runner.pending_setup_payload)
            self.assertEqual(1, result['preissued_coupons'])
            self.assertEqual(dict(complete=True, cost_case='held'), result['cost_evidence'])
            self.assertNotIn('901', json.dumps(result))
            self.assertNotIn('901', json.dumps(runner.data))
            verify_queue.assert_called_once_with(result, False)
            evidence_fn.assert_called_once()
            runner.expected_receipts['25'] = [(510000000, '70', '999')]
            with self.assertRaisesRegex(RuntimeError, 'preissued coupon'):
                runner.measure_case(0, 'single', 'held', 1, 1)
            runner.expected_receipts['25'] = [(510000000, '70', '901')]
            held_row['requests'] = dict(claim=1, buy=1)
            with self.assertRaisesRegex(RuntimeError, 'claim requests'):
                runner.measure_case(0, 'single', 'held', 1, 1)
        raw_plain = json.dumps(dict(template='16', activity='26', coupons={}))
        plain_row = dict(
            kind='single', cost_case='plain', activity='26', template='16', first=510000000,
            planned=1, paid=1, status='completed', audit_passed=True, template_closed=True,
            requests=dict(buy=1, result=1, apply=1, pay=1),
            delta=dict(quote_issued=0, quote_used=0, quote_fallback=0),
            timers=dict(gateway={}, order={}, coupon={}),
        )
        with patch.object(cost.lab, 'until'), \
                patch.object(cost.lab, 'execute', return_value=raw_plain), \
                patch.object(cost, 'verify_open_redis_template'), \
                patch.object(cost.lab.Runner, 'measure', return_value=plain_row), \
                patch.object(cost.wallet_checkout, 'gateway_evidence', return_value=dict(rejections={})), \
                patch.object(cost.wallet_checkout, 'payment_reserve_evidence', return_value=dict(delta=0, present=True, triggered=False, status='not_triggered')), \
                patch.object(cost.wallet_checkout, 'notification_evidence', return_value={}), \
                patch.object(cost.wallet_checkout, 'arrival_evidence', return_value={}), \
                patch.object(cost.wallet, 'verify_queue'), \
                patch.object(cost.lab.profile, 'checkout_cost_evidence', return_value=dict(complete=False, cost_case='plain'), create=True):
            with self.assertRaisesRegex(RuntimeError, 'coupon requests'):
                runner.measure_case(0, 'single', 'plain', 1, 1)

    def test_cost_comparison_requires_both_business_eligible_and_cost_evidence_complete(self):
        tier10 = [probe_row(case, 10, complete=True, eligible=True) for case in cost.CASES]
        comparison = cost.build_cost_comparison(tier10)
        self.assertEqual(1, len(comparison))
        self.assertTrue(comparison[0]['complete_tier'])
        self.assertTrue(all(item['qualified'] and item['cost_evidence_complete'] for item in comparison[0]['cases'].values()))

        incomplete_evidence = [
            probe_row('plain', 10, complete=True, eligible=True),
            probe_row('held', 10, complete=False, eligible=True),
            probe_row('live', 10, complete=True, eligible=True),
        ]
        comp_bad = cost.build_cost_comparison(incomplete_evidence)
        self.assertFalse(comp_bad[0]['complete_tier'])
        self.assertTrue(comp_bad[0]['cases']['held']['eligible'])
        self.assertFalse(comp_bad[0]['cases']['held']['cost_evidence_complete'])
        self.assertFalse(comp_bad[0]['cases']['held']['qualified'])

        missing_evidence = [
            probe_row('plain', 10, complete=True, eligible=True),
            dict(probe_row('held', 10, complete=True, eligible=True), cost_evidence=None),
            probe_row('live', 10, complete=True, eligible=True),
        ]
        self.assertFalse(cost.build_cost_comparison(missing_evidence)[0]['complete_tier'])

        business_ineligible = [
            probe_row('plain', 10, complete=True, eligible=True),
            probe_row('held', 10, complete=True, eligible=False),
            probe_row('live', 10, complete=True, eligible=True),
        ]
        self.assertFalse(cost.build_cost_comparison(business_ineligible)[0]['complete_tier'])

        clean = probe_row('plain', 10, cpu=60.0, rejected=0)
        self.assertTrue(cost.stage_clean_for_escalation(clean, '0,1,2'))
        self.assertFalse(cost.stage_must_stop_tier(clean, '0,1,2'))
        self.assertFalse(cost.stage_clean_for_escalation(probe_row('plain', 10, cpu=60.0, rejected=1), '0,1,2'))
        saturated = probe_row('live', 20, cpu=95.0)
        self.assertFalse(cost.stage_clean_for_escalation(saturated, '0,1,2'))
        self.assertTrue(cost.stage_must_stop_tier(saturated, '0,1,2'))

    def test_run_preserves_highest_observed_tier_and_fails_when_cost_evidence_incomplete(self):
        def make_runner(stages_by_call):
            runner = cost.WalletCostCheckout.__new__(cost.WalletCostCheckout)
            runner.servers = '0,1,2'
            runner.data = dict(experiment=cost.COST, stages=[])
            runner.phase = Mock()
            runner.dependencies = Mock()
            runner.launch = Mock()
            runner.settle = Mock()
            runner.check_apps = Mock()
            runner.save = Mock()
            runner.sql = Mock()
            runner.closed = Mock(return_value=True)
            calls = []

            def fake_measure_case(index, kind, case, rate, seconds):
                calls.append((kind, case, rate, seconds))
                row = stages_by_call(kind, case, rate, seconds)
                runner.data['stages'].append(row)
                return row

            runner.measure_case = Mock(side_effect=fake_measure_case)
            return runner, calls

        def scenario_escalate_and_stop(kind, case, rate, seconds):
            if kind in ('single', 'warmup'):
                return dict(
                    kind=kind, cost_case=case, rate=rate, seconds=seconds, planned=rate * seconds,
                    paid=rate * seconds, status='completed', audit_passed=True, template_closed=True,
                    expiry_confirmed=False, late=0, dropped=0, missed_lag_samples=0,
                    gateway_evidence=dict(rejections={}, result_503={}),
                )
            if rate == 10:
                return dict(probe_row(case, 10, complete=True, eligible=True, cpu=55.0), expiry_confirmed=False)
            return dict(probe_row(case, 20, complete=False, eligible=False, cpu=96.0), expiry_confirmed=False)

        runner, calls = make_runner(scenario_escalate_and_stop)
        with patch.object(cost.lab, 'Path') as path_cls, \
                patch.object(cost.lab, 'check_lab_ports'), \
                patch.object(cost.cloud_expiry, 'observe_returns') as observe_returns, \
                patch.object(cost.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)) as buyer_outcomes, \
                patch.object(cost.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
            path_cls.return_value.read_text.return_value = '32768 60999'
            runner.run()
        self.assertEqual(
            [
                ('single', 'plain', 1, 1), ('single', 'held', 1, 1), ('single', 'live', 1, 1),
                ('warmup', 'plain', 5, 4), ('warmup', 'held', 5, 4), ('warmup', 'live', 5, 4),
                ('probe', 'plain', 10, 20), ('probe', 'held', 10, 20), ('probe', 'live', 10, 20),
                ('probe', 'live', 20, 20),
            ],
            calls,
        )
        self.assertEqual(10, runner.data['highest_clean_input'])
        self.assertEqual(20, runner.data['highest_observed_input'])
        self.assertTrue(runner.data['passed'])
        self.assertEqual([10, 20], [t['rate'] for t in runner.data['cost_comparison']])
        self.assertTrue(runner.data['cost_comparison'][0]['complete_tier'])
        self.assertFalse(runner.data['cost_comparison'][1]['complete_tier'])
        observe_returns.assert_called_once_with(runner)
        self.assertTrue(all(call.kwargs == dict(experiment=cost.COST) for call in buyer_outcomes.call_args_list))

        def scenario_evidence_incomplete(kind, case, rate, seconds):
            if kind in ('single', 'warmup'):
                return dict(
                    kind=kind, cost_case=case, rate=rate, seconds=seconds, planned=rate * seconds,
                    paid=rate * seconds, status='completed', audit_passed=True, template_closed=True,
                    expiry_confirmed=False, late=0, dropped=0, missed_lag_samples=0,
                    gateway_evidence=dict(rejections={}, result_503={}),
                )
            return dict(probe_row(case, rate, complete=(case != 'live'), eligible=True, cpu=50.0), expiry_confirmed=False)

        runner2, _ = make_runner(scenario_evidence_incomplete)
        with patch.object(cost.lab, 'Path') as path_cls, \
                patch.object(cost.lab, 'check_lab_ports'), \
                patch.object(cost.cloud_expiry, 'observe_returns') as observe_returns2, \
                patch.object(cost.cloud_paths, 'buyer_outcomes', return_value=dict(paid=1)), \
                patch.object(cost.wallet_checkout, 'arrival_evidence', return_value=dict(paid=1)):
            path_cls.return_value.read_text.return_value = '32768 60999'
            with self.assertRaisesRegex(RuntimeError, 'No verified cost comparison tier'):
                runner2.run()
        self.assertIsNone(runner2.data['highest_clean_input'])
        self.assertEqual(20, runner2.data['highest_observed_input'])
        self.assertFalse(runner2.data['passed'])
        self.assertFalse(runner2.data['measurement_valid'])
        self.assertEqual([10, 20], [t['rate'] for t in runner2.data['cost_comparison']])
        self.assertTrue(all(not t['complete_tier'] for t in runner2.data['cost_comparison']))
        observe_returns2.assert_called_once_with(runner2)

    def test_shared_observation_options_and_committed_result_counters(self):
        self.assertEqual(
            ['--mall.gateway.payment-observation.enabled=true'],
            cost.observation_service_options('gateway', committed_result=False),
        )
        self.assertEqual(
            ['--mall.gateway.payment-observation.enabled=true', '--mall.gateway.committed-result.enabled=true'],
            cost.observation_service_options('gateway', committed_result=True),
        )
        self.assertEqual(
            ['--mall.order.checkout-observation.enabled=true'],
            cost.observation_service_options('order', committed_result=False),
        )
        self.assertEqual(
            [
                '--mall.order.checkout-observation.enabled=true',
                '--mall.checkout.quote-context.enabled=true',
                '--mall.order.result.await-creation=true',
            ],
            cost.observation_service_options('order', committed_result=True),
        )
        self.assertEqual([], cost.observation_service_options('coupon', committed_result=True))
        self.assertEqual([], cost.observation_service_options('seckill', committed_result=True))

        order_payload = '\n'.join([
            'mall_checkout_quote_context_total{outcome="issued",} 7.0',
            'mall_order_creation_read_extended_percent 100.0',
            'mall_order_creation_read_extended_selected_total 7.0',
            'mall_order_creation_read_extended_granted_total 6.0',
            'mall_order_creation_read_extended_timeout_total 1.0',
            'mall_order_creation_read_total{outcome="direct",} 2.0',
            'mall_order_creation_read_total{outcome="signalled",} 4.0',
            'mall_order_creation_read_total{outcome="timeout",} 1.0',
            'mall_order_creation_read_total{outcome="skipped",} 0.0',
        ])
        counts = dict(
            quote_issued=3,
            first_extended_selected=1,
            first_extended_granted=1,
            first_extended_timeout=0,
            first_signal_direct=1,
            first_signal_signalled=0,
            first_signal_timeout=0,
            first_signal_skipped=0,
        )
        with patch.object(cost.lab, 'fetch', return_value=order_payload) as fetch:
            merged = cost.add_committed_result_counters(counts, 23183)
            fetch.assert_called_once_with(23183, 'prometheus')
        self.assertIs(counts, merged)
        self.assertEqual(10, counts['quote_issued'])
        self.assertEqual(7, counts['owner_first_extended_selected'])
        self.assertEqual(8, counts['first_extended_selected'])
        self.assertEqual(4, counts['owner_first_signal_signalled'])
        self.assertEqual(4, counts['first_signal_signalled'])
        self.assertEqual(1, counts['owner_first_extended_timeout'])
        self.assertEqual(1, counts['first_extended_timeout'])
