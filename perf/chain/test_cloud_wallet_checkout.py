import os
import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch

import cloud_wallet_checkout as trial


class WalletCheckoutTest(unittest.TestCase):
    def test_quote_key_is_ephemeral_and_scoped_to_the_two_quote_services(self):
        def init(runner, stack, lanes, mode):
            runner.data = {}
            runner.app_environment = {}
        with patch.dict(os.environ, dict(SUITE=trial.TRADE, GITHUB_ACTIONS='true', RUNNER_ENVIRONMENT='github-hosted'), clear=True), \
                patch.object(trial, 'require_mode'), patch.object(trial.lab.Runner, '__init__', init):
            first = trial.WalletCheckout(None, 1, 'smoke')
            other = trial.WalletCheckout(None, 1, 'smoke')
            key = first.service_environment('seckill')['MALL_QUOTE_CONTEXT_KEY']
            self.assertRegex(key, r'^[0-9a-f]{64}$')
            self.assertEqual(key, first.service_environment('coupon')['MALL_QUOTE_CONTEXT_KEY'])
            self.assertNotEqual(key, other.service_environment('coupon')['MALL_QUOTE_CONTEXT_KEY'])
            for service in ('gateway', 'order'):
                self.assertNotIn('MALL_QUOTE_CONTEXT_KEY', first.service_environment(service))
            self.assertNotIn(key, str(first.data))

    def test_trade_is_bounded_and_does_not_extend_smoke(self):
        runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        runner.data = dict(workload='smoke', experiment=trial.SUITE)
        self.assertEqual([('single', 1, 1), ('warmup', 5, 20), ('probe', 10, 20)], runner.schedule())
        runner.data['experiment'] = trial.TRADE
        self.assertEqual([('probe', n, 30) for n in (10, 20, 40, 80, 160, 320)], runner.schedule()[2:])

    def test_incomplete_trade_reconciles_but_cannot_count_as_passed(self):
        runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        runner.data = dict(workload='smoke', experiment=trial.TRADE)
        row = dict(status='incomplete', audit_passed=False, template_closed=True, paid=2, planned=3)
        with patch.object(trial.lab.Runner, 'measure', return_value=row):
            self.assertFalse(runner.measure(0, 'probe', 10, 30)['audit_passed'])
            row['template_closed'] = False
            with self.assertRaises(RuntimeError):
                runner.measure(0, 'probe', 10, 30)

    def test_only_hosted_manual_primary_stack_can_enter(self):
        env = dict(SUITE=trial.SUITE, GITHUB_EVENT_NAME='workflow_dispatch', CHECKOUT_SECOND_STACK='false')
        with patch.object(trial.lab, 'SECOND_STACK', False), patch.object(trial.lab, 'check_host') as check:
            with patch.dict(os.environ, env, clear=True):
                trial.require_mode()
                check.assert_called_once()
            for change in (dict(SUITE='smoke'), dict(GITHUB_EVENT_NAME='push'), dict(CHECKOUT_SECOND_STACK='true'),
                           dict(CLAIM_DIRECT='true'), dict(CHECKOUT_ROUTE='direct')):
                with patch.dict(os.environ, env | change, clear=True), self.assertRaises(RuntimeError):
                    trial.require_mode()

    def test_legacy_and_redis_payment_proofs_use_their_own_original_key(self):
        for runner in (trial.lab.Runner, trial.WalletCheckout):
            client = runner.__new__(runner)
            client.lanes = 1
            client.sql = Mock(return_value='')
            client.verified_payments(dict(template='12', activity='13'))
            query = client.sql.call_args.args[0]
            self.assertIn('r.request_key=' + ('w' if client.redis_issuance else 'i') + '.request_key', query)
            self.assertEqual(not client.redis_issuance, 'coupon_claim_issue' in query)
            for required in ('local_channel_charge', 'order_payment_ledger', 'coupon_settlement', 'w.status=1',
                             's.status=1', "r.state='CREATED'", 's.pay_amount=o.pay_amount', 'l.paid_at=c.captured_at'):
                self.assertIn(required, query)

    def test_closed_template_must_have_no_secondary_inventory_or_pending_delivery(self):
        checkout = trial.WalletCheckout.__new__(trial.WalletCheckout)
        checkout.redis = 'isolated'
        epoch = 'a' * 40 + ':' + 'b' * 40
        row = dict(planned=1, first=510000000, template='12')
        receipts = [(510000000, '7', '501')]
        proof = ['epoch', epoch, 'total', '1', 'remaining', '0', 'limit', '1', 'state', 'closed',
                 'g:510000000:checkout-12-510000000', '501:1001', 'u:510000000', '1', 'pending']
        snapshot = ([], [1, 0, 0, 1], [], ['missing', '0', '0'])
        with patch.object(trial.claims.ClaimRunner, 'template_evidence', return_value=snapshot) as inventory, \
                patch.object(trial.lab, 'execute') as read:
            def check(values):
                read.return_value = '\n'.join(values)
                checkout.sql = Mock(side_effect=['510000000 501 1001', epoch, '0'])
                checkout.check_wallet(row, receipts)
            check(proof)
            self.assertEqual(1, row['redis_grants'])
            self.assertIn('w.status=1 AND w.order_id IS NOT NULL', checkout.sql.call_args_list[0].args[0])
            for change in ({'closed': 'open'}, {'501:1001': '502:1001'}, {'501:1001': '501:1002'},
                           {proof[10]: 'g:510000000:issue-510000000'}):
                with self.assertRaises(RuntimeError):
                    check([change.get(k, k) for k in proof])
            with self.assertRaises(RuntimeError):
                check(proof + ['510000000:checkout-12-510000000'])
            for values in ([1, 0, 1, 1], [1, 1, 0, 1]):
                inventory.return_value = ([], values, [], snapshot[-1])
                with self.assertRaises(RuntimeError):
                    check(proof)

    def test_lost_or_unconsumed_delivery_message_cannot_pass(self):
        row = dict(audit_passed=True, template_closed=True, paid=1, planned=1, wallet_rows=1, redis_grants=1)
        counters = {'redis_' + name: 0 for name in trial.wallet.QUEUE_METRICS}
        runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        with patch.object(trial.lab.Runner, 'measure', return_value=row):
            for sent, fetched in ((0, 0), (1, 0), (0, 1)):
                row['delta'] = counters | dict(redis_kafka_sent=sent, redis_kafka_fetched=fetched)
                with self.assertRaises(RuntimeError):
                    runner.measure(0, 'single', 1, 1)
            row['delta'] = counters | dict(redis_kafka_sent=1, redis_kafka_fetched=1)
            self.assertIs(row, runner.measure(0, 'single', 1, 1))

    def test_p0_matrix_validates_arms_lanes_flags_and_driver_switches(self):
        base_env = dict(GITHUB_SHA='a' * 40, GITHUB_ACTIONS='true', RUNNER_OS='Linux',
                        RUNNER_ENVIRONMENT='github-hosted', GITHUB_EVENT_NAME='workflow_dispatch',
                        CHECKOUT_SECOND_STACK='false', PATH=os.environ.get('PATH', ''))
        with ExitStack() as stack, patch.object(trial.lab, 'SECOND_STACK', False), \
                patch.object(trial.lab, 'check_host'), \
                patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True):
            for suite, arm, lanes, priority, sales_policy, fast in (
                (trial.TRADE, '', 1, 'off', 'enforce', False),
                (trial.P0, 'control', 1, 'off', 'enforce', False),
                (trial.P0, 'p0', 1, 'enforce', 'observe', True),
                (trial.P0, 'p0', 4, 'enforce', 'observe', True),
                (trial.P0, 'p0', 8, 'enforce', 'observe', True),
            ):
                env = base_env | dict(SUITE=suite)
                if arm:
                    env['WALLET_P0_ARM'] = arm
                with patch.dict(os.environ, env, clear=True):
                    runner = trial.WalletCheckout(stack, lanes, 'smoke')
                    runner.jwt = 'token'
                    self.assertEqual(lanes, runner.data['partitions'])
                    self.assertEqual(1, runner.data['buckets'])
                    self.assertEqual(priority, runner.data['payment_priority'])
                    self.assertEqual(sales_policy, runner.data['sales_policy'])
                    self.assertEqual(fast, runner.data['fast_order_recheck'])
                    self.assertEqual(trial.trade_schedule(), runner.schedule())
                    gw_flags = runner.service_options('gateway', 'gateway', 23180)
                    self.assertIn('--mall.gateway.payment-priority.mode=' + priority, gw_flags)
                    self.assertIn('--mall.gateway.adaptive.kafka.sales-policy=' + sales_policy, gw_flags)
                    for svc in ('order', 'seckill'):
                        self.assertIn(f'--mall.seckill.kafka-durable.activity-partitions={lanes}',
                                      runner.service_options(svc, svc, 23182))
                    self.assertIn('--mall.coupon.issue.bucket-count=1',
                                  runner.service_options('coupon', 'coupon', 23181))
                    driver_env = runner.driver_environment()
                    self.assertEqual(trial.TRADE, driver_env['SUITE'])
                    self.assertEqual('true', driver_env['CHECKOUT_REDIS_ISSUANCE'])
                    self.assertEqual('true', driver_env['CHECKOUT_QUOTE_CONTEXT'])
                    if fast:
                        self.assertEqual('true', driver_env.get('CHECKOUT_FAST_ORDER_RECHECK'))
                    else:
                        self.assertNotIn('CHECKOUT_FAST_ORDER_RECHECK', driver_env)
            for suite, arm, lanes in (
                (trial.P0, '', 1),
                (trial.P0, 'other', 1),
                (trial.P0, 'control', 4),
                (trial.P0, 'control', 8),
                (trial.P0, 'p0', 2),
                (trial.P0, 'p0', 3),
                (trial.TRADE, '', 4),
                (trial.TRADE, 'p0', 1),
                (trial.SUITE, 'p0', 1),
            ):
                env = base_env | dict(SUITE=suite, WALLET_P0_ARM=arm)
                with patch.dict(os.environ, env, clear=True), self.assertRaises(RuntimeError):
                    trial.WalletCheckout(stack, lanes, 'smoke')
            with patch.dict(os.environ, base_env | dict(SUITE=trial.P0, WALLET_P0_ARM='p0'), clear=True):
                trial.require_mode()

    def test_p0_partition_records_verify_base_lanes_slots_buckets_and_coverage(self):
        first = 510000000
        for lanes in (1, 4, 8):
            base, expected = trial.expected_activity_partitions('94905', lanes)
            self.assertEqual(lanes, len(set(expected)))
            rows = []
            cursors = [0] * lanes
            for offset in range(16):
                user = first + offset
                lane = 0 if lanes == 1 else user % lanes
                slot = offset + 1 if lanes == 1 else cursors[lane] * lanes + lane + 1
                cursors[lane] += 1
                bucket = lane + (offset % (16 // lanes)) * lanes
                partition = (base + lane) % 8
                rows.append((user, partition, offset, slot, bucket))
            proof = trial.verify_partition_records(rows, '94905', first, 16, lanes, True)
            self.assertEqual(lanes, proof['activity_partitions'])
            self.assertEqual(sorted(expected), proof['observed_partitions'])
            self.assertEqual(16, proof['verified_records'])
            self.assertEqual(15, trial.verify_partition_records(rows[:-1], '94905', first, 16, lanes, False)['verified_records'])
            with self.assertRaises(RuntimeError):
                trial.verify_partition_records(rows[:-1], '94905', first, 16, lanes, True)
            wrong_partition = [(rows[0][0], (rows[0][1] + 1) % 8, rows[0][2], rows[0][3], rows[0][4]), *rows[1:]]
            with self.assertRaises(RuntimeError):
                trial.verify_partition_records(wrong_partition, '94905', first, 16, lanes, True)
            duplicate_coord = [rows[0], (rows[1][0], rows[0][1], rows[0][2], rows[1][3], rows[1][4]), *rows[2:]]
            with self.assertRaises(RuntimeError):
                trial.verify_partition_records(duplicate_coord, '94905', first, 16, lanes, True)
            if lanes > 1:
                wrong_slot = [(rows[0][0], rows[0][1], rows[0][2], rows[0][3] + 1, rows[0][4]), *rows[1:]]
                with self.assertRaises(RuntimeError):
                    trial.verify_partition_records(wrong_slot, '94905', first, 16, lanes, True)
                wrong_bucket = [(rows[0][0], rows[0][1], rows[0][2], rows[0][3], (rows[0][4] + 1) % 16), *rows[1:]]
                with self.assertRaises(RuntimeError):
                    trial.verify_partition_records(wrong_bucket, '94905', first, 16, lanes, True)

    def test_p0_gateway_counters_and_reserve_metric_distinguish_missing_zero_and_triggered(self):
        lines = [
            'mall_gateway_adaptive_kafka_policy{mode="progressive",} 1.0',
            'mall_gateway_adaptive_kafka_sales_policy{mode="observe",} 1.0',
            'mall_gateway_adaptive_kafka_probes_total{decision="allow",mode="progressive",} 2.0',
            'mall_gateway_adaptive_kafka_probes_total{decision="reject",mode="progressive",} 1.0',
            'mall_gateway_adaptive_activity_rejected_total{reason="local",route="seckill-buy",} 0.0',
            'mall_gateway_adaptive_activity_rejected_total{reason="reserve",route="seckill-buy",} 0.0',
            'mall_gateway_adaptive_activity_rejected_total{reason="both",route="seckill-buy",} 0.0',
            'mall_gateway_identity_cache_enabled 1.0',
            'mall_gateway_identity_cache_hits_total 10.0',
            'mall_gateway_identity_cache_misses_total 2.0',
            'mall_gateway_quota_combined_enabled 1.0',
            'mall_gateway_quota_combined_checked_total 12.0',
            'mall_gateway_quota_combined_reused_total 12.0',
        ]
        payload = '\n'.join(lines)
        p0_runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        p0_runner.data = dict(experiment=trial.P0, arm='p0', sales_policy='observe', payment_priority='enforce')
        self.assertNotIn('payment_reserve_used', p0_runner.observed_gateway_counters(payload))
        with_reserve = payload + '\nmall_gateway_payment_reserve_used_total 4.0'
        self.assertEqual(4, p0_runner.observed_gateway_counters(with_reserve)['payment_reserve_used'])
        with self.assertRaises(RuntimeError):
            p0_runner.observed_gateway_counters(payload + '\nmall_gateway_payment_reserve_used_total 1.5')
        trade_runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        trade_runner.data = dict(experiment=trial.TRADE, arm='control', sales_policy='enforce', payment_priority='off')
        enforce_payload = with_reserve.replace('mode="observe"', 'mode="enforce"')
        self.assertNotIn('payment_reserve_used', trade_runner.observed_gateway_counters(enforce_payload))
        with self.assertRaises(RuntimeError):
            p0_runner.observed_gateway_counters(enforce_payload)

        base_delta = {
            **{route + '_' + kind: 0 for route in trial.GATE_ROUTES for kind in ('concurrency', 'backlog')},
            **{'blocked_' + cause: 0 for cause in trial.lab.BLOCK_CAUSES},
            'kafka_probes_allow': 0,
            'kafka_probes_reject': 0,
            'seckill-buy_saturated_route': 0,
            'seckill-buy_saturated_activity': 0,
            'coupon-claim_saturated_route': 0,
            'order-confirmed-pay_saturated_route': 0,
            'activity_denied_local': 0,
            'activity_denied_reserve': 0,
            'activity_denied_both': 0,
            'seckill-buy_priority_shed': 0,
            'seckill-buy_priority_observed': 0,
            'coupon-claim_priority_shed': 0,
            'coupon-claim_priority_observed': 0,
        }
        row = dict(delta=base_delta, admission_samples=[dict(intake_percent=100, order_ready=True, sales_ready=False, sales=5)],
                   lag_peak=1, result_503=dict(client=0, first_failure=0, gateway=0, reasons={}))
        missing = trial.gateway_evidence(row, 'enforce', 'observe', p0=True)['payment_protection']
        self.assertIsNone(missing['payment_reserve_used_delta'])
        self.assertFalse(missing['payment_reserve_metric_present'])
        self.assertIsNone(missing['payment_reserve_triggered'])
        self.assertEqual('missing', missing['payment_reserve_status'])
        self.assertFalse(missing['protection_triggered'])

        zero = trial.gateway_evidence(dict(row, delta=base_delta | dict(payment_reserve_used=0)),
                                      'enforce', 'observe', p0=True)['payment_protection']
        self.assertEqual(0, zero['payment_reserve_used_delta'])
        self.assertTrue(zero['payment_reserve_metric_present'])
        self.assertFalse(zero['payment_reserve_triggered'])
        self.assertEqual('not_triggered', zero['payment_reserve_status'])
        self.assertFalse(zero['protection_triggered'])

        triggered = trial.gateway_evidence(dict(row, delta=base_delta | dict(payment_reserve_used=3)),
                                           'enforce', 'observe', p0=True)['payment_protection']
        self.assertEqual(3, triggered['payment_reserve_used_delta'])
        self.assertTrue(triggered['payment_reserve_triggered'])
        self.assertEqual('triggered', triggered['payment_reserve_status'])
        self.assertTrue(triggered['protection_triggered'])

        legacy = trial.gateway_evidence(row, 'off', 'enforce', p0=False)['payment_protection']
        self.assertNotIn('payment_reserve_used_delta', legacy)
        with self.assertRaises(RuntimeError):
            trial.gateway_evidence(dict(row, delta=base_delta | dict(blocked_sales_overdue=1)), 'enforce', 'observe', p0=True)
        with self.assertRaises(RuntimeError):
            trial.gateway_evidence(dict(row, delta=base_delta | dict(**{'seckill-buy_priority_observed': 1})),
                                   'enforce', 'observe', p0=True)

    def test_p0_partitions_gauges_delivery_sample_notifications_and_expiry_run(self):
        order_metrics = 'mall_order_kafka_durable_activity_partitions 4.0\nmall_order_kafka_durable_topic_partitions 8.0'
        seckill_metrics = 'mall_seckill_kafka_durable_activity_partitions 4.0\nmall_seckill_kafka_durable_topic_partitions 8.0'
        matched, readings = trial.partition_gauges(order_metrics, seckill_metrics, 4)
        self.assertTrue(matched)
        self.assertEqual(dict(order_activity_partitions=4, order_topic_partitions=8,
                              seckill_activity_partitions=4, seckill_topic_partitions=8), readings)
        self.assertFalse(trial.partition_gauges(order_metrics, seckill_metrics, 8)[0])

        gw_lines = [
            'mall_gateway_adaptive_kafka_lag 2.0',
            'mall_gateway_delivery_ready{group="order-kafka-durable-v1-group",} 1.0',
            'mall_gateway_delivery_ready{group="seckill-sold-counter-group",} 0.0',
            'mall_gateway_delivery_covered{group="order-kafka-durable-v1-group",} 1.0',
            'mall_gateway_delivery_covered{group="seckill-sold-counter-group",} 0.0',
            'mall_gateway_delivery_lag{group="seckill-sold-counter-group",} -1.0',
            'mall_gateway_adaptive_kafka_admitting 1.0',
            'mall_gateway_payment_intake_percent 80.0',
        ]
        for route in trial.lab.GATE_ROUTES:
            gw_lines.append(f'mall_gateway_adaptive_limit{{route="{route}",}} 64.0')
            gw_lines.append(f'mall_gateway_adaptive_inflight{{route="{route}",}} 4.0')
        gw_payload = '\n'.join(gw_lines)
        runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        runner.data = dict(experiment=trial.P0, arm='p0', sales_policy='observe')
        with patch.object(trial.lab, 'fetch', return_value=gw_payload):
            lag, sample = runner.delivery_sample(1.5)
            self.assertEqual(2.0, lag)
            self.assertIsNone(sample['sales'])
            self.assertFalse(sample['sales_ready'])
            runner.data['sales_policy'] = 'enforce'
            lag_enforce, _ = runner.delivery_sample(1.5)
            self.assertIsNone(lag_enforce)

        notif_delta = dict(
            delivery_direct=1, delivery_notified=8, delivery_timeout=1,
            **{'signal_' + reason: 0 for reason in trial.lab.SIGNAL_REASONS},
            first_signal_direct=2, first_signal_signalled=8, first_signal_timeout=2, first_signal_skipped=0,
            first_extended_selected=12, first_extended_granted=10, first_extended_timeout=2,
            read_direct=2, read_notified=8, read_timeout=0,
        )
        notif_row = dict(kind='probe', audit_passed=True, paid=10, delta=notif_delta,
                         requests=dict(receipt=1, result=12, admission=0, payment_lookup=10))
        notif = trial.notification_evidence(notif_row, True)
        self.assertEqual(12, notif['order']['extended']['selected'])
        self.assertEqual(8, notif['coupon']['notified'])
        self.assertEqual(8, notif['posting']['notified'])
        with self.assertRaises(RuntimeError):
            trial.notification_evidence(dict(notif_row, requests=dict(receipt=1, result=11, admission=0, payment_lookup=10)), True)

        run_subject = trial.WalletCheckout.__new__(trial.WalletCheckout)
        stage = dict(expiry_confirmed=True, planned=10, launched=10, paid=10, verified_payments=10)
        run_subject.data = dict(experiment=trial.P0, arm='p0', stages=[stage])
        run_subject.sql = Mock()
        run_subject.save = Mock()
        outcomes = dict(paid=10, both_unpaid=0, order_only=0, coupon_only=0, neither=0, not_launched=0)
        with patch.object(trial.lab.Runner, 'run'), \
                patch.object(trial.cloud_expiry, 'observe_returns') as observe, \
                patch.object(trial.cloud_paths, 'buyer_outcomes', return_value=outcomes):
            run_subject.run()
            observe.assert_called_once_with(run_subject)
            self.assertEqual(outcomes, stage['buyer_outcomes'])
            self.assertEqual(outcomes, stage['arrival_evidence']['buyer_outcomes'])
            run_subject.save.assert_called_once()
