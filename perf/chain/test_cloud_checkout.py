import io
import unittest
from urllib.error import HTTPError
from contextlib import ExitStack
from unittest.mock import patch

from cloud_checkout import SIGNAL_REASONS, receipt_signal_counters, settlement_summary, settlement_matches
from cloud_checkout import Runner, WORKLOADS, recovery_identities, priority_counters, verify_creation_pair

import cloud_profile as profile

from cloud_checkout import ORDER_DRAIN_MS, refusing_traffic, RESULT_FAILURES, result_counters, result_evidence
from cloud_checkout import PAGE_RUNS, verify_page_observations, boot_plan, drain_ready, PAIRED_STACKS
from cloud_checkout import EFFICIENCY_RUNS, efficiency_options, order_assignment, verify_delivery_pair
from cloud_checkout import LAB_PORTS, listener_ports, check_lab_ports, BLOCK_CAUSES, GATE_ROUTES, pressure_counters, sample_routes
from cloud_checkout import LAYOUT_RUNS, STACKED_RUNS, activity_buckets, layout_buckets, outbox_wake_delay_ms, preparation_rate, pricing_flags, verify_posting_pair
from cloud_checkout import record_checks, gateway_flags, identity_counters, verify_gateway_observation
from cloud_checkout import capture_percent, capture_totals_match, repeated_input
from cloud_checkout import evaluate_goal, first_identity, order_members, replica_evidence, replica_flags
from cloud_checkout import broker_settings, busy_pct, compilation_flags, eligible, flags, match_receipts, probe_plan, qualifying_rates, reconcile_postings, stage_summary, value


class CloudCheckoutTest(unittest.TestCase):
    def test_only_paid_and_verified_credits_may_be_settled(self):
        summary = settlement_summary('ledger 0 2 0\nledger 1 6 0\nledger 2 1 0\nledger 3 1 0\n'
                                     'wallet 0 1 0\nwallet 1 6 0\nwallet 2 1 0\nwallet 3 2 0')
        final = dict(settlements=10, wallet=10)
        self.assertEqual(dict(locked=2, settled=6, cancelled=1, refunded=1), summary['ledger'])
        self.assertTrue(settlement_matches(summary, final, 6))
        self.assertFalse(settlement_matches(summary, final, 5))
        self.assertFalse(settlement_matches(dict(summary, invalid_links=1), final, 6))
        self.assertFalse(settlement_matches(summary, dict(final, settlements=9), 6))
        self.assertFalse(settlement_matches(summary, dict(final, wallet=9), 6))
        summary['wallet'].update(unused=2, locked=1)
        self.assertFalse(settlement_matches(summary, final, 6))
        self.assertTrue(settlement_matches(settlement_summary(''), dict(settlements=0, wallet=0), 0))

    def test_ambiguous_or_malformed_settlement_rows_fail_closed(self):
        for data in ('ledger 0 2 1\nledger 0 2 0', 'wallet 4 1 0', 'other 0 1 0', 'ledger -1 2 1',
                     'ledger 0 -1 0', 'ledger 1 5 6', 'wallet 0 3 -1'):
            with self.assertRaises(RuntimeError):
                settlement_summary(data)
        with self.assertRaises(RuntimeError):
            Runner.__new__(Runner).settlement_states('17x')

    def test_signal_counts_cover_each_reason_and_reject_missing_or_fractional_observations(self):
        readings = [f'mall_coupon_issue_receipt_signal_total{{reason="{reason}"}} {i}.0'
                    for i, reason in enumerate(SIGNAL_REASONS)]
        payload = '\n'.join(readings)
        self.assertEqual({'signal_' + key: i for i, key in enumerate(SIGNAL_REASONS)}, receipt_signal_counters(payload))
        for invalid in ('\n'.join(readings[1:]), payload.replace('1.0', '-1'), payload.replace('2.0', '1.5')):
            with self.assertRaises(RuntimeError):
                receipt_signal_counters(invalid)


    def test_http_503_counts_start_at_zero_and_distinguish_frontend_and_gateway(self):
        empty = '\n'.join('mall_gateway_result_unavailable_total{reason="' + reason + '",} 0.0'
                          for reason in RESULT_FAILURES)
        after = empty.replace('breaker_open",} 0.0', 'breaker_open",} 2.0')
        first = result_counters(empty)
        last = result_counters(after)
        delta = {k: last[k] - first[k] for k in first}
        failures = dict(result_http_503_503=1, result_timeout=1, pay_http_503_503=7, result_http_429_429=1)
        row = dict(client_result_503=3, failures=failures, requests=dict(result=4))
        report = result_evidence(dict(row, delta=delta))
        self.assertEqual((3, 1, 2, 2), (report['client'], report['first_failure'], report['gateway'], report['reasons']['breaker_open']))
        self.assertIsNone(result_evidence(row)['gateway'])
        for total in (0, 5, None, True):
            with self.assertRaises(RuntimeError):
                result_evidence(dict(row, client_result_503=total))
        with self.assertRaises(RuntimeError):
            result_evidence(dict(row, delta=dict(delta, result_503_transport=-1)))
        for broken in (empty.replace('timeout', 'missing'), empty.replace('0.0', 'NaN'), empty.replace('0.0', '0.5')):
            with self.assertRaises(RuntimeError):
                result_counters(broken)

    def test_paired_cold_start_preserves_the_original_workload_and_requires_idle_business_cores(self):
        for mode in PAIRED_STACKS:
            self.assertEqual([('single', 1, 1), ('primer', 1, 20), ('primer', 3, 20), ('warmup', 5, 20)], boot_plan(mode))
            self.assertEqual([('conditioning', 5, 20)] * 4, probe_plan(mode)[:4])
            busy = dict(cpu0=90, cpu1=80, cpu2=70, cpu3=99)
            self.assertTrue(drain_ready(mode, '0,1,2', busy, 0, True))
            self.assertFalse(drain_ready(mode, '0,1,2', busy, 1, True))
            self.assertFalse(drain_ready(mode, '0,1,2', busy, 0, False))
            self.assertFalse(drain_ready(mode, '0,1,2', dict(busy, cpu2=71), 0, True))
            self.assertFalse(drain_ready(mode, '0,1,2', dict(busy, cpu0=None), 0, True))
            self.assertFalse(drain_ready(mode, '0,1,2', dict(busy, cpu1=float('nan')), 0, True))
        for mode in ('target', 'creation-pair', 'smoke'):
            self.assertEqual([('single', 1, 1), ('warmup', 5, 20)], boot_plan(mode))
        self.assertEqual([('single', 1, 1), ('primer', 1, 20), ('warmup', 3, 20)], boot_plan('replica'))
        self.assertEqual([('probe', 3, 20)] * 3, probe_plan('replica'))

    def test_worker_experiment_only_changes_listener_count_and_checks_all_eight_partitions(self):
        for mode, workers in EFFICIENCY_RUNS.items():
            self.assertEqual(8, layout_buckets(mode, 8))
            self.assertEqual(probe_plan('creation-pair'), probe_plan(mode))
            self.assertEqual(gateway_flags('target'), gateway_flags(mode))
            old = flags('order', 8)
            expect = [o.replace('spring.kafka.listener.concurrency=8', 'spring.kafka.listener.concurrency=' + str(workers))
                      for o in old]
            self.assertEqual(expect, efficiency_options(old, 'order', mode))
            self.assertEqual(['--mall.coupon.issue.delivery-grace-percent=50'], efficiency_options([], 'coupon', mode))
            with self.assertRaises(RuntimeError):
                efficiency_options([], 'order', mode)
            values = ['kafka_consumer_coordinator_assigned_partitions{client_id="consumer-order-kafka-durable-v1-group-'
                      + str(101 + n) + '",} ' + str(8.0 / workers) for n in range(workers)]
            self.assertEqual([8 // workers] * workers, order_assignment('\n'.join(values)))
            self.assertEqual([], order_assignment(values[0].replace('v1-group', 'v1-group-peer')))
            with self.assertRaises(RuntimeError):
                order_assignment('\n'.join(values + values[:1]))

    def test_grace_requires_matched_wait_assignment_and_client_receipt_counts(self):
        arm = dict(launched=50, paid=50, coupon_ms=dict(count=50), checkout_ms=dict(count=50), retried=10, lookups=12)
        evidence = dict(creation_direct=10, creation_signalled=60, creation_skipped=0, creation_timeout=30,
                        grace_selected=50, grace_extended=47, grace_delivered=43)
        row = dict(delivery_groups=dict(standard=arm, extended=arm), planned=100, launched=100, paid=100, kind='probe',
                   first=510000000, requests=dict(receipt=24), delta=evidence)
        verify_delivery_pair(row)
        for change in [dict(requests={}), dict(delta=dict(evidence, grace_delivered=48)),
                       dict(delta=dict(evidence, grace_selected=51)), dict(delta=dict(evidence, creation_skipped=1)),
                       dict(delivery_groups=dict(extended=arm, standard=dict(arm, retried=13)))]:
            with self.assertRaises(RuntimeError):
                verify_delivery_pair(dict(row, **change))

    def test_creation_pair_requires_balanced_clients_and_one_server_read_per_await(self):
        self.assertEqual(8, layout_buckets('creation-pair', 8))
        self.assertEqual(gateway_flags('target'), gateway_flags('creation-pair'))
        self.assertEqual(probe_plan('priority-on'), probe_plan('creation-pair'))
        arm = dict(launched=4, paid=4, reads=5, waited=0, order_ms=dict(count=4), checkout_ms=dict(count=4))
        readings = dict(creation_direct=1, creation_timeout=1, creation_skipped=0, creation_signalled=2)
        row = dict(launched=8, paid=8, planned=8, kind='probe', delta=readings, requests=dict(result=10),
                   creation_groups=dict(poll=arm, signal=dict(arm, waited=4)))
        verify_creation_pair(row)
        for changes in [dict(requests=dict(result=9)), dict(launched=7), dict(delta=dict(readings, creation_direct=0)),
                        dict(creation_groups=dict(poll=arm, signal=dict(arm, waited=4, checkout_ms=None)))]:
            with self.assertRaises(RuntimeError):
                verify_creation_pair(dict(row, **changes))

    def test_priority_comparison_holds_layout_and_defaults_constant_and_checks_actual_shedding(self):
        self.assertEqual(probe_plan('priority-on'), probe_plan('priority-control'))
        self.assertEqual([5, 10, 20, 40, 40, 80, 160],
                         [r for k, r, _ in probe_plan('priority-on') if k == 'probe'])
        self.assertEqual({}, priority_counters('mall_gateway_payment_priority_mode 0.0', 'target'))
        for mode, label, value in (('priority-control', 'shadow', -1), ('priority-on', 'enforce', 1)):
            with self.assertRaises(RuntimeError):
                layout_buckets(mode, 1)
            self.assertEqual(8, layout_buckets(mode, 8))
            self.assertEqual(gateway_flags('target') + ['--mall.gateway.payment-priority.mode=' + label],
                             gateway_flags(mode))
            payload = [f'mall_gateway_payment_priority_mode {value}', 'mall_gateway_payment_intake_percent 80.0']
            for route in ('seckill-buy', 'coupon-claim'):
                payload.append('mall_gateway_adaptive_rejected_total{reason="payment_pressure",route="'
                               + route + '"} ' + ('2' if value > 0 else '0'))
                payload.append('mall_gateway_adaptive_would_reject_total{scope="payment_pressure",route="'
                               + route + '"} ' + ('0' if value > 0 else '2'))
            raw = '\n'.join(payload)
            counts = priority_counters(raw, mode)
            self.assertEqual(2 if value > 0 else 0, counts['coupon-claim_priority_shed'])
            self.assertEqual(2 if value < 0 else 0, counts['seckill-buy_priority_observed'])
            for wrong in (raw.replace('80.0', '2'), raw.replace('} 0', '} 5'), '\n'.join(payload[:-1])):
                with self.assertRaises(RuntimeError):
                    priority_counters(wrong, mode)

    def test_target_uses_the_verified_quota_stack_without_changing_scale_or_accounting(self):
        self.assertEqual(len(WORKLOADS), len(set(WORKLOADS)))
        self.assertEqual(gateway_flags('layout-both-quota'), gateway_flags('target'))
        for service in ('coupon', 'order'):
            self.assertEqual(pricing_flags(service, 'layout-both-quota'), pricing_flags(service, 'target'))
        with ExitStack() as stack, patch.dict('os.environ', GITHUB_SHA='a' * 40), patch(
                'os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True):
            baseline = Runner(stack, 8, 'layout-both-quota')
            for width in (1, 8):
                target = Runner(stack, width, 'target')
                for key in ('identity_reuse', 'combined_quota', 'await_delivery', 'await_posting', 'gateway_observation',
                            'focused_quote', 'merge_merchant_poll', 'optimized_pricing', 'outbox_wake_delay_ms',
                            'guarded_capture_percent', 'first_coupon_read_ms'):
                    self.assertEqual(baseline.data[key], target.data[key])
                self.assertTrue(target.measure_stages)
                self.assertEqual(width, target.data['buckets'])
                self.assertEqual(8192, target.data['inflight_limit'])
                target.jwt = 'test'
                env = target.driver_environment()
                for key in ('CHECKOUT_AWAIT_DELIVERY', 'CHECKOUT_AWAIT_POSTING', 'CHECKOUT_SCALE'):
                    self.assertEqual('true', env[key])

    def test_separate_activity_and_coupon_widths_cover_all_four_layouts(self):
        self.assertEqual({(1, 1), (1, 8), (8, 1), (8, 8)}, set(LAYOUT_RUNS.values()))
        for mode, (lanes, width) in LAYOUT_RUNS.items():
            self.assertEqual(width, layout_buckets(mode, lanes))
            with self.assertRaises(RuntimeError):
                layout_buckets(mode, 9 - lanes)
            self.assertEqual(probe_plan('warmed'), probe_plan(mode))
            self.assertEqual(100, capture_percent(mode))
            self.assertIn(f'--mall.coupon.issue.bucket-count={width}', flags('coupon', lanes, width))
            self.assertIn(f'--mall.seckill.kafka-durable.activity-partitions={lanes}', flags('order', lanes, width))
            enabled = str(mode == 'layout-optimized').lower()
            self.assertEqual([f'--mall.order.coupon.guarded-bind={enabled}', '--mall.order.outbox-wake-delay-ms=0'],
                             pricing_flags('order', mode))
            self.assertIn(f'--mall.coupon.lock.combined-prefetch={enabled}', pricing_flags('coupon', mode))
        self.assertEqual([], pricing_flags('order', 'warmed'))
        self.assertEqual(8, layout_buckets('replica', 8))

    def test_stacked_eight_lane_modes_combine_gateway_quota_pricing_and_outbox_coalescing(self):
        self.assertEqual({'layout-both-quota': (8, 8), 'layout-both-all': (8, 8)}, STACKED_RUNS)
        self.assertEqual(0, outbox_wake_delay_ms('layout-both'))
        self.assertEqual(0, outbox_wake_delay_ms('layout-both-quota'))
        self.assertEqual(100, outbox_wake_delay_ms('layout-both-all'))
        for mode in STACKED_RUNS:
            self.assertEqual(8, layout_buckets(mode, 8))
            with self.assertRaises(RuntimeError):
                layout_buckets(mode, 1)
            self.assertEqual(probe_plan('warmed'), probe_plan(mode))
            self.assertEqual(100, capture_percent(mode))
            self.assertEqual(gateway_flags('gateway-quota'), gateway_flags(mode))
            enabled = str(mode == 'layout-both-all').lower()
            expected_order = [f'--mall.order.coupon.guarded-bind={enabled}',
                              f'--mall.order.outbox-wake-delay-ms={outbox_wake_delay_ms(mode)}']
            self.assertEqual(expected_order, pricing_flags('order', mode))
            self.assertIn(f'--mall.coupon.lock.combined-prefetch={enabled}', pricing_flags('coupon', mode))
            self.assertIn(f'--mall.coupon.issue.optimistic-confirm={enabled}', pricing_flags('coupon', mode))
            self.assertIn(f'--mall.coupon.issue.batch-quota-read={enabled}', pricing_flags('coupon', mode))

    def test_wait_strategies_are_compared_on_one_host_after_complete_preparation(self):
        mode = 'payment-paired'
        self.assertEqual(100, capture_percent(mode))
        self.assertEqual([10, 20, 40, 80, 160], [t[1] for t in probe_plan(mode)])
        for kind, rate, seconds in probe_plan(mode):
            self.assertEqual('probe', kind)
            self.assertEqual(8, preparation_rate(mode, rate * seconds))
            self.assertLessEqual(rate * seconds // 8 + seconds, 540)
        self.assertEqual(5, preparation_rate('merchant-reference', 1600))
        for name, count in [(mode, 3201), (mode, 0), ('merchant-signal', 3200)]:
            with self.assertRaises(RuntimeError):
                preparation_rate(name, count)
        arm = dict(launched=10, captured=10, posted=10, confirmation_ms=dict(count=10), stages_ms=dict(samples=10), reads=11)
        row = dict(planned=20, launched=20, captured=20, paid=20, requests=dict(payment_lookup=22),
                   posting_groups=dict(poll=arm.copy(), signal=arm.copy()))
        verify_posting_pair(row)
        row['posting_groups']['poll']['reads'] -= 1
        with self.assertRaisesRegex(RuntimeError, 'reads'):
            verify_posting_pair(row)
        row['posting_groups']['signal']['posted'] = 9
        with self.assertRaises(RuntimeError):
            verify_posting_pair(row)

    def test_admission_distinguishes_concurrency_overload_from_unhealthy_delivery(self):
        payload = [f'mall_gateway_adaptive_kafka_blocked_total{{reason="{reason}"}} 3.0' for reason in BLOCK_CAUSES]
        for route in GATE_ROUTES:
            payload.append(f'mall_gateway_adaptive_limit{{route="{route}"}} 4.0')
            payload.append(f'mall_gateway_adaptive_inflight{{route="{route}"}} 5.0')
            payload.append(f'mall_gateway_adaptive_saturated_total{{route="{route}",scope="route"}} 6.0')
        payload.append('mall_gateway_adaptive_saturated_total{route="seckill-buy",scope="activity"} 7.0')
        raw = '\n'.join(payload)
        counters = pressure_counters(raw)
        self.assertEqual(3, counters['blocked_order_overdue'])
        self.assertEqual(6, counters['order-confirmed-pay_saturated_route'])
        self.assertEqual(7, counters['seckill-buy_saturated_activity'])
        self.assertEqual([5, 4], sample_routes(raw, 1.25)['order-confirmed-pay'])
        with self.assertRaises(RuntimeError):
            pressure_counters('\n'.join(payload[:-1]))
        with self.assertRaises(RuntimeError):
            sample_routes(raw.replace('4.0', 'NaN'), 1.25)

    def test_lock_samples_are_aggregated_and_discard_unrecognized_table_names(self):
        rows = 'mall_order\tseckill_order\tprimary\t4\nmall_coupon\tcustom\tother\t3\nmall_coupon\tarchived\tother\t2'
        expected = {'mall_order:seckill_order:primary': 4, 'mall_coupon:other:other': 5}
        self.assertEqual(expected, profile.lock_wait_snapshot(lambda _: rows))
        self.assertEqual({}, profile.lock_wait_snapshot(lambda _: ''))
        with self.assertRaises(ValueError):
            profile.lock_wait_snapshot(lambda _: rows.replace('mall_order', 'other'))

    def test_page_confirmation_requires_ledger_and_list_reads_on_the_same_buyers(self):
        def arm(size, inline):
            return dict(launched=size, paid=size, embedded=inline, posting_ms={'count': size} if size else None)
        for mode in PAGE_RUNS:
            self.assertEqual(100, capture_percent(mode))
            self.assertEqual(probe_plan('warmed'), probe_plan(mode))
            self.assertEqual(gateway_flags('gateway-combined'), gateway_flags(mode))
            expected = 10 if mode == 'page-pair' else 20
            page = dict(open_list=20, open_detail=20, bind_list=20, charge_list=20, charge_detail=20, payment_lookup=13)
            row = dict(planned=20, launched=20, paid=20, requests=page,
                       page_groups=dict(separate=arm(20 - expected, 0), combined=arm(expected, 7)))
            verify_page_observations(row, mode)
            with self.assertRaises(RuntimeError):
                verify_page_observations(dict(row, requests=page | {'payment_lookup': 12}), mode)
            with self.assertRaises(RuntimeError):
                verify_page_observations(dict(row, requests=page | {'bind_list': 19}), mode)
            with self.assertRaises(RuntimeError):
                verify_page_observations(dict(row, paid=19), mode)

    def test_service_ports_cannot_overlap_each_other_or_client_connections(self):
        checked = []
        check_lab_ports(LAB_PORTS, (32768, 60999), checked.append)
        self.assertEqual(list(LAB_PORTS), checked)
        for invalid in ((1011,), (23180, 23180), (33184,), (32768,), (60999,)):
            with self.assertRaises(RuntimeError):
                check_lab_ports(invalid, (32768, 60999), checked.append)
        self.assertEqual(list(LAB_PORTS), checked)
        def occupied(port):
            raise OSError('busy')
        with self.assertRaisesRegex(RuntimeError, 'unavailable on loopback port 23184'):
            check_lab_ports((23184,), (32768, 60999), occupied)

    def test_priority_run_uses_an_independent_loopback_port_set_for_every_listener(self):
        first = listener_ports(False)
        second = listener_ports(True)
        self.assertEqual((23180, 24180), (first[0]['gateway'], second[0]['gateway']))
        def ports(layout):
            services, peer, mysql, redis, brokers = layout
            return (*services.values(), peer, mysql, redis, *brokers)
        self.assertFalse(set(ports(first)).intersection(ports(second)))
        all_ports = ports(first) + ports(second)
        checked = []
        check_lab_ports(all_ports, (32768, 60999), checked.append)
        self.assertEqual(list(all_ports), checked)

    def test_reject_duplicate_offset_wrong_buyer_and_partition_skew(self):
        receipts = [(i, i + 100, i + 900, (i + 3) % 8, 0, '1:1:1') for i in range(8)]
        def valid(rows):
            return match_receipts([tuple(map(str, row)) for row in rows], rows, 8, 0, 8)
        self.assertTrue(valid(receipts))
        self.assertFalse(valid(receipts[:-1] + [receipts[0]]))
        self.assertFalse(valid(receipts[:-1] + [(7, 107, 907, 3, 0, '1:1:1')]))
        self.assertFalse(valid(receipts[:-1] + [(8, 107, 907, 2, 0, '1:1:1')]))

    def test_replication_and_peer_ownership(self):
        env = broker_settings('bench', 2, 'cluster')
        self.assertEqual('3', env['KAFKA_DEFAULT_REPLICATION_FACTOR'])
        self.assertEqual('2', env['KAFKA_MIN_INSYNC_REPLICAS'])
        for service in ('seckill', 'order'):
            self.assertIn('--mall.seckill.kafka-durable.activity-partitions=8', flags(service, 8))
            self.assertIn('--spring.kafka.producer.acks=all', flags(service, 8))
        self.assertIn('--mall.coupon.issue.bucket-count=8', flags('coupon', 8))

    def test_cpu_excludes_idle_and_io_wait(self):
        self.assertEqual({'cpu': 30.0}, busy_pct({'cpu': [0] * 8}, {'cpu': [20, 0, 10, 50, 20, 0, 0, 0]}))
        self.assertIsNone(value('lag NaN', 'lag'))

    def test_metrics_match_names_and_tags(self):
        data = 'lag_other 99\nlag{group="old"} 44\nlag{group="new"} 2.0\n'
        self.assertEqual(2, value(data, 'lag', 'group="new"'))
        self.assertIsNone(value(data, 'lag', 'group="absent"'))

    def test_recovery_only_reads_known_payments_and_does_not_upgrade_outcomes(self):
        first = ('1', '11', '21', '0', '1', '1:1:1')
        late = ('2', '12', '22', '0', '2', '1:2:1')
        attempt = [2, '12', '22']
        row = dict(kind='probe', paid=1, status='incomplete')
        self.assertEqual([attempt], recovery_identities(row, [first, late], [first], [attempt, [3, '13', '23']]))
        self.assertEqual([], recovery_identities(row, [first], [first], []))
        self.assertEqual([[1, '11', '21']], recovery_identities(dict(row, kind='single'), [first], [first], []))
        for unconfirmed in ([], [attempt, attempt], [[2, '13', '22']], [[3, '12', '22']], [[2, '12', '23']]):
            with self.assertRaises(RuntimeError):
                recovery_identities(row, [first, late], [first], unconfirmed)
        self.assertEqual(dict(kind='probe', paid=1, status='incomplete'), row)

    def test_capture_receipt_and_final_posting_observation_are_distinct_milestones(self):
        matched = [('1', '11', '21', '0', '1', '1:1:1'), ('2', '12', '22', '0', '2', '1:2:1'),
                   ('3', '13', '23', '0', '3', '1:3:1')]
        receipts = matched[:1]
        attempts = [[2, '12', '22', 'CAPTURED'], [3, '13', '23'], [4, '14', '24']]
        row = dict(kind='probe', paid=1, captured=2, planned=4, first=1,
                   final_counts=dict(charges=3, postings=3, orders=4))
        self.assertTrue(reconcile_postings(row, matched, receipts))
        self.assertEqual(2, row['posted_without_client_confirmation'])
        self.assertEqual(1, row['posted_without_capture_receipt'])
        self.assertEqual(1, row['captured_without_posting_observation'])
        self.assertEqual([[2, '12', '22'], [3, '13', '23']],
                         recovery_identities(row, matched, receipts, attempts))
        for other in ([attempts[0][:3], attempts[1], [*attempts[2], 'CAPTURED']],
                      [attempts[0][:3], attempts[1]], [*attempts, [4, '15', '25']],
                      [*attempts, [5, '11', '26']], [*attempts, [6, '16', '27', 'PAID']]):
            with self.assertRaises(RuntimeError):
                recovery_identities(row, matched, receipts, other)

    def test_late_posting_does_not_raise_client_tps_or_pass_a_failed_stage(self):
        row = dict(paid=1, captured=1, first=1, planned=2, kind='probe', status='incomplete',
                   final_counts=dict(charges=2, postings=2, orders=2))
        first = ('1', '11', '21', '0', '1', '1:1:1')
        other = ('2', '12', '22', '0', '2', '1:2:1')
        self.assertTrue(reconcile_postings(row, [first, other], [first]))
        self.assertEqual(1, row['posted_without_client_confirmation'])
        self.assertEqual(1, row['paid'])
        self.assertFalse(eligible(row))
        self.assertFalse(reconcile_postings(row, [first, other], [other, first]))
        self.assertFalse(reconcile_postings(row, [first, first], [first]))
        self.assertFalse(reconcile_postings(row, [first], [first]))
        row['final_counts']['charges'] = 3
        self.assertFalse(reconcile_postings(row, [first, other], [first]))

    def test_summary_separates_client_completion_from_final_posting_and_requires_expiry(self):
        row = dict(kind='probe', status='completed', paid=199, planned=200, launched=200, late=0, dropped=0,
                   rate=10, lag_peak=3, verified_payments=200, posted_without_client_confirmation=1,
                   steady=dict(eligible=True, effective_inflight=11.5), template_closed=True,
                   audit_passed=True, missed_lag_samples=0, expiry_confirmed=True)
        self.assertFalse(stage_summary(row)['accepted'])
        self.assertEqual(199, stage_summary(row)['paid'])
        self.assertEqual(200, stage_summary(row)['posted'])
        row.update(paid=200, posted_without_client_confirmation=0, expiry_confirmed=False)
        self.assertFalse(stage_summary(row)['accepted'])
        row['expiry_confirmed'] = True
        self.assertTrue(stage_summary(row)['accepted'])
        row.pop('steady')
        self.assertFalse(stage_summary(row)['accepted'])

    def test_smoke_compiler_settings_are_excluded_from_the_capacity_profile(self):
        self.assertEqual([], compilation_flags('capacity'))
        self.assertEqual(['-XX:TieredStopAtLevel=1', '-XX:CICompilerCount=1'], compilation_flags('smoke'))
        with self.assertRaises(RuntimeError):
            compilation_flags('other')

    def test_diagnostics_do_not_replace_the_full_journey_probe(self):
        self.assertEqual(probe_plan('capacity'), probe_plan('profile'))
        self.assertEqual([10, 20, 40, 80], [r for _, r, _ in probe_plan('payment')])
        self.assertTrue(all(r * t <= 1600 for _, r, t in probe_plan('payment')))
        self.assertEqual(compilation_flags('capacity'), compilation_flags('payment'))
        with self.assertRaises(RuntimeError):
            probe_plan('other')

    def test_paired_measurements_require_both_scopes_on_matching_input(self):
        plan = probe_plan('paired')
        self.assertEqual(10, len(plan))
        for i in range(0, len(plan), 2):
            payment, journey = plan[i:i + 2]
            self.assertEqual(('bound', 'probe'), (payment[0], journey[0]))
            self.assertEqual(payment[1:], journey[1:])
            self.assertLessEqual(payment[1] * payment[2], 1600)
        self.assertEqual(compilation_flags('profile'), compilation_flags('paired'))
        accepted = [dict(rate=10, scope='journey'), dict(rate=20, scope='bound-payment')]
        self.assertFalse(qualifying_rates('paired', accepted))
        accepted.append(dict(rate=10, scope='bound-payment'))
        self.assertEqual({10}, qualifying_rates('paired', accepted))
        self.assertEqual({10}, qualifying_rates('profile', accepted))
        self.assertEqual({10, 20}, qualifying_rates('payment', accepted))

    def test_rolled_out_capture_keeps_the_same_bound_and_journey_schedule(self):
        self.assertEqual(0, capture_percent('profile'))
        self.assertEqual(50, capture_percent('split'))
        self.assertEqual(100, capture_percent('warmed'))
        self.assertEqual(probe_plan('paired'), probe_plan('split'))
        self.assertEqual([], compilation_flags('warmed'))
        self.assertEqual([], compilation_flags('split'))
        accepted = [dict(rate=10, scope='journey'), dict(rate=20, scope='bound-payment')]
        self.assertEqual(set(), qualifying_rates('split', accepted))
        accepted.append(dict(rate=10, scope='bound-payment'))
        self.assertEqual({10}, qualifying_rates('split', accepted))

    def test_warmed_tiers_keep_the_original_caps_and_need_both_duration_checks(self):
        plan = probe_plan('warmed')
        self.assertEqual([('conditioning', 5, 20)] * 4, plan[:4])
        self.assertEqual([('probe', 5, 30), ('probe', 10, 30), ('probe', 10, 60)], plan[4:7])
        self.assertTrue(all(rate <= 640 and rate * seconds < 100000 for _, rate, seconds in plan))
        rows = [dict(scope='journey', rate=10, seconds=30), dict(scope='bound-payment', rate=10, seconds=60)]
        self.assertIsNone(repeated_input(rows))
        rows.extend([dict(scope='journey', rate=10, seconds=60), dict(scope='journey', rate=20, seconds=30)])
        self.assertEqual(10, repeated_input(rows))

    def test_paid_trial_requires_server_confirmation_of_the_selected_strategy(self):
        item = dict(launched=50, captured=50, posted=50, attempts=50, pay_ms=dict(count=50))
        row = dict(launched=100, captured=100, paid=100, first=510000000, planned=100, requests=dict(pay=100),
                   capture_groups=dict(guarded=item.copy(), locked=item.copy()),
                   delta=dict(guarded_committed=50, guarded_rechecked=0))
        self.assertTrue(capture_totals_match(row, 50))
        self.assertFalse(capture_totals_match(row, 0))
        row['delta']['guarded_committed'] = 49
        self.assertFalse(capture_totals_match(row, 50))
        row['delta']['guarded_committed'] = 50
        row['delta']['guarded_rechecked'] = 1
        self.assertFalse(capture_totals_match(row, 50))
        row['capture_groups']['guarded']['posted'] -= 1
        row['paid'] -= 1
        self.assertTrue(capture_totals_match(row, 50))
        row['capture_groups']['locked']['attempts'] -= 1
        self.assertFalse(capture_totals_match(row, 50))

    def test_merchant_poll_arms_keep_capture_and_cohort_size_constant(self):
        for mode in ('merchant-reference', 'merchant-merged', 'merchant-signal'):
            self.assertEqual(100, capture_percent(mode))
            self.assertEqual(probe_plan('payment'), probe_plan(mode))
            self.assertEqual(compilation_flags('payment'), compilation_flags(mode))
            self.assertEqual({10}, qualifying_rates(mode, [
                dict(rate=10, scope='bound-payment'), dict(rate=20, scope='journey')]))

    def test_expanded_journey_staircase_keeps_cohorts_disjoint_and_repeats_the_goal(self):
        plan = probe_plan('target')
        end = 0
        for index, (kind, rate, seconds) in enumerate(plan, 2):
            first = first_identity('target', index, rate, seconds)
            self.assertGreater(first - 1, end)
            end = first + rate * seconds - 1
            self.assertLess(end, 600000000)
            self.assertIn(kind, ('conditioning', 'probe'))
        self.assertIn(('probe', 4000, 30), plan)
        self.assertIn(('probe', 4000, 60), plan)
        self.assertEqual(('probe', 8192, 60), plan[-1])
        with self.assertRaises(RuntimeError):
            first_identity('capacity', 1, 4000, 30)
        with self.assertRaises(RuntimeError):
            first_identity('target', 100, 4000, 60)

    def test_target_requires_both_metrics_and_audits_in_both_windows_of_one_input(self):
        def row(seconds):
            count = 4000 * seconds
            return dict(kind='probe', scope='journey', rate=4000, seconds=seconds,
                        status='completed', planned=count, paid=count, verified_payments=count,
                        missed_lag_samples=0, expiry_confirmed=True, audit_passed=True, template_closed=True,
                        steady=dict(eligible=True, paid_tps=4000, effective_inflight=3600))
        self.assertFalse(evaluate_goal([])['attained'])
        self.assertFalse(evaluate_goal([row(30), row(30)])['attained'])
        self.assertTrue(evaluate_goal([row(30), row(60)])['attained'])
        for changes in [dict(scope='bound-payment'), dict(audit_passed=False), dict(expiry_confirmed=False),
                        dict(verified_payments=1), dict(rate=5120), dict(missed_lag_samples=1)]:
            self.assertFalse(evaluate_goal([row(30), row(60) | changes])['attained'])
        for changes in [dict(paid_tps=3999), dict(effective_inflight=3599.99), dict(effective_inflight=None)]:
            repeat = row(60)
            repeat['steady'].update(changes)
            self.assertFalse(evaluate_goal([row(30), repeat])['attained'])

    def test_order_replacement_has_unique_ids_and_health_checked_discovery(self):
        self.assertEqual([('probe', 3, 20)] * 3, probe_plan('replica'))
        self.assertEqual(compilation_flags('smoke'), compilation_flags('replica'))
        self.assertEqual(100, capture_percent('replica'))
        self.assertEqual({'order': 23183}, order_members({'gateway': None, 'order': None}))
        ids = set()
        for name, port in [('order', 23183), ('second', 23184), ('returned', 23184)]:
            args = replica_flags('order', name, port, 8)
            self.assertEqual(['--server.port=' + str(port)], [v for v in args if v.startswith('--server.port=')])
            self.assertIn('--spring.kafka.producer.acks=all', args)
            self.assertIn('--spring.kafka.listener.concurrency=4', args)
            ids.update(v for v in args if v.startswith('--mall.worker-id='))
        self.assertEqual(3, len(ids))
        for service in ('gateway', 'coupon', 'seckill'):
            args = replica_flags(service, service, 33333, 8)
            self.assertIn('--spring.cloud.loadbalancer.configurations=health-check', args)
            self.assertIn('--spring.cloud.loadbalancer.eager-load.clients[0]=mall-order-service', args)
            self.assertIn('--spring.cloud.discovery.client.simple.instances.mall-order-service[1].uri=http://127.0.0.1:23184', args)

    def test_failure_diagnostics_export_only_record_check_status_and_elapsed_time(self):
        tags = '{destination="mall-order-service",operation="kafkaDurableRecordCount",status="503"} '
        payload = ('mall_internal_http_seconds_count' + tags + '2\n'
                   + 'mall_internal_http_seconds_sum' + tags + '1.6\n')
        self.assertEqual({'503': dict(count=2, total_ms=1600)}, record_checks(payload))
        self.assertEqual({}, record_checks(payload.replace('RecordCount', 'Private')))
        self.assertEqual({}, record_checks(payload.replace('mall-order-service', 'other')))

    def test_direct_readiness_must_show_out_of_service_before_shutdown(self):
        for code, body, expected in [(503, b'{"status":"OUT_OF_SERVICE"}', True), (503, b'{"status":"DOWN"}', False),
                                     (503, b'not-json', False), (404, b'{"status":"OUT_OF_SERVICE"}', False)]:
            reply = HTTPError('http://127.0.0.1:23184', code, 'readiness', {}, io.BytesIO(body))
            with patch('urllib.request.urlopen', side_effect=reply):
                self.assertEqual(expected, refusing_traffic(23184))
        with patch('urllib.request.urlopen', side_effect=ConnectionError()):
            self.assertFalse(refusing_traffic(23184))
        with patch('urllib.request.urlopen'):
            self.assertFalse(refusing_traffic(23184))
        self.assertIn(f'--mall.order.readiness-drain-ms={ORDER_DRAIN_MS}', replica_flags('order', 'second', 23184, 8))
        self.assertFalse(any('readiness-drain' in f for f in flags('order', 8)))

    def test_recovery_needs_fresh_postings_on_every_instance_and_ledger_recovery(self):
        def phase(*names):
            replicas = {name: dict(captures=60 // len(names), postings=60 // len(names)) for name in names}
            return dict(kind='probe', scope='journey', rate=3, status='completed', planned=60, paid=60,
                        verified_payments=60, missed_lag_samples=0, expiry_confirmed=True, audit_passed=True,
                        template_closed=True, steady=dict(eligible=True, effective_inflight=2), replicas=replicas)
        rows = [phase('order', 'second'), phase('order'), phase('order', 'returned')]
        watch = dict(consecutive=99, elapsed_ms=30010, shutdown_ms=4200, seen=99, failures={},
                     uninterrupted=True, refusing_at_ms=120)
        self.assertTrue(replica_evidence(rows, watch))
        self.assertFalse(replica_evidence(rows, watch | dict(uninterrupted=False, failures={'http_503_503': 1})))
        self.assertFalse(replica_evidence(rows, watch | dict(failures={'http_503_503': 1})))
        self.assertFalse(replica_evidence(rows, watch | dict(refusing_at_ms=None)))
        self.assertFalse(replica_evidence(rows, watch | dict(refusing_at_ms=3400)))
        self.assertFalse(replica_evidence(rows, watch | dict(shutdown_ms=1400)))
        self.assertFalse(replica_evidence(rows[:2], watch))
        self.assertFalse(replica_evidence(rows, watch | dict(consecutive=4)))
        self.assertFalse(replica_evidence(rows, watch | dict(shutdown_ms=30300)))
        self.assertFalse(replica_evidence(rows, watch | dict(seen=1)))
        rows[2]['replicas']['returned']['postings'] = 0
        rows[2]['replicas']['order']['postings'] = 60
        self.assertFalse(replica_evidence(rows, watch))

    def test_gateway_arms_only_differ_in_token_reuse_and_require_measured_settings(self):
        reference, reuse = 'gateway-reference', 'gateway-reuse'
        self.assertEqual(probe_plan('warmed'), probe_plan(reference))
        self.assertEqual(probe_plan(reference), probe_plan(reuse))
        for mode in (reference, reuse, 'gateway-delivery', 'gateway-combined'):
            self.assertEqual(probe_plan(reference), probe_plan(mode))
            self.assertEqual(100, capture_percent(mode))
            self.assertEqual([], compilation_flags(mode))
            self.assertIn('--mall.gateway.payment-observation.enabled=true', gateway_flags(mode))
        self.assertIn('--mall.gateway.identity-cache.enabled=false', gateway_flags(reference))
        self.assertIn('--mall.gateway.identity-cache.enabled=true', gateway_flags(reuse))
        self.assertEqual([], gateway_flags('warmed'))
        self.assertEqual(gateway_flags(reuse), gateway_flags('gateway-delivery'))
        self.assertEqual(gateway_flags(reuse), gateway_flags('gateway-combined'))
        self.assertEqual(gateway_flags(reuse) + ['--mall.gateway.combined-quota.enabled=true'],
                         gateway_flags('gateway-quota'))
        self.assertEqual(probe_plan(reference), probe_plan('gateway-quota'))
        self.assertEqual(100, capture_percent('gateway-quota'))
        payload = ('mall_gateway_identity_cache_enabled 1.0\n'
                   'mall_gateway_identity_cache_hits_total 11.0\n'
                   'mall_gateway_identity_cache_misses_total 2.0\n')
        quota_payload = (payload
                         + 'mall_gateway_quota_combined_enabled 1.0\n'
                         + 'mall_gateway_quota_combined_checked_total 14.0\n'
                         + 'mall_gateway_quota_combined_reused_total 14.0\n')
        self.assertEqual(dict(identity_hits=11, identity_misses=2), identity_counters(payload, reuse))
        self.assertEqual(dict(identity_hits=11, identity_misses=2, quota_combined_checked=14, quota_combined_reused=14),
                         identity_counters(quota_payload, 'gateway-quota'))
        self.assertEqual({}, identity_counters('mall_gateway_identity_cache_enabled 0.0', reference))
        with self.assertRaises(RuntimeError):
            identity_counters(payload, reference)
        with self.assertRaises(RuntimeError):
            identity_counters('mall_gateway_identity_cache_enabled 1.0', reuse)
        with self.assertRaises(RuntimeError):
            identity_counters(payload, 'gateway-quota')

    def test_gateway_payment_intervals_must_cover_each_success_once(self):
        reference, reuse = 'gateway-reference', 'gateway-reuse'
        values = {phase: 0.01 for phase in profile.PAYMENT_PHASES}
        values['total'] = 0.05
        values['unknown'] = 5.0
        def read(factor):
            return profile.timer_snapshot('\n'.join(
                f'mall_gateway_payment_stage_seconds_{unit}{{phase="{name}",}} {n * factor}'
                for name, seconds in values.items() for unit, n in [('count', 2), ('sum', seconds)]))
        metrics = profile.timer_delta(read(1), read(2))
        self.assertEqual(6, len(metrics))
        row = dict(planned=2, paid=2, kind='probe', timers=dict(gateway=metrics),
                   delta=dict(identity_hits=11, identity_misses=2, quota_combined_checked=2, quota_combined_reused=2))
        verify_gateway_observation(row, reference)
        verify_gateway_observation(row, reuse)
        verify_gateway_observation(row, 'gateway-quota')
        verify_gateway_observation(row, 'target')
        with self.assertRaises(RuntimeError):
            verify_gateway_observation(dict(row, delta=dict(row['delta'], quota_combined_checked=3)), 'target')
        with self.assertRaises(RuntimeError):
            verify_gateway_observation(dict(row, delta=dict(row['delta'], quota_combined_reused=1)), 'gateway-quota')
        with self.assertRaises(RuntimeError):
            verify_gateway_observation(dict(row, delta=dict(identity_hits=0, identity_misses=2)), reuse)
        metrics['mall_gateway_payment_stage:total']['total_ms'] += 1
        with self.assertRaises(RuntimeError):
            verify_gateway_observation(row, reference)
        metrics.pop('mall_gateway_payment_stage:verify')
        with self.assertRaises(RuntimeError):
            verify_gateway_observation(row, reference)
        verify_gateway_observation(dict(row, paid=1), reference)
        verify_gateway_observation(row, 'warmed')

    def test_internal_timings_limit_service_and_operation_labels(self):
        payload = ('mall_internal_http_seconds_count'
                   '{destination="mall-coupon-service",operation="lockCoupon",status="200"} 5')
        self.assertEqual({'mall_internal_http:mall-coupon-service:lockCoupon:200': {'count': 5}},
                         profile.timer_snapshot(payload))
        for raw in (payload.replace('lockCoupon', 'order-ID'), payload.replace('mall-coupon-service', 'test'),
                    payload.replace('200', 'other')):
            self.assertEqual({}, profile.timer_snapshot(raw))

    def test_gateway_timers_keep_only_measured_route_ids(self):
        raw = ('spring_cloud_gateway_requests_seconds_{}' +
               '{routeId="order-confirmed-pay-route",httpStatusCode="200",routeUri="private"} ')
        snap = profile.timer_snapshot(raw.replace('{}', 'count') + '4.0\n' + raw.replace('{}', 'sum') + '0.2')
        self.assertEqual(['spring_cloud_gateway_requests:order-confirmed-pay-route:200'], list(snap))
        self.assertEqual({}, profile.timer_snapshot(raw.replace('{}', 'count').replace(
            'order-confirmed-pay-route', 'other') + '4.0'))

    def test_timer_pairs_do_not_publish_unbounded_uris_or_invent_a_reset_delta(self):
        raw = 'http_server_requests_seconds_{}' + '{uri="/api/orders/{orderId}/pay-confirmed",method="POST",status="200"} '
        data = raw.replace('{}', 'count') + '4.0\n' + raw.replace('{}', 'sum') + '0.2'
        snap = profile.timer_snapshot(data)
        self.assertEqual(1, len(snap))
        self.assertEqual({}, profile.timer_snapshot(data.replace('{orderId}', 'private')))
        new = profile.timer_snapshot(data.replace('4.0', '6.0').replace('0.2', '0.3'))
        self.assertEqual({}, profile.timer_delta(new, snap))
        self.assertEqual({}, profile.timer_delta({}, snap))
        self.assertEqual(50, next(iter(profile.timer_delta(snap, new).values()))['mean_ms'])

    def test_scheduler_and_process_deltas_exclude_missing_threads(self):
        a = {1: ('http', [1, 2]), 2: ('http', [2, 0])}
        b = {1: ('http', [1000001, 2000002]), 3: ('http', [5, 7])}
        self.assertEqual(dict(http=dict(runtime_ms=1, runnable_ms=2)), profile.schedule_delta(a, b))
        self.assertEqual({'db': 0.5}, profile.core_delta((1, {'db': 1, 'old': 1}), (5, {'db': 3, 'old': None})))

    def test_session_reads_are_aggregated_by_known_class_only(self):
        rows = [f'mall_order\tSELECT\t{key}\t7\t7000000\t7\t0' for key in profile.SESSION_READS]
        rows += ['mall_order\tSELECT\tunexpected_session_setting\t1\t3000\t1\t0']
        observed = profile.statement_snapshot(lambda _: '\n'.join(rows))
        for key in profile.SESSION_READS:
            self.assertEqual(7, observed['mall_order:SELECT:' + key][0])
        self.assertEqual(1, observed['mall_order:SELECT:other'][0])
        self.assertNotIn('unexpected_session_setting', str(observed))

    def test_sql_timing_contains_no_statement_literals(self):
        rows = 'mall_coupon\tUPDATE\tcoupon_template\t4\t4000000000\t8\t1000000000\n'
        rows += 'mall_order\tSELECT\tunknown-value\t1\t2000000000\t1\t0'
        stats = profile.statement_snapshot(lambda _: rows)
        self.assertNotIn('unknown-value', str(stats))
        self.assertEqual(1, profile.statement_delta({}, stats)['mall_coupon:UPDATE:coupon_template']['mean_ms'])

    def test_redis_wallet_activity_buckets_allow_one_four_and_eight_lanes_with_single_bucket(self):
        for lanes in (1, 4, 8):
            self.assertEqual(1, activity_buckets('smoke', lanes, True))
        for mode, lanes in (('smoke', 2), ('smoke', 3), ('smoke', 16), ('target', 4), ('capacity', 8)):
            with self.assertRaises(RuntimeError):
                activity_buckets(mode, lanes, True)
        self.assertEqual(8, activity_buckets('target', 8, False))
        with self.assertRaises(RuntimeError):
            activity_buckets('smoke', 4, False)

    def test_four_lane_receipts_and_direct_priority_modes_are_verified(self):
        receipts = [(i, i + 100, i + 900, (5 + i % 4) % 8, i, '1:1:1') for i in range(8)]
        def valid(rows):
            return match_receipts([tuple(map(str, row)) for row in rows], rows, 8, 0, 4)
        self.assertTrue(valid(receipts))
        self.assertFalse(valid(receipts[:-1] + [(7, 107, 907, 5, 7, '1:1:1')]))
        self.assertFalse(valid(receipts[:-1] + [(7, 107, 907, 0, 3, '1:1:1')]))
        self.assertEqual({}, priority_counters('mall_gateway_payment_priority_mode 0.0', 'off'))
        enforced = '\n'.join([
            'mall_gateway_payment_priority_mode 1.0',
            'mall_gateway_payment_intake_percent 75.0',
            'mall_gateway_adaptive_rejected_total{reason="payment_pressure",route="seckill-buy"} 3',
            'mall_gateway_adaptive_would_reject_total{scope="payment_pressure",route="seckill-buy"} 0',
            'mall_gateway_adaptive_rejected_total{reason="payment_pressure",route="coupon-claim"} 1',
            'mall_gateway_adaptive_would_reject_total{scope="payment_pressure",route="coupon-claim"} 0',
        ])
        counts = priority_counters(enforced, 'enforce')
        self.assertEqual(3, counts['seckill-buy_priority_shed'])
        self.assertEqual(1, counts['coupon-claim_priority_shed'])
        self.assertEqual(0, counts['seckill-buy_priority_observed'])

    def test_plain_cost_reconciliation_and_is_plain_row_are_scoped_to_cost_experiment(self):
        legacy = Runner.__new__(Runner)
        legacy.data = dict(experiment='component-wallet-p0')
        self.assertFalse(legacy.is_plain_row(dict(template='1', activity='2')))
        with self.assertRaisesRegex(RuntimeError, 'component-wallet-cost'):
            legacy.is_plain_row(dict(cost_case='plain'))
        bare = Runner.__new__(Runner)
        self.assertFalse(bare.is_plain_row(dict(template='1', activity='2')))
        with self.assertRaisesRegex(RuntimeError, 'component-wallet-cost'):
            bare.is_plain_row(dict(cost_case='plain'))
        cost_runner = Runner.__new__(Runner)
        cost_runner.lanes = 4
        cost_runner.data = dict(experiment='component-wallet-cost')
        self.assertTrue(cost_runner.is_plain_row(dict(cost_case='plain')))
        self.assertFalse(cost_runner.is_plain_row(dict(cost_case='held')))
        self.assertFalse(cost_runner.is_plain_row(dict(cost_case='live')))
        with self.assertRaises(RuntimeError):
            cost_runner.is_plain_row(dict(cost_case='unknown'))
        queries = []
        cost_runner.sql = lambda q: (queries.append(q), '')[1]
        cost_runner.verified_payments(dict(activity='13', template='12', cost_case='plain'))
        self.assertIn('o.coupon_id IS NULL', queries[0])
        self.assertIn('o.pay_amount=1.00', queries[0])
        self.assertIn('o.discount_amount=0', queries[0])
        self.assertNotIn('user_coupon', queries[0])
        self.assertNotIn('coupon_settlement', queries[0])

        receipts = [(i, i + 100, '0', (5 + i % 4) % 8, i, '1:1:1') for i in range(4)]
        found = [tuple(map(str, r)) for r in receipts]
        self.assertTrue(match_receipts(found, receipts, 4, 0, 4, plain=True))
        self.assertFalse(match_receipts(found, receipts, 4, 0, 4, plain=False))
        self.assertFalse(match_receipts([(*found[0][:2], '99', *found[0][3:]), *found[1:]], receipts, 4, 0, 4, plain=True))

        empty = settlement_summary('')
        self.assertTrue(settlement_matches(empty, dict(settlements=0, wallet=0), 4, plain=True))
        self.assertFalse(settlement_matches(empty, dict(settlements=1, wallet=0), 4, plain=True))
        self.assertFalse(settlement_matches(empty, dict(settlements=0, wallet=1), 4, plain=True))

        row = dict(kind='probe', paid=1, captured=1, planned=2, first=0,
                   final_counts=dict(charges=2, postings=2, orders=2))
        self.assertTrue(reconcile_postings(row, found[:2], receipts[:1], plain=True))
        self.assertEqual(
            [[1, '101', '0']],
            recovery_identities(row, found[:2], receipts[:1], [[1, '101', '0']], plain=True),
        )
        with self.assertRaisesRegex(RuntimeError, 'placeholder'):
            recovery_identities(row, found[:2], receipts[:1], [[1, '101', '901']], plain=True)
        with self.assertRaises(RuntimeError):
            cost_runner.data['experiment'] = 'component-wallet-p0'
            cost_runner.run_driver(510000000, 1, 1, setup_payload='{}')

    def test_audit_retries_verified_payments_within_deadline_until_async_settlement_finishes(self):
        runner = Runner.__new__(Runner)
        runner.lanes = 4
        runner.redis_issuance = True
        runner.data = dict(experiment='component-event-idle-converge')
        row = dict(planned=2, paid=2, first=0, activity='1', template='2')
        counts = dict(orders=2, charges=2, postings=2, issues=0, wallet=2, settlements=2,
                      records=2, sold=2, stock=2, received=0, quota=2, closed=2,
                      contributions=2, quarantine=0)
        receipts = [(0, 'ord-0', '10', 0, 0, '1:1:1'), (1, 'ord-1', '11', 1, 0, '1:2:1')]
        found = [tuple(map(str, item)) for item in receipts]
        runner.accounting = lambda _: dict(counts)
        calls = [found[:1], found]
        runner.verified_payments = lambda _: calls.pop(0)
        runner.inventory = lambda r, rec: True
        with patch('cloud_checkout.time.sleep'):
            self.assertTrue(runner.audit(row, receipts))
        self.assertEqual(2, row['matched_receipts'])
        self.assertEqual([], calls)
