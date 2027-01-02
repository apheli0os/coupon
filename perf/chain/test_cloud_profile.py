import copy
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import cloud_profile as profile


def _phase_payload(entries):
    lines = []
    for phase, (count, seconds) in entries.items():
        lines.append(f'mall_checkout_phase_seconds_count{{phase="{phase}",}} {count}')
        lines.append(f'mall_checkout_phase_seconds_sum{{phase="{phase}",}} {seconds}')
    return '\n'.join(lines)


def _gateway_timers(count, part_ms=10.0):
    timers = {}
    for phase in profile.PAYMENT_PHASES:
        total_ms = round(count * part_ms, 3)
        timers['mall_gateway_payment_stage:' + phase] = dict(count=count, total_ms=total_ms, mean_ms=part_ms)
    total_ms = round(count * part_ms * len(profile.PAYMENT_PHASES), 3)
    timers['mall_gateway_payment_stage:total'] = dict(
        count=count, total_ms=total_ms, mean_ms=round(part_ms * len(profile.PAYMENT_PHASES), 3)
    )
    timers['spring_cloud_gateway_requests:order-confirmed-pay-route:200'] = dict(
        count=count, total_ms=total_ms, mean_ms=round(total_ms / count, 3)
    )
    return timers


def _order_timers(count, include_bind=True):
    timers = {}
    pay_ms = (0.5, 0.5, 1.5, 0.5, 0.5, 0.5)
    for phase, per_call in zip(profile.PAY_PHASES, pay_ms):
        timers['mall_checkout_phase:' + phase] = dict(count=count, total_ms=round(count * per_call, 3), mean_ms=per_call)
    timers['mall_checkout_phase:pay_total'] = dict(
        count=count, total_ms=round(count * sum(pay_ms), 3), mean_ms=round(sum(pay_ms), 3)
    )
    if include_bind:
        bind_ms = (0.4, 0.3, 0.5, 1.5, 0.8, 0.3, 0.2)
        for phase, per_call in zip(profile.BIND_PHASES, bind_ms):
            timers['mall_checkout_phase:' + phase] = dict(
                count=count, total_ms=round(count * per_call, 3), mean_ms=per_call
            )
        timers['mall_checkout_phase:bind_total'] = dict(
            count=count, total_ms=round(count * sum(bind_ms), 3), mean_ms=round(sum(bind_ms), 3)
        )
        timers['mall_internal_http:mall-coupon-service:lockCoupon:200'] = dict(
            count=count, total_ms=round(count * 1.4, 3), mean_ms=1.4
        )
    return timers


def _probe_row(cost_case, paid=10, include_bind=None):
    if include_bind is None:
        include_bind = cost_case in ('held', 'live')
    requests = dict(buy=paid, result=paid, pay=paid, payment_lookup=paid)
    if cost_case == 'held':
        requests.update(quote=paid, apply=paid)
    elif cost_case == 'live':
        requests.update(claim=paid, quote=paid, apply=paid)
    coupon_timers = {}
    if include_bind:
        coupon_timers['mall_internal_http:mall-order-service:getOrder:200'] = dict(
            count=paid, total_ms=round(paid * 1.2, 3), mean_ms=1.2
        )
    return dict(
        cost_case=cost_case,
        kind='probe',
        status='completed',
        audit_passed=True,
        planned=paid,
        launched=paid,
        paid=paid,
        late=0,
        dropped=0,
        failures={},
        measured_seconds=20.0,
        service_cpu_ms=dict(gateway=100.0, order=200.0, seckill=80.0, coupon=120.0),
        mean_service_cores=dict(gateway=0.005, order=0.01, seckill=0.004, coupon=0.006),
        requests=requests,
        timers=dict(
            gateway=_gateway_timers(paid),
            order=_order_timers(paid, include_bind=include_bind),
            coupon=coupon_timers,
            seckill={},
        ),
        sql_statements={
            'mall_order:UPDATE:seckill_order': dict(count=paid, total_ms=20.0, mean_ms=2.0, examined=paid, lock_ms=1.0),
            'mall_order:COMMIT:other': dict(count=paid, total_ms=10.0, mean_ms=1.0, examined=0, lock_ms=0.0),
            'mall_order:SELECT:session_readonly': dict(count=paid * 2, total_ms=2.0, mean_ms=0.1, examined=0, lock_ms=0.0),
            'mall_coupon:UPDATE:user_coupon': dict(count=paid, total_ms=15.0, mean_ms=1.5, examined=paid, lock_ms=0.5),
        },
    )


class CloudProfileTest(unittest.TestCase):
    def test_checkout_phase_timer_accepts_only_the_fifteen_fixed_phase_names(self):
        self.assertEqual(15, len(profile.CHECKOUT_PHASES))
        valid_entries = {phase: (4, 0.04) for phase in profile.CHECKOUT_PHASES}
        payload = '\n'.join([
            _phase_payload(valid_entries),
            'mall_checkout_phase_seconds_count{phase="pay_dispatch",extra="ignored"} 1',
            'mall_checkout_phase_seconds_sum{phase="pay_dispatch",extra="ignored"} 0.01',
            'mall_checkout_phase_seconds_count{phase="pay_unknown"} 9',
            'mall_checkout_phase_seconds_count{phase="bind_unknown"} 9',
            'mall_checkout_phase_seconds_count{phase="other_step"} 9',
            'mall_checkout_phase_seconds_count{phase="pay_"} 9',
            'mall_checkout_phase_seconds_count{stage="pay_dispatch"} 9',
        ])
        snap = profile.timer_snapshot(payload)
        self.assertEqual({'mall_checkout_phase:' + phase for phase in profile.CHECKOUT_PHASES}, set(snap))
        self.assertEqual(5.0, snap['mall_checkout_phase:pay_dispatch']['count'])
        self.assertAlmostEqual(0.05, snap['mall_checkout_phase:pay_dispatch']['sum'])

    def test_internal_http_snapshot_covers_actual_feign_operations_and_enforces_destination_mapping(self):
        lines = []
        for destination, operations in profile.INTERNAL_HTTP_OPERATIONS.items():
            for operation in operations:
                lines.append(
                    f'mall_internal_http_seconds_count{{destination="{destination}",operation="{operation}",status="200"}} 2'
                )
        lines.extend([
            'mall_internal_http_seconds_count{destination="mall-coupon-service",operation="getOrder",status="200"} 2',
            'mall_internal_http_seconds_count{destination="mall-order-service",operation="lockCoupon",status="200"} 2',
            'mall_internal_http_seconds_count{destination="mall-order-service",operation="unknownOp",status="200"} 2',
            'mall_internal_http_seconds_count{destination="other",operation="getOrder",status="200"} 2',
        ])
        snap = profile.timer_snapshot('\n'.join(lines))
        expected = {
            f'mall_internal_http:{destination}:{operation}:200'
            for destination, operations in profile.INTERNAL_HTTP_OPERATIONS.items()
            for operation in operations
        }
        self.assertEqual(expected, set(snap))

    def test_timer_delta_captures_first_seen_meter_with_non_empty_baseline_and_keeps_empty_before_guard(self):
        baseline = profile.timer_snapshot('jvm_gc_pause_seconds_count 2\njvm_gc_pause_seconds_sum 0.04\n')
        after = profile.timer_snapshot('\n'.join([
            'jvm_gc_pause_seconds_count 2',
            'jvm_gc_pause_seconds_sum 0.04',
            _phase_payload(dict(pay_dispatch=(5, 0.05), pay_total=(5, 0.1))),
            'mall_internal_http_seconds_count{destination="mall-coupon-service",operation="lockCoupon",status="200"} 5',
            'mall_internal_http_seconds_sum{destination="mall-coupon-service",operation="lockCoupon",status="200"} 0.025',
        ]))
        delta = profile.timer_delta(baseline, after)
        self.assertEqual(dict(count=5, total_ms=50.0, mean_ms=10.0), delta['mall_checkout_phase:pay_dispatch'])
        self.assertEqual(dict(count=5, total_ms=100.0, mean_ms=20.0), delta['mall_checkout_phase:pay_total'])
        self.assertEqual(
            dict(count=5, total_ms=25.0, mean_ms=5.0),
            delta['mall_internal_http:mall-coupon-service:lockCoupon:200'],
        )
        self.assertNotIn('jvm_gc_pause', delta)
        self.assertEqual({}, profile.timer_delta({}, after))
        self.assertEqual({}, profile.timer_delta({'mall_checkout_phase:pay_total': {}}, after))
        self.assertEqual({}, profile.timer_delta({'partial': {'count': 0}}, after))
        self.assertEqual({}, profile.timer_delta({'broken': {'count': 1.5, 'sum': 0}}, after))
        smaller = profile.timer_snapshot(_phase_payload(dict(pay_total=(3, 0.05))))
        self.assertEqual({}, profile.timer_delta(after, smaller))

    def test_checkout_cost_evidence_verifies_plain_held_and_live_probes_without_mutating_input(self):
        for case in ('plain', 'held', 'live'):
            row = _probe_row(case, paid=10)
            snapshot = copy.deepcopy(row)
            evidence = profile.checkout_cost_evidence(row)
            self.assertEqual(snapshot, row)
            self.assertEqual(case, evidence['cost_case'])
            self.assertTrue(evidence['clean_probe'])
            self.assertTrue(evidence['complete'])
            self.assertTrue(evidence['phases']['pay']['closed'])
            self.assertTrue(evidence['phases']['pay']['count_matched'])
            self.assertEqual([], evidence['phases']['pay']['missing_phases'])
            self.assertEqual(0.0, evidence['phases']['pay']['gap_ms'])
            self.assertTrue(evidence['phases']['bind']['closed'])
            self.assertTrue(evidence['phases']['bind']['count_matched'])
            self.assertEqual([], evidence['phases']['bind']['missing_phases'])
            self.assertTrue(evidence['phases']['gateway']['closed'])
            self.assertTrue(evidence['phases']['gateway']['count_matched'])
            self.assertEqual([], evidence['phases']['gateway']['missing_phases'])
            self.assertEqual(50.0, evidence['cpu']['total_cpu_ms_per_paid'])
            self.assertEqual(20.0, evidence['cpu']['cpu_ms_per_paid']['order'])
            self.assertEqual('service_cpu_ms / paid; exact JVM CPU ms over measured window', evidence['cpu']['basis'])
            self.assertTrue(evidence['cpu']['exact_window'])
            self.assertEqual(20.0, evidence['cpu']['measured_seconds'])
            self.assertNotIn('existing_payment_timers', evidence)
            self.assertNotIn('samples', evidence['http']['gateway'])
            self.assertNotIn('samples', evidence['http']['internal'])
            self.assertNotIn('samples', evidence['sql'])
            self.assertEqual(4, evidence['sql']['matched_statements'])
            self.assertEqual(50, evidence['sql']['total_ops'])
            self.assertEqual(5.0, evidence['sql']['per_paid'])
            self.assertEqual(20, evidence['sql']['session_reads'])
            self.assertEqual(10, evidence['sql']['commits'])
            self.assertEqual(dict(mall_order=40, mall_coupon=10), evidence['sql']['by_schema'])
            if case == 'plain':
                self.assertEqual(0, evidence['phases']['bind']['expected_count'])
                self.assertIsNone(evidence['phases']['bind']['total'])
                self.assertEqual({}, evidence['phases']['bind']['parts'])
                self.assertEqual(0, evidence['http']['internal']['total_calls'])
                self.assertEqual(4.0, evidence['http']['client']['per_paid'])
            else:
                self.assertEqual(10, evidence['phases']['bind']['expected_count'])
                self.assertEqual(0.0, evidence['phases']['bind']['gap_ms'])
                self.assertEqual(20, evidence['http']['internal']['total_calls'])
                self.assertEqual(2.0, evidence['http']['internal']['per_paid'])
                self.assertEqual(10, evidence['http']['internal']['by_operation']['mall-coupon-service:lockCoupon']['count'])
                self.assertEqual(10, evidence['http']['internal']['by_operation']['mall-order-service:getOrder']['count'])

    def test_checkout_cost_evidence_rejects_missing_segment_count_mismatch_and_closure_gap(self):
        missing_pay_segment = _probe_row('plain', paid=10)
        missing_pay_segment['timers']['order'].pop('mall_checkout_phase:pay_unlock')
        ev = profile.checkout_cost_evidence(missing_pay_segment)
        self.assertEqual(['pay_unlock'], ev['phases']['pay']['missing_phases'])
        self.assertFalse(ev['phases']['pay']['closed'])
        self.assertFalse(ev['phases']['pay']['count_matched'])
        self.assertFalse(ev['complete'])

        missing_bind_segment = _probe_row('held', paid=10)
        missing_bind_segment['timers']['order'].pop('mall_checkout_phase:bind_unlock')
        ev = profile.checkout_cost_evidence(missing_bind_segment)
        self.assertEqual(['bind_unlock'], ev['phases']['bind']['missing_phases'])
        self.assertFalse(ev['phases']['bind']['closed'])
        self.assertFalse(ev['phases']['bind']['count_matched'])
        self.assertFalse(ev['complete'])

        part_count_mismatch = _probe_row('live', paid=10)
        part_count_mismatch['timers']['order']['mall_checkout_phase:pay_publish']['count'] = 9
        ev = profile.checkout_cost_evidence(part_count_mismatch)
        self.assertFalse(ev['phases']['pay']['closed'])
        self.assertFalse(ev['phases']['pay']['count_matched'])
        self.assertFalse(ev['complete'])

        plain_with_bind = _probe_row('plain', paid=10, include_bind=True)
        ev = profile.checkout_cost_evidence(plain_with_bind)
        self.assertFalse(ev['phases']['bind']['closed'])
        self.assertFalse(ev['phases']['bind']['count_matched'])
        self.assertFalse(ev['complete'])

        held_missing_bind = _probe_row('held', paid=10, include_bind=False)
        ev = profile.checkout_cost_evidence(held_missing_bind)
        self.assertEqual(list(profile.BIND_PHASES), ev['phases']['bind']['missing_phases'])
        self.assertFalse(ev['phases']['bind']['closed'])
        self.assertFalse(ev['phases']['bind']['count_matched'])
        self.assertFalse(ev['complete'])

        broken_pay = _probe_row('live', paid=10)
        broken_pay['timers']['order']['mall_checkout_phase:pay_total']['total_ms'] += 0.5
        ev = profile.checkout_cost_evidence(broken_pay)
        self.assertFalse(ev['phases']['pay']['closed'])
        self.assertEqual(-0.5, ev['phases']['pay']['gap_ms'])
        self.assertFalse(ev['complete'])

        broken_gw = _probe_row('plain', paid=10)
        broken_gw['timers']['gateway'].pop('mall_gateway_payment_stage:write')
        ev = profile.checkout_cost_evidence(broken_gw)
        self.assertFalse(ev['phases']['gateway']['closed'])
        self.assertEqual(['write'], ev['phases']['gateway']['missing_phases'])
        self.assertFalse(ev['complete'])

    def test_non_probe_and_failed_rows_skip_full_count_check_and_never_claim_complete(self):
        warmup = _probe_row('live', paid=10)
        warmup['kind'] = 'warmup'
        ev = profile.checkout_cost_evidence(warmup)
        self.assertFalse(ev['clean_probe'])
        self.assertFalse(ev['complete'])
        self.assertIsNone(ev['phases']['pay']['expected_count'])
        self.assertIsNone(ev['phases']['pay']['count_matched'])
        self.assertTrue(ev['phases']['pay']['closed'])
        self.assertEqual(50.0, ev['cpu']['total_cpu_ms_per_paid'])

        failed = _probe_row('held', paid=8)
        failed.update(planned=10, status='incomplete', failures=dict(pay_timeout=2))
        ev = profile.checkout_cost_evidence(failed)
        self.assertFalse(ev['clean_probe'])
        self.assertFalse(ev['complete'])
        self.assertIsNone(ev['phases']['pay']['expected_count'])
        self.assertIsNone(ev['phases']['pay']['count_matched'])
        self.assertIsNone(ev['phases']['bind']['count_matched'])
        self.assertEqual(dict(pay_timeout=2), ev['samples']['failures'])
        self.assertEqual(8, ev['samples']['paid'])
        self.assertEqual(10, ev['samples']['planned'])
        self.assertEqual(8, ev['phases']['pay']['total']['count'])

    def test_cpu_uses_service_cpu_ms_or_measured_seconds_and_missing_fields_stay_none(self):
        cores_measured = _probe_row('plain', paid=10)
        cores_measured.pop('service_cpu_ms')
        ev = profile.checkout_cost_evidence(cores_measured)
        self.assertEqual(50.0, ev['cpu']['total_cpu_ms_per_paid'])
        self.assertTrue(ev['cpu']['exact_window'])
        self.assertIn('measured_seconds', ev['cpu']['basis'])

        raw_only = dict(
            cost_case='plain',
            kind='probe',
            status='completed',
            planned=10,
            paid=10,
            failures={},
            mean_service_cores=dict(order=0.5),
            per_second=dict(total_seconds=18),
        )
        ev = profile.checkout_cost_evidence(raw_only)
        self.assertFalse(ev['complete'])
        self.assertIsNone(ev['cpu']['total_cpu_ms_per_paid'])
        self.assertEqual(dict(order=0.5), ev['cpu']['mean_service_cores'])
        self.assertEqual('raw_only: missing_measured_seconds', ev['cpu']['basis'])
        self.assertIsNone(ev['http']['client'])
        self.assertIsNone(ev['http']['gateway'])
        self.assertIsNone(ev['http']['internal'])
        self.assertIsNone(ev['sql'])
        self.assertFalse(ev['phases']['bind']['closed'])

    def test_kafka_node_scheduler_classifies_truncated_comm_and_preserves_default_mode(self):
        threads = [
            ('101', 'kafka-request-h', 1000000, 100000, 'request'),
            ('102', 'kafka-network-t', 2000000, 200000, 'network'),
            ('103', 'kafka-socket-ac', 1000000, 0, 'network'),
            ('104', 'ReplicaFetcherT', 4000000, 300000, 'replica'),
            ('105', 'ReplicaAlterLog', 1000000, 100000, 'replica'),
            ('106', 'kafka-1-raft-io', 3000000, 200000, 'quorum'),
            ('107', 'quorum-controll', 1000000, 100000, 'quorum'),
            ('108', 'controller-1-ev', 500000, 50000, 'quorum'),
            ('109', 'C2 CompilerThre', 2000000, 0, 'compiler'),
            ('110', 'G1 Conc#0', 1500000, 50000, 'gc'),
            ('111', 'data-plane-kafk', 2000000, 100000, 'other'),
            ('112', 'controller-kafk', 1000000, 0, 'other'),
            ('113', 'kafka-scheduler', 1000000, 0, 'other'),
            ('114', 'kafka-log-clean', 500000, 0, 'other'),
            ('115', 'ExpirationReape', 500000, 0, 'other'),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for tid, comm, _, _, _ in threads:
                self.assertLessEqual(len(comm.encode('ascii')), 15)
                task = root / tid
                task.mkdir()
                (task / 'comm').write_text(comm + '\n', encoding='ascii')
                (task / 'schedstat').write_text('1000000 500000 1\n', encoding='ascii')
            with mock.patch.object(profile, 'Path', return_value=root):
                before = profile.scheduler(42, kafka_node=True)
                default_snap = profile.scheduler(42)
                for tid, _, run_ns, wait_ns, _ in threads:
                    (root / tid / 'schedstat').write_text(f'{1000000 + run_ns} {500000 + wait_ns} 2\n', encoding='ascii')
                after = profile.scheduler(42, kafka_node=True)
        for tid, _, _, _, expected in threads:
            self.assertEqual(expected, before[tid][0])
        self.assertEqual(('broker', 'broker', 'compiler', 'gc'),
                         tuple(default_snap[tid][0] for tid in ('113', '101', '109', '110')))
        self.assertEqual(dict(
            request=dict(runtime_ms=1.0, runnable_ms=0.1),
            network=dict(runtime_ms=3.0, runnable_ms=0.2),
            replica=dict(runtime_ms=5.0, runnable_ms=0.4),
            quorum=dict(runtime_ms=4.5, runnable_ms=0.35),
            compiler=dict(runtime_ms=2.0, runnable_ms=0.0),
            gc=dict(runtime_ms=1.5, runnable_ms=0.05),
            other=dict(runtime_ms=5.0, runnable_ms=0.1),
        ), profile.schedule_delta(before, after))


if __name__ == '__main__':
    unittest.main()
