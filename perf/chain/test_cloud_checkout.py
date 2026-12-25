import unittest

import cloud_profile as profile

from cloud_checkout import capture_percent, capture_totals_match, repeated_input
from cloud_checkout import evaluate_goal, first_identity, order_members, replica_evidence, replica_flags
from cloud_checkout import broker_settings, busy_pct, compilation_flags, eligible, flags, match_receipts, probe_plan, qualifying_rates, reconcile_postings, stage_summary, value


class CloudCheckoutTest(unittest.TestCase):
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
        self.assertEqual({'order': 33183}, order_members({'gateway': None, 'order': None}))
        ids = set()
        for name, port in [('order', 33183), ('second', 33184), ('returned', 33184)]:
            args = replica_flags('order', name, port, 8)
            self.assertEqual(['--server.port=' + str(port)], [v for v in args if v.startswith('--server.port=')])
            self.assertIn('--spring.kafka.producer.acks=all', args)
            self.assertIn('--spring.kafka.listener.concurrency=4', args)
            ids.update(v for v in args if v.startswith('--mall.worker-id='))
        self.assertEqual(3, len(ids))
        for service in ('gateway', 'coupon', 'seckill'):
            args = replica_flags(service, service, 33333, 8)
            self.assertIn('--spring.cloud.loadbalancer.configurations=health-check', args)
            self.assertIn('--spring.cloud.discovery.client.simple.instances.mall-order-service[1].uri=http://127.0.0.1:33184', args)

    def test_recovery_needs_fresh_postings_on_every_instance_and_ledger_recovery(self):
        def phase(*names):
            replicas = {name: dict(captures=60 // len(names), postings=60 // len(names)) for name in names}
            return dict(kind='probe', scope='journey', rate=3, status='completed', planned=60, paid=60,
                        verified_payments=60, missed_lag_samples=0, expiry_confirmed=True, audit_passed=True,
                        template_closed=True, steady=dict(eligible=True, effective_inflight=2), replicas=replicas)
        rows = [phase('order', 'second'), phase('order'), phase('order', 'returned')]
        watch = dict(consecutive=8, elapsed_ms=30010, shutdown_ms=1420, seen=99)
        self.assertTrue(replica_evidence(rows, watch))
        self.assertFalse(replica_evidence(rows[:2], watch))
        self.assertFalse(replica_evidence(rows, watch | dict(consecutive=4)))
        self.assertFalse(replica_evidence(rows, watch | dict(shutdown_ms=30300)))
        self.assertFalse(replica_evidence(rows, watch | dict(seen=1)))
        rows[2]['replicas']['returned']['postings'] = 0
        rows[2]['replicas']['order']['postings'] = 60
        self.assertFalse(replica_evidence(rows, watch))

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

    def test_sql_timing_contains_no_statement_literals(self):
        rows = 'mall_coupon\tUPDATE\tcoupon_template\t4\t4000000000\t8\t1000000000\n'
        rows += 'mall_order\tSELECT\tunknown-value\t1\t2000000000\t1\t0'
        stats = profile.statement_snapshot(lambda _: rows)
        self.assertNotIn('unknown-value', str(stats))
        self.assertEqual(1, profile.statement_delta({}, stats)['mall_coupon:UPDATE:coupon_template']['mean_ms'])
