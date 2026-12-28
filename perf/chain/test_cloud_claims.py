import unittest
from unittest.mock import Mock

import cloud_claims as claims


class ClaimTest(unittest.TestCase):
    def setUp(self):
        self.driver = dict(epoch=100000, samples=[[1, 5000, 5010, '9'], [2, 28900, 28910, '8']], failures={}, stop='')
        self.entries = [[1, 9, 105004, 105040], [2, 8, 128905, 130100]]
        self.row = dict(planned=2, launched=2, seconds=30, audited=True, stop='', failures={})

    def test_scan_activity_is_measured_independently_of_claim_batches(self):
        payload = ('mall_coupon_reconcile_page_seconds_count 3\n'
                   'mall_coupon_reconcile_page_seconds_sum 0.003045\n'
                   'mall_coupon_reconcile_scanned_users_total 559')
        self.assertEqual(dict(reconcile_pages=3, reconcile_users=559, reconcile_read_us=3045),
                         claims.reconcile_scans(payload))
        for invalid in (payload.splitlines()[0], payload.replace('559', '-1'), payload.replace('0.003045', '-1')):
            with self.assertRaises(RuntimeError):
                claims.reconcile_scans(invalid)

    def test_late_receipts_are_classified_per_buyer_without_adding_percentiles(self):
        samples = [[10 + i, i * 500, i * 500 + 20, str(20 + i)] for i in range(5)]
        spans = [(500, 0), (501, 22), (20, 501), (501, 501), (300, 201)]
        entries = [[10 + i, 20 + i, 10000 + i * 500 + a, 10000 + i * 500 + a + b]
                   for i, (a, b) in enumerate(spans)]
        result = claims.confirmation_tail(10, 10000, samples, list(reversed(entries)))
        self.assertEqual(result, dict(admission_only=1, delivery_only=1, both=1, combined=1,
                                      seconds_with_late_arrivals=3, worst_second_count=2))
        self.assertEqual(claims.confirmation_tail(10, 10000, samples, [])['worst_second_count'], 0)
        self.assertTrue(claims.reconcile(1, self.row, self.driver, self.entries))
        self.assertEqual(self.row['confirmation_tail']['delivery_only'], 1)
        self.assertEqual(self.row['within_500ms'], 1)

    def test_timeline_uses_the_buyer_start_for_latency_and_event_time_for_backlog(self):
        self.driver['writes'] = {'pacing': 'tick'}
        self.driver['samples'] = [[1, 998.5, 1050, '9'], [2, 1100, 1120, '8']]
        self.entries = [[2, 8, 101109, 101600], [1, 9, 100999, 102100]]
        self.assertTrue(claims.reconcile(1, self.row, self.driver, self.entries))
        timeline = self.row['timeline']
        self.assertEqual([1, 1, 0], [s['sent'] for s in timeline])
        self.assertEqual([1, 1, 0], [s['registered'] for s in timeline])
        self.assertEqual([0, 1, 1], [s['credited'] for s in timeline])
        self.assertEqual([1, 1, 0], [s['pending_end'] for s in timeline])
        self.assertEqual([1, 0, 0], [s['late'] for s in timeline])
        self.assertEqual([1101.5, 500, None], [s['total_p99'] for s in timeline])
        self.assertEqual(0.5, timeline[0]['admission_p99'])
        self.assertEqual(1101, timeline[0]['delivery_p99'])
        self.assertFalse(any('user' in s or 'id' in s or 'delays' in s for s in timeline))

    def test_window_and_confirmation_differ(self):
        self.assertTrue(claims.reconcile(1, self.row, self.driver, self.entries))
        self.assertEqual(self.row['window_accepts'], 2)
        self.assertEqual(self.row['window_deliveries'], 1)
        self.assertEqual(self.row['send_to_confirm_ms']['p99'], 1200)
        self.assertEqual(self.row['register_to_confirm_ms']['p99'], 1195)
        self.assertEqual(self.row['tail_ms'], 100)
        self.assertFalse(claims.qualified(self.row))

    def test_issued_without_reply_cannot_qualify(self):
        self.driver['samples'][1][3] = None
        self.driver.update(failures={'timeout': 1}, stop='request_failed')
        self.assertTrue(claims.reconcile(1, self.row, self.driver, self.entries))
        self.assertEqual(self.row['unacknowledged'], 1)
        self.assertNotIn('accepted_tps', self.row)
        self.assertFalse(claims.qualified(self.row))

    def test_mismatched_identity_fails(self):
        for invalid in (self.entries[:1], self.entries * 2, [self.entries[0], [2, 4, 2, 3]],
                        [self.entries[0], [2, 8, 128910, 128905]]):
            self.assertFalse(claims.reconcile(1, self.row, self.driver, invalid))

    def test_quota_and_owner_check(self):
        good = [[0, 2, 1, 1], [1, 1, 1, 1]]
        self.assertTrue(claims.buckets_match(2, 3, self.entries, good))
        self.assertFalse(claims.buckets_match(2, 2, self.entries, good))
        self.assertFalse(claims.buckets_match(2, 3, self.entries, [[0, 2, 2, 2], [1, 1, 0, 0]]))

    def test_bucket_control_checks_its_own_read_path_and_keeps_the_confirmation_proof(self):
        timers = {'mall_coupon_issue_wait:' + phase: dict(count=2, mean_ms=2)
                  for phase in ('admission_locked', 'confirmation_locked')}
        delta = dict(ledger_summaries=0, ledger_bucket_reads=5, hits_batch_quota_read=5, admission_count=5,
                     admission_sum=50, ledger_confirmations=4, hits_optimistic_confirm=50)
        claims.verify_lock_work(dict(delta=delta, timers=timers), 'both', 2)
        for field in ('ledger_bucket_reads', 'hits_batch_quota_read', 'ledger_confirmations', 'hits_optimistic_confirm'):
            with self.assertRaises(RuntimeError):
                claims.verify_lock_work(dict(delta={**delta, field: 0}, timers=timers), 'both', 2)
        with self.assertRaises(RuntimeError):
            claims.verify_lock_work(dict(delta=delta, timers=timers), 'both', 1)

    def test_redis_and_sql_totals_are_both_required(self):
        runner = object.__new__(claims.ClaimRunner)
        runner.lanes = 1
        runner.data = dict(buckets=1)
        runner.redis = 'isolated'
        sql = ['1 9 105004 105040\n2 8 128905 128999', '2 2 2 2', '']
        with unittest.mock.patch.object(claims.lab, 'execute', side_effect=['0\n2\n0', '0\n2\n1']):
            runner.sql = Mock(side_effect=sql * 2)
            self.assertTrue(runner.audit_claims(self.row, 1, self.driver, 100))
            self.assertTrue(claims.qualified(self.row))
            self.assertFalse(runner.audit_claims(self.row, 1, self.driver, 100))

    def test_repeat_descends_after_missing_the_latency_budget(self):
        seen = []

        def run(kind, rate, seconds):
            seen.append((kind, rate, seconds))
            return rate <= (50 if kind == 'probe' else 25)

        self.assertEqual(25, claims.confirm_capacity(run, lambda _: None))
        self.assertEqual([('probe', 100, 30), ('repeat', 50, 60), ('repeat', 25, 60)], seen[-3:])
        self.assertIsNone(claims.confirm_capacity(lambda *_: False, lambda _: None))

    def test_issuance_consumer_assignment_ignores_other_groups(self):
        group = 'coupon-issue-v2-group'
        report = 'kafka_consumer_coordinator_assigned_partitions{client_id="consumer-%s-%s"} %s'
        payload = '\n'.join(report % record for record in [(group, 1, 4), (group, 2, 4), ('other', 3, 8)])
        self.assertEqual([4, 4], claims.lab.assignments(payload, group))
        self.assertEqual([8], claims.lab.assignments(report % (group, 7, 8), group))

    def test_single_switch_and_runtime_metrics(self):
        flags = claims.read_flags(1, True)
        self.assertEqual({'batch_quota_read': 1, 'optimistic_confirm': 0}, flags)
        self.assertEqual({'batch_quota_read': 0, 'optimistic_confirm': 1}, claims.read_flags(8, True))
        report = ('mall_coupon_issue_batch_quota_read 1\nmall_coupon_issue_optimistic_confirm 0\n'
                  'mall_checkout_optimization_hits_total{path="batch_quota_read"} 17\n'
                  'mall_checkout_optimization_hits_total{path="optimistic_confirm"} 0')
        self.assertEqual(17, claims.read_counters(report, flags)['hits_batch_quota_read'])
        with self.assertRaises(RuntimeError):
            claims.read_counters(report, claims.read_flags(1, False))
        with self.assertRaises(RuntimeError):
            claims.read_counters(report.split('mall_checkout')[0], flags)

    def test_control_does_not_enable_a_second_factor(self):
        claims.validate_arm(2, False, 0, False)
        claims.validate_arm(2, False, 24, True)
        for invalid in [(2, True, 24, True), (1, False, 24, True), (2, False, 24, False), (2, False, 0, True)]:
            with self.assertRaises(RuntimeError):
                claims.validate_arm(*invalid)

    def test_linger_requires_both_runtime_setting_and_counter(self):
        report = ('mall_coupon_issue_batch_linger_ms 24\n'
                  'mall_coupon_issue_wait_seconds_count{phase="admission_linger"} 17\n'
                  'mall_coupon_issue_wait_seconds_count{phase="admission_gate"} 50')
        self.assertEqual(17, claims.linger_observation(report, 24))
        for payload in (report.replace(' 24', ' 0'), report.replace('admission_linger', 'other'), report.replace('17', '17.2')):
            with self.assertRaises(RuntimeError):
                claims.linger_observation(payload, 24)

    def test_one_thousand_requires_both_complete_windows(self):
        steps = []

        def drive(kind, rate, seconds):
            steps.append((kind, rate, seconds))
            return rate <= 1000

        self.assertEqual(1000, claims.confirm_capacity(drive, lambda _: None))
        self.assertIn(('probe', 1000, 30), steps)
        self.assertEqual(('repeat', 1000, 60), steps[-1])

    def test_wake_reasons_account_for_all_waits(self):
        counters = dict(linger_target=7, linger_deadline=8, linger_interrupted=1, admission_linger=16)
        claims.verify_wakes(counters)
        for bad in (dict(linger_target=None), dict(linger_deadline=-1), dict(admission_linger=15)):
            with self.assertRaises(RuntimeError):
                claims.verify_wakes(counters | bad)

    def test_native_fetch_experiment_reverses_order_without_changing_workers_or_ingress(self):
        for order, values in [('control-first', [0, 75]), ('candidate-first', [75, 0])]:
            self.assertEqual(values, [claims.fetch_wait(order, 2, False, 0, second) for second in (False, True)])
        self.assertEqual(0, claims.fetch_wait(None, 2, False, 0, False))
        for workers, reads, linger in [(1, False, 0), (2, True, 0), (2, False, 24)]:
            with self.assertRaises(RuntimeError):
                claims.fetch_wait('candidate-first', workers, reads, linger, False)

    def test_saturation_evidence_rejects_stale_or_incomplete_gauges(self):
        values = dict(limit=79, inflight=79, maximum=128, window_ms=880, successes=811,
                      failures=0, moderate=0, slow=0, mean_ms=26.3, completed_peak=76)
        payload = '\n'.join('mall_gateway_adaptive_last_saturation{route="coupon-claim",field="%s"} %s' % kv
                            for kv in values.items())
        self.assertEqual(values, claims.last_saturation(payload, 1))
        self.assertIsNone(claims.last_saturation(payload, 0))
        for bad in (payload.replace('inflight', 'missing'), payload.replace('limit"} 79', 'limit"} 80'),
                    payload.replace('coupon-claim', 'seckill-buy')):
            with self.assertRaises(RuntimeError):
                claims.last_saturation(bad, 1)

    def test_backlog_is_sampled_at_first_client_error_and_excludes_already_confirmed(self):
        self.assertIsNone(claims.pressure_at_error(self.entries, 100000, None))
        failure = dict(reason='http_429_429', observed_ms=5010)
        evidence = claims.pressure_at_error(self.entries, 100000, failure)
        self.assertEqual(1, evidence['registered_pending'])
        self.assertEqual(6, evidence['oldest_pending_ms'])
        self.assertEqual(0, claims.pressure_at_error(self.entries, 100000, dict(observed_ms=5040))['registered_pending'])

    def test_gateway_experiment_preserves_fetch_settings_and_reconciles_slots(self):
        args = Mock(gateway_pair=75, fetch_order=None, buckets=1, workers=2, reads=False, linger_ms=0)
        self.assertEqual((75, 0), claims.compare_options(args, False))
        self.assertEqual((75, 48), claims.compare_options(args, True))
        args.reads = True
        with self.assertRaises(RuntimeError):
            claims.compare_options(args, True)
        counts = dict(entered=5, expired=1, admitted=2, cancelled=1, overflow=1, skipped=0, unhealthy=1)
        lines = ['mall_gateway_claim_wait_budget_ms 48'] + [
            f'mall_gateway_claim_wait_events_total{{outcome="{key}"}} {v}' for key, v in counts.items()]
        delta = claims.claim_wait_counters('\n'.join(lines), 48)
        claims.verify_permits(delta, 48)
        with self.assertRaises(RuntimeError):
            claims.verify_permits(delta, 0)
        delta['permit_admitted'] += 1
        with self.assertRaises(RuntimeError):
            claims.verify_permits(delta, 48)

    def test_hosted_gateway_comparison_orders_and_excludes_other_arms(self):
        args = Mock(limit_order=None, buckets=1, workers=2, reads=False, linger_ms=0, gateway_pair=None, fetch_order=None)
        self.assertEqual('standard', claims.gateway_arm(args, False))
        for order, arms in [('limited-first', ['limited', 'unlimited']), ('unlimited-first', ['unlimited', 'limited'])]:
            args.limit_order = order
            self.assertEqual(arms, [claims.gateway_arm(args, second) for second in (False, True)])
        for field, value in [('workers', 1), ('buckets', 8), ('reads', True), ('linger_ms', 24),
                             ('gateway_pair', 0), ('fetch_order', 'control-first')]:
            with self.subTest(field=field), unittest.mock.patch.object(args, field, value):
                with self.assertRaises(RuntimeError):
                    claims.gateway_arm(args, False)

    def test_test_routes_remove_only_the_claim_quota_and_fail_closed_on_drift(self):
        source = (claims.lab.ROOT / 'mall-gateway/src/main/resources/application.yml').read_text(encoding='utf8')
        original = source.split('      routes:\n', 1)[1].split('      default-filters:\n', 1)[0]
        rendered = claims.isolated_routes(source).split('      routes:\n', 1)[1]
        prefix, rest = original.split('        - id: coupon-claim-route\n')
        claim, suffix = rest.split('        - id: coupon-route\n')
        self.assertEqual(prefix, rendered.split('        - id: coupon-claim-route\n')[0])
        self.assertEqual(suffix, rendered.split('        - id: coupon-route\n')[1])
        other = rendered.split('        - id: coupon-claim-route\n')[1].split('        - id: coupon-route\n')[0]
        self.assertNotIn('RequestRateLimiter', other)
        self.assertEqual(claim[claim.index('            - name: LatencyAdmission'):],
                         other[other.index('            - name: LatencyAdmission'):])
        self.assertIn('name: couponClaimCb', other)
        with self.assertRaises(RuntimeError):
            claims.isolated_routes(source.replace('name: couponClaimCb', 'name: unexpected'))

    def test_unlimited_arm_requires_no_quota_headers_rejections_or_waits(self):
        row = dict(accepted=3, quota_headers=0, delta={'gateway_rejected': 0, 'permit_entered': 0})
        claims.verify_limits(row, 'unlimited')
        claims.verify_limits(dict(row, quota_headers=3), 'limited')
        for change in [dict(quota_headers=1), dict(delta=dict(row['delta'], gateway_rejected=1)),
                       dict(delta=dict(row['delta'], permit_entered=1))]:
            with self.assertRaises(RuntimeError):
                claims.verify_limits(row | change, 'unlimited')
        with self.assertRaises(RuntimeError):
            claims.verify_limits(row, 'limited')

    def test_intermediate_rates_still_need_two_durations_and_stop_after_failure(self):
        samples = []
        def stage(kind, rate, duration):
            samples.append((kind, rate, duration))
            return rate < 1200
        self.assertEqual(1100, claims.confirm_capacity(stage, lambda _: None, claims.LIMIT_RATES))
        self.assertEqual([('probe', 1100, 30), ('probe', 1200, 30), ('repeat', 1100, 60)], samples[-3:])

    def test_concurrency_arms_keep_the_same_topology_and_exclude_other_options(self):
        args = Mock(buckets=1, workers=2, reads=False, linger_ms=0, fetch_order=None, gateway_pair=None, limit_order=None)
        for slots in claims.SLOT_LEVELS:
            args.slots = slots
            self.assertEqual('unlimited', claims.slot_arm(args))
        self.assertGreater(claims.WIDE_CLIENT, max(claims.SLOT_LEVELS))
        self.assertLess(max(claims.SLOT_RATES) * 60, claims.SLOT_STRIDE)
        self.assertEqual(3000, max(claims.SLOT_RATES))
        for field, value in [('slots', 1025), ('workers', 1), ('reads', True), ('buckets', 8),
                             ('gateway_pair', 75), ('limit_order', 'unlimited-first'), ('fetch_order', 'control-first')]:
            with unittest.mock.patch.object(args, field, value), self.assertRaises(RuntimeError):
                claims.slot_arm(args)

    def test_both_guard_values_and_thread_ceiling_must_match(self):
        payload = ('mall_coupon_claim_local_concurrency 512\nmall_coupon_issue_admission_capacity 512\n'
                   'mall_coupon_issue_admission_active 8\nmall_coupon_issue_admission_peak 290\n'
                   'tomcat_threads_config_max_threads{name="http-nio"} 1536')
        self.assertEqual(290, claims.admission_snapshot(payload, 512)['peak'])
        for bad in [payload.replace('capacity 512', 'capacity 128'), payload.replace('1536', '200'),
                    payload.replace('peak 290', 'peak 513'), payload.replace('concurrency 512', 'concurrency 1024')]:
            with self.assertRaises(RuntimeError):
                claims.admission_snapshot(bad, 512)

    def test_registration_backlog_excludes_confirmations_at_same_timestamp(self):
        self.assertEqual(0, claims.registration_pressure([]))
        self.assertEqual(2, claims.registration_pressure([(1, 5, 20, 60), (2, 6, 30, 60), (3, 7, 60, 120),
                                                          (4, 8, 40, 40)]))

    def test_slot_staircase_stops_at_first_failure_with_repetition_below_it(self):
        seen = []
        def stage(kind, rate, seconds):
            seen.append((kind, rate, seconds))
            return rate < 1600
        self.assertEqual(1200, claims.confirm_capacity(stage, lambda _: None, claims.SLOT_RATES))
        self.assertEqual([('probe', 1200, 30), ('probe', 1600, 30), ('repeat', 1200, 60)], seen[-3:])

    def test_transaction_experiment_uses_measured_work_and_rejects_crossed_paths(self):
        self.assertEqual(dict(batch_quota_read=0, optimistic_confirm=0), claims.lock_flags('prepared', 'reference'))
        self.assertEqual(dict(batch_quota_read=1, optimistic_confirm=0), claims.lock_flags('prepared', 'quota'))
        self.assertEqual(dict(batch_quota_read=1, optimistic_confirm=1), claims.lock_flags('prepared', 'both'))
        with self.assertRaises(RuntimeError):
            claims.lock_flags('mapper', 'quota')
        counters = dict(admission_sum=200, admission_count=25, ledger_summaries=20, hits_batch_quota_read=20,
                        ledger_confirmations=30, hits_optimistic_confirm=200)
        timers = {'mall_coupon_issue_wait:' + key: dict(count=25, mean_ms=1.5)
                  for key in ('admission_locked', 'confirmation_locked')}
        row = dict(delta=counters, timers=timers)
        claims.verify_lock_work(row, 'both')
        with self.assertRaises(RuntimeError):
            claims.verify_lock_work(dict(row, timers={}), 'both')
        for option in ('ledger_summaries', 'hits_batch_quota_read', 'ledger_confirmations', 'hits_optimistic_confirm'):
            with self.assertRaises(RuntimeError):
                claims.verify_lock_work(dict(row, delta=dict(counters, **{option: 0})), 'both')
        with self.assertRaises(RuntimeError):
            claims.verify_lock_work(row, 'quota')
        counters.update(ledger_confirmations=0, hits_optimistic_confirm=0)
        claims.verify_lock_work(row, 'quota')
        with self.assertRaises(RuntimeError):
            claims.verify_lock_work(row, 'reference')
        counters.update(ledger_summaries=0, hits_batch_quota_read=0)
        claims.verify_lock_work(row, 'reference')

    def test_ledger_pair_observes_both_read_and_write_gauges_with_wallet_held_constant(self):
        report = ('mall_coupon_issue_ledger_prepared 1.0\nmall_coupon_issue_ledger_lookups_total 101\n'
                  'mall_coupon_issue_ledger_inserts_total 50')
        self.assertEqual(dict(ledger_lookups=101, ledger_inserts=50), claims.ledger_measurements(report, 'prepared'))
        self.assertEqual({}, claims.ledger_measurements('', 'mapper'))
        for data, arm in [(report, 'mapper'), ('', 'prepared'), (report.replace('1.0', '0'), 'prepared')]:
            with self.assertRaises(RuntimeError):
                claims.ledger_measurements(data, arm)
        for mode in ('mapper', 'prepared'):
            claims.validate_pair(64, None, 'prepared', mode)
            for bad in ((64, None, None), (32, None, 'prepared'), (64, 'async', 'prepared'), (64, None, 'mapper')):
                with self.assertRaises(RuntimeError):
                    claims.validate_pair(*bad, mode)

    def test_wallet_pair_keeps_other_factors_constant_and_proves_actual_writes(self):
        for mode in ('mapper', 'prepared'):
            claims.validate_pair(64, None, mode)
            for values in ((64, 'sync', mode), (32, None, mode), (None, None, mode), (64, None, 'unknown')):
                with self.assertRaises(RuntimeError):
                    claims.validate_pair(*values)
        report = 'mall_coupon_issue_wallet_prepared 1.0\nmall_coupon_issue_wallet_bound_total 3000'
        self.assertIsNone(claims.verify_wallet_arm('', False))
        self.assertEqual(3000, claims.verify_wallet_arm(report, True))
        for text, enabled in [(report, False), ('', True), (report.splitlines()[0], True), (report.replace('1.0', '0'), True)]:
            with self.assertRaises(RuntimeError):
                claims.verify_wallet_arm(text, enabled)

    def test_worker_samples_cover_the_steady_window_or_actual_time_before_a_stop(self):
        driver = dict(epoch=10000, stop='', samples=[])
        self.assertEqual((15000, 39000), claims.sample_span(driver, 30))
        driver.update(stop='inflight', samples=[(1, 2, 5134.7, '11'), (2, 5, 5100, '12')])
        self.assertEqual((10000, 15135), claims.sample_span(driver, 30))

    def test_window_retry_is_limited_to_audited_tail_misses_with_healthy_service(self):
        edge = dict(planned=30000, launched=29999, accepted=29999, delivered=29999, failures={}, stop='scheduler',
                    rate=1000, peak=55, delay_ms=13, audited=True, within_500ms=29999,
                    stop_at={'reason': 'window_end', 'remaining': 1})
        runner = claims.ClaimRunner.__new__(claims.ClaimRunner)
        runner.data = {'stages': [edge]}
        runner.boundary_rechecks = 0
        runner.stage = Mock(side_effect=[False, True, False, False, False])
        with unittest.mock.patch.object(claims.time, 'sleep') as pause:
            self.assertTrue(runner.measure_direct('probe', 1000, 30))
            self.assertFalse(runner.measure_direct('probe', 1000, 30))
            self.assertFalse(runner.measure_direct('probe', 1000, 30))
            self.assertEqual(2, pause.call_count)
        self.assertEqual(5, runner.stage.call_count)
        self.assertTrue(all(args.args == ('probe', 1000, 30) for args in runner.stage.call_args_list))
        for changes in (dict(peak=1536), dict(stop='inflight'), dict(audited=False), dict(accepted=29998),
                        dict(failures={'timeout': 1}), dict(within_500ms=29000), dict(delay_ms=121),
                        dict(stop_at={'reason': 'late'}), dict(planned=30010, stop_at={'reason': 'window_end', 'remaining': 11})):
            self.assertFalse(claims.window_miss(dict(edge, **changes)))

    def test_late_socket_observation_is_only_retried_for_a_fully_credited_short_tail(self):
        boundary = dict(reason='late_write', remaining=0, past_end=2)
        writes = dict(observed=30000, early=0, past_end=2, end_margin_us=-125, max_delay_us=19376)
        row = dict(planned=30000, launched=30000, accepted=30000, delivered=30000, failures={}, stop='scheduler',
                   rate=1000, peak=464, delay_ms=13, audited=True, within_500ms=29757, scheduled_within_500ms=29757,
                   writes=writes, stop_at=boundary)
        self.assertTrue(claims.window_miss(row))
        self.assertFalse(claims.qualified(row))
        for changes in [dict(early=1), dict(observed=29999), dict(past_end=1), dict(end_margin_us=-10001),
                        dict(end_margin_us=1), dict(max_delay_us=100001)]:
            self.assertFalse(claims.window_miss(dict(row, writes=dict(writes, **changes))))
        for changes in [dict(audited=False), dict(within_500ms=29699), dict(scheduled_within_500ms=29699),
                        dict(accepted=29999), dict(failures={'timeout': 1}), dict(stop_at=dict(boundary, reason='inflight')),
                        dict(stop_at=dict(boundary, past_end=11), writes=dict(writes, past_end=11))]:
            self.assertFalse(claims.window_miss(dict(row, **changes)))
        runner = claims.ClaimRunner.__new__(claims.ClaimRunner)
        runner.boundary_rechecks = 1
        runner.data = dict(stages=[row])
        runner.stage = Mock(return_value=False)
        with unittest.mock.patch.object(claims.time, 'sleep') as pause:
            self.assertFalse(runner.measure_direct('probe', 1000, 30))
            self.assertFalse(runner.measure_direct('probe', 1000, 30))
        self.assertEqual('late_write', row['recheck'])
        self.assertEqual(3, runner.stage.call_count)
        pause.assert_called_once_with(6)

    def test_worker_configuration_and_activity_cannot_be_inferred_from_requested_arm(self):
        report = 'mall_coupon_issue_admission_workers 4.0\nmall_coupon_issue_admission_submitted_total 173'
        self.assertEqual(173, claims.verify_admission_arm(report, True))
        self.assertIsNone(claims.verify_admission_arm('', False))
        for text, enabled in [(report, False), ('', True), (report.splitlines()[0], True), (report.replace('4.0','1'), True)]:
            with self.assertRaises(RuntimeError):
                claims.verify_admission_arm(text, enabled)

    def test_direct_stack_disables_sentinel_and_has_no_reachable_admission_ceiling(self):
        args = Mock(buckets=1, workers=2, reads=False, linger_ms=0, gateway_pair=None, fetch_order=None, limit_order=None, slots=None)
        for batch in claims.DIRECT_BATCHES:
            args.direct_batch = batch
            self.assertEqual('direct', claims.direct_arm(args))
            props = claims.direct_settings(batch)
            self.assertFalse(props['spring.cloud.sentinel.enabled'])
            self.assertFalse(props['spring.cloud.sentinel.filter.enabled'])
            self.assertEqual(batch, props['mall.coupon.issue.batch-size'])
            self.assertGreater(props['mall.sentinel.coupon-claim-max-concurrent'], claims.WIDE_CLIENT)
            self.assertGreater(props['mall.coupon.issue.max-inflight'], claims.WIDE_CLIENT)
        for key, val in [('buckets', 8), ('workers', 1), ('direct_batch', 255), ('slots', 256),
                         ('reads', True), ('linger_ms', 24), ('limit_order', 'limited-first')]:
            with unittest.mock.patch.object(args, key, val), self.assertRaises(RuntimeError):
                claims.direct_arm(args)

    def test_direct_measurement_rejects_quota_headers_or_admission_rejections(self):
        row = dict(accepted=8, quota_headers=0, delta=dict(sentinel_rejected=0, admission_overflow=0))
        claims.verify_limits(row, 'direct')
        with self.assertRaises(RuntimeError):
            claims.verify_limits(dict(row, quota_headers=1), 'direct')
        for key in row['delta']:
            with self.assertRaises(RuntimeError):
                claims.verify_limits(dict(row, delta=row['delta'] | {key: 1}), 'direct')

    def test_direct_run_confirms_before_the_next_step_and_never_promotes_a_failed_stage(self):
        steps = []
        def drive(kind, rate, duration):
            steps.append((kind, rate, duration))
            return (kind, rate) != ('repeat', 1000)
        self.assertEqual(800, claims.direct_capacity(drive, lambda _: None))
        self.assertEqual([('probe', 800, 30), ('repeat', 800, 60), ('probe', 1000, 30), ('repeat', 1000, 60)], steps[-4:])
        self.assertEqual(3000, claims.direct_capacity(lambda *_: True, lambda _: None))
        self.assertIsNone(claims.direct_capacity(lambda *_: False, lambda _: None))
        self.assertEqual(600, claims.direct_capacity(lambda kind, rate, seconds: rate < 800, lambda _: None))
