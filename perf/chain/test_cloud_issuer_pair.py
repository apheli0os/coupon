import unittest
from copy import deepcopy
from unittest.mock import patch

from check_issuer_pair import check_arm, compare, fused_costs
import cloud_issuer_threads as issuer


class IssuerPairTest(unittest.TestCase):
    def setUp(self):
        self.sha = 'a' * 40
        self.data = dict(revision=self.sha, revocation_wait_us=1000,
                         revocation_probe=dict(issued=8, denied=8, denied_replays=8, checked=24, calls=12, reconciled=True),
                         buckets=1, issuer_view=False, issuer_span=0, issuer_target=2250, linger_ms=12, direct_batch=64, servlet_limit=256,
                         issuer_producer_ms=20, issuer_bound_producer_ms=20, issuer_codec='lz4', issuer_logs=dict(codec='lz4'),
                         issuer_initial_mib=384, issuer_heap=dict(InitialHeapSize=384 * 1024**2, MaxHeapSize=384 * 1024**2),
                         issuer_control='none', issuer_redo_mib=512, issuer_redo_bytes=512 * 1024**2,
                         batch_wake_size=8, second_stack=False, phase='finished', variant='fast-2250', workload='claims', limit_arm='direct',
                         guards=dict(enforced=None, concurrency=2147483647), stages=[dict(
                             kind='warmup', inventory=[10, 10, 10, 10], redis=['0', '10', '0'], delivered=10, launched=10,
                             audited=True, planned=10, accepted=10, unacknowledged=0, failures={}, within_500ms=9,
                             client_limit=1536, endpoint_port=23181, admission_before=dict(threads=256),
                             admission_after=dict(threads=256),
                             timeline=[dict(sent=10, registered=10, credited=10, late=1, pending_end=0)])])

    def test_refuses_incomplete_or_unreconciled_first_arms_and_tampered_timelines(self):
        args = self.sha, 2250, 12, '64x256', False
        check_arm(self.data, *args)
        for key, value in [('phase', 'running'), ('variant', 'reference-2250'), ('servlet_limit', 128),
                           ('issuer_bound_producer_ms', 5), ('batch_wake_size', 24), ('second_stack', True), ('issuer_target', 2000)]:
            with self.assertRaises(ValueError):
                check_arm(dict(self.data, **{key: value}), *args)
        for key, value in [('audited', False), ('redis', ['0', '9', '0']), ('endpoint_port', 24181), ('timeline', [])]:
            arm = deepcopy(self.data)
            arm['stages'][0][key] = value
            with self.assertRaises(ValueError):
                check_arm(arm, *args)

    def test_two_buckets_need_evidence_for_both_partitioning_arms(self):
        self.data.update(buckets=2, issuer_view=True, issuer_span=4, partitions=8, issue_workers=2, assignment=[4, 4])
        row = self.data['stages'][0]
        row['delta'] = dict(issuer_routed=10, credit_single_sum=10, credit_mixed_sum=0)
        args = self.sha, 2250, 12, '64x256'
        check_arm(self.data, *args, False, 'blocks', 2)
        self.data.update(issuer_control='blocks', issuer_span=0, variant='reference-2250', second_stack=True)
        row['endpoint_port'] = 24181
        with self.assertRaisesRegex(ValueError, 'routing'):
            check_arm(self.data, *args, True, 'blocks', 2)
        row['delta'].update(issuer_routed=0)
        check_arm(self.data, *args, True, 'blocks', 2)
        with self.assertRaisesRegex(ValueError, 'assignment'):
            check_arm(dict(self.data, assignment=[8]), *args, True, 'blocks', 2)

    def test_session_pair_requires_transaction_and_session_evidence(self):
        args = self.sha, 2250, 12, '64x256'
        row = self.data['stages'][0]
        self.data.update(issuer_local_session=True)
        with self.assertRaisesRegex(ValueError, 'override'):
            check_arm(self.data, *args, False)
        with self.assertRaisesRegex(ValueError, 'session evidence'):
            check_arm(self.data, *args, False, 'session')
        row['sql'] = {'mall_coupon:COMMIT:other': dict(count=3)}
        check_arm(self.data, *args, False, 'session')
        row['sql']['mall_coupon:SELECT:session_readonly'] = dict(count=3)
        with self.assertRaisesRegex(ValueError, 'session evidence'):
            check_arm(self.data, *args, False, 'session')
        row.update(endpoint_port=24181)
        self.data.update(issuer_control='session', second_stack=True, variant='reference-2250')
        with self.assertRaisesRegex(ValueError, 'session arm'):
            check_arm(self.data, *args, True, 'session')
        self.data.update(issuer_local_session=False)
        check_arm(self.data, *args, True, 'session')
        row['sql'].pop('mall_coupon:SELECT:session_readonly')
        with self.assertRaisesRegex(ValueError, 'session evidence'):
            check_arm(self.data, *args, True, 'session')

    def test_first_request_comparison_checks_the_runtime_gauge(self):
        args = self.sha, 2250, 12, '64x256', False
        self.data.update(buckets=2, issuer_view=True, issuer_span=4, partitions=8, issue_workers=2,
                         assignment=[4, 4], issuer_collect_first=True)
        self.data['stages'][0].update(delta=dict(issuer_routed=10, credit_single_sum=10, credit_mixed_sum=0))
        for value in (False, None):
            with self.assertRaisesRegex(ValueError, 'first request'):
                check_arm(dict(self.data, observed_collect_first=value), *args, 'first', 2)
        check_arm(dict(self.data, observed_collect_first=True), *args, 'first', 2)
        with self.assertRaisesRegex(ValueError, 'first request'):
            check_arm(self.data, *args, 'wake', 2)

    def test_combined_reference_must_keep_first_wait_and_issue_session_queries(self):
        args = self.sha, 2250, 12, '64x256', True, 'first-session', 2
        self.data.update(buckets=2, issuer_view=True, issuer_span=4, partitions=8, issue_workers=2,
                         assignment=[4, 4], issuer_collect_first=True, observed_collect_first=True,
                         issuer_local_session=False, issuer_control='first-session', second_stack=True,
                         variant='reference-2250')
        self.data['stages'][0].update(endpoint_port=24181, delta=dict(
            issuer_routed=10, credit_single_sum=10, credit_mixed_sum=0),
            sql={'mall_coupon:COMMIT:other': dict(count=3), 'mall_coupon:SELECT:session_readonly': dict(count=3)})
        check_arm(self.data, *args)
        for change in (dict(issuer_collect_first=False), dict(observed_collect_first=False),
                       dict(issuer_local_session=True)):
            with self.assertRaises(ValueError):
                check_arm(self.data | change, *args)

    def striped_report(self, comparison, reference, target=2250):
        data = deepcopy(self.data)
        wake = 24 if comparison == 'striped-buffer' or comparison == 'striped-wake' and not reference else 8
        port = 24181 if reference else 23181
        data.update(issuer_comparison=comparison, issuer_control=comparison if reference else 'none',
                    second_stack=reference, variant=f'reference-{target}' if reference else f'fast-{target}', issuer_target=target,
                    buckets=2, issuer_view=True, issuer_span=4, partitions=8, issue_workers=2, assignment=[4, 4],
                    issuer_collect_first=True, observed_collect_first=True, issuer_local_session=True,
                    batch_wake_size=wake, observed_batch_wake_size=wake, inflight_limit=1536, pacing='tick',
                    fetch_ms=75, issue_fetch_min_bytes=32768, requested_sql_cache_limit=8192,
                    preflight_mode='combined', snapshot_mode='reuse', ahead_mode='ahead', lock_plan='both',
                    wallet_arm='prepared', ledger_arm='prepared', issuer_logs=dict(codec='lz4', replicas=3, partitions=8,
                        partition_bytes=[100] * 8, bytes_per_replica=800, total_bytes=2400),
                    durability=dict(mysql=['1', '1', '1', 'ON'], redis='AOF everysec', acks='all', min_isr=2, replicas=3),
                    cpus=4, machine='x86_64', java='17', processors_per_service=2, application_compilation_flags=[],
                    cpu_set=dict(client='3', services='0,1,2'), coupon_pool=16, qualified_waits=3, passed=True,
                    confirmed_rate=target, stages=[])
        if comparison == 'striped-buffer':
            data['issuer_buyer_storage'] = 'array' if reference else 'buffer'
        if comparison == 'striped-keepalive':
            limit = 100 if reference else 10000
            data.update(issuer_keep_alive_requests=limit, observed_keep_alive_requests=limit,
                        keep_alive_probe=dict(available=True, port=port, requests=limit))
        rates = issuer.fast_rates(target) if target == 4500 else (target,)
        for kind, rate, seconds in [('warmup', 10, 60), *(('probe', v, 30) for v in rates), ('repeat', target, 60)]:
            n = rate * seconds
            peak = 300 if data.get('issuer_keep_alive_requests') == 10000 else 100
            sockets = n // peak
            row = deepcopy(self.data['stages'][0])
            row.update(endpoint_port=port, qualified=True, stop='', kind=kind, rate=rate, seconds=seconds,
                       planned=n, accepted=n, launched=n, delivered=n, within_500ms=n, scheduled_within_500ms=n,
                       inventory=[n] * 4, redis=['0', str(n), '0'], bucket_counts=[[i, n//2, n//2, n//2] for i in range(2)],
                       timeline=[dict(sent=n, registered=n, credited=n, late=0, pending_end=0)],
                       sql={'mall_coupon:COMMIT:other': dict(count=3)}, http_boundary=dict(count=n),
                       delta=dict(issuer_routed=n, credit_single_sum=n, credit_mixed_sum=0, auth_keys=n,
                                  auth_checks=n, jwt_checks=n, auth_calls=n//5, admission_count=n//10, fresh_views=n//10,
                                  admission_linger=n//10, linger_target=0, linger_deadline=n//10, linger_interrupted=0),
                       writes=dict(pacing='tick', early=0, past_end=0, observed=n, cohort=len(data['stages']),
                           connections=dict(fresh=dict(count=sockets, total_write_us=50*sockets, max_write_us=50, over_100ms=0),
                                            reused=dict(count=n-sockets, total_write_us=5*(n-sockets), max_write_us=5, over_100ms=0)),
                           turnover=dict(sockets=sockets, max_writes_per_socket=peak, missing_socket=0, replies=n,
                                         close_headers=0, fresh_p99_us=50, reused_p99_us=5)))
            if comparison == 'striped-buffer':
                row.update(delay_ms=4, client_cpu_cores=.75)
                row['writes'].update(prepared_buyers=n, preparation_ms=12,
                                     client_diagnostics=self.client_sample(data['issuer_buyer_storage'], seconds))
            data['stages'].append(row)
        return data

    @staticmethod
    def client_sample(storage, seconds):
        phase = dict(elapsed_ms=13, user_us=11000, system_us=1200, main_runtime_ms=12, main_runnable_ms=.1,
                     gc=dict(count=0, major_count=0, total_ms=0, max_ms=0, max_at_ms=None))
        return dict(storage=storage, preparation=phase, window=dict(phase, elapsed_ms=seconds * 1000,
                    gc=dict(count=2, major_count=1, total_ms=3, max_ms=2, max_at_ms=2000)),
                    event_loop=dict(resolution_ms=10, samples=seconds * 95, p99_ms=12, max_ms=14),
                    worst_delay=dict(due_ms=2000, observed_ms=2004, gc_count=1, gc_major_count=1, gc_overlap_ms=2),
                    memory_bytes={name: dict(heap_used=123456, external=234567, rss=1048576) for name in
                                  ('before_prepare', 'after_prepare', 'window_start', 'window_end')})

    def test_striped_arms_require_real_wake_session_durability_and_live_authorization_evidence(self):
        for name in ('striped-wake', 'striped-keepalive', 'striped-buffer'):
            arms = []
            for reference in (False, True):
                data = self.striped_report(name, reference)
                args = self.sha, 2250, 12, '64x256', reference, name, 2
                check_arm(data, *args)
                for change in [dict(issuer_collect_first=False), dict(observed_collect_first=False),
                               dict(issuer_local_session=False), dict(assignment=[8]), dict(partitions=4),
                               dict(batch_wake_size=16), dict(observed_batch_wake_size=16), dict(issuer_span=0),
                               dict(issuer_logs=dict(codec='lz4')), dict(durability=dict(data['durability'], acks='1')),
                               dict(revocation_probe={}), dict(issuer_comparison='first-session')]:
                    with self.subTest(name=name, reference=reference, change=change), self.assertRaises(ValueError):
                        check_arm(data | change, *args)
                for wait, profile, buckets in [(0, '64x256', 2), (12, '64x128', 2), (12, '64x256', 1)]:
                    with self.assertRaises(ValueError):
                        check_arm(data, self.sha, 2250, wait, profile, reference, name, buckets)
                row = data['stages'][-1]
                with patch.dict(row['sql'], {'mall_coupon:SELECT:session_readonly': dict(count=1)}), \
                        self.assertRaisesRegex(ValueError, 'JDBC'):
                    check_arm(data, *args)
                with patch.dict(row['delta'], jwt_checks=1), self.assertRaisesRegex(ValueError, 'revocation'):
                    check_arm(data, *args)
                arms.append(data)
            compare(*arms)

    def test_storage_diagnostic_refuses_mismatched_arms_and_incomplete_or_impossible_measurements(self):
        for reference in (False, True):
            data = self.striped_report('striped-buffer', reference)
            args = self.sha, 2250, 12, '64x256', reference, 'striped-buffer', 2
            wrong = 'buffer' if reference else 'array'
            with self.assertRaisesRegex(ValueError, 'storage'):
                check_arm(dict(data, issuer_buyer_storage=wrong), *args)
            row = data['stages'][-1]
            writes = row['writes']
            evidence = writes['client_diagnostics']
            for obj, changes in [(writes, dict(prepared_buyers=1)), (writes, dict(client_diagnostics=None)),
                                 (evidence, dict(storage=wrong)), (evidence, dict(unexpected='unsafe')),
                                 (evidence['memory_bytes']['window_end'], dict(external=0)),
                                 (evidence['memory_bytes']['before_prepare'], dict(heap_used=True)),
                                 (evidence['preparation'], dict(main_runnable_ms=None)),
                                 (evidence['window'], dict(user_us=-1)), (row, dict(client_cpu_cores=float('nan'))),
                                 (evidence['window']['gc'], dict(max_at_ms=60000)),
                                 (evidence['window']['gc'], dict(major_count=3)),
                                 (evidence['preparation']['gc'], dict(total_ms=1)),
                                 (evidence['event_loop'], dict(samples=0, p99_ms=None, max_ms=None)),
                                 (evidence['event_loop'], dict(p99_ms=15)), (evidence['worst_delay'], dict(gc_count=0)),
                                 (evidence['worst_delay'], dict(gc_overlap_ms=5)), (row, dict(delay_ms=5))]:
                with self.subTest(reference=reference, changes=changes), patch.dict(obj, changes), self.assertRaises(ValueError):
                    check_arm(data, *args)
            other = self.striped_report('striped-wake', reference)
            with patch.dict(other['stages'][0]['writes'], client_diagnostics=evidence), self.assertRaisesRegex(ValueError, 'storage'):
                check_arm(other, self.sha, 2250, 12, '64x256', reference, 'striped-wake', 2)

    def test_stopped_buffer_cohort_retains_the_unsent_buyer_and_never_qualifies_for_promotion(self):
        arms = [self.striped_report('striped-buffer', second, 4000) for second in (False, True)]
        for reference, arm in enumerate(arms):
            row = arm['stages'][-1]
            n = 3031
            arm.update(passed=False, confirmed_rate=None)
            stop = dict(reason='late', due_ms=757.75, observed_ms=870.21, remaining=240000 - n)
            row.update(qualified=False, stop='scheduler', stop_at=stop, delay_ms=112.46, launched=n, accepted=n,
                       delivered=n, within_500ms=n, scheduled_within_500ms=n, inventory=[240000, n, n, n],
                       redis=[str(240000 - n), str(n), '0'], bucket_counts=[[0, 120000, 1516, 1516], [1, 120000, 1515, 1515]],
                       timeline=[dict(sent=n, registered=n, credited=n, late=0, pending_end=0)])
            row['delta'].update(issuer_routed=n, credit_single_sum=n)
            writes = row['writes']
            writes.update(observed=n)
            writes['connections']['fresh'].update(count=31, total_write_us=1550)
            writes['connections']['reused'].update(count=3000, total_write_us=15000)
            writes['turnover'].update(sockets=31, replies=n)
            evidence = writes['client_diagnostics']
            evidence['window'].update(elapsed_ms=880)
            evidence['window']['gc'].update(max_at_ms=789)
            evidence['worst_delay'].update(due_ms=757.75, observed_ms=870.21)
            args = self.sha, 4000, 12, '64x256', bool(reference), 'striped-buffer', 2
            check_arm(arm, *args)
            with patch.dict(stop, observed_ms=765), self.assertRaisesRegex(ValueError, 'stopped buyer'):
                check_arm(arm, *args)
            with self.assertRaisesRegex(ValueError, 'not sustained'):
                compare(*arms)
            report = '\n'.join(issuer.client_summary(arm))
            self.assertIn('757.75 / 870.21', report)
            self.assertIn('GC overlap shows timing only', report)

    def test_fused_preflight_requires_matching_arm_and_complete_ledger_evidence(self):
        for comparison in issuer.FUSED_CONTROLS:
            for second in (False, True):
                data = self.striped_report(comparison, second)
                enabled = (comparison == 'striped-fused') != second
                data['issuer_fused'] = enabled
                for row in data['stages']:
                    delta = row['delta']
                    n = row['accepted']
                    count = delta['admission_count']
                    delta.update(fused_fresh=n if enabled else 0, fused_reads=count if enabled else 0,
                                 fused_history=0, fused_fallback=0, preflight_fresh=n, ledger_bucket_reads=count)
                    row['fused_preflight'] = issuer.verify_fused(row, enabled)
                args = (self.sha, 2250, 12, '64x256', second, comparison, 2)
                check_arm(data, *args)
                with patch.dict(data, issuer_fused=not enabled), self.assertRaises(ValueError):
                    check_arm(data, *args)
                with patch.dict(data['stages'][-1]['fused_preflight'], fresh=-1), self.assertRaises(ValueError):
                    check_arm(data, *args)
                with self.assertRaises(ValueError):
                    check_arm(data, self.sha, 4500, 12, '64x256', second, comparison, 2)

                narrow = deepcopy(data)
                narrow['servlet_limit'] = 128
                for row in narrow['stages']:
                    row['admission_before']['threads'] = row['admission_after']['threads'] = 128
                narrow_args = self.sha, 2250, 12, '64x128', second, comparison, 2
                with self.assertRaisesRegex(ValueError, 'keep-alive'):
                    check_arm(narrow, *narrow_args)
                narrow.update(issuer_keep_alive_requests=10000, observed_keep_alive_requests=10000,
                              keep_alive_probe=dict(available=True, port=24181 if second else 23181, requests=10000))
                check_arm(narrow, *narrow_args)
                with patch.dict(narrow, observed_keep_alive_requests=100), self.assertRaisesRegex(ValueError, 'keep-alive'):
                    check_arm(narrow, *narrow_args)
                with self.assertRaises(ValueError):
                    check_arm(narrow, *args)
                narrow['stages'][-1]['admission_after']['threads'] = 256
                with self.assertRaises(ValueError):
                    check_arm(narrow, self.sha, 2250, 12, '64x128', second, comparison, 2)

    def test_batch_costs_require_both_arms_to_prove_fused_work_and_actual_settings(self):
        for comparison in issuer.COST_CONTROLS:
            arms = []
            for second in (False, True):
                data = self.striped_report(comparison, second, 1600)
                wake, fetch = issuer.cost_limits(comparison, second)
                data.update(servlet_limit=128, issuer_fused=True, observed_batch_wake_size=wake, batch_wake_size=wake,
                            fetch_ms=fetch, observed_fetch_ms=fetch, issuer_keep_alive_requests=10000,
                            observed_keep_alive_requests=10000,
                            keep_alive_probe=dict(available=True, port=24181 if second else 23181, requests=10000))
                for row in data['stages']:
                    row['admission_before']['threads'] = row['admission_after']['threads'] = 128
                    delta = row['delta']
                    count = delta['admission_count']
                    n = row['accepted']
                    delta.update(fused_fresh=n, fused_reads=count, fused_history=0, fused_fallback=0, preflight_fresh=n,
                                 ledger_bucket_reads=count, admission_sum=n, fetch_records=n, delivery_sum=n,
                                 fetch_batches=n//20, delivery_count=n//20, ledger_confirmations=n//20)
                    row.update(fused_preflight=issuer.verify_fused(row, True), send_to_confirm_ms=dict(p99=210), tail_ms=45)
                    row['sql']['mall_coupon:COMMIT:other']['count'] = count + n//10 + 2
                args = self.sha, 1600, 12, '64x128', second, comparison, 2
                check_arm(data, *args)
                costs = fused_costs(data)
                self.assertEqual([30, 60], [x['seconds'] for x in costs])
                self.assertEqual([(wake, fetch, 10, 20)] * 2, [(x['wake'], x['fetch_ms'], x['mean_admission'],
                                                               x['mean_fetch']) for x in costs])
                for change in (dict(issuer_fused=False), dict(observed_fetch_ms=None),
                               dict(observed_batch_wake_size=32-wake), dict(fetch_ms=175-fetch)):
                    with patch.dict(data, **change), self.assertRaises(ValueError):
                        check_arm(data, *args)
                with patch.dict(row['delta'], fetch_records=n-1), self.assertRaises(ValueError):
                    fused_costs(data)
                arms.append(data)
            compare(*arms)
            with patch.dict(arms[0], fetch_ms=99), self.assertRaises(ValueError):
                compare(*arms)

    def test_fused_costs_use_only_complete_target_windows(self):
        data = self.striped_report('striped-fused', False, 2000)
        data['issuer_fused'] = True
        for row in data['stages'][1:]:
            row.update(fused_preflight=dict(fresh=row['delivered']), send_to_confirm_ms=dict(p99=180), tail_ms=5)
            row['sql']['mall_coupon:SELECT:other'] = dict(count=117)
        costs = fused_costs(data)
        self.assertEqual([2, 1], [r['sql_per_1000'] for r in costs])
        self.assertEqual([0.05, 0.025], [r['commits_per_1000'] for r in costs])
        for change in (dict(qualified=False), dict(stop='scheduler'), dict(audited=False), dict(delivered=119999)):
            with patch.dict(data['stages'][-1], **change), self.assertRaises(ValueError):
                fused_costs(data)

    def test_4500_requires_a_complete_striped_ladder_or_an_audited_stop_before_the_reference(self):
        for comparison in issuer.PACING_CONTROLS:
            arms = [self.striped_report(comparison, second, 4500) for second in (False, True)]
            for reference, data in enumerate(arms):
                args = self.sha, 4500, 12, '64x256', bool(reference), comparison, 2
                check_arm(data, *args)
                rows = data['stages']
                self.assertEqual(len(rows), 14)
                with self.assertRaisesRegex(ValueError, 'Incomplete diagnostic'):
                    check_arm(dict(data, stages=rows[:-1]), *args)
                with patch.dict(rows[-1]['writes'], cohort=16), self.assertRaisesRegex(ValueError, 'diagnostic ladder'):
                    check_arm(data, *args)
                with patch.dict(rows[-2], qualified=False, stop='scheduler'):
                    with self.assertRaisesRegex(ValueError, 'overload'):
                        check_arm(data, *args)
                    check_arm(dict(data, stages=rows[:-1], passed=False, confirmed_rate=None), *args)
                with self.assertRaisesRegex(ValueError, 'striped diagnostic'):
                    check_arm(data, self.sha, 4500, 12, '64x256', bool(reference), 'first-session', 2)
            compare(*arms)

    def test_keep_alive_cannot_be_inferred_from_startup_flags_or_mismatched_socket_totals(self):
        name = 'striped-keepalive'
        args = self.sha, 2250, 12, '64x256', True, name, 2
        data = self.striped_report(name, True)
        for change in [dict(issuer_keep_alive_requests=10000), dict(observed_keep_alive_requests=None),
                       dict(keep_alive_probe=dict(available=False, reason='timeout')),
                       dict(keep_alive_probe=dict(available=True, port=23181, requests=100))]:
            with self.assertRaisesRegex(ValueError, 'Tomcat'):
                check_arm(data | change, *args)
        writes = data['stages'][0]['writes']
        for change in [dict(max_writes_per_socket=101), dict(sockets=0), dict(replies=599), dict(missing_socket=1),
                       dict(close_headers=601), dict(fresh_p99_us=51), dict(reused_p99_us=None)]:
            with patch.dict(writes['turnover'], change), self.assertRaisesRegex(ValueError, 'socket'):
                check_arm(data, *args)
        with patch.dict(writes, past_end=1), self.assertRaisesRegex(ValueError, 'timing'):
            check_arm(data, *args)
        other = self.striped_report('striped-wake', False)
        with self.assertRaisesRegex(ValueError, 'Tomcat'):
            check_arm(dict(other, issuer_keep_alive_requests=100), self.sha, 2250, 12, '64x256', False, 'striped-wake', 2)

    def test_audited_failure_allows_a_reference_without_passing_the_pair(self):
        for name in ('striped-wake', 'striped-keepalive', 'striped-buffer'):
            arms = [self.striped_report(name, second) for second in (False, True)]
            for index, arm in enumerate(arms):
                row = arm['stages'][-1]
                with patch.dict(arm, passed=False, confirmed_rate=None), patch.dict(row, stop='scheduler', qualified=False), \
                        patch.dict(row['writes'], past_end=1):
                    check_arm(arm, self.sha, 2250, 12, '64x256', bool(index), name, 2)
                    with self.assertRaisesRegex(ValueError, 'not sustained'):
                        compare(*arms)
                with patch.dict(row, scheduled_within_500ms=0), self.assertRaisesRegex(ValueError, 'Scheduled'):
                    compare(*arms)
                with patch.dict(row, stop='inflight'), self.assertRaisesRegex(ValueError, 'window'):
                    check_arm(arm, self.sha, 2250, 12, '64x256', bool(index), name, 2)

    def test_connection_summary_discloses_unavailable_probe_and_separate_write_populations(self):
        data = self.striped_report('striped-keepalive', False)
        data.update(passed=False, keep_alive_probe=dict(available=False, reason='timeout'))
        with patch.dict(issuer.os.environ, GITHUB_STEP_SUMMARY='summary'), patch.object(issuer.Path, 'open') as output:
            issuer.publish_connections(data)
            report = output.return_value.__enter__.return_value.write.call_args.args[0]
            self.assertIn('target failed', report)
            self.assertIn('600 / 600 / 600', report)
            self.assertIn('observed timeout', report)
            self.assertIn('2 / 598 | 3.33 | 50 / 5', report)

    def test_width_pair_rejects_the_wrong_arm_or_wrong_timer_population(self):
        self.data.update(direct_batch=128)
        sample = self.data['stages'][0]
        sample.update(qualified=True, http_boundary=dict(count=10))
        args = self.sha, 2250, 12, '128x256'
        check_arm(self.data, *args, False, 'width')
        sample['http_boundary']['count'] = 9
        with self.assertRaisesRegex(ValueError, 'timing'):
            check_arm(self.data, *args, False, 'width')
        sample.update(http_boundary=dict(count=10), endpoint_port=24181)
        self.data.update(second_stack=True, issuer_control='width', variant='reference-2250')
        with self.assertRaises(ValueError):
            check_arm(self.data, *args, True, 'width')
        check_arm(dict(self.data, direct_batch=64), *args, True, 'width')

    def test_template_pair_validates_each_template_before_the_global_counts(self):
        report = deepcopy(self.data)
        report.update(issuer_target=1600, issuer_control='templates', variant='reference-1600',
                      second_stack=True, template_count=10, buckets=2, issuer_view=True, issuer_span=4,
                      partitions=8, issue_workers=2, assignment=[4, 4])
        segment = dict(inventory=[2, 2, 2, 2], redis=['0', '2', '0'], bucket_counts=[[0, 1, 1, 1], [1, 1, 1, 1]])
        row = report['stages'][0]
        row.update(endpoint_port=24181, accepted=20, delivered=20, launched=20, planned=20, within_500ms=20,
                   inventory=[20, 20, 20, 20], redis=['0', '20', '0'],
                   delta=dict(issuer_routed=20, credit_single_sum=20, credit_mixed_sum=0,
                              fresh_views=5, admission_count=5), qualified=True,
                   timeline=[dict(sent=20, registered=20, credited=20, late=0, pending_end=0)],
                   template_slices=[dict(deepcopy(segment), index=i) for i in range(10)])
        args = (self.sha, 1600, 12, '64x256', True, 'templates', 2)
        check_arm(report, *args)
        row['template_slices'][1]['bucket_counts'][0][3] = 0
        with self.assertRaisesRegex(ValueError, 'quota'):
            check_arm(report, *args)
        row['template_slices'].pop()
        with self.assertRaisesRegex(ValueError, 'template count'):
            check_arm(report, *args)

    def test_reference_uses_an_independent_listener_and_matching_deployment(self):
        ref = deepcopy(self.data)
        ref.update(issuer_control='wake', second_stack=True, variant='reference-2250', batch_wake_size=24)
        ref['stages'][0]['endpoint_port'] = 24181
        check_arm(ref, self.sha, 2250, 12, '64x256', True)
        with self.assertRaisesRegex(ValueError, 'redo'):
            check_arm(ref, self.sha, 2250, 12, '64x256', True, 'redo')
        ref.update(issuer_control='redo', issuer_redo_mib=100, issuer_redo_bytes=100 * 1024**2, batch_wake_size=8)
        check_arm(ref, self.sha, 2250, 12, '64x256', True, 'redo')
        with self.assertRaisesRegex(ValueError, 'cpu_set'):
            compare(dict(self.data, cpu_set='a'), dict(ref, cpu_set='b'))
