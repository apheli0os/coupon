import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import cloud_claims as claims
import cloud_issuer_threads as driver


class ThreadComparisonTest(unittest.TestCase):
    def test_fused_query_requires_observed_runtime_setting_and_distinct_counts(self):
        payload = ('mall_coupon_issue_fused_bucket_enabled 1\n'
                   'mall_coupon_issue_fused_bucket_reads_total 2\n'
                   'mall_coupon_issue_fused_bucket_requests_total{outcome="fresh"} 80\n'
                   'mall_coupon_issue_fused_bucket_requests_total{outcome="history"} 0\n'
                   'mall_coupon_issue_fused_bucket_requests_total{outcome="fallback"} 0')
        counts = driver.fused_counters(payload, True)
        row = dict(delta=counts | dict(preflight_fresh=81, ledger_bucket_reads=3),
                   failures={}, accepted=81, planned=81)
        self.assertEqual(driver.verify_fused(row, True), dict(reads=2, fresh=80, separately_checked=1,
                                                               history=0, fallback=0, enabled=True))
        for enabled, sample in [(False, payload), (True, payload.splitlines()[0])]:
            with self.assertRaises(RuntimeError):
                driver.fused_counters(sample, enabled)
        for changes in [dict(fused_reads=1), dict(fused_fresh=82), dict(fused_history=1), dict(fused_fallback=-1),
                        dict(preflight_fresh=79), dict(ledger_bucket_reads=1)]:
            with self.assertRaises(RuntimeError):
                driver.verify_fused(row | dict(delta=row['delta'] | changes), True)
        with self.assertRaises(RuntimeError):
            driver.verify_fused(row, False)

    def test_bounded_publisher_must_drain_and_account_for_synchronous_fallback(self):
        report = ('mall_coupon_issue_publisher_capacity 128\n'
                  'mall_coupon_issue_publisher_actions_total{outcome="queued"} 9\n'
                  'mall_coupon_issue_publisher_actions_total{outcome="inline"} 1\n'
                  'mall_coupon_issue_publisher_actions_total{outcome="abandoned"} 0\n'
                  'mall_coupon_issue_publisher_delay_seconds_count 9\n'
                  'mall_coupon_issue_publisher_delay_seconds_sum 0.123\n'
                  'mall_coupon_issue_publisher_depth 0')
        values = driver.publisher_counters(report)
        driver.verify_publisher(values, 10)
        self.assertEqual(123000, values['publisher_wait_us'])
        for field in ('queued', 'started', 'inline', 'abandoned', 'depth'):
            with self.assertRaises(RuntimeError):
                driver.verify_publisher({**values, 'publisher_' + field: 7}, 10)
        with self.assertRaises(RuntimeError):
            driver.verify_publisher(dict(values, publisher_started=0, publisher_queued=0, publisher_inline=10), 10)
        for bad in ('', report.replace('128', '127'), report.replace('depth 0', 'depth 129')):
            with self.assertRaises(RuntimeError):
                driver.publisher_counters(bad)

    def test_persistent_client_requires_one_complete_frame_before_the_deadline(self):
        pipe = Mock()
        with patch.object(driver.select, 'select', return_value=([pipe], [], [])), \
                patch.object(driver.os, 'read', side_effect=[b'{"a":', b'1}\n', b'', b'1\n2\n']):
            self.assertEqual('{"a":1}\n', driver.receive_cohort(pipe, 2))
            with self.assertRaises(RuntimeError):
                driver.receive_cohort(pipe, 2)
            with self.assertRaises(RuntimeError):
                driver.receive_cohort(pipe, 2)
        with patch.object(driver.select, 'select', return_value=([], [], [])):
            with self.assertRaises(RuntimeError):
                driver.receive_cohort(pipe, 2)

    def test_exit_between_cohorts_never_restarts_the_client_or_replays_a_request(self):
        runner = driver.ThreadExperiment.__new__(driver.ThreadExperiment)
        runner.generator = Mock()
        runner.generator.poll.return_value = 1
        with self.assertRaises(RuntimeError):
            runner.issue_session(800300000, 100, 30)
        runner.generator.stdin.write.assert_not_called()


    def test_dispatch_must_match_created_tickets_without_replays(self):
        text = ('mall_coupon_issue_reuse_created 1\n'
                'mall_coupon_issue_operations_total{outcome="dispatch_created"} 120\n'
                'mall_coupon_issue_operations_total{outcome="dispatch_decoded"} 0')
        counters = driver.dispatch_counters(text, True)
        row = dict(delta=dict(counters, accepted=120))
        driver.verify_dispatch(row, True)
        with self.assertRaises(RuntimeError):
            driver.dispatch_counters(text, False)
        with self.assertRaises(RuntimeError):
            driver.dispatch_counters(text.splitlines()[0], True)
        with self.assertRaises(RuntimeError):
            driver.verify_dispatch(row, False)
        with self.assertRaises(RuntimeError):
            driver.verify_dispatch(dict(delta=dict(counters, accepted=119)), True)

    @patch.dict(driver.os.environ, ISSUER_CONTROL='none', ISSUER_BUCKETS='1')
    def test_statement_cache_limit_applies_only_to_the_coupon_candidate(self):
        subject = driver.ThreadExperiment.__new__(driver.ThreadExperiment)
        subject.lanes = 1
        subject.preflight_mode = 'combined'
        subject.snapshot_mode = subject.ahead_mode = None
        subject.data = dict(workload='claims', buckets=1)
        flag = '--spring.datasource.hikari.data-source-properties.prepStmtCacheSqlLimit=8192'
        self.assertNotIn(flag, subject.service_options('coupon', 'coupon', 18082))
        driver.configure_target(subject, 2000, 12)
        self.assertEqual(subject.service_options('coupon', 'coupon', 18082).count(flag), 1)
        self.assertIn('--mall.coupon.issue.fetch-min-bytes=32768', subject.service_options('coupon', 'coupon', 18082))
        self.assertNotIn('--mall.coupon.issue.fetch-min-bytes=32768', subject.service_options('order', 'order', 18083))
        self.assertIn('--mall.coupon.issue.prepared-delivery-read=true', subject.service_options('coupon', 'coupon', 18082))
        self.assertNotIn(flag, subject.service_options('order', 'order', 18083))

    def test_rejects_absent_or_malformed_registered_read_counts(self):
        label = 'mall_coupon_issue_ledger_delivery_reads_total '
        self.assertEqual(driver.delivery_reads(label + '3.0'), 3)
        for sample in ('', label + '-1', label + '1.5'):
            with self.assertRaises(RuntimeError):
                driver.delivery_reads(sample)

    def test_fetch_setting_requires_both_measured_parameters(self):
        payload = 'mall_coupon_issue_batch_wake_size 8\nmall_coupon_issue_fetch_override_bytes 32768\nmall_coupon_issue_fetch_override_ms 75'
        driver.verify_issuer_fetch(payload)
        driver.verify_issuer_fetch(payload.replace('size 8', 'size 24'), 24)
        with self.assertRaises(RuntimeError):
            driver.verify_issuer_fetch(payload.replace('size 8', 'size 24'))
        for sample in ('', payload.replace('32768', '16384'), payload.replace('75', '250')):
            with self.assertRaises(RuntimeError):
                driver.verify_issuer_fetch(sample)

    def test_mysql_commit_intervals_use_sample_bounds_and_picosecond_deltas(self):
        points = [(0, dict(commits=(800, 3, 3500000000, 0, 0, 200, 100, 90, 15, 0, 0, 1))), (1, {}),
                  (2, dict(commits=(1800, 5, 8500000000, 2000000000, 2500000000, 480, 380, 20, 47, 1, 0, 7))),
                  (3, dict(commits=(2800, 5, 8500000000, 2000000000, 2500000000, 500, 380, 25, 48, 1, 0, 5)))]
        result = driver.commit_intervals(points, 1000, 2500)
        self.assertEqual(result[0], dict(from_ms=-200, to_ms=800, commits=2, commit_ms=5, mean_ms=2.5,
                                         log_write_ms=2, log_misc_ms=2.5, observation_ms=7, redo_bytes=280,
                                         checkpoint_bytes=280, checkpoint_age_bytes=100, dirty_pages=20,
                                         written_bytes=32, buffer_waits=1, log_waits=0))
        self.assertIsNone(result[1]['mean_ms'])
        self.assertEqual(driver.commit_intervals(points, 2900, 3200), [])
        with self.assertRaises(RuntimeError):
            driver.commit_intervals([(0, dict(commits=(800, 6, 0, 0, 0, 50, 30, 2, 5, 0, 0, 0))), points[2]], 1000, 2500)

    def test_lock_sampler_only_returns_aggregate_waiter_counts(self):
        client = Mock()
        client.stdin.write.return_value = len(driver.LOCK_WAITS)
        with patch.object(driver, 'receive_cohort', return_value='2\t3\t1\t7\t4\t5\t6\t24\n'):
            counts, elapsed = driver.read_locks(client)
            self.assertEqual([2, 3, 1, 1, 4, 5, 6, 2], list(counts.values()))
            self.assertGreaterEqual(elapsed, 0)
        for line in ('', '1\t2\t3\t4\t5\t6\t7\t22\n', '1\t1\t1\t3\t1\t1\t1\t4\n',
                     '1\t2\t3\t6\t5\t6\t7\t-1\n', '1\t2\t3\t6\t5\t6\t7\ttext\n'):
            with patch.object(driver, 'receive_cohort', return_value=line), self.assertRaises(RuntimeError):
                driver.read_locks(client)
        self.assertEqual(driver.LOCK_WAITS.split(None, 1)[0], b'SELECT')
        self.assertEqual(driver.LOCK_WAITS.count(b';'), 1)
        self.assertNotIn(b'LOCK_DATA', driver.LOCK_WAITS)

    def test_lock_edges_are_samples_not_wait_counts_and_use_half_open_boundaries(self):
        empty = dict.fromkeys(driver.LOCK_FIELDS, 0)
        full = dict(empty, bucket_reserve=1, bucket_confirm=2)
        data = [(999, dict(locks=(full, 3))), (1000, dict(locks=(full, 1))),
                (1250, dict(locks=(empty, 2))), (1500, dict(locks=(full, 10)))]
        selected = driver.lock_profile(data, 1000, 1500)
        self.assertEqual(selected['samples'], 2)
        self.assertEqual(selected['busy'], 1)
        self.assertEqual(selected['edges'], full)
        self.assertEqual(selected['observations'], [dict(at_ms=0, waits=dict(bucket_reserve=1, bucket_confirm=2))])
        self.assertEqual(selected['observation_ms']['p100'], 2)
        self.assertEqual(driver.lock_profile(data, 1501, 1600)['observations'], [])

    def test_mysql_observer_is_read_only_and_rejects_unexpected_results(self):
        client = Mock()
        client.poll.return_value = None
        client.stdin.write.return_value = len(driver.COMMIT_COUNTERS)
        with patch.object(driver, 'receive_cohort', return_value='900\t1\t3\t4\t7\t12\t5\t0\t0\t0\t0\n'):
            self.assertEqual((900, 1, 3, 4, 7), driver.read_commits(client)[:5])
        self.assertTrue(driver.COMMIT_COUNTERS.startswith(b'SELECT '))
        self.assertEqual(driver.COMMIT_COUNTERS.count(b';'), 1)
        for invalid in ('', '900 1', '900\t-1\t3\t4\t7\n'):
            with patch.object(driver, 'receive_cohort', return_value=invalid), self.assertRaises(RuntimeError):
                driver.read_commits(client)

    def test_host_samples_do_not_bridge_missing_seconds_or_mix_in_client_cpu(self):
        def point(elapsed, count):
            ticks = [count * x for x in (30, 0, 20, 40, 10, 0, 0, 0)]
            return elapsed, dict(cpu=dict(cpu0=ticks, cpu1=[0] * 8), cores=(elapsed / 1000, dict(coupon=count / 10)))
        readings = [point(1001, 0), point(1501, 1), point(2800, 2), point(3000, 3), point(3500, 5)]
        data = driver.host_intervals(readings, 1000, 3900, ['0'])
        self.assertEqual([0, 2], [s['second'] for s in data])
        self.assertEqual([50, 50], [s['busy_pct'] for s in data])
        self.assertEqual([10, 10], [s['iowait_pct'] for s in data])
        self.assertEqual([.2, .4], [s['cores']['coupon'] for s in data])

    def test_topic_evidence_requires_all_partitions_and_matching_replicas(self):
        sample = '\n'.join(f'{i} 1024 2 3' for i in range(8))
        self.assertEqual([1024] * 8, driver.log_sizes(sample, 'lz4'))
        self.assertEqual(2048, driver.log_sizes(sample + '\n0 1024 2 3', 'lz4')[0])
        plain = sample.replace('2 3', '2 0')
        self.assertEqual([1024] * 8, driver.log_sizes(plain, 'none'))
        for bad in (plain, sample[:-12], sample.replace('2 3', '1 3'), 'none', '', '8 128 2 3'):
            with self.assertRaises(RuntimeError):
                driver.log_sizes(bad, 'lz4')
        with patch.object(driver.lab, 'check_host'), patch.object(driver.lab, 'execute') as run:
            run.return_value = sample
            self.assertEqual(driver.observe_segments('issuer', 'lz4')['total_bytes'], 24576)
            run.side_effect = [sample, sample, sample.replace('1024', '1025')]
            with self.assertRaises(RuntimeError):
                driver.observe_segments('issuer', 'lz4')

    def test_bucket_control_changes_coupon_quotas_independently_of_order_routing(self):
        env = dict(ISSUER_CONTROL='buckets', ISSUER_BUCKETS='2', GITHUB_SHA='b' * 40)
        for reference in [False, True]:
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, env), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                subject = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(subject, 2500, 12)
                expected = 1 if reference else 2
                self.assertEqual(subject.data['buckets'], expected)
                self.assertEqual(subject.lanes, 1)
                flags = subject.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])
                self.assertIn(f'--mall.coupon.issue.bucket-count={expected}', flags)
                self.assertIn('--spring.kafka.producer.compression-type=lz4', flags)

    def test_session_control_changes_only_the_coupon_pool(self):
        env = dict(ISSUER_CONTROL='session', ISSUER_BUCKETS='2', GITHUB_SHA='b' * 40)
        prefix = '--spring.datasource.hikari.data-source-properties[useLocalSessionState]='
        arms = []
        for reference in (False, True):
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, env), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                subject = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(subject, 1600, 12)
                flags = subject.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])
                self.assertEqual([f for f in flags if f.startswith(prefix)], [prefix + str(not reference).lower()])
                self.assertFalse(any(f.startswith(prefix) for f in subject.service_options('order', 'order', 18083)))
                arms.append([f for f in flags if not f.startswith(prefix)])
        self.assertEqual(*arms)

    def test_first_request_control_requires_striped_lanes_and_a_deadline(self):
        env = dict(ISSUER_CONTROL='first', ISSUER_BUCKETS='2', GITHUB_SHA='b' * 40)
        for reference in (False, True):
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, env), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                subject = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                with self.assertRaises(RuntimeError):
                    driver.configure_target(subject, 1600, 0)
                with patch.dict(driver.os.environ, ISSUER_BUCKETS='1'), self.assertRaises(RuntimeError):
                    driver.configure_target(subject, 1600, 12)
                driver.configure_target(subject, 1600, 12)
                flags = subject.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])
                self.assertIn('--mall.coupon.issue.collect-first=' + str(not reference).lower(), flags)
                self.assertNotIn('issuer_local_session', subject.data)

    def test_combined_profile_keeps_the_same_wait_in_both_arms(self):
        env = dict(ISSUER_CONTROL='first-session', ISSUER_BUCKETS='2', GITHUB_SHA='b' * 40)
        for reference in (False, True):
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, env), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                subject = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(subject, 1600, 12)
                self.assertTrue(subject.data['issuer_collect_first'])
                self.assertIs(subject.data['issuer_local_session'], not reference)
                self.assertEqual(subject.data['linger_ms'], 12)

    @patch.dict(driver.os.environ, ISSUER_BUCKETS='2', GITHUB_SHA='b' * 40, RUNNER_ENVIRONMENT='github-hosted')
    @patch.object(driver.os, 'sched_getaffinity', create=True, return_value=set(range(4)))
    def test_striped_pairs_change_one_coupon_flag_and_keep_first_request_and_local_sessions(self, affinity):
        for control, prefix, choices in (
                ('striped-wake', '--mall.coupon.issue.batch-wake-size=', (24, 8)),
                ('striped-fused', '--mall.coupon.issue.fused-bucket-preflight=', ('true', 'false')),
                ('striped-fused-reverse', '--mall.coupon.issue.fused-bucket-preflight=', ('false', 'true')),
                ('striped-keepalive', '--server.tomcat.max-keep-alive-requests=', (10000, 100))):
            arms = []
            for reference in (False, True):
                with self.subTest(control=control, reference=reference), patch.dict(driver.os.environ, ISSUER_CONTROL=control), \
                        patch.object(driver.lab, 'SECOND_STACK', reference), driver.ExitStack() as stack:
                    runner = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                    driver.configure_target(runner, 3000, 12)
                    runner.jwt = 'dummy'
                    self.assertEqual(runner.driver_environment()['CLAIM_CONNECTION_TRACE'], 'true')
                    self.assertEqual(runner.driver_environment()['ISSUER_CONTROL'], control)
                    self.assertNotIn('CLAIM_BUYER_STORAGE', runner.driver_environment())
                    flags = runner.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])
                    self.assertIn('--mall.coupon.issue.collect-first=true', flags)
                    self.assertIn('--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true', flags)
                    self.assertIn('--mall.coupon.issue.bucket-count=2', flags)
                    self.assertIn('--mall.coupon.issue.partitions-per-bucket=4', flags)
                    self.assertIn('--mall.coupon.issue.revocation-wait-us=1000', flags)
                    self.assertEqual([f for f in flags if f.startswith(prefix)], [prefix + str(choices[reference])])
                    self.assertFalse(any(f.startswith(prefix) for f in runner.service_options('order', 'order', 18083)))
                    self.assertEqual(runner.data['issuer_control'], control if reference else 'none')
                    self.assertEqual(runner.data['issuer_comparison'], control)
                    self.assertEqual(runner.data['batch_wake_size'], 24 if control == 'striped-wake' and not reference else 8)
                    self.assertEqual('issuer_keep_alive_requests' in runner.data, control == 'striped-keepalive')
                    self.assertEqual(runner.data['issuer_span'], 4)
                    self.assertEqual(runner.data['partitions'], 8)
                    arms.append([f for f in flags if not f.startswith(prefix)])
            self.assertEqual(*arms)

    @patch.dict(driver.os.environ, ISSUER_BUCKETS='2', GITHUB_SHA='b' * 40, RUNNER_ENVIRONMENT='github-hosted')
    @patch.object(driver.os, 'sched_getaffinity', create=True, return_value=set(range(4)))
    def test_buffer_pair_changes_only_buyer_storage_from_the_24_wake_profile(self, affinity):
        flags = []
        for control, reference in [('striped-wake', False), ('striped-buffer', False), ('striped-buffer', True)]:
            with patch.dict(driver.os.environ, ISSUER_CONTROL=control), patch.object(driver.lab, 'SECOND_STACK', reference), \
                    driver.ExitStack() as stack:
                runner = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(runner, 4500, 12)
                runner.jwt = 'dummy'
                env = runner.driver_environment()
                self.assertEqual(env['ISSUER_CONTROL'], control)
                self.assertEqual(env['CLAIM_CONNECTION_TRACE'], 'true')
                self.assertEqual(env['CHECKOUT_SECOND_STACK'], str(reference).lower())
                self.assertEqual(env['CLAIM_PACING'], 'tick')
                expected = ('array' if reference else 'buffer') if control == 'striped-buffer' else None
                self.assertEqual(env.get('CLAIM_BUYER_STORAGE'), expected)
                self.assertEqual(runner.data.get('issuer_buyer_storage'), expected)
                self.assertEqual(runner.data['batch_wake_size'], 24)
                self.assertTrue(runner.data['issuer_collect_first'] and runner.data['issuer_local_session'])
                self.assertNotIn('issuer_keep_alive_requests', runner.data)
                flags.append(runner.service_options('coupon', 'coupon', driver.lab.PORTS['coupon']))
        self.assertEqual(flags[0], flags[1])
        self.assertEqual(flags[0], flags[2])

    def test_failed_audit_retains_received_client_evidence_without_copying_per_buyer_samples(self):
        runner = driver.ThreadExperiment.__new__(driver.ThreadExperiment)
        runner.data = dict(issuer_comparison='striped-buffer')
        row = {}
        writes = dict(client_diagnostics=dict(storage='buffer'))
        payload = dict(samples=[[1, 0, 10, '123']], writes=writes)
        runner.pending_client_frame = row, driver.json.dumps(payload)
        with patch.object(claims.ClaimRunner, 'diagnostics') as report:
            runner.diagnostics()
            report.assert_called_once()
        self.assertEqual(row, dict(writes=writes))
        self.assertIsNone(runner.pending_client_frame)
        row.clear()
        with patch.object(claims.ClaimRunner, 'audit_claims', side_effect=RuntimeError('unresolved')), \
                self.assertRaisesRegex(RuntimeError, 'unresolved'):
            runner.audit_claims(row, 1, payload, 123)
        self.assertEqual(row, dict(writes=writes))

    def test_striped_comparisons_reject_other_profiles_before_launch(self):
        for control in ('striped-wake', 'striped-keepalive', 'striped-buffer'):
            for reference in (False, True):
                for batch, threads, wait, buckets, partitions, target in (
                        (128, 256, 12, 2, 8, 3000), (64, 128, 12, 2, 8, 1600), (64, 256, 0, 2, 8, 1600),
                        (64, 256, 12, 1, 8, 3000), (64, 256, 12, 2, 4, 3000), (64, 256, 12, 2, 8, 10000)):
                    runner = Mock(data=dict(partitions=partitions, issue_workers=2), direct_batch=batch, servlet_limit=threads)
                    with patch.dict(driver.os.environ, ISSUER_CONTROL=control, ISSUER_BUCKETS=str(buckets)), \
                            patch.object(driver.lab, 'SECOND_STACK', reference), self.assertRaises(RuntimeError):
                        driver.configure_target(runner, target, wait)

    def test_fused_pair_allows_narrow_threads_without_changing_admission_width(self):
        for control in driver.FUSED_CONTROLS:
            for reference in (False, True):
                runner = Mock(data=dict(partitions=8, issue_workers=2), direct_batch=64, servlet_limit=128)
                with patch.dict(driver.os.environ, ISSUER_CONTROL=control, ISSUER_BUCKETS='2'), \
                        patch.object(driver.lab, 'SECOND_STACK', reference):
                    driver.configure_target(runner, 2000, 12)
                    self.assertIs(runner.data['issuer_fused'], (control == 'striped-fused') != reference)
                    self.assertEqual(runner.data['batch_wake_size'], 8)
                    self.assertEqual(runner.data['issuer_keep_alive_requests'], 10000)
                    self.assertFalse(runner.data['keep_alive_probe']['available'])
                    for batch, limit in ((128, 256), (64, 129)):
                        runner.direct_batch, runner.servlet_limit = batch, limit
                        with self.assertRaises(RuntimeError):
                            driver.configure_target(runner, 2000, 12)

    def test_batch_cost_settings_match_the_measured_narrow_profile(self):
        experiments = {
            'striped-fill': [(24, 75), (8, 75)],
            'striped-fill-reverse': [(8, 75), (24, 75)],
            'striped-fetch': [(8, 100), (8, 75)],
            'striped-fetch-reverse': [(8, 75), (8, 100)]
        }
        self.assertEqual(set(experiments), set(driver.COST_CONTROLS))
        for control, settings in experiments.items():
            for second in (False, True):
                runner = Mock(data=dict(partitions=8, issue_workers=2), direct_batch=64, servlet_limit=128)
                with patch.dict(driver.os.environ, ISSUER_CONTROL=control, ISSUER_BUCKETS='2'), \
                        patch.object(driver.lab, 'SECOND_STACK', second):
                    driver.configure_target(runner, 1600, 12)
                    data = runner.data
                    self.assertTrue(data['issuer_fused'] and data['issuer_collect_first'] and data['issuer_local_session'])
                    self.assertEqual(10000, data['issuer_keep_alive_requests'])
                    self.assertEqual(settings[second], (data['batch_wake_size'], data['fetch_ms']))
                    wake, fetch = settings[second]
                    payload = (f'mall_coupon_issue_batch_wake_size {wake}\nmall_coupon_issue_fetch_override_bytes 32768\n'
                               f'mall_coupon_issue_fetch_override_ms {fetch}\n')
                    self.assertEqual(wake, driver.verify_issuer_fetch(payload, wake, fetch))
                    with self.assertRaises(RuntimeError):
                        driver.verify_issuer_fetch(payload, wake, 175 - fetch)
                    for invalid in (0, 10):
                        with self.assertRaises(RuntimeError):
                            driver.configure_target(runner, 1600, invalid)
                    with self.assertRaises(RuntimeError):
                        driver.configure_target(runner, 4500, 12)
                    runner.servlet_limit = 256
                    with self.assertRaises(RuntimeError):
                        driver.configure_target(runner, 1600, 12)

    def test_connector_probe_scope_matches_the_two_measured_profiles(self):
        source = Path(__file__).with_name('IssuerConnectorProbe.java')
        with tempfile.TemporaryDirectory() as folder:
            test = Path(folder) / 'ProbeScope.java'
            test.write_text("""
class ProbeScope {
    public static void main(String[] args) {
        if (!IssuerConnectorProbe.supports("striped-keepalive", "64x256", "2", "12")
                || IssuerConnectorProbe.supports("striped-keepalive", "64x128", "2", "12")
                || IssuerConnectorProbe.supports("first-session", "64x128", "2", "12")
                || IssuerConnectorProbe.supports(null, null, null, null)) {
            throw new AssertionError();
        }
        for (String mode : args) {
            if (!IssuerConnectorProbe.supports(mode, "64x128", "2", "12")
                    || IssuerConnectorProbe.supports(mode, "64x256", "2", "12")
                    || IssuerConnectorProbe.supports(mode, "64x128", "1", "12")
                    || IssuerConnectorProbe.supports(mode, "64x128", "2", "0")) {
                throw new AssertionError(mode);
            }
        }
    }
}
""", encoding='utf8')
            subprocess.run(['javac', '-proc:none', '--add-modules', 'jdk.attach', '-d', folder, str(source), str(test)],
                           check=True, timeout=30)
            subprocess.run(['java', '--add-modules', 'jdk.attach', '-cp', folder, 'ProbeScope', *driver.FUSED_MEASUREMENTS],
                           check=True, timeout=20)

    def test_connector_probe_never_accepts_a_different_process_listener_or_an_unavailable_measurement(self):
        process = Mock(pid=123)
        process.poll.return_value = None
        with patch.object(driver.lab, 'check_host'), patch.object(driver.lab, 'execute') as run, \
                patch.dict(driver.lab.PORTS, coupon=23181):
            run.return_value = '123 23181 10000'
            self.assertEqual(driver.observe_keep_alive(process), dict(available=True, port=23181, requests=10000))
            self.assertEqual(run.call_args.args[0][-1], 'perf/chain/IssuerConnectorProbe.java')
            self.assertNotIn('123', run.call_args.args[0])
            for raw, reason in [('123 24181 100', 'listener'), ('999 23181 10000', 'listener'),
                                ('unavailable attach', 'attach'), ('external failure', 'malformed'), ('', 'malformed')]:
                run.return_value = raw
                self.assertEqual(driver.observe_keep_alive(process), dict(available=False, reason=reason))
            run.side_effect = driver.subprocess.TimeoutExpired('java', 20)
            self.assertEqual(driver.observe_keep_alive(process), dict(available=False, reason='timeout'))
            process.poll.return_value = 1
            run.reset_mock()
            self.assertEqual(driver.observe_keep_alive(process), dict(available=False, reason='process'))
            run.assert_not_called()

    def test_missing_or_wrong_connector_limit_preserves_revocation_and_failure_evidence(self):
        runner = driver.ThreadExperiment.__new__(driver.ThreadExperiment)
        runner.phase, runner.save = Mock(), Mock()
        runner.apps = dict(coupon=Mock())
        runner.check_revocations = Mock(return_value=dict(checked=24))
        for result in (dict(available=False, reason='attribute'), dict(available=True, port=23181, requests=100)):
            runner.data = dict(issuer_target=3000, issuer_codec='lz4', issuer_keep_alive_requests=10000)
            runner.name = 'issuer'
            with patch.object(claims.ClaimRunner, 'capture_profiles'), patch.object(driver, 'observe_segments'), \
                    patch.object(driver, 'observe_keep_alive', return_value=result), self.assertRaisesRegex(RuntimeError, 'Tomcat'):
                runner.capture_profiles()
            self.assertEqual(runner.data['revocation_probe']['checked'], 24)
            self.assertEqual(runner.data['keep_alive_probe'], result)
            self.assertEqual(runner.data['observed_keep_alive_requests'], result.get('requests'))
            runner.save.assert_called()

    def test_block_control_changes_only_coupon_partition_routing(self):
        env = dict(ISSUER_CONTROL='blocks', ISSUER_BUCKETS='2', GITHUB_SHA='b' * 40)
        arms = []
        for reference in [False, True]:
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, env), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                subject = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(subject, 3000, 12)
                self.assertEqual(subject.data['issuer_span'], 0 if reference else 4)
                self.assertEqual(subject.data['buckets'], 2)
                arms.append(subject.service_options('coupon', 'coupon', driver.lab.PORTS['coupon']))
        self.assertEqual(set(arms[0]) - set(arms[1]), {'--mall.coupon.issue.partition-by-bucket=true',
                                                       '--mall.coupon.issue.partitions-per-bucket=4'})
        self.assertFalse(set(arms[1]) - set(arms[0]))

    def test_confirmation_attempts_cover_deliveries_and_fallback_cannot_pose_as_routing(self):
        counts = ('mall_coupon_issue_credit_attempts_count{scope="single"} 2\n'
                  'mall_coupon_issue_credit_attempts_sum{scope="single"} 9\n'
                  'mall_coupon_issue_credit_attempts_count{scope="mixed"} 1\n'
                  'mall_coupon_issue_credit_attempts_sum{scope="mixed"} 3\n')
        report = (counts + 'mall_coupon_issue_partition_enabled 1\nmall_coupon_issue_partition_span 4\n'
                  'mall_coupon_issue_partition_routed_total 11\n')
        with patch.object(driver.lab, 'fetch', return_value=report):
            self.assertTrue(driver.routing_ready(4))
            self.assertFalse(driver.routing_ready(2))
        delta = driver.credit_counters(report, 4)
        driver.verify_routing(delta, 4, 11)
        driver.verify_routing(driver.credit_counters(counts, 0), 0, 11)
        for body, span in ((report, 0), (counts, 4), (report, 1), (report.replace(' 9\n', ' 9.1\n'), 4)):
            with self.assertRaises(RuntimeError):
                driver.credit_counters(body, span)
        for field in ['credit_single_sum', 'credit_mixed_sum', 'issuer_routed', 'credit_mixed_count']:
            with self.assertRaises(RuntimeError):
                driver.verify_routing(dict(delta, **{field: 0}), 4, 11)

    def test_producer_control_only_changes_first_send_buffering_and_proves_factory_setting(self):
        env = dict(ISSUER_CONTROL='producer', ISSUER_BUCKETS='2', GITHUB_SHA='c' * 40)
        arms = []
        for reference in [False, True]:
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, env), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                runner = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(runner, 3000, 12)
                delay = runner.data['issuer_producer_ms']
                self.assertEqual(delay, 5 if reference else 20)
                self.assertEqual(runner.data['linger_ms'], 12)
                arms.append(set(runner.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])))
                self.assertEqual(driver.verify_producer(f'mall_coupon_issue_producer_linger_ms {delay}', delay), delay)
        self.assertEqual(arms[0] - arms[1], {'--spring.kafka.producer.properties[linger.ms]=20'})
        self.assertEqual(arms[1] - arms[0], {'--spring.kafka.producer.properties[linger.ms]=5'})
        for value in ['', 'mall_coupon_issue_producer_linger_ms NaN', 'mall_coupon_issue_producer_linger_ms 5']:
            with self.assertRaises(RuntimeError):
                driver.verify_producer(value, 20)

    def test_width_comparison_holds_threads_fixed_and_only_narrows_the_reference(self):
        with patch.dict(driver.os.environ, ISSUER_CONTROL='width'):
            for second in (False, True):
                with patch.object(driver.lab, 'SECOND_STACK', second):
                    self.assertEqual(driver.admission_width(128, 256), 64 if second else 128)
                    for batch, threads in ((64, 256), (128, 128)):
                        with self.assertRaises(RuntimeError):
                            driver.admission_width(batch, threads)

    def test_only_the_first_warmup_can_bind_a_new_timer_to_an_exact_request_count(self):
        key = claims.CLAIM_HTTP_TIMER
        end = {key: dict(count=600, sum=3.25)}
        timer = claims.stage_timers({}, end, True, 600)[key]
        self.assertEqual(timer, dict(count=600, total_ms=3250, mean_ms=5.417, first_snapshot=True))
        for before, fresh, n in [({}, False, 600), ({}, True, 599), ({key: {}}, True, 600)]:
            self.assertNotIn(key, claims.stage_timers(before, end, fresh, n))
        for invalid in (None, -1, float('nan'), float('inf')):
            self.assertNotIn(key, claims.stage_timers({}, {key: dict(count=600, sum=invalid)}, True, 600))
        known = claims.stage_timers({key: dict(count=500, sum=2.5)}, end, True, 100)
        self.assertEqual(known[key], dict(count=100, total_ms=750, mean_ms=7.5))

    def test_http_difference_compares_the_same_receipts_without_clipping_negative_values(self):
        key = 'http_server_requests:POST:/api/coupon/claim/{templateId}/requests:200'
        timer = dict(count=2, total_ms=12.5)
        row = dict(timers={key: timer}, failures={}, accepted=2)
        samples = [(1, 1, 6, 'a'), (2, 3, 13, 'b')]
        self.assertEqual(driver.http_boundary(row, samples), dict(
            count=2, client_total_ms=15, client_mean_ms=7.5, servlet_total_ms=12.5, servlet_mean_ms=6.25, difference_ms=1.25))
        row['writes'] = dict(connections=dict(fresh=dict(total_write_us=1000, count=1),
                                               reused=dict(total_write_us=500, count=1)))
        measured = driver.http_boundary(row, samples)
        self.assertEqual(measured['write_ms'], 0.75)
        self.assertEqual(measured['remaining_ms'], 0.5)
        timer['total_ms'] = 16
        self.assertEqual(driver.http_boundary(row, samples)['difference_ms'], -0.5)
        for change in [dict(timers={}), dict(failures={'timeout': 1}), dict(accepted=1)]:
            self.assertIsNone(driver.http_boundary(dict(row, **change), samples))
        timer['count'] = 1
        self.assertIsNone(driver.http_boundary(row, samples))

    def test_revoked_callers_cannot_replay_a_prior_receipt_or_steal_another_buyers_wallet(self):
        reply = dict(claims=[str(i + 1) if i % 4 in (0, 3) else None for i in range(16)])
        rows = [(driver.REVOCATION_FIRST + i, int(value)) for i, value in enumerate(reply['claims']) if value]
        totals = [16, 8, 8, 8]
        counters = dict(auth_checks=24, auth_keys=24, jwt_checks=24, auth_calls=12)
        proof = driver.validate_revocations(reply, rows, totals, counters, 1000)
        self.assertEqual(proof, dict(issued=8, denied=8, denied_replays=8, checked=24, calls=12, reconciled=True))
        redispatched = dict(counters, auth_checks=32, jwt_checks=32, auth_keys=32)
        self.assertEqual(driver.validate_revocations(reply, rows, totals, redispatched, 1000, True)['checked'], 32)
        with self.assertRaises(RuntimeError):
            driver.validate_revocations(reply, rows, totals, counters, 1000, True)
        with self.assertRaises(RuntimeError):
            driver.validate_revocations(reply, rows, totals, redispatched, 1000)
        for key in counters:
            with self.assertRaises(RuntimeError):
                driver.validate_revocations(reply, rows, totals, dict(counters, **{key: 0}), 1000)
        with self.assertRaises(RuntimeError):
            driver.validate_revocations(reply, rows, totals, counters, 0)
        with self.assertRaises(RuntimeError):
            driver.validate_revocations(reply, rows, [16, 8, 9, 8], counters, 1000)
        with self.assertRaises(RuntimeError):
            driver.validate_revocations(reply, [(rows[0][0] + 1, rows[0][1]), *rows[1:]], totals, counters, 1000)
        reply['claims'][1] = '22'
        with self.assertRaises(RuntimeError):
            driver.validate_revocations(reply, rows, totals, counters, 1000)

    def test_template_split_does_not_mix_identity_or_hide_local_errors_behind_a_correct_total(self):
        parts = []
        samples = []
        for i in range(10):
            rows = [[100 + 2*i + j, 500 + 2*i + j, 1001, 1002] for j in (0, 1)]
            samples.extend([user, 0, 3, str(claim)] for user, claim, *_ in rows)
            parts.append((rows, [2, 2, 2, 2], [[0, 1, 1, 1], [1, 1, 1, 1]], ['0', '2', '0']))
        row = dict(planned=20, seconds=30)
        driver_data = dict(epoch=1000, stop='', failures={}, samples=samples, setup_ms=2)
        self.assertTrue(claims.reconcile_templates(row, 100, driver_data, parts))
        self.assertEqual(row['inventory'], [20, 20, 20, 20])
        self.assertEqual(row['bucket_counts'], [[0, 10, 10, 10], [1, 10, 10, 10]])
        self.assertFalse(claims.reconcile_templates(row, 100, driver_data, parts[::-1]))
        parts[0][3][0] = '1'
        self.assertFalse(claims.reconcile_templates(row, 100, driver_data, parts))

    def test_two_ten_template_arms_only_change_wallet_grouping(self):
        arms = []
        for other in (False, True):
            with patch.object(driver.lab, 'SECOND_STACK', other), patch.dict(
                    driver.os.environ, ISSUER_CONTROL='wallet', ISSUER_BUCKETS='2', GITHUB_SHA='c' * 40), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                runner = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(runner, 1600, 12)
                self.assertEqual(runner.data['template_count'], 10)
                self.assertIs(runner.data['combine_wallets'], not other)
                arms.append(set(runner.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])))
        self.assertEqual(arms[0] - arms[1], {'--mall.coupon.issue.combine-wallets=true'})
        self.assertEqual(arms[1] - arms[0], {'--mall.coupon.issue.combine-wallets=false'})

    def test_wallet_reconciliation_requires_real_group_sizes_and_zero_fallbacks(self):
        body = '''mall_coupon_issue_wallet_grouping 1
mall_coupon_issue_wallet_combined_transactions_total 2
mall_coupon_issue_wallet_combined_rows_total 6
mall_coupon_issue_wallet_combined_lookups_total 3
mall_coupon_issue_wallet_combined_evictions_total 3
mall_coupon_issue_wallet_combined_fallbacks_total 0'''
        counts = driver.wallet_group_counters(body, True)
        counts.update(delivery_count=3, delivery_sum=7)
        driver.verify_wallet_groups(counts, 7, True)
        for change in [dict(wallet_group_fallbacks=1), dict(wallet_group_rows=3), dict(wallet_group_rows=8),
                       dict(wallet_group_transactions=4), dict(delivery_sum=6), dict(wallet_group_lookups=6),
                       dict(wallet_group_evictions=0)]:
            with self.assertRaises(RuntimeError):
                driver.verify_wallet_groups(dict(counts, **change), 7, True)
        with self.assertRaises(RuntimeError):
            driver.verify_wallet_groups(counts, 7, False)
        with self.assertRaises(RuntimeError):
            driver.wallet_group_counters(body, False)

    def test_template_ids_and_diagnostic_scope_are_bounded(self):
        valid = [str(i) for i in range(1, 11)]
        self.assertEqual(claims.cohort_templates(dict(template='1', templates=valid), 10), list(range(1, 11)))
        for bad in (valid[:2], valid[::-1], ['1']*10, [*valid[:-1], '1 OR 1=1'], [*valid[:-1], '0']):
            with self.assertRaises(RuntimeError):
                claims.cohort_templates(dict(template='1', templates=bad), 10)
        for other in (False, True):
            with patch.object(driver.lab, 'SECOND_STACK', other), patch.dict(
                    driver.os.environ, ISSUER_CONTROL='templates', ISSUER_BUCKETS='2'):
                runner = Mock(data={}, direct_batch=64, servlet_limit=256)
                driver.configure_target(runner, 1600, 12)
                self.assertEqual(runner.data['template_count'], 10 if other else 1)
                with self.assertRaises(RuntimeError):
                    driver.configure_target(runner, 4000, 12)

    def test_revocation_pair_preserves_individual_identity_checks_and_the_admission_width(self):
        env = dict(ISSUER_CONTROL='revocation', ISSUER_BUCKETS='2', GITHUB_SHA='c' * 40)
        arms = []
        for reference in [False, True]:
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, env), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                runner = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(runner, 3000, 12)
                self.assertEqual(runner.data['revocation_wait_us'], 0 if reference else 1000)
                arms.append(set(runner.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])))
        self.assertEqual(arms[0] - arms[1], {'--mall.coupon.issue.revocation-wait-us=1000'})
        self.assertEqual(arms[1] - arms[0], {'--mall.coupon.issue.revocation-wait-us=0'})

    def test_a_group_is_not_a_buyer_and_wide_calls_count_real_keys(self):
        payload = """mall_auth_claim_wait_us 1000
mall_auth_claim_revocation_seconds_count 130
mall_auth_claim_verify_seconds_count 130
mall_auth_claim_lookup_size_count 50
mall_auth_claim_lookup_size_sum 130
mall_coupon_issue_batch_wide_count{threshold="64"} 1
mall_coupon_issue_batch_wide_sum{threshold="64"} 100
mall_auth_claim_revocation_seconds_sum 0.22
mall_auth_claim_verify_seconds_sum 0.02"""
        delta = driver.auth_counters(payload, 1000)
        delta.update(admission_count=2)
        driver.verify_auth(delta, 130, 1000, 128)
        self.assertEqual(delta['auth_us'], 220000)
        for k in ['jwt_checks', 'auth_checks', 'auth_calls', 'auth_keys', 'large_calls', 'large_rows']:
            with self.assertRaises(RuntimeError):
                driver.verify_auth(dict(delta, **{k: 0}), 130, 1000, 128)
        with self.assertRaises(RuntimeError):
            driver.verify_auth(delta, 130, 0, 128)
        with self.assertRaises(RuntimeError):
            driver.verify_auth(delta, 130, 1000, 64)
        with self.assertRaises(RuntimeError):
            driver.auth_counters(payload, 0)

    def test_bucket_view_changes_neither_routing_nor_locking_mode(self):
        env = dict(ISSUER_CONTROL='view', ISSUER_BUCKETS='2', GITHUB_SHA='c' * 40)
        arms = []
        for reference in [False, True]:
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, env), patch.object(
                    driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
                runner = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(runner, 3000, 12)
                self.assertEqual(runner.data['issuer_view'], not reference)
                self.assertEqual(runner.data['issuer_span'], 4)
                arms.append(set(runner.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])))
        self.assertEqual(arms[0] - arms[1], {'--mall.coupon.issue.combined-bucket-view=true'})
        self.assertEqual(arms[1] - arms[0], {'--mall.coupon.issue.combined-bucket-view=false'})
        count = driver.fresh_views('mall_coupon_issue_ledger_bucket_fresh_total 10')
        driver.verify_views(dict(fresh_views=count), True, 10)
        for enabled, total in [(True, 9), (False, 1)]:
            with self.assertRaises(RuntimeError):
                driver.verify_views(dict(fresh_views=total), enabled, 10)
        with self.assertRaises(RuntimeError):
            driver.fresh_views('')

    def test_compression_control_only_changes_producer_encoding(self):
        with patch.object(driver.lab, 'SECOND_STACK', True), patch.dict(driver.os.environ, ISSUER_CONTROL='compression'):
            subject = Mock(data={})
            driver.configure_target(subject, 2250, 12)
            self.assertEqual('none', subject.data['issuer_codec'])
            self.assertEqual(384, subject.data['issuer_initial_mib'])
            self.assertEqual(512, subject.data['issuer_redo_mib'])
            self.assertEqual(8, subject.data['batch_wake_size'])

    def test_only_the_isolated_coupon_heap_starts_at_the_existing_maximum(self):
        for reference in (False, True):
            with patch.object(driver.lab, 'SECOND_STACK', reference), patch.dict(driver.os.environ, ISSUER_CONTROL='heap'):
                subject = Mock(data={})
                driver.configure_target(subject, 2250, 12)
                args = driver.lab.issuer_heap_args(subject.data, 'coupon')
                self.assertEqual(['-Xms128m' if reference else '-Xms384m', '-Xmx384m'], args)
                self.assertEqual(driver.lab.issuer_heap_args(subject.data, 'order'), ['-Xms128m', '-Xmx384m'])
                self.assertEqual(8, subject.data['batch_wake_size'])
        for bad in (0, 640, '384', 384.0):
            with self.assertRaises(RuntimeError):
                driver.lab.issuer_heap_args(dict(issuer_initial_mib=bad, issuer_target=2250), 'coupon')
        flags = '-XX:InitialHeapSize=134217728 -XX:MaxHeapSize=402653184 -XX:+UseG1GC'
        self.assertEqual(driver.lab.issuer_heap_limits(flags, 128)['MaxHeapSize'], 384 * 1024**2)
        for bad in ('', flags + ' ' + flags, flags.replace('402653184', '805306368')):
            with self.assertRaises(RuntimeError):
                driver.lab.issuer_heap_limits(bad, 128)

    @patch.dict(driver.os.environ, ISSUER_CONTROL='none', ISSUER_BUCKETS='1')
    def test_redo_control_holds_the_request_parameters_constant(self):
        self.assertEqual(driver.lab.issuer_redo_options(dict(workload='smoke')), [])
        for invalid in (0, 256, '100', 100.0):
            with self.assertRaises(RuntimeError):
                driver.lab.issuer_redo_options(dict(issuer_target=2250, issuer_redo_mib=invalid))
        with patch.object(driver.lab, 'SECOND_STACK', True), patch.dict(driver.os.environ, ISSUER_CONTROL='redo'):
            subject = Mock(data={})
            driver.configure_target(subject, 2250, 12)
            self.assertEqual(['--innodb-redo-log-capacity=100M'], driver.lab.issuer_redo_options(subject.data))
            self.assertEqual(8, subject.data['batch_wake_size'])
        with patch.object(driver.lab, 'SECOND_STACK', False):
            subject = Mock(data={})
            driver.configure_target(subject, 2250, 12)
            self.assertEqual(['--innodb-redo-log-capacity=512M'], driver.lab.issuer_redo_options(subject.data))
            self.assertEqual(8, subject.data['batch_wake_size'])

    def test_reference_stack_cannot_replace_a_candidate_report(self):
        with patch.object(driver.lab, 'SECOND_STACK', True), patch.dict(driver.os.environ, ISSUER_CONTROL='wake'):
            subject = Mock(data={})
            driver.configure_target(subject, 2250, 12)
            self.assertEqual('reference-2250', subject.data['variant'])
            self.assertEqual(24, subject.data['batch_wake_size'])
            self.assertEqual(driver.fast_rates(2250), subject.direct_rates)

    @patch.dict(driver.os.environ, ISSUER_BUCKETS='1', ISSUER_CONTROL='none')
    def test_fast_wait_changes_only_the_bounded_admission_budget(self):
        for wait in (0, 12):
            runner = Mock(data=dict(fetch_ms=75, direct_batch=64))
            driver.configure_target(runner, 2000, wait)
            self.assertEqual(runner.ahead_mode, 'ahead')
            self.assertEqual(runner.snapshot_mode, 'reuse')
            self.assertEqual(runner.data, dict(fetch_ms=75, direct_batch=64, buckets=1, revocation_wait_us=1000, issuer_view=False, issuer_span=0, variant='fast-2000',
                                               issuer_target=2000, linger_ms=wait, ahead_mode='ahead',
                                               snapshot_mode='reuse', requested_sql_cache_limit=8192,
                                               issue_fetch_min_bytes=32768, batch_wake_size=8,
                                               issuer_codec='lz4', issuer_producer_ms=20, issuer_initial_mib=384, issuer_redo_mib=512, issuer_control='none'))
            self.assertEqual(runner.direct_rates, driver.fast_rates(2000))
        with self.assertRaises(RuntimeError):
            driver.configure_target(Mock(), 2000, 100)

    def test_tcp_observation_never_treats_unavailable_or_reset_counters_as_zero(self):
        header = 'TcpExt: ListenOverflows ListenDrops TCPSynRetrans Other\n'
        a = driver.tcp_stats(header + 'TcpExt: 5 9 7 6')
        b = driver.tcp_stats(header + 'TcpExt: 8 1 9 10')
        self.assertEqual({'ListenOverflows': 3, 'TCPSynRetrans': 2}, driver.tcp_delta(a, b))
        self.assertEqual({}, driver.tcp_stats(header + 'TcpExt: 3 4'))
        self.assertEqual({}, driver.tcp_delta(a, {}))

    def test_only_burst_requests_a_larger_listen_queue_and_checks_the_live_socket(self):
        socket = 'LISTEN 0 1536 [::ffff:127.0.0.1]:23181 *:*'
        self.assertEqual(dict(backlog=1536, somaxconn=4096), driver.listener_capacity(socket, 23181, 4096))
        for bad in ('', socket.replace('1536', '100'), socket.replace('23181', '23180'),
                    socket.replace('1536', '-1'), socket + chr(10) + socket):
            with self.assertRaises(RuntimeError):
                driver.listener_capacity(bad, 23181, 4096)
        with self.assertRaises(RuntimeError):
            driver.listener_capacity(socket, 23181, 128)
        with patch.object(driver.lab, 'SECOND_STACK', False), patch.dict(
                driver.os.environ, ISSUER_CONTROL='none', ISSUER_BUCKETS='2', GITHUB_SHA='c' * 40), patch.object(
                driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))), driver.ExitStack() as stack:
            options = []
            for target in (4000, 10000):
                runner = driver.ThreadExperiment(stack, 256, pacing='tick', fast_batch=64)
                driver.configure_target(runner, target, 12)
                options.append(set(runner.service_options('coupon', 'coupon', driver.lab.PORTS['coupon'])))
            self.assertFalse(options[0] - options[1])
            extras = options[1] - options[0]
            self.assertIn('--server.tomcat.accept-count=1536', extras)
            self.assertIn('--server.tomcat.accesslog.enabled=true', extras)
            self.assertTrue(all(v.startswith('--server.tomcat.') for v in extras))

    def test_buffered_access_log_preserves_partial_lines_and_detects_missing_requests(self):
        from io import BytesIO
        folder = Mock()
        path = Mock()
        folder.__truediv__ = Mock(return_value=path)
        path.is_file.return_value = True
        raw = [b'- 3 7 200\n1 10 18 200\n0 8 1']
        def stat():
            return Mock(st_size=len(raw[0]))
        path.stat.side_effect = stat
        path.open.side_effect = lambda *_: BytesIO(raw[0])
        reply = dict(samples=[1, 2])
        with patch.object(driver.time, 'sleep') as pause, patch.object(driver, 'connection_evidence') as evidence:
            def flush(_):
                if pause.call_count == 50:
                    raw[0] += b'5 200\n'
            pause.side_effect = flush
            driver.read_connection_log(folder, reply)
            evidence.assert_called_once_with(reply, {0: (8, 15), 1: (10, 18)})
            self.assertEqual(2, path.open.call_count)
            raw[0] = b'1 10 18 200\n'
            with self.assertRaisesRegex(RuntimeError, '1/2'):
                driver.read_connection_log(folder, reply)

    def test_socket_trace_pairs_by_index_and_preserves_clock_residuals(self):
        logs = driver.timing_map(['- 10 11 200', '1 1004 1008 200', '0 1002 1006 202'], 2)
        reply = dict(epoch=1000, samples=[[10, 0, 7, '11'], [11, 1, 10, '12']],
                     trial=dict(connected=768, timings=[[0, 0, 2500], [0, 2, 500]], prepare_ms=15),
                     issue_times={10: (1004, 1020), 11: (1005, 1700)})
        result = driver.connection_evidence(reply, logs)['arms']
        self.assertEqual(1, result['cold']['timely'])
        self.assertEqual(-0.5, result['opened']['ms']['write_to_parse']['mean'])
        self.assertEqual(4, result['reused']['ms']['service']['mean'])
        self.assertEqual(2, result['reused']['ms']['response']['mean'])
        self.assertEqual(8, result['cold']['ms']['http']['mean'])
        for bad in (['0 1 2 200'] * 2, ['1 1 2 500'], ['2 1 2 202'], ['1 2 1 200']):
            with self.assertRaises(RuntimeError):
                driver.timing_map(bad, 2)
        with self.assertRaises(RuntimeError):
            driver.connection_evidence(reply, {0: (1002, 1006)})
        reply['trial']['timings'][0][1] = 1
        with self.assertRaises(RuntimeError):
            driver.connection_evidence(reply, logs)

    def test_async_authentication_counts_dispatches_but_admission_counts_buyers(self):
        evidence = dict(auth_checks=1200, jwt_checks=1200, auth_keys=1200, auth_calls=1198, auth_us=1000, jwt_us=500,
                        worker_submissions=600, admission_count=10, large_calls=0, large_rows=0)
        driver.verify_auth(evidence, 600, 1000, 64, True)
        for change in (dict(auth_checks=600), dict(jwt_checks=1199), dict(auth_keys=1201), dict(auth_calls=74),
                       dict(worker_submissions=599), dict(admission_count=9)):
            with self.assertRaises(RuntimeError):
                driver.verify_auth(dict(evidence, **change), 600, 1000, 64, True)
        with self.assertRaises(RuntimeError):
            driver.verify_auth(evidence, 600, 1000, 64)

    def test_async_burst_is_explicit_and_keeps_real_worker_checks(self):
        with patch.object(driver.lab, 'SECOND_STACK', False), patch.dict(
                driver.os.environ, ISSUER_CONTROL='none', ISSUER_BUCKETS='2'):
            base = Mock(data={}, direct_batch=64, servlet_limit=256)
            driver.configure_target(base, 4000, 12)
            with self.assertRaises(RuntimeError):
                driver.enable_async_burst(base)
            driver.configure_target(base, 10000, 12)
            driver.enable_async_burst(base)
            self.assertEqual('async', base.admission_arm)
            self.assertEqual('async', base.data['admission_arm'])
            with self.assertRaises(RuntimeError):
                claims.verify_admission_arm('', True)

    def test_burst_is_bounded_and_cannot_count_as_sustained(self):
        self.assertNotIn(10000, driver.FAST_TARGETS)
        self.assertLess(10000 * 15, claims.SLOT_STRIDE)
        with patch.object(driver.lab, 'SECOND_STACK', False), patch.dict(
                driver.os.environ, ISSUER_CONTROL='none', ISSUER_BUCKETS='2'):
            runner = Mock(data={}, direct_batch=64, servlet_limit=256)
            driver.configure_target(runner, 10000, 12)
            self.assertTrue(runner.data['burst_only'])
            self.assertFalse(runner.direct_rates)
            with self.assertRaises(RuntimeError):
                driver.configure_target(runner, 10000, 0)
        rows = [dict(kind='warmup')]
        def stage(kind, rate, seconds):
            n = rate * seconds
            rows.append(dict(kind=kind, rate=rate, seconds=seconds, planned=n, audited=True,
                             stop='', failures={}, launched=n, accepted=n, delivered=n,
                             within_500ms=n, scheduled_within_500ms=n))
            return True
        self.assertTrue(claims.run_burst(stage, rows))
        self.assertEqual([(r['kind'], r['rate'], r['seconds']) for r in rows[1:]],
                         [('probe', rate, 30) for rate in (100, 200, 400, 600, 1000)] + [('burst', 10000, 15)])
        sample = dict(stages=rows, passed=True, confirmed_rate=None, burst_only=True)
        driver.require_target(sample, 10000)
        with self.assertRaises(RuntimeError):
            driver.require_target(sample, 4000)
        for changed in (dict(audited=False), dict(scheduled_within_500ms=148499),
                        dict(stop='scheduler'), dict(launched=149999)):
            with self.assertRaises(RuntimeError):
                driver.require_target(dict(sample, stages=[*rows[:-1], dict(rows[-1], **changed)]), 10000)
        def late(kind, rate, seconds):
            stage(kind, rate, seconds)
            rows[-1]['scheduled_within_500ms'] = 0
            return True
        self.assertFalse(claims.run_burst(late, rows))
        self.assertEqual(len(rows), 8)
        calls = []
        self.assertFalse(claims.run_burst(lambda *args: calls.append(args) or False, []))
        self.assertEqual(calls, [('probe', 100, 30)])

    def test_only_the_requested_rate_has_a_long_stage_in_fast_mode(self):
        self.assertEqual(driver.fast_rates(4000)[-2:], (3000, 4000))
        self.assertEqual(driver.fast_rates(4500), (*driver.fast_rates(4000), 4500))
        self.assertEqual(len(driver.fast_rates(4500)) + 4, 16)
        self.assertLess(max(driver.FAST_TARGETS) * 60, claims.SLOT_STRIDE)
        self.assertLess(800000000 + 16 * claims.SLOT_STRIDE, driver.REVOCATION_FIRST)
        for target in driver.FAST_TARGETS:
            self.assertLessEqual(len(driver.fast_rates(target)) + 4, 16)
            calls = []
            steps = driver.fast_rates(target)
            self.assertEqual(list(steps), sorted(set(steps)))
            self.assertEqual(target, steps[-1])
            result = claims.direct_capacity(lambda kind, rate, seconds: calls.append((kind, rate, seconds)) or True,
                                            rates=steps, fallback=False)
            self.assertEqual(result, target)
            self.assertEqual([('repeat', target, 60)], [call for call in calls if call[0] == 'repeat'])

    def test_4500_never_runs_as_a_default_or_unpaired_promotion(self):
        for control in ('none', *driver.PAIRED_CONTROLS):
            with patch.dict(driver.os.environ, ISSUER_CONTROL=control, ISSUER_BUCKETS='2'), \
                    patch.object(driver.lab, 'SECOND_STACK', False):
                runner = Mock(data=dict(partitions=8, issue_workers=2), direct_batch=64, servlet_limit=256)
                if control in driver.PACING_CONTROLS:
                    driver.configure_target(runner, 4500, 12)
                    self.assertEqual(runner.direct_rates[-2:], (4000, 4500))
                else:
                    with self.assertRaisesRegex(RuntimeError, 'striped diagnostic'):
                        driver.configure_target(runner, 4500, 12)
        calls = []
        self.assertIsNone(claims.direct_capacity(lambda *args: calls.append(args) or args[1] < 4000,
                                                 rates=driver.fast_rates(4500), fallback=False))
        self.assertEqual(calls[-1], ('probe', 4000, 30))
        rows = [dict(kind=kind, rate=4500, seconds=seconds, qualified=True, audited=True, stop='', failures={},
                     scheduled_within_500ms=4500 * seconds * 99 // 100) for kind, seconds in [('probe', 30), ('repeat', 60)]]
        result = dict(passed=True, confirmed_rate=4500, stages=rows)
        driver.require_target(result, 4500)
        for row in rows:
            with patch.dict(row, scheduled_within_500ms=row['scheduled_within_500ms'] - 1), \
                    self.assertRaisesRegex(RuntimeError, 'Scheduled'):
                driver.require_target(result, 4500)

    def test_fast_probe_stops_on_overload_and_never_substitutes_a_lower_rate(self):
        calls = []
        def overloaded(kind, rate, seconds):
            calls.append((kind, rate, seconds))
            return rate < 2000
        self.assertIsNone(claims.direct_capacity(overloaded, rates=driver.fast_rates(2000), fallback=False))
        self.assertEqual([('probe', rate, 30) for rate in (100, 200, 400, 600, 1000, 1600, 2000)], calls)
        calls.clear()
        self.assertIsNone(claims.direct_capacity(lambda kind, rate, seconds: calls.append(rate) or rate < 400,
                                                 rates=driver.fast_rates(2250), fallback=False))
        self.assertEqual([100, 200, 400], calls)
        calls.clear()
        self.assertEqual(2000, claims.direct_capacity(lambda kind, rate, seconds: calls.append((rate, seconds)) or True,
                                                     rates=driver.fast_rates(2000), fallback=False))
        self.assertEqual([(2000, 30), (2000, 60)], calls[-2:])
        with self.assertRaises(RuntimeError):
            driver.fast_rates(13000)
        rows = [dict(kind=kind, rate=2000, seconds=duration, qualified=True, audited=True, stop='', failures={},
                     scheduled_within_500ms=2000 * duration) for kind, duration in [('probe', 30), ('repeat', 60)]]
        sample = dict(passed=True, confirmed_rate=2000, stages=rows)
        driver.require_target(sample, 2000)
        rows[1]['scheduled_within_500ms'] = 118799
        with self.assertRaises(RuntimeError):
            driver.require_target(sample, 2000)
        with self.assertRaises(RuntimeError):
            driver.require_target(dict(sample, confirmed_rate=600), 2000)

    def test_requires_all_writes_and_disallows_early_or_late_sends(self):
        writes = dict(pacing='tick', observed=2, early=0, past_end=0, max_delay_us=1100, end_margin_us=320)
        traffic = dict(samples=[1, 2], writes=writes, stop='', failures={})
        row = {}
        driver.record_writes(row, traffic, 'tick')
        self.assertEqual(row['writes'], writes)
        for invalid in [dict(pacing='loop'), dict(observed=1), dict(early=1), dict(past_end=1, end_margin_us=-1),
                        dict(max_delay_us=-2), dict(end_margin_us=-8), dict(observed=True)]:
            with self.assertRaises(RuntimeError):
                driver.record_writes({}, dict(traffic, writes={**writes, **invalid}), 'tick')
        late = dict(writes, past_end=1, end_margin_us=-2)
        driver.record_writes({}, dict(traffic, writes=late, stop='scheduler'), 'tick')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 256, pacing='tick', ahead='ahead')

    @patch.dict(driver.os.environ, ISSUER_CONTROL='none', ISSUER_BUCKETS='1')
    def test_promotable_profiles_preserve_the_same_arrivals_and_deadline(self):
        with patch.dict(driver.os.environ, GITHUB_SHA='a'*40), patch.object(
                driver.os, 'sched_getaffinity', create=True, return_value=set(range(4))):
            for batch, threads in ((64, 128), (64, 256), (128, 256)):
                with driver.ExitStack() as stack:
                    subject = driver.ThreadExperiment(stack, threads, pacing='tick', fast_batch=batch)
                    driver.configure_target(subject, 2250, 12)
                    self.assertEqual(batch, subject.direct_batch)
                    self.assertEqual(subject.data['direct_batch'], batch)
                    self.assertEqual(subject.data['servlet_limit'], threads)
                    self.assertEqual(subject.data['inflight_limit'], 1536)
                    self.assertEqual(subject.data['linger_ms'], 12)
                    self.assertEqual(subject.data['fetch_ms'], 75)
                    self.assertEqual(subject.direct_rates, driver.fast_rates(2250))
                    self.assertEqual(subject.data['limit_arm'], 'direct')

    def test_wider_pair_requires_the_prepared_path_and_complete_speculative_groups(self):
        claims.validate_pair(128, None, 'prepared', 'prepared', 'both')
        for arm in (None, 'reference', 'quota'):
            with self.assertRaises(RuntimeError):
                claims.validate_pair(128, None, 'prepared', 'prepared', arm)
        for threads, width, pace in [(128, 128, 'tick'), (256, 96, 'tick'), (256, 128, 'loop')]:
            with self.assertRaises(RuntimeError):
                driver.ThreadExperiment(None, threads, pacing=pace, fast_batch=width)
        delta = dict(ahead_started=128, ahead_used=128, ahead_skipped=0, ahead_unavailable=0, preflight_fresh=128)
        timers = {'mall_coupon_issue_wait:admission_ahead': dict(count=1)}
        driver.verify_ahead(dict(delta=delta, timers=timers), 128)
        for key in ('ahead_started', 'ahead_used', 'ahead_skipped'):
            with self.assertRaises(RuntimeError):
                driver.verify_ahead(dict(delta={**delta, key: 64}, timers=timers), 128)

    def test_overlap_only_counts_full_batches_with_evidence(self):
        payload = ('mall_coupon_issue_ahead_enabled 1\n'
                   'mall_coupon_issue_ahead_total{outcome="started"} 128\n'
                   'mall_coupon_issue_ahead_total{outcome="used"} 64\n'
                   'mall_coupon_issue_ahead_total{outcome="skipped"} 0\n'
                   'mall_coupon_issue_ahead_total{outcome="unavailable"} 0')
        self.assertEqual({}, driver.ahead_counters('', 'inline'))
        with self.assertRaises(RuntimeError):
            driver.ahead_counters(payload, 'inline')
        with self.assertRaises(RuntimeError):
            driver.ahead_counters('', 'ahead')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 256, preflight='separate', ahead='ahead')
        delta = dict(driver.ahead_counters(payload, 'ahead'), preflight_fresh=87)
        timers = {'mall_coupon_issue_wait:admission_ahead': dict(count=1)}
        driver.verify_ahead(dict(delta=delta, timers=timers))
        for key, bad in [('ahead_started', 0), ('ahead_used', 65), ('ahead_unavailable', 1), ('preflight_fresh', 63)]:
            with self.assertRaises(RuntimeError):
                driver.verify_ahead(dict(delta={**delta, key: bad}, timers=timers))
        with self.assertRaises(RuntimeError):
            driver.verify_ahead(dict(delta=delta, timers={}))

    def test_preflight_proves_first_time_coverage_without_silent_fallback(self):
        payload = ('mall_coupon_issue_preflight_enabled 1.0\n'
                   'mall_coupon_reconcile_page_size 1024.0\n'
                   'mall_coupon_issue_preflight_requests_total{outcome="fresh"} 99\n'
                   'mall_coupon_issue_preflight_requests_total{outcome="history"} 0\n'
                   'mall_coupon_issue_preflight_requests_total{outcome="failed"} 0')
        observed = driver.preflight_counters(payload, 'combined')
        delta = dict(observed, admission_sum=100, admission_count=4, ledger_lookups=0)
        timers = {'mall_coupon_issue_wait:admission_prelock': dict(count=3, mean_ms=1)}
        driver.verify_preflight(dict(delta=delta, timers=timers), 'combined')
        with self.assertRaises(RuntimeError):
            driver.verify_preflight(dict(delta=delta, timers={}), 'combined')
        for field, invalid in [('preflight_failed', 1), ('preflight_history', 1), ('ledger_lookups', 1),
                               ('preflight_fresh', 0), ('preflight_fresh', 101)]:
            with self.assertRaises(RuntimeError):
                driver.verify_preflight(dict(delta={**delta, field: invalid}, timers=timers), 'combined')
        with self.assertRaises(RuntimeError):
            driver.verify_preflight(dict(delta=delta, timers=timers), 'separate')
        with self.assertRaises(RuntimeError):
            driver.preflight_counters(payload, 'separate')
        for invalid in (payload.splitlines()[0], payload.replace('1024', '256'), payload.replace('99', '-1')):
            with self.assertRaises(RuntimeError):
                driver.preflight_counters(invalid, 'combined')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 256, 'reuse', 'combined')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 512, preflight='separate')

    def test_observed_snapshot_source_and_recovery_are_distinct(self):
        payload = ('mall_coupon_issue_reuse_verified 1.0\n'
                   'mall_coupon_issue_wallet_snapshot_total{source="verified"} 300\n'
                   'mall_coupon_issue_wallet_snapshot_total{source="decoded"} 0')
        observed = driver.snapshot_counters(payload, 'reuse')
        delta = dict(observed, retry=0, dispatch_failed=0)
        row = dict(delta=delta, delivered=300, stop='')
        driver.verify_source(row, 'reuse')
        with self.assertRaises(RuntimeError):
            driver.verify_source(row, 'decode')
        with self.assertRaises(RuntimeError):
            driver.snapshot_counters(payload, 'decode')
        with self.assertRaises(RuntimeError):
            driver.snapshot_counters(payload.splitlines()[0], 'reuse')
        delta.update(snapshot_decoded=1, snapshot_verified=299)
        with self.assertRaises(RuntimeError):
            driver.verify_source(row, 'reuse')
        delta['retry'] = 1
        driver.verify_source(row, 'reuse')
        delta.update(snapshot_decoded=300, snapshot_verified=0, retry=0)
        driver.verify_source(row, 'decode')
        with self.assertRaises(RuntimeError):
            driver.verify_source(row, 'reuse')
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 1536, 'reuse')


    def test_observation_is_scoped_to_the_driver_window_and_not_cumulative(self):
        path = Mock()
        path.read_text.return_value = "VmRSS: 3072 kB\nName: java\nThreads: 42\n"
        sample = driver.read_process(path)
        stop = Mock()
        stop.wait.side_effect = [False, True]
        self.assertEqual(sample, driver.observe(stop, path)[0][1])
        outside = dict(threads=2000, rss_kib=1000000)
        records = [(99, outside), (100, sample), (109, dict(threads=12, rss_kib=4096)), (110, outside)]
        self.assertEqual(dict(samples=2, peak_threads=42, peak_rss_mib=4), driver.summarize(records, 100, 110))
        self.assertEqual(dict(samples=0), driver.summarize(records, 101, 103))
        for text in ('VmRSS: 3 kB', 'Threads: 4', 'Threads: 4\nVmRSS: 123 MB'):
            path.read_text.return_value = text
            with self.assertRaises(RuntimeError):
                driver.read_process(path)

    def test_actual_servlet_budget_is_verified_separately_from_clients_and_admission(self):
        cap = claims.UNREACHABLE_LIMIT
        for width in driver.THREAD_LIMITS:
            payload = (f'mall_coupon_claim_local_concurrency {cap}\nmall_coupon_issue_admission_capacity {cap}\n'
                       f'mall_coupon_issue_admission_active 0\nmall_coupon_issue_admission_peak 123\n'
                       f'tomcat_threads_config_max_threads{{name="http-nio"}} {width}')
            observed = claims.admission_snapshot(payload, cap, width)
            self.assertEqual(width, observed['threads'])
            with self.assertRaises(RuntimeError):
                claims.admission_snapshot(payload, cap, width + 1)
            with self.assertRaises(RuntimeError):
                claims.admission_snapshot(payload, width, width)
        self.assertEqual(1536, claims.WIDE_CLIENT)
        with self.assertRaises(RuntimeError):
            driver.ThreadExperiment(None, 4096)

    def test_schedule_delay_includes_time_before_actual_launch_and_treats_the_boundary_as_inclusive(self):
        rows = [(101, 55, 10100, 10502), (100, 56, 10200, 10500)]
        stats = claims.schedule_evidence(100, 1000, rows, 10000)
        self.assertEqual(1, stats['scheduled_within_500ms'])
        self.assertEqual(501, stats['scheduled_to_confirm_ms']['p99'])
        self.assertEqual(500, stats['scheduled_to_confirm_ms']['p50'])
