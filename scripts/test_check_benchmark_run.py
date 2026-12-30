import unittest
from copy import deepcopy
from pathlib import Path

from scripts.check_benchmark_run import validate, verify_sample


class BenchmarkProofTest(unittest.TestCase):
    def setUp(self):
        self.revision = '4' * 40
        self.run = dict(event='workflow_dispatch', head_repository=dict(full_name='team/store'),
                        head_branch='ai/bench-foo', path='.github/workflows/checkout-performance.yml',
                        head_sha=self.revision, status='completed', conclusion='success')
        self.data = dict(revision=self.revision, revocation_wait_us=1000,
                         revocation_probe=dict(issued=8, denied=8, denied_replays=8, checked=24, calls=12, reconciled=True),
                         buckets=1, issuer_view=False, issuer_span=0, ahead_mode='ahead', workload='claims', phase='finished', passed=True, variant='fast-2000',
                         snapshot_mode='reuse', confirmed_rate=2000, issuer_target=2000, qualified_waits=0, linger_ms=0, limit_arm='direct', inflight_limit=1536, servlet_limit=128, direct_batch=64,
                         issuer_producer_ms=20, issuer_bound_producer_ms=20, issuer_codec='lz4', issuer_logs=dict(codec='lz4', replicas=3, partitions=8,
                             partition_bytes=[10000] * 8, bytes_per_replica=80000, total_bytes=240000),
                         issuer_initial_mib=384, issuer_heap=dict(InitialHeapSize=384 * 1024**2, MaxHeapSize=384 * 1024**2),
                         issuer_control='none', issuer_redo_mib=512, issuer_redo_bytes=512 * 1024**2,
                         batch_wake_size=8, second_stack=False, requested_sql_cache_limit=8192, issue_fetch_min_bytes=32768, fetch_ms=75,
                         guards=dict(enforced=None, concurrency=2147483647),
                         durability=dict(mysql=['1', '1', '1', 'ON'], redis='AOF everysec', acks='all', min_isr=2, replicas=3),
                         stages=[])
        for kind, duration in [('probe', 30), ('repeat', 60)]:
            n = duration * 2000
            self.data['stages'].append(dict(kind=kind, seconds=duration, rate=2000, qualified=True, bucket_counts=[],
                                            admission_before=dict(threads=128), admission_after=dict(threads=128),
                                            client_limit=1536, delta=dict(dispatch_created=n, dispatch_decoded=0,
                                                                         auth_keys=n, jwt_checks=n, auth_checks=n, auth_calls=n//2,
                                                                         auth_us=n, jwt_us=n, large_calls=0, large_rows=0,
                                                                         admission_sum=n, admission_count=n//40,
                                                                         delivery_reads=n, snapshot_verified=n, snapshot_decoded=0,
                                                                         publisher_queued=n, publisher_started=n,
                                                                         publisher_inline=0, publisher_abandoned=0, publisher_depth=0,
                                                                         ahead_started=64, ahead_used=64, ahead_unavailable=0),
                                            audited=True, failures={}, stop='', launched=n, accepted=n,
                                            delivered=n, planned=n, inventory=[n] * 4, redis=['0', str(n), '0'],
                                            within_500ms=n, scheduled_within_500ms=n,
                                            writes=dict(observed=n, early=0, past_end=0)))

    def test_rejects_other_branches_revisions_and_incomplete_or_failed_runs(self):
        args = ('team/store', 'ai/bench-foo', self.revision)
        validate(self.run, *args)
        for key, bad in [('head_sha', '8' * 40), ('status', 'in_progress'), ('path', 'another'),
                         ('head_branch', 'main'), ('event', 'push'), ('conclusion', 'failure'),
                         ('head_repository', dict(full_name='outside/store'))]:
            with self.assertRaises(ValueError):
                validate({**self.run, key: bad}, *args)

    def test_rejects_missing_checks_or_unexercised_group_reads(self):
        for key in ['auth_checks', 'jwt_checks', 'auth_calls', 'auth_keys', 'large_rows', 'large_calls']:
            invalid = deepcopy(self.data)
            invalid['stages'][1]['delta'][key] = 1
            with self.assertRaises(ValueError):
                verify_sample(invalid, self.revision, 2000)

    def test_wait_must_match_the_selected_candidate_and_have_runtime_observations(self):
        enabled = dict(self.data, linger_ms=12, qualified_waits=40)
        verify_sample(enabled, self.revision, 2000, 12)
        with self.assertRaises(ValueError):
            verify_sample(enabled, self.revision, 2000, 0)
        with self.assertRaises(ValueError):
            verify_sample(dict(enabled, qualified_waits=0), self.revision, 2000, 12)

    def test_approved_width_has_to_match_runtime_workers_and_prefetched_groups(self):
        sample = deepcopy(self.data)
        sample.update(direct_batch=128, servlet_limit=256)
        for r in sample['stages']:
            r['admission_before']['threads'] = r['admission_after']['threads'] = 256
            r['delta'].update(ahead_used=128, ahead_started=128)
        verify_sample(sample, self.revision, 2000, 0, '128x256')
        for profile in ('64x128', '64x256', '128x128'):
            with self.assertRaises(ValueError):
                verify_sample(sample, self.revision, 2000, 0, profile)
        sample['stages'][-1]['delta']['ahead_used'] = 64
        with self.assertRaises(ValueError):
            verify_sample(sample, self.revision, 2000, 0, '128x256')

    def test_two_buckets_must_balance_and_recheck_each_admission_batch(self):
        sample = deepcopy(self.data)
        sample.update(buckets=2, issuer_view=True, issuer_span=4, partitions=8, assignment=[4, 4], issue_workers=2)
        for row in sample['stages']:
            n = row['planned']
            row['delta'].update(issuer_routed=n, credit_single_sum=n, credit_single_count=500,
                                credit_mixed_count=0, credit_mixed_sum=0)
            row['bucket_counts'] = [[i, n//2, n//2, n//2] for i in range(2)]
            row['delta'].update(preflight_fresh=n, ledger_summaries=0,
                                ledger_bucket_reads=n//40, hits_batch_quota_read=n//40, fresh_views=n//40)
        verify_sample(sample, self.revision, 2000, buckets=2)
        with self.assertRaises(ValueError):
            verify_sample(sample, self.revision, 2000)
        with self.assertRaises(ValueError):
            verify_sample(dict(sample, issuer_span=0), self.revision, 2000, buckets=2)
        for field in ('fresh_views', 'ledger_bucket_reads', 'preflight_fresh', 'issuer_routed', 'credit_single_sum', 'credit_single_count'):
            altered = deepcopy(sample)
            if field == 'credit_single_count':
                altered['stages'][1]['delta'][field] = 0
            else:
                altered['stages'][1]['delta'][field] -= 1
            with self.assertRaises(ValueError):
                verify_sample(altered, self.revision, 2000, buckets=2)
        sample['stages'][0]['bucket_counts'][1][3] -= 1
        with self.assertRaises(ValueError):
            verify_sample(sample, self.revision, 2000, buckets=2)

    def test_rejects_missing_durability_short_only_or_late_credit(self):
        verify_sample(self.data, self.revision, 2000)
        for key, bad in [('stages', self.data['stages'][:1]), ('passed', False), ('issuer_target', 1600),
                         ('issuer_codec', 'none'), ('issuer_logs', dict(self.data['issuer_logs'], total_bytes=80000)),
                         ('issuer_heap', {}), ('issuer_initial_mib', 128),
                         ('single_preflight', False), ('single_preflight', True), ('observed_single_preflight', False),
                         ('issuer_fused', True), ('issuer_fused', False), ('issuer_buyer_storage', 'buffer'), ('issuer_comparison', 'striped-wake'), ('observed_batch_wake_size', 8), ('keep_alive_probe', {}),
                         ('issuer_keep_alive_requests', 10000), ('observed_keep_alive_requests', 100),
                         ('issuer_collect_first', True), ('issuer_local_session', True),
                         ('observed_collect_first', False), ('issuer_local_session', False),
                         ('template_count', 1), ('revocation_probe', {}), ('issuer_bound_producer_ms', 5), ('issuer_control', 'redo'), ('issuer_redo_bytes', 100 * 1024**2),
                         ('batch_wake_size', 24), ('second_stack', True),
                         ('issue_fetch_min_bytes', 16384), ('fetch_ms', 125),
                         ('requested_sql_cache_limit', 2048), ('confirmed_rate', 1600), ('durability', dict(self.data['durability'], replicas=1))]:
            with self.assertRaises(ValueError):
                verify_sample({**self.data, key: bad}, self.revision, 2000)
        for key, bad in [('within_500ms', 118799), ('scheduled_within_500ms', 118799), ('delivered', 100),
                         ('admission_after', dict(threads=256)), ('client_limit', 128),
                         ('delta', dict(self.data['stages'][-1]['delta'], dispatch_created=119999, dispatch_decoded=1)),
                         ('delta', dict(self.data['stages'][-1]['delta'], publisher_abandoned=1)),
                         ('delta', dict(self.data['stages'][-1]['delta'], delivery_reads=119999)),
                         ('delta', dict(self.data['stages'][-1]['delta'], snapshot_verified=119999, snapshot_decoded=1)),
                         ('delta', dict(self.data['stages'][-1]['delta'], ahead_started=64,
                                        ahead_used=128, ahead_unavailable=0)),
                         ('stop', 'scheduler'), ('writes', dict(observed=120000, early=0, past_end=1)),
                         ('inventory', [120000, 120000, 119999, 120000])]:
            data = deepcopy(self.data)
            data['stages'][-1][key] = bad
            with self.assertRaises(ValueError):
                verify_sample(data, self.revision, 2000)

    def test_experiment_returns_before_pull_request_and_promotion_rechecks_head(self):
        ship = Path(__file__).with_name('ai-ship.ps1').read_text(encoding='utf8')
        start = ship.index('gh workflow run checkout-performance.yml')
        self.assertLess(ship.index('git push -u'), start)
        self.assertLess(ship.index('return', start), ship.index('gh @create'))
        self.assertLess(ship.index('scripts/check_benchmark_run.py'), ship.index('gh @create'))
        self.assertIn('scripts/verify_changed.py --against-main', ship)
        self.assertIn('New benchmark PRs require', ship)
