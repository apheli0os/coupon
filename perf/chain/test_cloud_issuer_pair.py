import unittest
from copy import deepcopy

from check_issuer_pair import check_arm, compare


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
