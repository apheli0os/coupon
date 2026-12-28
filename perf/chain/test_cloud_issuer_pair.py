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
