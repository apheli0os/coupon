import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import cloud_direct_wallet as trial
import cloud_wallet_http as trace


class WalletHttpTest(unittest.TestCase):
    def test_trace_is_limited_to_prime_or_explicit_intake_comparisons(self):
        for suite, manual, expected in [('component-wallet-intake-reverse', 'true', True),
                                        ('component-wallet-intake', 'false', False),
                                        ('component-wallet-prime', 'false', True),
                                        ('component-wallet-pool', 'true', False)]:
            with patch.dict(trial.os.environ, SUITE=suite, WALLET_TOMCAT_TRACE=manual):
                self.assertEqual(expected, trial.trace_http())

    def test_listener_excludes_untagged_requests_and_rejects_overlaps(self):
        with tempfile.TemporaryDirectory() as directory:
            reader = trace.WalletHttpTrace(Path(directory))
            reader.path.write_bytes(b'- 9 10 200\n1 12 14 202\n0 11 31 200\n')
            self.assertEqual(reader.read(0, 2), {0: (11, 31), 1: (12, 14)})
            with reader.path.open('ab') as handle:
                handle.write(b'300000 90 120 200\n')
            self.assertEqual(reader.read(300000, 1), {0: (90, 120)})
            for line in (b'0 12 14 202\n', b'300000 91 89 200\n', b'300000 92 93 503\n',
                         b'300000 120 121 200\n' * 2, b'bad line\n'):
                reader.offset = 0
                reader.path.write_bytes(line)
                with self.assertRaises(RuntimeError):
                    reader.read(300000, 1)

    def setUp(self):
        self.driver = dict(samples=[[101, 0, 30, '7'], [102, 19, 600, '8']], epoch=1000, read_indices=[1],
                           http_trace=[[1000, 29000, False], [2000, 45000, True]])
        self.row = dict(rate=1, launched=2, wallet_rows=2, writes={'connections': {'reused': {'count': 1}}},
                        wallet_clock=dict(margin_ms=2, sent_half=2, late_receipts_after_timely_commit=1, polled_receipts=1))
        self.listener = {0: (1004, 1030), 1: (1020, 1040)}

    def summarize(self):
        return trace.summarize(self.row, self.driver, self.listener, {101: 7, 102: 8}, {7: 1022, 8: 1050})

    def test_same_request_clock_join_keeps_signed_deltas_and_post_separate_from_get(self):
        result = self.summarize()
        self.row['http_timing'] = result
        trace.verify(self.row)
        self.assertEqual(result['polled'], result['last_second'])
        self.assertEqual(result['late_receipt_only'], result['polled'])
        self.assertEqual(555, result['polled']['ms']['post_to_receipt']['mean'])
        self.assertEqual(5, result['polled']['ms']['commit_after_post']['mean'])
        self.assertEqual(1, result['all']['ms']['write_to_begin']['negative'])
        self.assertEqual(-1, result['first_second']['ms']['end_to_post']['mean'])
        result['all']['ms']['write']['mean'] += 2
        with self.assertRaises(RuntimeError):
            trace.verify(self.row)

    def test_missing_trace_duplicate_reuse_and_wrong_receipt_fail(self):
        for changed in ([], [[0, None, False], [2000, 45000, True]], [[1000, 29000, True], [2000, 45000, True]],
                        [[31000, 29000, False], [2000, 45000, True]], [[0, 31000, False], [2000, 45000, True]]):
            with patch.dict(self.driver, http_trace=changed), self.assertRaises(RuntimeError):
                self.summarize()
        self.driver['samples'][1][3] = '7'
        with self.assertRaises(RuntimeError):
            self.summarize()

    def test_clock_error_reports_the_boundary_without_recording_request_identity(self):
        self.listener[1] = (1010, 1040)
        with self.assertRaisesRegex(RuntimeError, 'begin_before_send'):
            self.summarize()
        self.assertEqual(self.row['http_clock_errors'], {'begin_before_send': dict(count=1, max_excess_ms=7)})
        self.assertNotIn('http_timing', self.row)
