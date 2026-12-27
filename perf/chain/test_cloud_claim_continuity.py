import unittest
from unittest.mock import Mock, patch

import cloud_claim_continuity as live
import cloud_checkout as lab
import cloud_claim_replicas as replicas


class LiveHandoffTest(unittest.TestCase):
    def test_transitions_count_issuance_by_send_time_and_detect_gaps(self):
        driver = dict(epoch=3000, samples=[[i, i * 40, 10 + i * 40, str(i + 1)] for i in range(100)])
        windows = live.transition_windows(driver, 3800, 5800)
        self.assertEqual(dict(before=20, during=50, after=30), windows['receipts'])
        self.assertEqual(40, windows['max_receipt_gap_ms'])
        driver['samples'][32][-1] = None
        later = live.transition_windows(driver, 3800, 5800)
        self.assertEqual(49, later['receipts']['during'])
        self.assertEqual(80, later['max_receipt_gap_ms'])

    def test_receipts_alone_cannot_prove_sufficient_availability(self):
        windows = dict(start_ms=1000, end_ms=3200, receipts=dict(before=20, during=50, after=30))
        row = dict(audited=True, planned=100, seconds=60, windows=windows, stop='', failures={}, launched=100,
                   delivered=100, accepted=100, quota_headers=100, within_500ms=99, scheduled_within_500ms=99)
        self.assertTrue(live.continuous(row))
        for key, bad in [('audited', False), ('quota_headers', 99), ('accepted', 99), ('stop', 'inflight'),
                         ('delivered', 99), ('within_500ms', 98), ('scheduled_within_500ms', 98),
                         ('windows', dict(windows, receipts=dict(before=20, during=0, after=80))),
                         ('windows', dict(windows, start_ms=-1)), ('windows', dict(windows, end_ms=65000))]:
            self.assertFalse(live.continuous({**row, key: bad}), key)

    def test_protected_layout_and_real_consumer_reassignment_are_required(self):
        runner = live.LiveHandoff.__new__(live.LiveHandoff)
        runner.lanes = 1
        runner.data = dict(workload='claims', buckets=1)
        runner.replicas = 2
        runner.partitioning = None
        for enabled in (True, False):
            runner.combined = enabled
            flags = runner.service_options('coupon', 'peer', lab.PEER_PORT)
            self.assertIn('--spring.kafka.listener.concurrency=1', flags)
            self.assertIn('--spring.datasource.hikari.maximum-pool-size=8', flags)
            self.assertEqual(enabled, '--mall.coupon.issue.combined-preflight=true' in flags)
            self.assertEqual(replicas.options(lab.flags('gateway', 1), 'gateway', 'gateway', lab.PORTS['gateway'], 2),
                             runner.service_options('gateway', 'gateway', lab.PORTS['gateway']))
        self.assertEqual({808000000, 809000000}, set(live.RANGES.values()))
        self.assertLess(live.RATE * live.SECONDS, 100000)

    def test_incomplete_window_still_reconciles_before_ending_the_exercise(self):
        runner = live.LiveHandoff.__new__(live.LiveHandoff)
        runner.members = {'coupon': lab.PORTS['coupon']}
        runner.data = dict(live_writes={}, membership={})
        runner.save = Mock()
        runner.accepted = Mock(return_value={'coupon': 100})
        runner.issue_traffic = Mock(return_value='{}')
        runner.audit_transition = Mock()
        change = Mock(side_effect=RuntimeError('withdrawal interrupted'))
        with patch.object(lab, 'until'):
            with self.assertRaisesRegex(RuntimeError, 'withdrawal interrupted'):
                runner.run_transition('withdrawal', change)
        runner.audit_transition.assert_called_once()
        runner.issue_traffic.assert_called_once_with(runner.data['live_writes']['withdrawal'],
                                                    live.RANGES['withdrawal'], live.RATE, live.SECONDS)

    def test_rejects_wrong_port_and_missing_receipt_evidence_before_querying_storage(self):
        runner = live.LiveHandoff.__new__(live.LiveHandoff)
        runner.drain = Mock()
        for port, cap, peak, template in [(lab.PORTS['coupon'], 256, 1, '1'), (lab.PORTS['gateway'], 1536, 1, '1'),
                                          (lab.PORTS['gateway'], 256, 300, '1'), (lab.PORTS['gateway'], 256, 1, '1x')]:
            with self.assertRaises(RuntimeError):
                runner.audit_transition(live.RANGES['return'], {}, dict(port=port, client_limit=cap, peak=peak, template=template))
        runner.drain.assert_not_called()
