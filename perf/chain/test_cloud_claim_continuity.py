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

    def test_slow_credits_are_attributed_to_the_actual_send_window(self):
        driver = dict(epoch=100, samples=[[11, 10], [12, 250], [13, 520]])
        windows = dict(start_ms=100, end_ms=500)
        rows = [(11, 120, 610), (12, 360, 901), (13, 1121, 1130)]
        timeline = {}
        tail = live.delivery_tail(11, driver, rows, windows, timeline)
        self.assertEqual({0: dict(late=2, max_registration_ms=501, max_delivery_ms=541)}, timeline)
        self.assertEqual(0, tail['before']['late'])
        self.assertEqual(1, tail['during']['post_registration_late'])
        self.assertEqual(1, tail['after']['pre_registration_late'])
        for extra in (rows[0], (14, 1200, 1201)):
            with self.assertRaises(RuntimeError):
                live.delivery_tail(11, driver, rows + [extra], windows)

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
            self.assertIn('--mall.coupon.readiness-drain-ms=3500', flags)
            self.assertIn('--mall.coupon.issue.heartbeat-ms=250', flags)
            self.assertIn('--spring.datasource.hikari.maximum-pool-size=8', flags)
            self.assertEqual(enabled, '--mall.coupon.issue.combined-preflight=true' in flags)
            self.assertEqual(replicas.options(lab.flags('gateway', 1), 'gateway', 'gateway', lab.PORTS['gateway'], 2),
                             runner.service_options('gateway', 'gateway', lab.PORTS['gateway']))
        self.assertEqual({808000000, 809000000}, set(live.RANGES.values()))
        self.assertLess(live.RATE * live.SECONDS, 100000)

    def test_replacement_must_verify_an_existing_warmup_receipt_before_rejoining(self):
        runner = live.LiveHandoff.__new__(live.LiveHandoff)
        runner.data = {}
        runner.client = '3'
        runner.servers = '0,1,2'
        runner.issuer_environment = {'previous': 'preserved'}
        runner.first_stage = ({}, 10, dict(samples=[[10, 1, 2, '1234']]), 17)
        runner.run_transition = lambda name, operation: operation()
        runner.ready = Mock(return_value=True)
        settings = []
        metrics = ('mall_coupon_issue_startup_check_seconds_count 1.0\n'
                   'mall_coupon_issue_startup_check_seconds_sum 0.142')
        with patch.object(replicas.Replicas, 'add_peer', side_effect=lambda *args: settings.append(runner.issuer_environment)), \
                patch.object(lab, 'fetch', return_value=metrics):
            runner.add_peer('peer', 2)
            runner.add_peer('returned', 3)
        self.assertNotIn('MALL_COUPON_ISSUE_READINESS_CLAIM_ID', settings[0])
        self.assertEqual('1234', settings[1]['MALL_COUPON_ISSUE_READINESS_CLAIM_ID'])
        self.assertEqual('0,1,2', runner.servers)
        self.assertEqual({'previous': 'preserved'}, runner.issuer_environment)
        self.assertEqual(142, runner.data['startup']['check_ms'])
        self.assertGreaterEqual(runner.data['startup']['assigned_ms'], runner.data['startup']['elapsed_ms'])
        with patch.object(replicas.Replicas, 'add_peer'), patch.object(lab, 'fetch', return_value=''):
            with self.assertRaisesRegex(RuntimeError, 'Missing readiness proof'):
                runner.add_peer('returned', 3)
        with patch.object(replicas.Replicas, 'add_peer', side_effect=RuntimeError('start failed')):
            with self.assertRaisesRegex(RuntimeError, 'start failed'):
                runner.add_peer('returned', 3)
        self.assertEqual({'previous': 'preserved'}, runner.issuer_environment)

    def test_readiness_must_refuse_before_the_grace_ends(self):
        runner = live.LiveHandoff.__new__(live.LiveHandoff)
        runner.data = {}
        peer = Mock()
        peer.poll.return_value = None
        peer.wait.return_value = 143
        with patch.object(lab, 'refusing_traffic', return_value=True) as refused:
            self.assertEqual(143, runner.withdraw_peer(peer))
            refused.assert_called_once_with(lab.PEER_PORT)
        peer.terminate.assert_called_once()
        self.assertLess(runner.data['drain']['refusing_at_ms'], live.DRAIN_MS)
        with patch.object(runner, 'run_transition'):
            runner.data['withdrawal'] = dict(shutdown_ms=live.DRAIN_MS + 100)
            runner.observe_exit([], {}, {})
            runner.data['drain']['refusing_at_ms'] = None
            with self.assertRaises(RuntimeError):
                runner.observe_exit([], {}, {})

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
