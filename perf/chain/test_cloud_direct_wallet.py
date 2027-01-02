import unittest
from contextlib import ExitStack
from io import BytesIO
from unittest.mock import MagicMock, patch

import cloud_direct_wallet as trial
import cloud_wallet_recovery as recovery


def frame(rate=10, seconds=30):
    n = rate * seconds
    samples = [[800000000 + i, i * 1000 / rate, i * 1000 / rate + 10, str(1001 + i)] for i in range(n)]
    row = dict(kind='warmup', rate=rate, seconds=seconds, planned=n, audited=True, wallet_rows=n)
    driver = dict(samples=samples, client_limit=1536, peak=5, port=trial.lab.PORTS['coupon'], quota_headers=0,
                  pending=0, polls=0, http_calls=n, delay_ms=0, failures={}, stop='', stop_at=None, client_cpu_cores=.3,
                  http_bins=[rate] * seconds, post_bins=[rate] * seconds, poll_bins=[0] * seconds,
                  writes=dict(pacing='tick', observed=n, early=0, past_end=0, max_delay_us=22, end_margin_us=52))
    return row, driver


class DirectWalletTest(unittest.TestCase):
    def test_drain_includes_client_handoff_and_never_accepts_an_earlier_clock(self):
        runner = trial.WalletTrial.__new__(trial.WalletTrial)
        runner.data = dict(arm='intake2p')
        runner.drain_redis_wallet = MagicMock(return_value=31.2)
        driver = dict(template='2', epoch=1700000000000, wall_span_ms=30020, stop='', failures={})
        row = dict(seconds=30)
        with patch.object(trial.time, 'time_ns', return_value=(driver['epoch'] + 30180) * 1000000):
            runner.measure_pending_drain(row, driver)
        self.assertEqual((180, 160, 31.2), (row['wallet_drain_upper_ms'], row['post_client_observation_ms'],
                                           row['recovery_drain_ms']))
        runner.drain_redis_wallet.assert_called_once_with(2)
        with patch.object(trial.time, 'time_ns', return_value=(driver['epoch'] + 30000) * 1000000), \
                self.assertRaises(RuntimeError):
            runner.measure_pending_drain(row, driver)
        with patch.object(trial.time, 'sleep') as sleep:
            runner.measure_pending_drain(row, driver | dict(stop='scheduler'))
            sleep.assert_called_once_with(3)

    def test_wait_counters_use_existing_receipt_metrics(self):
        signals = dict(early=2, late_near=1, late_far=1, saturated=1, duplicate=1, cancelled=0)
        outcomes = dict(direct=4, notified=3, timeout=3)
        lines = [f'mall_coupon_issue_receipt_signal_total{{reason="{key}"}} {count}' for key, count in signals.items()]
        lines.extend(f'mall_coupon_issue_receipt_total{{outcome="{key}"}} {count}' for key, count in outcomes.items())
        counts = trial.receipt_wait_counters('\n'.join(lines))
        self.assertEqual(dict(signal_early=2, signal_late_near=1, signal_late_far=1, signal_saturated=1,
                              signal_duplicate=1, signal_cancelled=0, delivery_direct=4, delivery_notified=3,
                              delivery_timeout=3), counts)
        with self.assertRaisesRegex(RuntimeError, 'Invalid coupon receipt outcome counter'):
            trial.receipt_wait_counters('\n'.join(lines[:-1]))

    def test_grace_metrics_reconcile_against_all_waiting_buyers(self):
        prefix = 'mall_coupon_issue_receipt_grace_'
        metrics = '\n'.join(prefix + col for col in ('deadline_ms 250', 'selected_total 10',
                                                    'extended_total 6', 'delivered_total 5'))
        counts = trial.grace_counters(metrics)
        self.assertEqual(counts, {'grace_selected': 10, 'grace_extended': 6, 'grace_delivered': 5})
        for invalid in (metrics.replace('250', '350'), metrics.replace('total 5', 'total 5.5'), metrics.split('\n', 2)[0]):
            with self.assertRaises(RuntimeError):
                trial.grace_counters(invalid)
        row = dict(launched=10, stop='', failures={}, delta=counts | dict(delivery_notified=5, delivery_timeout=1))
        trial.verify_grace(row, 'grace2p')
        trial.verify_grace(row | dict(launched=12, stop='late'), 'grace2p')
        with self.assertRaises(RuntimeError):
            trial.verify_grace(row, 'kafka2p')
        trial.verify_grace(row | dict(delta=dict.fromkeys(row['delta'], 0)), 'kafka2p')
        for k, v in (('grace_selected', 9), ('grace_extended', 4), ('grace_delivered', 6),
                     ('delivery_timeout', 0), ('grace_extended', 6.5)):
            with self.assertRaises(RuntimeError):
                trial.verify_grace(row | dict(delta=row['delta'] | {k: v}), 'grace2p')

    def test_refreshed_success_replaces_exactly_one_pending_reply_and_requires_a_live_counter(self):
        metrics = 'mall_coupon_issue_receipt_refresh_checked_total 3\nmall_coupon_issue_receipt_refresh_delivered_total 2'
        self.assertEqual({}, trial.refresh_counters('', False))
        for text, enabled in ((metrics, False), ('', True), (metrics.replace('total 3', 'total 3.5'), True)):
            with self.assertRaises(RuntimeError):
                trial.refresh_counters(text, enabled)
        counts = dict(delivery_direct=1, delivery_notified=7, delivery_timeout=2, redispatches=10, redis_kafka_redrive=0,
                      signal_early=0, signal_late_near=2, signal_late_far=0, signal_saturated=1, signal_duplicate=0,
                      signal_cancelled=0) | trial.refresh_counters(metrics, True)
        row = dict(planned=10, launched=10, observed_delivered=10, pending=1, polls=1, stop='', failures={},
                   wallet_clock=dict(direct_receipts=9, polled_receipts=1), delta=counts, sql={})
        row['wait_evidence'] = trial.wait_evidence(row)
        with patch.dict(trial.os.environ, SUITE='component-wallet-refresh', GITHUB_EVENT_NAME='workflow_dispatch'):
            trial.verify_wait_evidence(row, 'refresh2p')
            with self.assertRaises(RuntimeError):
                trial.verify_wait_evidence(row, 'kafka2p')
            for change in (dict(refresh_delivered=3), dict(refresh_delivered=1), dict(refresh_checked=4),
                           dict(refresh_checked=-1), dict(refresh_checked=2)):
                with self.assertRaises(RuntimeError):
                    trial.verify_wait_evidence(row | dict(delta=counts | change), 'refresh2p')

    def test_only_complete_waiting_samples_reconcile_receipts(self):
        counts = dict(delivery_direct=4, delivery_notified=3, delivery_timeout=3, redispatches=7, redis_kafka_redrive=2,
                      signal_early=2, signal_late_near=1, signal_late_far=1, signal_saturated=1, signal_duplicate=1,
                      signal_cancelled=0)
        row = dict(planned=10, launched=10, observed_delivered=10, pending=5, polls=8, stop='', failures={},
                   wallet_clock=dict(direct_receipts=5, polled_receipts=5), delta=counts,
                   sql={'mall_coupon:SELECT:user_coupon': {'count': 12}})
        row['wait_evidence'] = trial.wait_evidence(row)
        evidence = row['wait_evidence']
        self.assertEqual((256, 100, 7, 2, 8, 12), tuple(evidence[k] for k in (
            'default_wait_slots', 'default_timeout_ms', 'spring_async_redispatches', 'kafka_redrives', 'receipt_gets', 'wallet_selects')))
        for suite in trial.commit_clock.SUITES:
            with patch.dict(trial.os.environ, SUITE=suite, GITHUB_EVENT_NAME='workflow_dispatch'):
                trial.verify_wait_evidence(row, 'kafka2p')
                self.assertFalse(trial.observes_waits('intake2p'))
                trial.verify_wait_evidence({'intake_only': True}, 'intake2p')
                with self.assertRaisesRegex(RuntimeError, 'unexpected wallet wait evidence'):
                    trial.verify_wait_evidence(row, 'intake2p')
                for key, count in (('delivery_direct', 5), ('signal_duplicate', 2), ('signal_early', 4),
                                   ('signal_late_far', 3), ('signal_cancelled', 1)):
                    changed = row | dict(delta=counts | {key: count})
                    changed['wait_evidence'] = trial.wait_evidence(changed)
                    with self.assertRaisesRegex(RuntimeError, 'do not reconcile'):
                        trial.verify_wait_evidence(changed, 'kafka2p')
                for incomplete in (dict(stop='scheduler', launched=7), dict(failures={'timeout': 1})):
                    partial = row | incomplete | dict(delta=counts | dict(delivery_direct=1, signal_cancelled=1))
                    partial['wait_evidence'] = trial.wait_evidence(partial)
                    trial.verify_wait_evidence(partial, 'kafka2p')
                    self.assertEqual(1, partial['wait_evidence']['outcomes']['direct'])
        for env in (dict(SUITE='component-wallet-fanout', GITHUB_EVENT_NAME='workflow_dispatch'),
                    dict(SUITE=trial.commit_clock.SUITES[0], GITHUB_EVENT_NAME='push')):
            with patch.dict(trial.os.environ, env):
                self.assertFalse(trial.observes_waits('kafka2p'))

    def test_commit_marks_use_durable_ids_and_a_separate_conservative_clock(self):
        clock = trial.commit_clock
        row = dict(launched=3, planned=3, rate=3, seconds=1, wallet_rows=3, intake_only=True, stop='', failures={})
        row['writes'] = dict(connections={name: dict(over_100ms=0) for name in ('fresh', 'reused')})
        driver = dict(samples=[[101, 0, 10, '11'], [102, 334, 350, '12'], [103, 667, 700, '13']],
                      epoch=5000, wall_span_ms=1000, monotonic_span_ms=999.7, slow_writes=[])
        wallets = {101: 11, 102: 12, 103: 13}
        marks = clock.parse_marks('13 6010\n11 5040\n12 5500')
        sample = clock.summarize_commits(row, driver, wallets, marks)
        self.assertEqual((3, 3, 2, 1, 12), (sample['count'], sample['planned_half'], sample['window_tps'],
                                            sample['tail_count'], sample['drain_ms']))
        self.assertTrue(clock.verify(row | dict(wallet_clock=sample)))
        self.assertFalse(clock.verify(row | dict(wallet_clock=sample | dict(planned_half=2))))
        with self.assertRaises(RuntimeError):
            clock.parse_marks('11 5040\n11 5041')
        for invalid in ({11: 5040}, {11: 5040, 12: 5500, 14: 6010}, marks | {12: 5010}):
            with self.assertRaises(RuntimeError):
                clock.summarize_commits(row, driver, wallets, invalid)
        with self.assertRaises(RuntimeError):
            clock.summarize_commits(row | dict(intake_only=False), driver, wallets, marks)
        self.assertEqual((0, 0), (sample['direct_receipts'], sample['polled_receipts']))
        waiting = row | dict(intake_only=False, polls=3, observed_delivered=3)
        polled = driver | dict(read_indices=[1, 0, 2], pending=3)
        observed = clock.summarize_commits(waiting, polled, wallets, marks)
        self.assertEqual((3, 310, sample['sent_to_commit_ms']),
                         (observed['read_before_callback'], observed['max_read_lead_ms'], observed['sent_to_commit_ms']))
        self.assertTrue(clock.verify(waiting | dict(wallet_clock=observed)))
        timed = driver | dict(samples=[[101, 0, 52, '11'], [102, 334, 905, '12'], [103, 667, 1000, '13']],
                              read_indices=[1, 2], pending=2)
        matched = clock.summarize_commits(waiting, timed, wallets, marks)
        self.assertEqual((1, 2, 14, 407, 1), (matched['direct_receipts'], matched['polled_receipts'],
                         matched['direct_after_commit_ms']['p99'], matched['polled_after_commit_ms']['p99'],
                         matched['late_receipts_after_timely_commit']))
        with self.assertRaises(RuntimeError):
            clock.verify(waiting | dict(wallet_clock=matched | dict(direct_receipts=2)))
        for invalid in ([0, 1], [0, 1, 1], [-1], [3]):
            with self.assertRaises(RuntimeError):
                clock.summarize_commits(waiting, polled | dict(read_indices=invalid), wallets, marks)
        with self.assertRaises(RuntimeError):
            clock.summarize_commits(waiting, polled, wallets, marks | {12: 5010})
        stopped = row | dict(stop='scheduler')
        partial = clock.summarize_commits(stopped, driver, wallets, marks)
        self.assertIsNone(partial['window_tps'])
        self.assertFalse(clock.verify(stopped | dict(wallet_clock=partial)))

    def test_socket_delay_is_joined_to_the_same_buyers_commit_and_receipt(self):
        counts = dict(fresh=dict(over_100ms=1), reused=dict(over_100ms=1))
        row = dict(writes=dict(connections=counts))
        driver = dict(samples=[[21, 0, 700, '51'], [22, 1, 420, '52'], [23, 2, 810, '53']],
                      slow_writes=[[1, 152, True], [0, 622, False]], epoch=1000)
        def correlate(d):
            return trial.commit_clock.summarize_slow_writes(row, d, {21: 51, 22: 52, 23: 53},
                                                            {51: 1660, 52: 1250, 53: 1770}, 2)
        self.assertEqual(dict(fresh=1, reused=1, committed=2, late_commit=1, late_receipt=1), correlate(driver))
        for invalid in ([0, 100, False], [0, 701, False], [1, 120, False], [3, 120, False], [0, 622, True]):
            with self.assertRaises(RuntimeError):
                correlate(driver | dict(slow_writes=[[1, 152, True], invalid]))

    def test_listener_limit_must_be_observed_on_exactly_one_listener(self):
        line = 'LISTEN 0 1536 127.0.0.1:23181 0.0.0.0:*'
        self.assertEqual(1536, trial.check_listener(line, 'listen2p'))
        for raw in ('', line + '\n' + line, line.replace('1536', '100')):
            with self.assertRaises(RuntimeError):
                trial.check_listener(raw, 'listen2p')

    def test_issuer_must_finish_both_group_assignments_before_interruption(self):
        runner = object.__new__(recovery.RecoveryTrial)
        runner.data = {}
        runner.ready = MagicMock(side_effect=[False, True, True])
        runner.delivery_assigned = MagicMock(side_effect=[False, True])

        def observe(check, timeout, reason):
            self.assertEqual(60, timeout)
            self.assertEqual([False, False, True], [check(), check(), check()])

        with patch.object(trial.lab, 'until', side_effect=observe):
            runner.wait_for_groups('test')

    def test_cold_send_requires_one_redrive_and_warm_buffer_can_arrive_once(self):
        base = dict(inserted=1, wallet_rows=2, remaining=1, pending=0, sent=1, fetched=1,
                    redrives=1, deferred=0, blocked=1, stale=0)
        recovery.verify_recovery_counts(base, True)
        queued = base | dict(blocked=0, sent=0, redrives=0)
        racing = base | dict(blocked=0, fetched=2, stale=1)
        for warm in (queued, racing):
            recovery.verify_recovery_counts(warm, False)
            with self.assertRaises(RuntimeError):
                recovery.verify_recovery_counts(warm, True)
        for changed in (dict(inserted=2), dict(pending=1), dict(remaining=0), dict(sent=2, redrives=2),
                        dict(fetched=2), dict(fetched=0), dict(deferred=1)):
            for cold in (False, True):
                with self.assertRaises(RuntimeError):
                    recovery.verify_recovery_counts(base | changed, cold)

    @patch.dict(trial.os.environ, SUITE='component-wallet-restart', GITHUB_EVENT_NAME='workflow_dispatch')
    @patch.object(trial.lab, 'check_host')
    def test_broker_interruption_is_scoped_and_always_resumes_owned_nodes(self, check):
        ids = ['a' * 64, 'b' * 64, 'c' * 64]
        name = 'checkout-123456789abc'
        effects = []
        for cid in ids:
            effects.extend([cid + ' ' + name + ' apache/kafka:3.7.2', 'paused'])
        with patch.object(trial.lab, 'execute', side_effect=effects + ['resumed'] * 3) as execute:
            with self.assertRaisesRegex(RuntimeError, 'test failure'), recovery.broker_outage(name):
                raise RuntimeError('test failure')
            self.assertEqual([call.args[0] for call in execute.call_args_list[-3:]],
                             [['docker', 'unpause', cid] for cid in reversed(ids)])
        with patch.object(trial.lab, 'execute', return_value=ids[0] + ' wrong-network redis:7.2-alpine'):
            with self.assertRaises(RuntimeError):
                recovery.private_container(name, 'redis')
            with self.assertRaises(RuntimeError):
                recovery.private_container('shared', 'redis')
            with patch.dict(trial.os.environ, GITHUB_EVENT_NAME='push'), self.assertRaises(RuntimeError):
                recovery.private_container(name, '1')

    def test_pending_only_counts_receipts_and_requires_independent_wallet_drain(self):
        row, driver = frame()
        driver.update(initial_in_window=300, pending=300, receipt_clock='pending_only')
        with self.assertRaisesRegex(RuntimeError, 'Unexpected measurement clock'):
            trial.summarize(row, driver, 800000000)
        trial.summarize(row, driver, 800000000, True)
        row.update(pending_grants=0, wallet_drain_upper_ms=310)
        self.assertTrue(trial.qualified(row))
        self.assertEqual(10, row['initial_tps'])
        self.assertEqual(300, sum(t['accepted'] for t in row['timeline']))
        self.assertNotIn('delivered', row['timeline'][0])
        for field in ('delivered_tps', 'observed_delivered', 'within_500ms', 'window_tps', 'delivered_ms'):
            self.assertIsNone(row[field])
        for patch_values in (dict(wallet_rows=299), dict(pending_grants=1), dict(wallet_drain_upper_ms=1001),
                             dict(accepted_within_500ms=296), dict(polls=1)):
            self.assertFalse(trial.qualified(row | patch_values))
            self.assertFalse(trial.may_continue(row | patch_values | dict(qualified=False)))
        with self.assertRaisesRegex(RuntimeError, 'pending receipt'):
            trial.summarize(row, driver | dict(pending=299), 800000000, True)

    def test_kafka_dispatch_and_redrive_require_consumption_and_audited_wallets(self):
        counters = {'redis_' + key: 0 for key in trial.QUEUE_METRICS}
        row = dict(delta=counters, redis_grants=4, wallet_rows=4)
        trial.verify_queue(row, False)
        counters.update(redis_kafka_sent=5, redis_kafka_fetched=5, redis_kafka_deferred=1, redis_kafka_redrive=2)
        trial.verify_queue(row, True)
        with self.assertRaises(RuntimeError):
            trial.verify_queue(row, False)
        for key in ('sent', 'fetched', 'deferred', 'redrive', 'invalid'):
            field = 'redis_kafka_' + key
            with patch.dict(counters, {field: counters[field] + 1}), self.assertRaises(RuntimeError):
                trial.verify_queue(row, True)

    def test_window_acceptance_excludes_followup_and_late_responses(self):
        row, driver = frame()
        with patch.dict(trial.os.environ, SUITE='component-wallet-kafka'):
            trial.summarize(row, driver, 800000000)
            self.assertNotIn('initial_tps', row)
            driver['initial_in_window'] = 287
            trial.summarize(row, driver, 800000000)
            self.assertEqual(9.567, row['initial_tps'])
            self.assertEqual(10, row['window_tps'])

    def test_both_redis_comparisons_are_manual_and_bounded(self):
        for suite, order in zip(trial.REDIS_PAIR_SUITES, [('redis', 'direct'), ('direct', 'redis')], strict=True):
            with patch.dict(trial.os.environ, SUITE=suite, GITHUB_EVENT_NAME='workflow_dispatch'):
                self.assertEqual(order, trial.selected_arms())
                self.assertEqual((('warmup', 10, 15), ('probe', 50, 30), ('probe', 100, 30)),
                                 trial.wallet_plan(False, False))
                with self.assertRaises(RuntimeError):
                    trial.wallet_plan(True, True)
            with patch.dict(trial.os.environ, SUITE=suite, GITHUB_EVENT_NAME='pull_request'), self.assertRaises(RuntimeError):
                trial.wallet_plan(False, False)

    @patch.dict(trial.os.environ, GITHUB_SHA='a' * 40, GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1',
                GITHUB_EVENT_NAME='workflow_dispatch', RUNNER_OS='Linux', RUNNER_ENVIRONMENT='github-hosted', GITHUB_ACTIONS='true')
    @patch.object(trial.os, 'sched_getaffinity', create=True, return_value={0, 1, 2, 3})
    @patch.object(trial.Path, 'read_bytes', return_value=b'ephemeral-test-boot')
    def test_redis_ceiling_is_manual_and_compares_one_setting(self, boot, affinity):
        for suite, arms in [('component-redis-scale', ('redis', 'direct')),
                            ('component-wallet-kafka', ('redis24', 'kafka24')),
                            ('component-wallet-kafka-reverse', ('kafka24', 'redis24')),
                            ('component-wallet-fanout', ('kafka24', 'kafka2p')),
                            ('component-wallet-fanout-reverse', ('kafka2p', 'kafka24')),
                            ('component-wallet-intake', ('intake2p', 'kafka2p')),
                            ('component-wallet-intake-reverse', ('kafka2p', 'intake2p')),
                            ('component-wallet-target', ('intake2p', 'kafka2p')),
                            ('component-wallet-target-reverse', ('kafka2p', 'intake2p')),
                            ('component-wallet-pool', ('intake2p', 'pool2p')),
                            ('component-wallet-pool-reverse', ('pool2p', 'intake2p')),
                            ('component-wallet-prime', ('intake2p', 'prime2p')),
                            ('component-wallet-prime-reverse', ('prime2p', 'intake2p')),
                            ('component-wallet-catchup', ('prime2p', 'catchup2p')),
                            ('component-wallet-catchup-reverse', ('catchup2p', 'prime2p')),
                            ('component-wallet-servlet', ('catchup2p', 'wide2p')),
                            ('component-wallet-servlet-reverse', ('wide2p', 'catchup2p')),
                            ('component-wallet-lanes', ('catchup2p', 'lanes2p')),
                            ('component-wallet-lanes-reverse', ('lanes2p', 'catchup2p')),
                            ('component-wallet-reuse', ('catchup2p', 'reuse2p')),
                            ('component-wallet-reuse-reverse', ('reuse2p', 'catchup2p')),
                            ('component-wallet-ladder', ('catchup2p',)),
                            ('component-wallet-ramp', ('catchup2p',)),
                            ('component-wallet-grace', ('kafka2p', 'grace2p')),
                            ('component-wallet-grace-reverse', ('grace2p', 'kafka2p')),
                            ('component-wallet-refresh', ('kafka2p', 'refresh2p')),
                            ('component-wallet-refresh-reverse', ('refresh2p', 'kafka2p')),
                            ('component-wallet-listen', ('kafka2p', 'listen2p')),
                            ('component-wallet-listen-reverse', ('listen2p', 'kafka2p')),
                            ('component-redis-scale-reverse', ('direct', 'redis')),
                            ('component-redis-width', ('redis24', 'redis')),
                            ('component-redis-width-reverse', ('redis', 'redis24'))]:
            with patch.dict(trial.os.environ, SUITE=suite), ExitStack() as stack:
                self.assertEqual(arms, trial.selected_arms())
                plan = trial.wallet_plan(False, False)
                fixed = suite in trial.commit_clock.TARGET
                ladder = {'component-wallet-ladder': 'bounded', 'component-wallet-ramp': 'ramp'}.get(suite)
                if suite in ('component-wallet-reuse', 'component-wallet-reuse-reverse'):
                    ladder = 'paired-ramp'
                if fixed:
                    primer = (('primer', 1000, 30),) if suite in trial.commit_clock.PRIMED else ()
                    if ladder in ('ramp', 'paired-ramp'):
                        primer = tuple(('probe', rate, 30) for rate in (600, 1000, 2000, 3000))
                    expected_fixed = (('warmup', 10, 30), ('ready', 100, 15), *primer,
                                      ('probe', 4000, 30), ('steady', 4000, 60))
                    if ladder:
                        expected_fixed += (('probe', 6000, 30), ('probe', 8000, 30), ('probe', 10000, 15))
                    if len(arms) == 1:
                        with self.assertRaisesRegex(RuntimeError, 'requires two arms'):
                            trial.compare([])
                    self.assertEqual(expected_fixed, plan)
                elif suite in trial.commit_clock.SUITES:
                    self.assertEqual((('warmup', 10, 30), ('ready', 100, 15)), plan[:2])
                    self.assertEqual((('probe', 4000, 30), ('steady', 4000, 60)), plan[6:8])
                    plan = plan[1:7] + plan[8:]
                if not fixed:
                    self.assertEqual([100, 600, 1000, 2000, 3000, 4000, 6000, 8000, 10000], [r for _, r, _ in plan])
                    self.assertEqual([15] + [30] * 7 + [15], [s for _, _, s in plan])
                self.assertTrue(all(rate * seconds < trial.claims.SLOT_STRIDE for _, rate, seconds in plan))
                with patch.dict(trial.os.environ, GITHUB_EVENT_NAME='pull_request'), self.assertRaises(RuntimeError):
                    trial.wallet_plan(False, False)
                profiles = []
                for arm in arms:
                    runner = trial.WalletTrial(stack, arm)
                    with patch.object(runner, 'driver_environment', return_value={}):
                        env = runner.client_environment()
                    self.assertEqual('true', env['WALLET_REDIS_SCALE'])
                    self.assertEqual('true', env['WALLET_REDIS_PAIR'])
                    self.assertEqual('workflow_dispatch', env['GITHUB_EVENT_NAME'])
                    self.assertEqual('direct' if arm == 'direct' else 'redis', env['WALLET_ARM'])
                    self.assertEqual(4000 if fixed and not ladder else 10000, runner.data['issuer_target'])
                    self.assertEqual(ladder, env.get('WALLET_LADDER'))
                    self.assertEqual('4000' if fixed else None, env.get('WALLET_FIXED_TARGET'))
                    options = runner.service_options('coupon', 'coupon', trial.lab.PORTS['coupon'])
                    self.assertEqual(256 if arm == 'wide2p' else 128, runner.servlet_limit)
                    self.assertEqual(arm in ('intake2p', 'pool2p', 'prime2p', 'catchup2p', 'wide2p', 'lanes2p', 'reuse2p'),
                                     env.get('WALLET_INTAKE_ONLY') == 'true')
                    bounded = arm in ('catchup2p', 'wide2p', 'lanes2p', 'reuse2p')
                    self.assertEqual('1000' if bounded or arm == 'prime2p' else None, env.get('WALLET_PRIME'))
                    self.assertEqual('bounded' if bounded else None, env.get('WALLET_CATCHUP'))
                    if suite in trial.commit_clock.PRIME:
                        self.assertEqual('true', env['WALLET_HTTP_TRACE'])
                        observed = trial.wallet_plan(False, False, arm)
                        self.assertEqual((*plan[:2], ('primer', 1000, 30), *plan[2:]) if arm == 'prime2p' else plan, observed)
                    if suite in trial.commit_clock.PRIMED:
                        self.assertEqual('true', env['WALLET_HTTP_TRACE'])
                        self.assertEqual(plan, trial.wallet_plan(False, False, arm))
                    if suite in trial.commit_clock.PRIME or suite in trial.commit_clock.PRIMED or suite in trial.commit_clock.REFRESH:
                        self.assertEqual('true', env['WALLET_HTTP_TRACE'])
                        self.assertIn('--server.tomcat.accesslog.enabled=true', options)
                        options.remove('--server.tomcat.accesslog.directory=' + str(runner.directory))
                    self.assertEqual('1536' if arm == 'pool2p' else None, env.get('WALLET_PRECONNECT'))
                    queued = arm in ('kafka24', 'kafka2p', 'intake2p', 'listen2p', 'pool2p', 'grace2p',
                                     'prime2p', 'refresh2p', 'catchup2p', 'wide2p', 'lanes2p', 'reuse2p')
                    wake = '--mall.coupon.issue.batch-wake-size=' + ('24' if arm == 'redis24' or queued else '8')
                    self.assertIn(wake, options)
                    switch = '--mall.coupon.redis-wallet.kafka=true'
                    if suite in trial.commit_clock.LISTEN:
                        self.assertTrue(trial.observes_waits(arm))
                        expected = 1536 if arm == 'listen2p' else 100
                        options.remove(f'--server.tomcat.accept-count={expected}')
                    if arm == 'grace2p':
                        self.assertTrue(trial.observes_waits(arm))
                        options.remove('--mall.coupon.issue.delivery-grace-percent=100')
                    if arm == 'refresh2p':
                        self.assertTrue(trial.observes_waits(arm))
                        options.remove('--mall.coupon.issue.refresh-pending-response=true')
                    self.assertEqual(queued, switch in options)
                    if queued:
                        options.remove(switch)
                        options.remove('--mall.coupon.redis-wallet.partitions=' + ('8' if arm == 'kafka24' else '2'))
                    if arm == 'lanes2p':
                        options.remove('--mall.coupon.redis-wallet.admission-lanes=2')
                    if ladder == 'paired-ramp':
                        self.assertEqual(suite, env['SUITE'])
                        limit = 10000 if arm == 'reuse2p' else 100
                        options.remove('--server.tomcat.max-keep-alive-requests=' + str(limit))
                    profiles.append([option for option in options if option != wake])
                if set(arms).intersection(('redis24', 'kafka2p', 'pool2p', 'prime2p', 'wide2p', 'lanes2p', 'reuse2p')):
                    self.assertEqual(*profiles)

    def test_live_connection_reuse_requires_the_assigned_connector_and_limit(self):
        for second in (False, True):
            for arm, limit in (('reuse2p', 10000), ('catchup2p', 100)):
                probe = dict(available=True, port=24181 if second else 23181, requests=limit)
                data = dict(issuer_keep_alive_requests=limit, second_stack=second, keep_alive_probe=probe)
                trial.verify_keep_alive(data, arm)
                for wrong in (dict(available=False), dict(requests=limit + 1), dict(port=23183)):
                    with self.assertRaises(RuntimeError):
                        trial.verify_keep_alive(data | dict(keep_alive_probe=probe | wrong), arm)

    def test_warm_wallet_lanes_require_observed_traffic_and_identical_worker_budgets(self):
        observed = dict(threads=128, pool=16)
        row = dict(admission_before=observed, admission_after=observed, launched=301, failures={},
                   admission_lanes=2, delta=dict(secondary_entries=149))
        trial.verify_wallet_lanes(row, 'lanes2p')
        for value in (0, -1, 151, True):
            with self.assertRaises(RuntimeError):
                trial.verify_wallet_lanes(row | dict(delta=dict(secondary_entries=value)), 'lanes2p')
        with self.assertRaises(RuntimeError):
            trial.verify_wallet_lanes(row | dict(admission_lanes=1), 'catchup2p')
        trial.verify_wallet_lanes(row | dict(admission_lanes=1, delta=dict(secondary_entries=0)), 'catchup2p')

    @patch.dict(trial.os.environ, SUITE='component-wallet-ladder', GITHUB_EVENT_NAME='workflow_dispatch')
    def test_ladder_bounds_apply_only_to_the_selected_stages_and_stack(self):
        with ExitStack() as stack, patch.object(trial.lab, 'SECOND_STACK', True), self.assertRaises(RuntimeError):
            trial.WalletTrial(stack, 'catchup2p')
        for rate, limit in ((6000, 188), (8000, 250), (10000, 313)):
            sample = dict(policy='bounded', max_batch=limit, max_run_ms=4, max_turn_ms=3.5, yields=7)
            row = dict(rate=rate, writes=dict(boundary=dict(responseTurns=7), catchup=sample))
            trial.verify_catchup(row, 'catchup2p')
            with patch.dict(trial.os.environ, SUITE='component-wallet-catchup'), self.assertRaises(RuntimeError):
                trial.verify_catchup(row, 'catchup2p')
            sample['max_batch'] = 125
            with self.assertRaises(RuntimeError):
                trial.verify_catchup(row, 'catchup2p')

    @patch.dict(trial.os.environ, SUITE='component-wallet-ramp')
    def test_ramp_final_write_checks_timing_without_relaxing_the_cutoff(self):
        for rate in (2000, 3000):
            flush = dict(missing=1, outstanding=0, before_us=100, after_us=-15)
            row = dict(rate=rate, seconds=30, planned=rate * 30, launched=rate * 30,
                       writes=dict(boundary=dict(final_flush=flush)))
            trial.verify_catchup(row, 'catchup2p')
            for wrong in (dict(seconds=60), dict(rate=4000), dict(launched=rate * 30 - 1)):
                with self.assertRaises(RuntimeError):
                    trial.verify_catchup(row | wrong, 'catchup2p')
            with patch.dict(trial.os.environ, SUITE='component-wallet-ladder'), self.assertRaises(RuntimeError):
                trial.verify_catchup(row, 'catchup2p')

    def test_servlet_comparison_checks_live_workers_and_fixed_jdbc_pool_on_both_boundaries(self):
        for arm, workers in (('catchup2p', 128), ('wide2p', 256)):
            observed = dict(threads=workers, pool=16)
            row = dict(admission_before=observed, admission_after=observed)
            trial.verify_servlet_budget(row, arm)
            for key in row:
                for bad in ({}, observed | dict(threads=384 - workers), observed | dict(pool=32)):
                    with self.assertRaisesRegex(RuntimeError, 'Servlet concurrency'):
                        trial.verify_servlet_budget(row | {key: bad}, arm)

    def test_redis_conservation_links_grants_wallets_and_reply_ids(self):
        epoch = '1' * 40 + ':' + '2' * 40
        fields = {'epoch': epoch, 'total': '3', 'remaining': '1', 'limit': '1', 'state': 'open',
                  'g:100:issue-100': '501:1001', 'g:101:issue-101': '502:1002', 'u:100': '1', 'u:101': '1'}
        pending = ['101:issue-101']
        wallet = {100: (501, 1001)}
        inventory = [3, 0, 0, 1]
        legacy = ['missing', '0', '0']
        args = (epoch, 3, {100: 501}, wallet, inventory, [], legacy, 100, 2)
        self.assertEqual(dict(redis_remaining=1, redis_grants=2, pending_grants=1),
                         trial.verify_redis_accounts(fields, pending, *args))
        for change in ({'remaining': '2'}, {'g:100:issue-100': '502:1001'}, {'u:100': '2'}):
            with patch.dict(fields, change), self.assertRaises(RuntimeError):
                trial.verify_redis_accounts(fields, pending, *args)
        with self.assertRaises(RuntimeError):
            trial.verify_redis_accounts(fields, [], *args)
        with patch.dict(wallet, {100: (501, 1002)}), self.assertRaises(RuntimeError):
            trial.verify_redis_accounts(fields, pending, *args)

    def test_preopened_socket_counts_include_never_used_and_expired_connections(self):
        pool = dict(requested=1536, used=500, unused=1034, expired=2, setup_ms=301.2, cold=3, reused=700, free=456)
        writes = dict(pool=pool, connections=dict(fresh=dict(count=503), reused=dict(count=700)), observed=1203)
        trial.check_socket_counts(dict(writes=writes, kind='probe'))
        trial.check_socket_counts(dict(writes=writes, kind='steady'), steady=True)
        with self.assertRaises(RuntimeError):
            trial.check_socket_counts(dict(writes=writes, kind='steady'))
        with self.assertRaises(RuntimeError):
            trial.check_socket_counts(dict(writes={}, kind='steady'), steady=True)
        for change in [dict(used=501), dict(cold=4), dict(reused=701), dict(expired=-1), dict(free=1025),
                       dict(setup_ms=float('nan')), dict(setup_ms=True)]:
            with patch.dict(pool, **change), self.assertRaises(RuntimeError):
                trial.check_socket_counts(dict(writes=writes, kind='probe'))
        with self.assertRaises(RuntimeError):
            trial.check_socket_counts(dict(writes=writes, kind='ready'))

    def test_only_cold_latency_can_be_rechecked_at_the_same_rate_before_the_probe(self):
        row, driver = frame()
        trial.summarize(row, driver, 800000000)
        row.update(qualified=False, within_500ms=100)
        self.assertTrue(trial.may_continue(row))
        for change in [dict(kind='ready'), dict(kind='probe'), dict(stop='scheduler'), dict(sustained_growth=True),
                       dict(drain_ms=1100), dict(wallet_rows=299), dict(audited=False)]:
            with patch.dict(row, **change):
                self.assertFalse(trial.may_continue(row))

    def test_backlog_uses_three_periods_and_keeps_the_previous_warning(self):
        def profile(levels, first=8):
            return trial.backlog_profile([dict(sent=1000, delivered=1000 + a - b, failures=0, outstanding=b)
                                          for a, b in zip([first] + levels, levels)])
        recovered = profile([10, 7, 6, 6, 4, 6, 7, 12, 10, 5, 12, 5, 7, 8, 10, 6, 4, 10, 16, 7, 4, 6, 5, 9])
        self.assertTrue(recovered['legacy'])
        self.assertFalse(recovered['growing'])
        self.assertEqual([6.5, 7.5, 6.5], recovered['medians'])
        self.assertFalse(profile([8, 12, 16, 20, 8, 8, 8, 8, 8])['growing'])
        self.assertTrue(profile([8] * 8 + [500])['hard'])
        self.assertTrue(profile([8, 9, 8, 14, 13, 14, 21, 22, 8])['rising'])
        self.assertTrue(profile([8] * 6 + [30] * 3)['step'])
        self.assertTrue(profile([8] * 6 + [13, 14, 15])['growing'])

    def test_last_wait_retains_overrun_and_rejects_inconsistent_evidence(self):
        span = dict(elapsed_ms=24.7, main_runtime_ms=13.1, main_runnable_ms=10.8, main_slices=18,
                    user_us=14560, system_us=2100)
        wait = dict(kind='spin', due_before_end_us=500, entered_before_end_us=900,
                    elapsed_us=1100, overshoot_us=700, park_requested_us=0)
        wait.update(reused_flush=True)
        timing = dict(preparation_gc='auto', opening=span, tail=span, last_wait=wait, last_write_before_end_us=800,
                      reuse_flush=True, reused_turns=4, serial_v8=False)
        def check(data):
            trial.verify_client_timing(dict(writes=dict(timing=data, end_margin_us=800, boundary=dict(flushed=4))))
        check(timing)
        check(timing | dict(last_wait=None, tail=None))
        enabled = timing | dict(serial_v8=True)
        with self.assertRaises(RuntimeError):
            check(enabled)
        for change in (dict(last_wait=wait | dict(overshoot_us=0)), dict(tail=span | dict(main_runtime_ms=-1)),
                       dict(tail=span | dict(main_slices=-1)), dict(opening=span | dict(main_slices=False)),
                       dict(reused_turns=5), dict(reused_turns=0), dict(last_wait=wait | dict(kind='poll')),
                       dict(preparation_gc='forced'), dict(last_write_before_end_us=-3)):
            with self.assertRaises(RuntimeError):
                check(timing | change)

    def test_startup_evidence_counts_only_the_scheduled_first_tenth_of_a_second(self):
        startup = dict(mode='observe', slots=600, launched=600, observed=600, fresh=28,
                       max_launch_lag_us=250, max_write_lag_us=300, turns=599)
        row = dict(rate=6000, launched=180000, stop='', failures={},
                   writes=dict(startup=startup, observed=180000, max_delay_us=301))
        trial.verify_startup(row)
        for invalid in (dict(observed=599), dict(mode='paced'), dict(slots=601), dict(fresh=601),
                        dict(turns=-1), dict(max_write_lag_us=302)):
            with self.assertRaises(RuntimeError):
                trial.verify_startup(row | dict(writes=row['writes'] | dict(startup=startup | invalid)))

    def test_database_backlog_is_visible_even_when_all_pending_responses_are_fast(self):
        clock = dict(window_commits=[100] * 5 + [95] * 9 + [100], count=1500, tail_count=45, drain_ms=450)
        row = dict(seconds=15, launched=1500, timeline=[dict(sent=100)] * 15, wallet_clock=clock)
        profile = trial.commit_backlog(row)
        self.assertTrue(profile['growing'])
        self.assertEqual([10, 25, 40], profile['medians'])
        self.assertFalse(trial.may_continue(dict(qualified=False, commit_backlog=profile)))
        self.assertEqual({}, trial.commit_backlog(row | dict(wallet_clock=clock | dict(drain_ms=None))))
        for invalid in (dict(tail_count=44), dict(window_commits=[101] * 15)):
            with self.assertRaises(RuntimeError):
                trial.commit_backlog(row | dict(wallet_clock=clock | invalid))

    @patch.dict(trial.os.environ, GITHUB_EVENT_NAME='workflow_dispatch', SUITE=trial.BURST_SUITE, WALLET_RATE='10000')
    def test_direct_probe_is_manual_and_only_targets_the_requested_cohort(self):
        self.assertEqual(('ceiling',), trial.selected_arms())
        self.assertEqual((('warmup', 600, 15), ('ready', 600, 15), ('probe', 10000, 15)), trial.wallet_plan(True, True))
        for rate in trial.BURST_RATES:
            with patch.dict(trial.os.environ, WALLET_RATE=str(rate)):
                self.assertEqual(('probe', rate, 15 if rate == 10000 else 30), trial.wallet_plan(True, True)[2])
        for change in [dict(GITHUB_EVENT_NAME='pull_request'), dict(WALLET_RATE='9999'), dict(WALLET_RATE='')]:
            with patch.dict(trial.os.environ, **change), self.assertRaises(RuntimeError):
                trial.wallet_plan(True, True)
        with self.assertRaises(RuntimeError):
            trial.wallet_plan(False, True)

    def test_observed_receipt_clock_counts_polls_without_inflating_credits(self):
        row, driver = frame()
        driver.update(pending=2, polls=3, http_calls=303)
        driver['http_bins'][7] += 3
        driver['poll_bins'][7] += 3
        observed = trial.summarize(row, driver, 800000000)
        self.assertEqual(300, len(observed))
        self.assertEqual(1001, observed[800000000])
        self.assertEqual(10, row['delivered_tps'])
        self.assertEqual(10.125, row['http_qps'])
        self.assertEqual(300, row['scheduled_within_500ms'])
        self.assertTrue(trial.qualified(row))
        with patch.dict(row, scheduled_within_500ms=296):
            self.assertFalse(trial.qualified(row))
        with patch.dict(row, within_500ms=296):
            self.assertFalse(trial.qualified(row))
        with patch.dict(row, drain_ms=1001):
            self.assertFalse(trial.qualified(row))

    def test_fixed_comparison_is_manual_and_only_compares_the_same_redis_configuration(self):
        with patch.dict(trial.os.environ, SUITE='component-redis-explore', GITHUB_EVENT_NAME='workflow_dispatch'):
            self.assertEqual(('redis24', 'explore24'), trial.selected_arms())
            self.assertEqual((('warmup', 100, 15), ('probe', 4000, 30)), trial.wallet_plan(False, False))
            with patch.dict(trial.os.environ, SUITE='component-redis-explore-reverse'):
                self.assertEqual(('explore24', 'redis24'), trial.selected_arms())
            with patch.dict(trial.os.environ, GITHUB_EVENT_NAME='push'), self.assertRaises(RuntimeError):
                trial.wallet_plan(False, False)

    def test_exploration_is_never_a_qualified_stage_even_if_there_was_no_delay(self):
        row, driver = frame()
        driver['writes']['exploration'] = dict(late_resets=0, capacity_waits=0, capacity_wait_ms=0, offset_ms=0)
        trial.summarize(row, driver, 800000000)
        self.assertFalse(trial.qualified(row))
        self.assertTrue(trial.schedule_observation(row, 'explore24')['full_window'])
        with self.assertRaisesRegex(RuntimeError, 'Scheduling policy'):
            trial.schedule_observation(row, 'redis24')

    def test_exploration_counts_late_writes_and_missing_arrivals_separately(self):
        row, driver = frame()
        driver['samples'].pop()
        driver['samples'][-1][2] = 30100
        driver['http_bins'][-1] -= 1
        driver['post_bins'][-1] -= 1
        driver.update(http_calls=299, delay_ms=200, stop='scheduler',
                      stop_at=dict(reason='window_end', observed_ms=30100, remaining=1))
        driver['writes'].update(observed=299, past_end=1, end_margin_us=-12,
                                exploration=dict(late_resets=1, capacity_waits=0, capacity_wait_ms=0, offset_ms=200))
        trial.summarize(row, driver, 800000000)
        result = trial.schedule_observation(row, 'explore24')
        self.assertTrue(result['full_window'])
        self.assertEqual(298, result['socket_writes'])
        self.assertEqual(1, result['unsent'])
        self.assertEqual(1, result['late_writes'])
        self.assertEqual(round(298 / 30, 3), result['window_tps'])
        self.assertEqual(round(299 / 30.1, 3), result['including_tail_tps'])
        self.assertEqual(100, result['drain_ms'])
        self.assertFalse(trial.qualified(row))
        with patch.dict(row, stop_at=dict(reason='late', observed_ms=400)):
            self.assertNotIn('window_tps', trial.schedule_observation(row, 'explore24'))

    def test_aborted_driver_never_claims_stable_tps(self):
        row, driver = frame()
        driver['samples'] = driver['samples'][:100]
        driver['writes']['observed'] = 100
        driver.update(http_calls=100, http_bins=[10] * 10 + [0] * 20, post_bins=[10] * 10 + [0] * 20, stop='scheduler')
        trial.summarize(row, driver, 800000000)
        self.assertIsNone(row['http_qps'])
        self.assertIsNone(row['delivered_tps'])
        self.assertFalse(trial.qualified(row))

    def test_growth_blocks_even_when_everyone_receives_a_coupon(self):
        row, driver = frame()
        for i in [99, 109, 119]:
            driver['samples'][i][2] = 29300 + i
        trial.summarize(row, driver, 800000000)
        self.assertEqual(3, row['net_backlog'])
        self.assertEqual(3, row['longest_growth'])
        self.assertTrue(row['sustained_growth'])
        self.assertFalse(trial.qualified(row))

    def test_identity_and_window_tampering_are_rejected(self):
        row, driver = frame()
        for key, value in [('quota_headers', 1), ('client_limit', 100), ('peak', 1537), ('polls', 1),
                           ('http_calls', 400), ('post_bins', driver['post_bins'][1:])]:
            with patch.dict(driver, {key: value}), self.assertRaises(RuntimeError):
                trial.summarize(row, driver, 800000000)
        driver['samples'][1][3] = driver['samples'][0][3]
        with self.assertRaisesRegex(RuntimeError, 'Duplicate'):
            trial.summarize(row, driver, 800000000)
        for token in (None, '-9', '1.1', str(2**63), '0'):
            with self.assertRaises(RuntimeError):
                trial.identity(token)

    def test_no_ledger_or_redis_debit_permitted_for_direct_delivery(self):
        for direct in (True, False):
            expected = {10: 100, 11: 101}
            db = [7, 2, 0 if direct else 2, 2]
            redis = ['7', '0', '0'] if direct else ['5', '2', '0']
            trial.verify_accounts(direct, 7, expected, expected, db, [], redis)
            for bad in ({11: 100, 10: 101}, {10: 100, 11: 100}, {10: 100}):
                with self.assertRaises(RuntimeError):
                    trial.verify_accounts(direct, 7, expected, bad, db, [], redis)
            with self.assertRaises(RuntimeError):
                trial.verify_accounts(not direct, 7, expected, expected, db, [], redis)
            with self.assertRaises(RuntimeError):
                trial.verify_accounts(direct, 7, expected, expected, db, [], redis[:2] + ['1'])

    def test_collected_warmup_requires_observed_wait_and_reports_batch_size(self):
        row = dict(kind='warmup', stop='', failures={},
                   delta=dict(admission_count=10, admission_sum=12, admission_linger=7,
                              linger_target=1, linger_deadline=6, linger_interrupted=0))
        summary = trial.admission_summary(row, True)
        self.assertEqual(1.2, summary['requests_per_admission_batch'])
        self.assertEqual(.7, summary['waits_per_admission_batch'])
        with patch.dict(row['delta'], admission_linger=11), self.assertRaisesRegex(RuntimeError, 'Invalid admission'):
            trial.admission_summary(row, True)
        with patch.dict(row['delta'], admission_linger=0, linger_target=0, linger_deadline=0):
            self.assertEqual(0, trial.admission_summary(row, False)['admission_waits'])
            with self.assertRaisesRegex(RuntimeError, 'did not wait'):
                trial.admission_summary(row, True)

    @patch.dict(trial.os.environ, GITHUB_SHA='a' * 40, GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1', SUITE='',
                RUNNER_OS='Linux', RUNNER_ENVIRONMENT='github-hosted', GITHUB_ACTIONS='true')
    @patch.object(trial.os, 'sched_getaffinity', create=True, return_value={0, 1, 2, 3})
    @patch.object(trial.Path, 'read_bytes', return_value=b'ephemeral-test-boot')
    def test_arm_configuration_only_overrides_isolated_direct_profile(self, boot, affinity):
        matches = []
        for arm in trial.ARMS:
            with ExitStack() as stack:
                runner = trial.WalletTrial(stack, arm)
                options = runner.service_options('coupon', 'coupon', trial.lab.PORTS['coupon'])
                active = '--spring.profiles.active=dev' + (',direct-wallet-trial' if arm == 'direct' else '')
                self.assertEqual([active], [arg for arg in options if arg.startswith('--spring.profiles.active=')])
                self.assertTrue(runner.data['await_delivery'])
                self.assertEqual(128, runner.servlet_limit)
                self.assertEqual(1, runner.data['buckets'])
                self.assertIn('--mall.coupon.issue.batch-wake-size=8', options)
                self.assertIn('--mall.coupon.reconcile-initial-delay-ms=3600000', options)
                self.assertIn('--mall.coupon.issue.fetch-min-bytes=32768', options)
                self.assertNotIn('ephemeral-test-boot', runner.data['single_host'])
                matches.append([arg for arg in options if not arg.startswith('--spring.profiles.active=')])
        self.assertEqual(*matches)

    @patch.dict(trial.os.environ, GITHUB_SHA='a' * 40, GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1', SUITE='',
                RUNNER_OS='Linux', RUNNER_ENVIRONMENT='github-hosted', GITHUB_ACTIONS='true')
    @patch.object(trial.os, 'sched_getaffinity', create=True, return_value={0, 1, 2, 3})
    @patch.object(trial.Path, 'read_bytes', return_value=b'ephemeral-test-boot')
    def test_fill_suites_isolate_collection_flag_and_reuse_direct_driver(self, boot, affinity):
        flag = '--mall.coupon.issue.collect-first=true'
        with ExitStack() as stack:
            with self.assertRaisesRegex(RuntimeError, 'Unsupported wallet arm'):
                trial.WalletTrial(stack, 'collected')
            for suite in trial.FILL_SUITES:
                with patch.dict(trial.os.environ, SUITE=suite):
                    self.assertEqual(('direct', 'collected'), trial.selected_arms())
                    baseline, collected = [trial.WalletTrial(stack, arm) for arm in trial.selected_arms()]
                    options = [r.service_options('coupon', 'coupon', trial.lab.PORTS['coupon'])
                               for r in (baseline, collected)]
                    self.assertEqual(options[0], [arg for arg in options[1] if arg != flag])
                    self.assertIn(flag, options[1])
                    for runner in (baseline, collected):
                        self.assertTrue(runner.direct)
                        with patch.object(runner, 'driver_environment', return_value={}), \
                             patch.object(trial.lab, 'check_host'), \
                             patch.object(trial.lab, 'execute', return_value='{}') as launch:
                            runner.invoke('--probe')
                            self.assertEqual('direct', launch.call_args.args[1]['WALLET_ARM'])

    @patch.dict(trial.os.environ, GITHUB_SHA='revision', GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1')
    def test_fill_compare_rejects_wrong_stack_order_in_both_directions(self):
        common = dict.fromkeys(('machine', 'cpu_set', 'processors_per_service', 'java',
                                'application_compilation_flags', 'durability', 'issuer_heap', 'issuer_redo_bytes',
                                'issuer_codec', 'issue_fetch_min_bytes', 'issuer_bound_producer_ms',
                                'revocation_wait_us', 'reconcile_initial_ms', 'partitions', 'issue_workers',
                                'coupon_pool', 'snapshot_mode', 'wallet_arm', 'ledger_arm', 'preflight_mode'))
        common.update(single_host='same-host', revision='revision', run_id='101', run_attempt='1',
                      passed=False, stages=[])
        for reverse, suite in enumerate(trial.FILL_SUITES):
            direct = dict(common, arm='direct', second_stack=bool(reverse))
            collected = dict(common, arm='collected', second_stack=not reverse)
            with patch.dict(trial.os.environ, SUITE=suite), patch.object(trial, 'verify_arm') as verify:
                result = trial.compare([direct, collected])
                self.assertEqual(list(trial.FILL_ARMS[::(-1 if reverse else 1)]), result['order'])
                self.assertFalse(result['passed'])
                self.assertEqual(2, verify.call_count)
                with patch.dict(direct, second_stack=not reverse), patch.dict(collected, second_stack=bool(reverse)):
                    with self.assertRaisesRegex(RuntimeError, 'Unexpected execution order'):
                        trial.compare([direct, collected])

    @patch.dict(trial.os.environ, GITHUB_SHA='a' * 40, GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1',
                GITHUB_EVENT_NAME='workflow_dispatch', RUNNER_OS='Linux')
    @patch.object(trial.os, 'sched_getaffinity', create=True, return_value={0, 1, 2, 3})
    @patch.object(trial.Path, 'read_bytes', return_value=b'ephemeral-test-boot')
    def test_auth_modes_assign_stack_and_share_direct_ceiling_configuration(self, boot, affinity):
        for suite, order in zip(trial.AUTH_SUITES, (trial.AUTH_ARMS, trial.AUTH_ARMS[::-1])):
            options = []
            with patch.dict(trial.os.environ, SUITE=suite), ExitStack() as stack:
                self.assertEqual(order, trial.selected_arms())
                with patch.dict(trial.os.environ, GITHUB_EVENT_NAME='push'):
                    with self.assertRaisesRegex(RuntimeError, 'manual workflow'):
                        trial.selected_arms()
                for second, arm in enumerate(order):
                    stack_flag = str(bool(second)).lower()
                    with patch.dict(trial.os.environ, CHECKOUT_SECOND_STACK=stack_flag), \
                         patch.object(trial.lab, 'SECOND_STACK', bool(second)):
                        with self.assertRaisesRegex(RuntimeError, 'assigned isolated stack'):
                            trial.WalletTrial(stack, order[1 - second])
                        runner = trial.WalletTrial(stack, arm)
                        self.assertEqual('wallet-' + arm, runner.data['variant'])
                        self.assertTrue(runner.direct and runner.ceiling and runner.data['await_delivery'])
                        self.assertFalse(runner.collected)
                        with patch.object(runner, 'driver_environment', return_value={}):
                            env = runner.client_environment()
                        self.assertEqual(('direct', 'true', arm, stack_flag),
                                         tuple(env[k] for k in ('WALLET_ARM', 'WALLET_CEILING',
                                                                'WALLET_AUTH', 'CHECKOUT_SECOND_STACK')))
                        options.append(runner.service_options('coupon', 'coupon', trial.lab.PORTS['coupon']))
            self.assertEqual(*options)

    def test_each_synchronous_receipt_requires_one_check_even_with_the_wait_flag(self):
        def counters(checks):
            return dict(auth_calls=checks, auth_checks=checks, auth_keys=checks, jwt_checks=checks)

        deltas = dict.fromkeys(('conflict', 'dispatch_failed', 'cleanup_failed', 'shard_failed', 'reconcile_pages',
                                'sentinel_rejected', 'admission_overflow', 'admission_timeout',
                                'direct_eviction_failures', 'fetch_records', 'delivery_sum', 'ledger_inserts',
                                'dispatch_created', 'dispatch_decoded', 'publisher_queued', 'publisher_inline',
                                'snapshot_verified', 'snapshot_decoded'), 0)
        deltas.update(accepted=10, delivered=10, admission_sum=10, admission_count=1, direct_rows=10, direct_batches=1)
        sql = {'mall_coupon:INSERT:user_coupon': {'count': 1}, 'mall_coupon:COMMIT:other': {'count': 1}}
        with patch.object(trial.claims, 'verify_wakes'):
            row = dict(delta=deltas | counters(10), launched=10, wallet_rows=10, sql=sql,
                       pending=0, polls=0, failures={})
            trial.verify_measurements(row, True)
            self.assertEqual(0, row['wallet_selects'])
            redis = dict(row, delta=row['delta'] | dict(accepted=0, delivered=0, redis_wallet_inserted_rows=10,
                                                         redis_wallet_commits=1))
            trial.verify_measurements(redis, True, True)
            self.assertEqual(0, redis['wallet_selects'])
            redis['sql'] = sql | {'mall_coupon:SELECT:user_coupon': {'count': 2}}
            trial.verify_measurements(redis, True, True)
            self.assertEqual(2, redis['wallet_selects'])
            for count in (9, 11):
                redis['delta']['redis_wallet_inserted_rows'] = count
                with self.assertRaisesRegex(RuntimeError, 'wallet insert counts'):
                    trial.verify_measurements(redis, True, True)
            for other in (20, 9, 0):
                row['delta'].update(counters(other))
                with self.assertRaisesRegex(RuntimeError, 'Missing authentication'):
                    trial.verify_measurements(row, True)
        trial.verify_probe_auth(counters(28), True)
        trial.verify_probe_auth(dict(counters(30), redispatches=2), True)
        trial.verify_post_auth(dict(counters(20), redispatches=10), 10, 10)
        for checks, extra in [(28, 1), (30, 1), (33, 5), (27, -1), (30, 2.0)]:
            with self.assertRaises(RuntimeError):
                trial.verify_probe_auth(dict(counters(checks), redispatches=extra), True)
        trial.verify_probe_auth(counters(31), False)
        for invalid in (27, 29, 31):
            with self.assertRaisesRegex(RuntimeError, 'Missing authentication'):
                trial.verify_probe_auth(counters(invalid), True)

    @patch.dict(trial.os.environ, GITHUB_SHA='a' * 40, GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1',
                SUITE=trial.CEILING_SUITE, CHECKOUT_SECOND_STACK='false', RUNNER_OS='Linux')
    @patch.object(trial.lab, 'SECOND_STACK', False)
    @patch.object(trial.os, 'sched_getaffinity', create=True, return_value={0, 1, 2, 3})
    @patch.object(trial.Path, 'read_bytes', return_value=b'ephemeral-test-boot')
    def test_ceiling_uses_first_direct_stack_and_stops_at_first_miss(self, boot, affinity):
        with ExitStack() as stack:
            for action in trial.ARMS + ('collected',):
                with self.assertRaisesRegex(RuntimeError, 'Unsupported wallet arm'):
                    trial.WalletTrial(stack, action)
            with self.assertRaisesRegex(RuntimeError, 'single-stack'):
                trial.compare([])
            with patch.dict(trial.os.environ, CHECKOUT_SECOND_STACK='true'):
                with self.assertRaisesRegex(RuntimeError, 'first isolated stack'):
                    trial.WalletTrial(stack, 'ceiling')
            runner = trial.WalletTrial(stack, 'ceiling')
            self.assertEqual('wallet-direct', runner.data['variant'])
            self.assertEqual('shared', runner.data['client_mode'])
            self.assertTrue(runner.direct)
            self.assertFalse(runner.collected)
            with patch.object(runner, 'driver_environment', return_value={}), \
                 patch.object(trial.lab, 'check_host'), \
                 patch.object(trial.lab, 'execute', return_value='{}') as launch:
                runner.invoke('--probe')
                self.assertEqual('direct', launch.call_args.args[1]['WALLET_ARM'])
                self.assertEqual('true', launch.call_args.args[1]['WALLET_CEILING'])
                self.assertEqual('plain', launch.call_args.args[1]['WALLET_AUTH'])
                self.assertEqual('true', launch.call_args.args[1]['WALLET_STEADY'])

            def measure(index, kind, rate, seconds):
                passed = 0 < index < 7
                total = rate * seconds
                runner.data['stages'].append(dict(kind=kind, audited=True, qualified=passed, stop='', failures={},
                                                  wallet_rows=total, planned=total, launched=total, observed_delivered=total,
                                                  sustained_growth=False, drain_ms=10, delay_ms=1,
                                                  writes=dict(observed=total, past_end=0)))
                return passed

            with ExitStack() as setup:
                setup.enter_context(patch.object(trial.Path, 'read_text', return_value='32768 60999'))
                setup.enter_context(patch.object(trial.lab, 'check_lab_ports'))
                setup.enter_context(patch.object(trial.lab, 'execute', return_value=''))
                for method in ('phase', 'dependencies', 'launch', 'probe'):
                    setup.enter_context(patch.object(runner, method))
                setup.enter_context(patch.object(runner, 'sql', side_effect=['', '1001\t0\n1002\t0', '1']))
                stages = setup.enter_context(patch.object(runner, 'measure', side_effect=measure))
                runner.run()
            self.assertEqual(list(trial.STEADY_PLAN[:8]), [call.args[1:] for call in stages.call_args_list])
            self.assertEqual(('repeat', 2000, 60), trial.STEADY_PLAN[7])
            self.assertEqual(trial.CEILING_PLAN, trial.STEADY_PLAN[:7] + trial.STEADY_PLAN[8:])
            self.assertTrue(runner.data['verified_issuance_logs'])
            self.assertFalse(runner.data['passed'])

    def test_steady_profile_keeps_fractional_final_window_after_delay_stop(self):
        epoch = 100_000
        driver = dict(epoch=epoch, stop='scheduler', stop_at={'observed_ms': 5490.5},
                      samples=[(800000000, 5050.25, 5200.3, '1')])
        locks = dict.fromkeys(trial.issuer.LOCK_FIELDS, 0)
        locks['wallet'] = 1
        samples = [(epoch + 5001, {'locks': (locks, 0.25)}),
                   (epoch + 5490, {'locks': (locks, 0.25)}),
                   (epoch + 5491, {'locks': (locks, 0.25)})]
        result = trial.steady_profile(samples, driver, 30, ['0', '1', '2'])
        self.assertEqual(epoch, result['observation_epoch'])
        self.assertEqual(5490.5, result['observation_duration_ms'])
        self.assertEqual([5001, 5490], [row['at_ms'] for row in result['lock_profile']['observations']])
        driver['stop'] = ''
        result = trial.steady_profile(samples, driver, 30, ['0', '1', '2'])
        self.assertEqual(30_000, result['observation_duration_ms'])
        self.assertEqual(3, result['lock_profile']['samples'])

    @patch.dict(trial.os.environ, GITHUB_SHA='a' * 40, GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1',
                SUITE=trial.CEILING_SUITE, CHECKOUT_SECOND_STACK='false', RUNNER_OS='Linux')
    @patch.object(trial.lab, 'SECOND_STACK', False)
    @patch.object(trial.os, 'sched_getaffinity', create=True, return_value={0, 1, 2, 3})
    @patch.object(trial.Path, 'read_bytes', return_value=b'ephemeral-test-boot')
    def test_ceiling_reuses_one_session_with_original_cohort_protocol(self, boot, affinity):
        process = MagicMock()
        process.__enter__.return_value = process
        process.poll.return_value = None
        process.stdin = BytesIO()
        with patch.object(trial.subprocess, 'Popen', return_value=process) as launch, \
             patch.object(trial.issuer, 'receive_cohort', side_effect=['{"cohort":0}\n', '{"cohort":1}\n']), \
             patch.object(trial.issuer, 'stop_client') as stop, patch.object(trial.lab, 'check_host'):
            with ExitStack() as stack:
                runner = trial.WalletTrial(stack, 'ceiling')
                with patch.object(runner, 'driver_environment', return_value={}):
                    self.assertEqual('{"cohort":0}\n', runner.issue_session(800000000, 10, 30))
                    self.assertEqual('{"cohort":1}\n', runner.issue_session(800300000, 200, 30))
                    self.assertEqual(b'800000000 10 30\n800300000 200 30\n', process.stdin.getvalue())
                    self.assertEqual(['perf/chain/cloud-direct-wallet.cjs', '--session'], launch.call_args.args[0][-2:])
                    self.assertEqual(1, launch.call_count)
                    process.poll.return_value = 0
                    with self.assertRaisesRegex(RuntimeError, 'exited between cohorts'):
                        runner.issue_session(800600000, 600, 30)
            stop.assert_called_once_with(process)

    @patch.dict(trial.os.environ, GITHUB_SHA='a' * 40, GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1',
                SUITE='component-redis-width', GITHUB_EVENT_NAME='workflow_dispatch', RUNNER_OS='Linux')
    @patch.object(trial.os, 'sched_getaffinity', create=True, return_value={0, 1, 2, 3})
    @patch.object(trial.Path, 'read_bytes', return_value=b'ephemeral-test-boot')
    def test_redis_scale_reuses_its_own_bounded_session(self, boot, affinity):
        process = MagicMock()
        process.__enter__.return_value = process
        process.poll.return_value = None
        process.stdin = BytesIO()
        with patch.object(trial.subprocess, 'Popen', return_value=process) as launch, \
             patch.object(trial.issuer, 'receive_cohort', return_value='{}\n'), \
             patch.object(trial.issuer, 'stop_client') as stop, patch.object(trial.lab, 'check_host'):
            with ExitStack() as stack:
                runner = trial.WalletTrial(stack, 'redis24')
                with patch.object(runner, 'driver_environment', return_value={}):
                    runner.issue_session(800000000, 100, 15)
                    runner.issue_session(800300000, 600, 30)
                self.assertEqual(b'800000000 100 15\n800300000 600 30\n', process.stdin.getvalue())
                self.assertEqual(1, launch.call_count)
                self.assertEqual('--redis-scale-session', launch.call_args.args[0][-1])
                self.assertIn('--expose-gc', launch.call_args.args[0])
                self.assertNotIn('--single-threaded', launch.call_args.args[0])
                self.assertEqual('redis', launch.call_args.kwargs['env']['WALLET_ARM'])
            stop.assert_called_once_with(process)

    def test_session_connection_summary_rejects_out_of_order_and_unreconciled_frames(self):
        writes = dict(cohort=2, idle_before=9, idle_after=11, observed=30,
                      connections=dict(fresh=dict(count=12), reused=dict(count=18)))
        self.assertEqual(dict(idle_before=9, idle_after=11, fresh=12, reused=18), trial.connection_summary(writes, 2))
        with self.assertRaisesRegex(RuntimeError, 'Unexpected wallet session cohort'):
            trial.connection_summary(writes, 1)
        for invalid in (dict(idle_before=-1), dict(idle_after=True), dict(observed=29)):
            with patch.dict(writes, invalid), self.assertRaisesRegex(RuntimeError, 'Invalid wallet session'):
                trial.connection_summary(writes, 2)

    @patch.dict(trial.os.environ, GITHUB_SHA='revision', GITHUB_RUN_ID='101', GITHUB_RUN_ATTEMPT='1',
                GITHUB_EVENT_NAME='workflow_dispatch')
    def test_catchup_evidence_and_compare_enforce_policy_fields_at_4000_only(self):
        bounded = dict(policy='bounded', max_batch=125, max_run_ms=4, max_turn_ms=3.5, yields=7)
        legacy = dict(policy='legacy', max_batch=16, max_run_ms=0, max_turn_ms=1.2, yields=7)
        boundary = dict(responseTurns=7)
        trial.verify_catchup(dict(rate=4000, writes=dict(catchup=bounded, boundary=boundary)), 'catchup2p')
        trial.verify_catchup(dict(rate=4000, writes=dict(catchup=legacy, boundary=boundary)), 'prime2p')
        flush = dict(missing=1, outstanding=0, before_us=250, after_us=-500)
        full = dict(rate=4000, launched=120000, planned=120000,
                    writes=dict(catchup=bounded | dict(final_flush=flush), boundary=boundary))
        trial.verify_catchup(full, 'catchup2p')
        for wrong in (dict(launched=119999), dict(planned=119999)):
            with self.assertRaisesRegex(RuntimeError, 'Invalid final write turn'):
                trial.verify_catchup(full | wrong, 'catchup2p')
        for wrong in (dict(missing=0), dict(missing=1537), dict(outstanding=2), dict(after_us=300), dict(before_us=True)):
            with self.assertRaisesRegex(RuntimeError, 'Invalid final write turn'):
                trial.verify_catchup(full | dict(writes=dict(catchup=bounded | dict(final_flush=flush | wrong),
                                                             boundary=boundary)), 'catchup2p')
        for rate in (10, 100, 1000):
            trial.verify_catchup(dict(rate=rate, writes=dict(boundary=boundary)), 'catchup2p')
            with self.assertRaises(RuntimeError):
                trial.verify_catchup(dict(rate=rate, writes=dict(catchup=bounded, boundary=boundary)), 'catchup2p')
        for arm, sample in (('catchup2p', bounded), ('prime2p', legacy)):
            for bad_writes in (
                dict(boundary=boundary),
                dict(catchup=sample, boundary=dict(responseTurns=6)),
                dict(catchup=sample, boundary=boundary, exploration={}),
                dict(catchup=sample | dict(policy='legacy' if arm == 'catchup2p' else 'bounded'), boundary=boundary),
                dict(catchup=sample | dict(max_batch=16 if arm == 'catchup2p' else 125), boundary=boundary),
                dict(catchup=sample | dict(max_run_ms=0 if arm == 'catchup2p' else 4), boundary=boundary),
                dict(catchup=sample | dict(max_turn_ms=-0.1), boundary=boundary),
                dict(catchup=sample | dict(max_turn_ms=float('nan')), boundary=boundary),
                dict(catchup=sample | dict(max_turn_ms=True), boundary=boundary),
                dict(catchup=sample | dict(yields=True), boundary=boundary),
            ):
                with self.assertRaises(RuntimeError):
                    trial.verify_catchup(dict(rate=4000, writes=bad_writes), arm)
        common = dict.fromkeys(('machine', 'cpu_set', 'processors_per_service', 'java',
                                'application_compilation_flags', 'durability', 'issuer_heap', 'issuer_redo_bytes',
                                'issuer_codec', 'issue_fetch_min_bytes', 'issuer_bound_producer_ms',
                                'revocation_wait_us', 'reconcile_initial_ms', 'partitions', 'issue_workers',
                                'coupon_pool', 'snapshot_mode', 'wallet_arm', 'ledger_arm', 'preflight_mode'))
        common.update(single_host='same-host', revision='revision', run_id='101', run_attempt='1',
                      passed=True, receipt_clock='pending_only', stages=[])
        for reverse, suite in enumerate(trial.commit_clock.CATCHUP):
            order = ('catchup2p', 'prime2p') if reverse else ('prime2p', 'catchup2p')
            arms_data = [dict(common, arm=arm, second_stack=bool(idx)) for idx, arm in enumerate(order)]
            with patch.dict(trial.os.environ, SUITE=suite), patch.object(trial, 'verify_arm'):
                report = trial.compare(arms_data)
            self.assertEqual(list(order), report['order'])
            self.assertEqual({'prime2p': 'pending_only', 'catchup2p': 'pending_only'}, report['rate_clocks'])
            self.assertEqual({'prime2p': True, 'catchup2p': True}, report['target_qualified'])
            self.assertTrue(report['passed'])
