import copy
import unittest
from unittest.mock import Mock, patch

import cloud_background
import cloud_event_pair as pair


def sample(enabled):
    return dict(revision='revision', experiment=pair.EVENT_PAIR, partitions=4, cpu_set={'services': '0,1,2', 'client': '3'},
                durability={'replicas': 3}, inflight_limit=512, payment_priority='enforce',
                sales_policy='observe', batch_profile='batch' if enabled else 'baseline',
                outbox_wake_delay_ms=75 if enabled else 25, passed=True,
                stages=[dict(kind='single'), dict(
                    kind='probe', status='completed', steady=dict(eligible=True, effective_inflight=1.0),
                    expiry_confirmed=True, audit_passed=True, template_closed=True, missed_lag_samples=0,
                    paid=300, planned=300, verified_payments=300, rate=10, seconds=30, batch_enabled=enabled,
                    cost_evidence=dict(complete=True), owner_result_reads=300, launched=300,
                    committed_read_evidence=dict(complete=True), failures={}, late=0, dropped=0,
                    event_counts=dict(ack_batches=200, ack_rows=450, mixed_ack=dict(rounds=int(enabled)), sales_entry_batches=150,
                                      sales_entry_messages=300, commits={'order': 1200, 'coupon': 720, 'seckill': 400},
                                      outbox_commits=220, sales_fast_rows=300 if enabled else 0))])


class EventComparisonTest(unittest.TestCase):
    def test_payment_recovery_rejects_unpaired_or_reset_metrics(self):
        delta = dict(decision_at_capacity=6, decision_above_half_at_capacity=0,
                     decision_recovery_pressure=9, decision_recovery_held=9,
                     cuts_failures=1, cuts_severe=2, cuts_tail=3)
        self.assertEqual(2, pair.recovery_observation(delta, True)['urgent']['severe'])
        baseline = delta | dict(decision_recovery_held=0)
        self.assertEqual(6, pair.recovery_observation(baseline, False)['intake']['at_capacity'])
        for bad in (baseline, delta | dict(decision_above_half_at_capacity=1), delta | dict(cuts_tail=-1)):
            with self.assertRaises(RuntimeError):
                pair.recovery_observation(bad, True)
        with self.assertRaises(RuntimeError):
            pair.recovery_observation(delta, False)

    def test_wallet_fetch_pair_modifies_only_the_active_wallet_consumer(self):
        self.assertEqual(('baseline', 'long'), pair.PROFILES[pair.WALLET_FETCH[0]])
        self.assertEqual(('long', 'baseline'), pair.PROFILES[pair.WALLET_FETCH[1]])
        for suite in pair.WALLET_FETCH:
            for arm in pair.PROFILES[suite]:
                def init(trial, stack):
                    trial.data = dict(guarded_capture_percent=0)
                with patch.object(pair.WalletCapacityCheckout, '__init__', init):
                    trial = pair.EventTrial(None, arm, suite)
                with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                    options = trial.service_options('coupon', 'coupon', 23182)
                self.assertEqual(pair.coupon_fetch_flags(True), options[:2])
                self.assertEqual(['1', '500'] if arm == 'long' else ['4096', '8'],
                                 [flag.split('=')[1] for flag in options[2:]])
                self.assertEqual(0, trial.data['guarded_capture_percent'])
                self.assertFalse(trial.data['early_intake'] or trial.data['reuse_created'])
                self.assertEqual(cloud_background.settings(True), trial.data['background_order_flags'])

    def test_debit_pair_uses_one_strategy_and_unchanged_coupon_flags(self):
        first, reverse = pair.DEBIT_PAIRS
        self.assertEqual(('baseline', 'guarded'), pair.PROFILES[first])
        self.assertEqual(('guarded', 'baseline'), pair.PROFILES[reverse])
        for suite in pair.DEBIT_PAIRS:
            for profile in pair.PROFILES[suite]:
                def init(trial, stack):
                    trial.data = {}
                with patch.object(pair.WalletCapacityCheckout, '__init__', init):
                    trial = pair.EventTrial(None, profile, suite)
                self.assertEqual(100 if profile == 'guarded' else 0, trial.data['guarded_capture_percent'])
                self.assertFalse(trial.data['early_intake'] or trial.data['reuse_created'])
                self.assertEqual([10, 20, 40, 80], [s[1] for s in trial.schedule() if s[0] == 'probe'])
                with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                    self.assertEqual(pair.coupon_fetch_flags(True), trial.service_options('coupon', 'coupon', 23182))

    def test_debit_evidence_rejects_missing_commits_rechecks_and_mixed_strategies(self):
        for guarded in (False, True):
            expected, other = ('guarded', 'locked') if guarded else ('locked', 'guarded')
            committed = 5 if guarded else 0
            timer = 'mall_order_payment_capture_single_duration:'
            row = dict(verified_payments=5, planned=5, launched=5, sql_statements={'mall_order:SELECT:seckill_order': dict(count=23)},
                       capture_groups={expected: dict(launched=5, posted=5), other: dict(launched=0, posted=0)},
                       delta=dict(guarded_committed=committed, guarded_rechecked=0),
                       timers=dict(order={timer + expected: dict(count=5)}))
            self.assertEqual(23, pair.debit_evidence(row, guarded)['order_selects'])
            for bad in (row | dict(delta=dict(guarded_committed=committed + 1, guarded_rechecked=0)),
                        row | dict(delta=dict(guarded_committed=committed, guarded_rechecked=1)),
                        row | dict(timers=dict(order={})),
                        row | dict(timers=dict(order={timer + other: dict(count=5)}))):
                with self.assertRaises(RuntimeError):
                    pair.debit_evidence(bad, guarded)
            partial = row | dict(verified_payments=4)
            self.assertEqual(expected, pair.debit_evidence(partial, guarded)['strategy'])
            with self.assertRaises(RuntimeError):
                pair.debit_evidence(partial, not guarded)

    def test_coupon_fetch_trial_changes_only_coupon_defaults_in_opposite_orders(self):
        first, second = pair.COUPON_FETCH
        self.assertEqual(('baseline', 'long'), pair.PROFILES[first])
        self.assertEqual(('long', 'baseline'), pair.PROFILES[second])
        for suite in pair.COUPON_FETCH:
            for profile in pair.PROFILES[suite]:
                trial = pair.EventTrial.__new__(pair.EventTrial)
                trial.idle_pair, trial.experiment = True, suite
                trial.data = dict(coupon_flags=pair.coupon_fetch_flags(profile == 'long'),
                                  background_order_flags=cloud_background.settings(True), early_intake=False,
                                  reuse_created=False)
                with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                    flags = trial.service_options('coupon', 'coupon', 23182)
                    self.assertEqual([], trial.service_options('seckill', 'seckill', 23181))
                    self.assertEqual(cloud_background.settings(True), trial.service_options('order', 'order', 23183)[:-1])
                self.assertEqual(['1', '500'] if profile == 'long' else ['16384', '30'],
                                 [flag.split('=')[1] for flag in flags])

    def test_coupon_fetch_evidence_checks_assignment_resets_and_wallet_overrides(self):
        lines = []
        groups = pair.COUPON_GROUPS | dict(wallet='coupon-wallet-grant-v1-group')
        for kind, name in groups.items():
            for i in range(2):
                tags = '{client_id="consumer-' + name + '-' + str(i) + '"} '
                lines.append('kafka_consumer_coordinator_assigned_partitions' + tags + ('1' if kind == 'wallet' else '4'))
                lines.append('kafka_consumer_fetch_manager_fetch_total' + tags + '12')
        payload = '\n'.join(lines)
        counts = pair.coupon_polls(payload)
        self.assertEqual({k: dict(fetch=24) for k in groups}, pair.coupon_activity(counts))
        for bad in (payload.replace('} 4', '} 1'), '\n'.join(lines[:-1]), payload + '\n' + lines[-1]):
            with self.assertRaises(RuntimeError):
                pair.coupon_polls(bad)
        with self.assertRaises(RuntimeError):
            pair.coupon_activity(counts | dict(consumer_claim_fetch_0=-1))

    def test_coupon_fetch_comparison_rejects_unobserved_reduction_or_short_observation(self):
        baseline = sample(False)
        baseline.update(experiment=pair.COUPON_FETCH[0], batch_profile='baseline', reuse_created=False,
                        early_intake=False, coupon_flags=pair.coupon_fetch_flags(False), coupon_idle_seconds=4.5,
                        idle_coupon_polls={g: dict(fetch=120) for g in (*pair.COUPON_GROUPS, 'wallet')})
        trial = baseline | dict(batch_profile='long', coupon_flags=pair.coupon_fetch_flags(True))
        with self.assertRaisesRegex(RuntimeError, 'idle fetch reduction'):
            pair.validate_arms(baseline, trial)
        with self.assertRaisesRegex(RuntimeError, 'idle coupon measurements'):
            pair.validate_arms(baseline, trial | dict(coupon_idle_seconds=3.8))

    def test_cpu_sampling_records_a_single_baseline_after_reconciliation(self):
        self.assertEqual(('baseline',), pair.PROFILES[pair.CPU_SAMPLE])
        self.assertNotIn(pair.CPU_SAMPLE, pair.TRIALS)
        trial = pair.EventTrial.__new__(pair.EventTrial)
        trial.experiment = pair.CPU_SAMPLE
        self.assertEqual([('probe', r, 30) for r in (10, 20, 40)], [x for x in trial.schedule() if x[0] == 'probe'])
        trial.ports = dict(order=1, coupon=2, gateway=3, seckill=4)
        probe = dict(kind='probe', seconds=30, steady=dict(from_second=5, to_second=29))
        trial.data = dict(stages=[dict(kind='warmup'), probe], recording_complete=False)
        trial.sample_windows = [(100, 20100), (30000, 60000)]
        trial.capture_profiles = Mock()
        probe['jfr'] = {k: dict(java_area=dict(jdbc=4), java_total=dict(all=4)) for k in trial.ports}
        trial.sample_checkout()
        trial.capture_profiles.assert_called_once_with()
        self.assertEqual([(100, 20100), (35000, 59000)], trial.sample_windows)
        self.assertTrue(trial.data['recording_complete'])
        self.assertEqual(4, probe['sample_totals']['order']['java'])

    def test_cpu_sampling_rejects_missing_jvm_or_unmatched_windows(self):
        trial = pair.EventTrial.__new__(pair.EventTrial)
        trial.ports = dict(order=1, coupon=2, gateway=3, seckill=4)
        probe = dict(kind='probe', seconds=30, steady=dict(from_second=5, to_second=29))
        trial.data = dict(stages=[probe], recording_complete=False)
        trial.capture_profiles = Mock()
        trial.sample_windows = []
        with self.assertRaisesRegex(RuntimeError, 'Unmatched sampling windows'):
            trial.sample_checkout()
        trial.capture_profiles.assert_not_called()
        trial.sample_windows = [(30000, 60000)]
        with self.assertRaisesRegex(RuntimeError, 'Incomplete service recording'):
            trial.sample_checkout()
        self.assertFalse(trial.data['recording_complete'])

    def test_intake_protection_and_created_delivery_do_not_mix_treatments(self):
        for suite in pair.OBSERVED_PAIRS:
            for arm in pair.PROFILES[suite]:
                t = pair.EventTrial.__new__(pair.EventTrial)
                t.experiment, t.idle_pair = suite, True
                t.data = dict(background_order_flags=cloud_background.settings(True, wait_ms=2000 if (suite in pair.LOCAL_QUOTA_PAIRS or (suite in (*pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS) and arm in ('leanbroker', 'idleconverge'))) else 500),
                              hold_recovery=arm == 'hold', local_submit=arm == 'local',
                              early_intake=arm == 'early',
                              reuse_created=suite in (*pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS) or arm in ('reuse', 'leanpoll', 'asyncbatch'))
                if suite in pair.COMPAT_PAIRS:
                    t.data['compatibility_workers'] = 1 if arm == 'compact' else 8
                if suite in pair.ASSIST_PAIRS:
                    t.data['assist_enabled'] = arm == 'assist'
                if suite in pair.ORDER_PAIRS:
                    t.data['create_settings'] = pair.order_settings(arm)
                if suite in pair.MERCHANT_PAIRS:
                    t.data['merchant_wait_ms'] = 64 if arm == 'merchant' else 0
                if suite in pair.HEADER_PAIRS:
                    t.data['combine_trace'] = arm == 'headers'
                if suite in pair.CRYPTO_PAIRS:
                    t.data['fast_crypto'] = arm == 'crypto'
                if suite in pair.KAFKA_POLL_PAIRS:
                    t.data['fast_crypto'] = True
                    t.data['kafka_poll_opt'] = arm == 'kafkapoll'
                    t.data['compatibility_workers'] = 1 if arm == 'kafkapoll' else 8
                if suite in pair.ORDER_FAST_PAIRS:
                    t.data['fast_crypto'] = True
                    t.data['kafka_poll_opt'] = True
                    t.data['order_fast_opt'] = arm == 'orderfast'
                    t.data['compatibility_workers'] = 1
                if suite in pair.LOW_WRITE_PAIRS:
                    t.data['fast_crypto'] = True
                    t.data['kafka_poll_opt'] = True
                    t.data['order_fast_opt'] = True
                    t.data['low_write_opt'] = arm == 'lowwrite'
                    t.data['compatibility_workers'] = 1
                if suite in pair.LEAN_POLL_PAIRS:
                    t.data['fast_crypto'] = True
                    t.data['kafka_poll_opt'] = True
                    t.data['order_fast_opt'] = True
                    t.data['low_write_opt'] = True
                    t.data['lean_poll_opt'] = arm == 'leanpoll'
                    t.data['compatibility_workers'] = 1
                if suite in pair.ASYNC_BATCH_PAIRS:
                    t.data['fast_crypto'] = True
                    t.data['kafka_poll_opt'] = True
                    t.data['order_fast_opt'] = True
                    t.data['low_write_opt'] = True
                    t.data['async_batch_opt'] = arm == 'asyncbatch'
                    t.data['compatibility_workers'] = 1
                if suite in pair.LEAN_BROKER_PAIRS:
                    t.data['fast_crypto'] = True
                    t.data['kafka_poll_opt'] = True
                    t.data['order_fast_opt'] = True
                    t.data['low_write_opt'] = True
                    t.data['async_batch_opt'] = True
                    t.data['lean_broker_opt'] = arm == 'leanbroker'
                    t.data['durable_concurrency'] = 4 if arm == 'leanbroker' else 8
                    t.data['compatibility_workers'] = 1
                if suite in pair.IDLE_CONVERGE_PAIRS:
                    t.data['fast_crypto'] = True
                    t.data['kafka_poll_opt'] = True
                    t.data['order_fast_opt'] = True
                    t.data['low_write_opt'] = True
                    t.data['async_batch_opt'] = True
                    t.data['idle_converge_opt'] = arm == 'idleconverge'
                    t.data['durable_concurrency'] = 8
                    t.data['compatibility_workers'] = 1
                if suite in pair.LOCAL_QUOTA_PAIRS:
                    t.data['fast_crypto'] = True
                    t.data['kafka_poll_opt'] = True
                    t.data['order_fast_opt'] = True
                    t.data['low_write_opt'] = True
                    t.data['async_batch_opt'] = True
                    t.data['idle_converge_opt'] = True
                    t.data['local_quota_opt'] = arm == 'localquota'
                    t.data['durable_concurrency'] = 8
                    t.data['compatibility_workers'] = 1
                with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                    order = t.service_options('order', 'order', 23183)
                    gateway = t.service_options('gateway', 'gateway', 23180)
                if suite in pair.SUBMIT_PAIRS:
                    self.assertEqual('--mall.submit.local-inflight=' + str(arm == 'local').lower(), order.pop())
                expected_order = cloud_background.settings(True, wait_ms=2000 if (suite in pair.LOCAL_QUOTA_PAIRS or (suite in (*pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS) and arm in ('leanbroker', 'idleconverge'))) else 500)
                if suite in pair.MERCHANT_PAIRS:
                    expected_order.append('--mall.order.payment.merchant-fetch-wait-ms=' + ('64' if arm == 'merchant' else '0'))
                if suite in (*pair.COMPAT_PAIRS, *pair.KAFKA_POLL_PAIRS, *pair.ORDER_FAST_PAIRS, *pair.LOW_WRITE_PAIRS,
                             *pair.LEAN_POLL_PAIRS, *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS,
                             *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS):
                    expected_order.append('--mall.order.kafka.compatibility-workers=' + ('1' if arm in ('compact', 'kafkapoll') or suite in (*pair.ORDER_FAST_PAIRS, *pair.LOW_WRITE_PAIRS, *pair.LEAN_POLL_PAIRS, *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS) else '8'))
                if (suite in pair.KAFKA_POLL_PAIRS and arm == 'kafkapoll') or suite in (*pair.ORDER_FAST_PAIRS, *pair.LOW_WRITE_PAIRS, *pair.LEAN_POLL_PAIRS, *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS):
                    expected_order.append('--mall.order.kafka.dlq-concurrency=1')
                if suite in (*pair.ORDER_FAST_PAIRS, *pair.LOW_WRITE_PAIRS, *pair.LEAN_POLL_PAIRS, *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS):
                    ff = str(arm == 'orderfast' or suite in (*pair.LOW_WRITE_PAIRS, *pair.LEAN_POLL_PAIRS, *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS)).lower()
                    expected_order.extend([
                        '--mall.internal.http.pooled-client=' + ff,
                        '--mall.order.coupon.direct-bind=' + ff,
                        '--mall.order.payment.cache-active-flag-check=' + ff,
                    ])
                if suite in (*pair.LOW_WRITE_PAIRS, *pair.LEAN_POLL_PAIRS, *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS):
                    lf = str(arm == 'lowwrite' or suite in (*pair.LEAN_POLL_PAIRS, *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS)).lower()
                    expected_order.extend([
                        '--mall.submit.local-inflight=' + lf,
                        '--mall.order.coupon.local-inflight-submit=' + lf,
                    ])
                if suite in pair.LEAN_POLL_PAIRS and arm == 'leanpoll':
                    expected_order.extend([
                        '--mall.order.kafka.isolated-concurrency=1',
                        '--mall.order.payment.merchant-workers=1',
                        '--mall.order.outbox-poll-ms=500',
                    ])
                if (suite in pair.ASYNC_BATCH_PAIRS and arm == 'asyncbatch') or suite in (*pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS):
                    expected_order.extend([
                        '--mall.order.kafka.isolated-concurrency=1',
                        '--mall.order.outbox-poll-ms=500',
                    ])
                if suite in pair.LEAN_BROKER_PAIRS and arm == 'leanbroker':
                    expected_order.extend([
                        '--mall.order.kafka-durable.concurrency=4',
                        '--mall.order.kafka.idle-fetch-wait-ms=2000',
                        '--mall.order.kafka.isolated-fetch-wait-ms=2000',
                    ])
                if suite in (*pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS):
                    ic_on = suite in pair.LOCAL_QUOTA_PAIRS or arm == 'idleconverge'
                    expected_order.append('--mall.order.kafka-durable.lean-allocation-check=' + str(ic_on).lower())
                    if ic_on:
                        expected_order.extend([
                            '--mall.order.kafka.idle-fetch-wait-ms=2000',
                            '--mall.order.kafka.isolated-fetch-wait-ms=2000',
                        ])
                if suite in pair.ASSIST_PAIRS:
                    flag = str(arm == 'assist').lower()
                    expected_order.extend(['--mall.order.payment.capture-batches=' + flag,
                                           '--mall.order.payment.guarded-batches=' + flag,
                                           '--mall.order.payment.capture-workers=' + ('2' if arm == 'assist' else '1'),
                                           '--mall.order.payment.capture-assist=' + flag])
                if suite in pair.ORDER_PAIRS:
                    wait = 80 if arm == 'fill' else 0
                    offset = 'true' if arm == 'offset' else 'false'
                    expected_order.extend([f'--mall.order.kafka-durable.fetch-wait-ms={wait}',
                                           f'--mall.order.kafka-durable.group-offsets={offset}'])
                if suite in pair.CRYPTO_PAIRS:
                    expected_order.append('--mall.checkout.fast-crypto=' + str(arm == 'crypto').lower())
                if suite in (*pair.KAFKA_POLL_PAIRS, *pair.ORDER_FAST_PAIRS, *pair.LOW_WRITE_PAIRS,
                             *pair.LEAN_POLL_PAIRS, *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS,
                             *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS):
                    expected_order.append('--mall.checkout.fast-crypto=true')
                self.assertEqual(expected_order, order[:-1])
                self.assertEqual('--mall.order.outbox-reuse-created-ack=' + str(suite in (*pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS, *pair.LOCAL_QUOTA_PAIRS) or arm in ('reuse', 'leanpoll', 'asyncbatch')).lower(), order[-1])
                expected_flags = ['--mall.gateway.payment-priority.early-intake=' + str(arm == 'early').lower()]
                if suite in pair.HOLD_PAIRS:
                    expected_flags.insert(0, '--mall.gateway.payment-priority.hold-recovery=' + str(arm == 'hold').lower())
                if suite in pair.HEADER_PAIRS:
                    expected_flags.insert(0, '--mall.gateway.combine-trace-headers=' + str(arm == 'headers').lower())
                if suite in pair.KAFKA_POLL_PAIRS:
                    expected_flags.insert(0, '--mall.checkout.fast-crypto=true')
                    expected_flags.insert(0, '--mall.gateway.adaptive.kafka.skip-caught-up-offsets=' + str(arm == 'kafkapoll').lower())
                if suite in (*pair.ORDER_FAST_PAIRS, *pair.LOW_WRITE_PAIRS, *pair.LEAN_POLL_PAIRS,
                             *pair.ASYNC_BATCH_PAIRS, *pair.LEAN_BROKER_PAIRS, *pair.IDLE_CONVERGE_PAIRS,
                             *pair.LOCAL_QUOTA_PAIRS):
                    expected_flags.insert(0, '--mall.checkout.fast-crypto=true')
                    expected_flags.insert(0, '--mall.gateway.adaptive.kafka.skip-caught-up-offsets=true')
                if suite in pair.LOCAL_QUOTA_PAIRS:
                    expected_flags.insert(-1, '--mall.gateway.combined-quota.local-bucket=' + str(arm == 'localquota').lower())
                if suite in pair.CRYPTO_PAIRS:
                    expected_flags.insert(0, '--mall.checkout.fast-crypto=' + str(arm == 'crypto').lower())
                self.assertEqual(expected_flags, gateway)
                expected = (10, 20) if suite == pair.CREATED_PAIR else (10, 20, 40)
                if suite in pair.PAYMENT_PAIRS:
                    expected = (*expected, 80)
                self.assertEqual(expected, pair.probe_rates(suite))

    def test_live_capture_requires_guarded_payments_and_distinguishes_unacknowledged_debits(self):
        delta = dict(capture_batches=2, capture_batched=32, capture_singles=1, capture_fallback=0,
                     capture_queue_capacity=0, capture_queue_timeout=0, capture_queue_interrupted=0,
                     capture_bypass=0, capture_queued=33, capture_failures=0, guarded_committed=33, assist_starts=1)
        row = dict(assist_trial=True, launched=40, planned=40, requests=dict(pay=34), verified_payments=33,
                   captured=32, delta=delta, capture_groups=dict(guarded=dict(launched=40), locked=dict(launched=0)),
                   timers=dict(order={'mall_order_payment_capture_queue': dict(count=33, mean_ms=2)}))
        self.assertEqual(1, pair.live_capture(row, True)['assist']['starts'])
        self.assertEqual(32, pair.live_capture(row, True)['queue']['batched'])
        with self.assertRaises(RuntimeError):
            pair.live_capture(row, False)
        for bad in (dict(verified_payments=31), dict(requests=dict(pay=30)), dict(timers=dict(order={})),
                    dict(delta=delta | dict(guarded_committed=32)), dict(delta=delta | dict(assist_starts=34))):
            with self.assertRaises(RuntimeError):
                pair.live_capture(row | bad, True)
        control = delta | dict(capture_batches=0, capture_batched=0, capture_singles=33, capture_queued=0, assist_starts=0)
        self.assertFalse(pair.live_capture(row | dict(delta=control, timers=dict(order={})), False)['queue']['path_exercised'])
        busy = row | dict(delta=delta | dict(capture_bypass=2, capture_queue_timeout=2))
        self.assertIn('capture_bypass_over_5pct', pair.stage_stop_reasons(busy))

    def test_only_brokers_can_share_the_existing_driver_cpu(self):
        trial = pair.EventTrial.__new__(pair.EventTrial)
        trial.servers, trial.client = '2,5,6', '9'
        trial.data = dict(cpu_set=dict(services=trial.servers, client=trial.client))
        for suite in pair.SHARE_PAIRS:
            for arm in pair.PROFILES[suite]:
                trial.experiment, trial.arm = suite, arm
                masks = {name: [2, 5, 6] for name in ('order', 'coupon', 'seckill', 'gateway', 'mysql', 'redis')}
                for broker in ('1', '2', '3'):
                    masks[broker] = [2, 5, 6, 9] if arm == 'shared' else [2, 5, 6]
                trial.pids = {name: i for i, name in enumerate(masks)}
                for service, allowed in masks.items():
                    self.assertEqual(','.join(map(str, allowed)), trial.container_cpus(service))
                by_pid = {trial.pids[name]: set(allowed) for name, allowed in masks.items()}
                with patch.object(pair.os, 'sched_getaffinity', side_effect=by_pid.__getitem__, create=True):
                    trial.check_affinity()
                    self.assertEqual(masks, trial.data['process_affinity'])
                    by_pid[trial.pids['mysql']].add(9)
                    with self.assertRaises(RuntimeError):
                        trial.check_affinity()
        with self.assertRaises(RuntimeError):
            pair.expected_affinity(dict(services='0,1,2', client='2'), True)

    def test_order_profiles_change_only_one_policy_per_pair(self):
        for suites, treatment in ((pair.ORDER_FETCH, 'fill'), (pair.ORDER_OFFSET, 'offset'),
                                  (pair.ORDER_WIDTH, 'singlelane'), (pair.ORDER_CODEC, 'uncompressed')):
            self.assertEqual(('baseline', treatment), pair.PROFILES[suites[0]])
            self.assertEqual((treatment, 'baseline'), pair.PROFILES[suites[1]])
        with self.assertRaises(RuntimeError):
            pair.order_settings('assist')

    def test_compression_override_is_isolated_to_seckill_and_verified_on_the_log(self):
        baseline = pair.ORDER_CODEC[0]
        with pair.ExitStack() as stack, patch.object(pair, 'require_mode'), \
                patch.dict(pair.os.environ, GITHUB_SHA='revision'), \
                patch.object(pair.os, 'sched_getaffinity', return_value={0, 1, 2, 3}, create=True):
            flags = {}
            for profile, codec in [('baseline', 'lz4'), ('uncompressed', 'none')]:
                trial = pair.EventTrial(stack, profile, baseline)
                flags[profile] = {}
                for service in ('order', 'coupon', 'gateway', 'seckill'):
                    options = trial.service_options(service, service, pair.lab.PORTS[service])
                    if service == 'seckill':
                        options.remove('--spring.kafka.producer.properties[compression.type]=' + codec)
                    flags[profile][service] = options
                evidence = dict(codec=codec, partitions=8, replicas=3, partition_bytes=[100, 0] * 4,
                                bytes_per_replica=400, total_bytes=1200)
                trial.data.update(order_segments=evidence, end_offsets=dict(current=[1, 0] * 4))
                pair.verify_order_segments(trial.data, codec)
                for change in (dict(codec='other'), dict(replicas=1), dict(partition_bytes=[0, 100] * 4),
                               dict(total_bytes=400), dict(bytes_per_replica=500)):
                    with self.assertRaises(RuntimeError):
                        pair.verify_order_segments(trial.data | dict(order_segments=evidence | change), codec)
            self.assertEqual(flags['baseline'], flags['uncompressed'])

    def test_width_pair_changes_only_activity_routing_on_both_services(self):
        with pair.ExitStack() as stack, patch.object(pair, 'require_mode'), \
                patch.dict(pair.os.environ, GITHUB_SHA='revision'), \
                patch.object(pair.os, 'sched_getaffinity', return_value={0, 1, 2, 3}, create=True):
            for suite in pair.ORDER_WIDTH:
                flags = {}
                for profile in pair.PROFILES[suite]:
                    trial = pair.EventTrial(stack, profile, suite)
                    width = 1 if profile == 'singlelane' else 4
                    self.assertEqual(width, trial.lanes)
                    pair.validate_width(trial.data, width)
                    flags[profile] = {}
                    for service in ('order', 'seckill', 'coupon', 'gateway'):
                        options = trial.service_options(service, service, pair.lab.PORTS[service])
                        if service in ('order', 'seckill'):
                            options.remove(f'--mall.seckill.kafka-durable.activity-partitions={width}')
                        flags[profile][service] = options
                self.assertEqual(flags['baseline'], flags['singlelane'])

    def test_width_proof_checks_observed_routing_and_committed_orders(self):
        proof = dict(activity_partitions=1, topic_partitions=8, verified_records=99)
        stage = dict(partition_evidence=proof, final_counts=dict(orders=99))
        arm = dict(partitions=1, buckets=1, stages=[stage])
        pair.validate_width(arm, 1)
        for change in (dict(partitions=4), dict(buckets=4)):
            with self.assertRaises(RuntimeError):
                pair.validate_width(arm | change, 1)
        for change in (dict(activity_partitions=4), dict(topic_partitions=1), dict(verified_records=100)):
            with self.assertRaises(RuntimeError):
                pair.validate_width(arm | dict(stages=[stage | dict(partition_evidence=proof | change)]), 1)

    def test_gateway_trace_rewrite_requires_buyer_coverage_on_clean_tiers(self):
        self.assertEqual(('baseline', 'headers'), pair.PROFILES[pair.HEADER_PAIRS[0]])
        self.assertEqual(('headers', 'baseline'), pair.PROFILES[pair.HEADER_PAIRS[1]])
        row = dict(requests=dict(pay=3, buy=3), delta=dict(trace_deferred=0))
        pair.verify_trace_rewrites(row, False)
        with self.assertRaises(RuntimeError):
            pair.verify_trace_rewrites(row, True)
        row['delta']['trace_deferred'] = 5
        for enabled in (True, False):
            with self.assertRaises(RuntimeError):
                pair.verify_trace_rewrites(row, enabled)
        row['delta']['trace_deferred'] = 6
        pair.verify_trace_rewrites(row, True)

    def test_fast_crypto_requires_full_buyer_coverage_across_services(self):
        self.assertEqual(('baseline', 'crypto'), pair.PROFILES[pair.CRYPTO_PAIRS[0]])
        self.assertEqual(('crypto', 'baseline'), pair.PROFILES[pair.CRYPTO_PAIRS[1]])
        row = dict(planned=10, delta=dict(direct_verified=0, compact_issued=0, compact_verified=0))
        pair.verify_fast_crypto(row, False)
        with self.assertRaises(RuntimeError):
            pair.verify_fast_crypto(row, True)
        row['delta'] = dict(direct_verified=10, compact_issued=10, compact_verified=4)
        for enabled in (True, False):
            with self.assertRaises(RuntimeError):
                pair.verify_fast_crypto(row, enabled)
        row['delta']['compact_verified'] = 5
        pair.verify_fast_crypto(row, True)

    def test_merchant_fetch_evidence_requires_every_posting_and_distinguishes_duplicates(self):
        self.assertEqual(('baseline', 'merchant'), pair.PROFILES[pair.MERCHANT_PAIRS[0]])
        self.assertEqual(('merchant', 'baseline'), pair.PROFILES[pair.MERCHANT_PAIRS[1]])
        row = dict(planned=20, verified_payments=20, final_counts=dict(postings=20),
                   delta=dict(poll_calls=5, poll_merged=3, poll_records=21, timestamp_unusable=0, posted=20,
                              read_timeout=1), requests=dict(payment_lookup=21),
                   timers=dict(order={'mall_order_payment_merchant_created_to_listener': dict(count=21, mean_ms=30),
                                      'mall_order_payment_merchant_transaction': dict(count=5, mean_ms=3),
                                      'mall_order_db_payment_commit:apply:ok': dict(count=5)}),
                   sql_statements={'mall_order:INSERT:order_payment_ledger': dict(count=5)})
        self.assertEqual(dict(polls=5, merged=3, records=21, commits=5, inserts=5, posted=20, fetch_ms=30,
                              transaction_ms=3, timeouts=1, reads=21), pair.merchant_cost(row, complete=True))
        for delta in (dict(posted=19), dict(poll_calls=0), dict(poll_records=20), dict(timestamp_unusable=1)):
            with self.assertRaises(RuntimeError):
                pair.merchant_cost(row | dict(delta=row['delta'] | delta), complete=True)
        with self.assertRaises(RuntimeError):
            pair.merchant_cost(row | dict(sql_statements={}), complete=True)

    def test_final_order_positions_require_all_partitions_and_empty_uncommitted_logs(self):
        ends = [0, 0, 1, 2, 4, 5, 7, 8]
        rows = [f'{pair.lab.GROUP} {pair.lab.TOPIC} {i} {n} {n} 0 client' for i, n in enumerate(ends)]
        prefix = f'{pair.lab.GROUP} {pair.lab.TOPIC} '
        rows[0] = prefix + '0 - 0 - client'
        self.assertEqual(ends, pair.order_positions('\n'.join(rows), ends))
        for bad in (rows[1:], rows + [rows[1]], rows[:-1] + [prefix + '7 7 8 1 client'],
                    rows[:-1] + [prefix + '7 - 8 - client'], rows[:-1] + [prefix + '7 9 9 0 client']):
            with self.assertRaises(RuntimeError):
                pair.order_positions('\n'.join(bad), ends)

    def test_order_transactions_listener_calls_and_offset_commits_are_independent(self):
        delta = dict(durable_created_batches=1, durable_batched_orders=3,
                     durable_segment_fallbacks=0, durable_batch_deadlock_retries=0)
        for size in ('one', 'small', 'medium', 'full', 'large'):
            delta['durable_listener_' + size] = int(size in ('one', 'small'))
        for i in range(8):
            delta['consumer_current_fetch_' + str(i)] = 10
            delta['durable_commits_' + str(i)] = int(i == 0)
        records = {str(i): 4 if i == 0 else 0 for i in range(8)}
        row = dict(delta=delta, final_counts=dict(orders=4), planned=4, verified_payments=4,
                   consumer_record_samples=[dict.fromkeys(records, 0), records],
                   timers=dict(order={'mall_order_kafka_durable_record_to_listener:create': dict(count=4),
                                      'mall_order_kafka_durable_listener_to_commit': dict(count=4, mean_ms=9.5),
                                      'mall_order_db_connection_commit:create:ok': dict(count=2)}),
                   sql_statements={'mall_order:INSERT:seckill_order': dict(count=2)})
        values = pair.creation_cost(row, complete=True)
        self.assertEqual((4, 2, 2, 1, 3), tuple(values[key] for key in
                         ('created', 'listener_calls', 'commits', 'offset_commits', 'batched')))
        self.assertIsNone(values['commit_ns'])
        self.assertEqual(4, values['fetched'])
        self.assertEqual(4, values['received'])
        for bad in (dict(durable_batched_orders=5), dict(durable_commits_1=-1),
                    dict(durable_listener_full=1), dict(durable_commit_ns_1=20)):
            with self.assertRaises(RuntimeError):
                pair.creation_cost(row | dict(delta=delta | bad), complete=True)
        records['0'] = 2
        with self.assertRaises(RuntimeError):
            pair.creation_cost(row, complete=True)
        del records['0']
        self.assertIsNone(pair.creation_cost(row, complete=True)['fetched'])
        del row['timers']['order']['mall_order_kafka_durable_record_to_listener:create']
        with self.assertRaises(RuntimeError):
            pair.creation_cost(row, complete=True)

    def test_only_broker_compilation_changes_and_all_three_processes_are_verified(self):
        flags = pair.lab.compilation_flags('smoke')
        processes = dict(zip(pair.BROKERS, (10, 11, 12)))
        config = pair.lab.broker_settings('test', 1, 'test')
        for suite in pair.BROKER_PAIRS:
            self.assertEqual((10, 20, 40, 80), pair.probe_rates(suite))
            for arm in pair.PROFILES[suite]:
                trial = pair.EventTrial.__new__(pair.EventTrial)
                trial.experiment, trial.arm = suite, arm
                expected = flags if arm == 'broker-c1' else []
                opts = ' '.join([config['KAFKA_HEAP_OPTS'], *expected])
                with patch.object(pair.WalletCapacityCheckout, 'start') as start:
                    trial.start('1', 'kafka', 'port', config)
                    start.assert_called_once_with('1', 'kafka', 'port', config | dict(KAFKA_HEAP_OPTS=opts))
                    trial.start('redis', 'redis', 'port', {}, 'redis-server')
                    start.assert_called_with('redis', 'redis', 'port', {}, 'redis-server')
                command = ('java ' + opts + ' kafka.Kafka broker.properties').replace(' ', chr(0)).encode()
                with patch.object(pair.lab.Path, 'read_bytes', return_value=command) as read:
                    self.assertEqual(dict.fromkeys(pair.BROKERS, expected),
                                     pair.live_broker_flags(processes, not expected))
                    self.assertEqual(3, read.call_count)
                    with self.assertRaises(RuntimeError):
                        pair.live_broker_flags(processes, bool(expected))
                    read.side_effect = [command, command, b'java']
                    with self.assertRaisesRegex(RuntimeError, 'Missing Kafka JVM'):
                        pair.live_broker_flags(processes, not expected)

    def test_omission_requires_direct_reads_and_measured_lock_cleanup(self):
        for suite in pair.INDEX_PAIRS:
            for arm in pair.PROFILES[suite]:
                runner = pair.EventTrial.__new__(pair.EventTrial)
                runner.experiment, runner.idle_pair = suite, True
                runner.data = dict(coupon_flags=pair.coupon_fetch_flags(True), omit_eviction=arm == 'omit')
                with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                    flags = runner.service_options('coupon', 'coupon', 23181)
                self.assertEqual(pair.coupon_fetch_flags(True), flags[:-1])
                self.assertEqual('--mall.coupon.redis-wallet.omit-unused-index-eviction=' + str(arm == 'omit').lower(), flags[-1])
        delta = dict(wallet_eviction_omitted=4, wallet_redis=0, wallet_eviction_error=0)
        timers = {'mall_coupon_lock_stage:post_commit_evict': dict(count=2, total_ms=1)}
        row = dict(kind='probe', planned=2, verified_payments=2, timers=dict(coupon=timers), delta=delta)
        self.assertEqual(4, pair.index_evidence(row, True)['omitted_users'])
        with self.assertRaises(RuntimeError):
            pair.index_evidence(row, False)
        for change in (dict(wallet_eviction_omitted=1), dict(wallet_redis=1), dict(wallet_eviction_error=1)):
            with self.assertRaises(RuntimeError):
                pair.index_evidence(row | dict(delta=delta | change), True)
        with self.assertRaises(RuntimeError):
            pair.index_evidence(row | dict(timers=dict(coupon={})), True)

    def test_submit_comparison_requires_one_guard_and_signed_detail_per_completed_payment(self):
        timers = {}
        for stage, phases in pair.cloud_profile.PAYMENT_DETAILS.items():
            timers['mall_gateway_payment_stage:' + stage] = dict(count=2, total_ms=3)
            for phase in phases:
                timers['mall_gateway_payment_detail:' + phase] = dict(count=2, total_ms=1.5)
        delta = dict(submit_local=2, submit_redis=0, attested=2)
        row = dict(kind='probe', planned=2, verified_payments=2, timers=dict(gateway=timers), delta=delta)
        self.assertEqual('local', pair.submit_evidence(row, True)['scope'])
        with self.assertRaises(RuntimeError):
            pair.submit_evidence(row, False)
        for changed in (dict(attested=1), dict(submit_local=1), dict(submit_redis=1)):
            with self.assertRaises(RuntimeError):
                pair.submit_evidence(row | dict(delta=delta | changed), True)
        for altered in (dict(count=1), dict(total_ms=2)):
            copy_row = copy.deepcopy(row)
            copy_row['timers']['gateway']['mall_gateway_payment_detail:route'].update(altered)
            with self.assertRaises(RuntimeError):
                pair.submit_evidence(copy_row, True)

    def test_jit_uses_matching_conditioning_and_reads_actual_application_arguments(self):
        t = pair.EventTrial.__new__(pair.EventTrial)
        t.experiment = pair.JIT_PAIR
        self.assertEqual([('single', 1, 1), ('warmup', 5, 20)] + [('primer', 5, 20)] * 4
                         + [('primer', 10, 30), ('probe', 10, 30), ('probe', 20, 30), ('probe', 40, 30)], t.schedule())
        self.assertEqual(('baseline', 'tiered'), pair.PROFILES[pair.JIT_PAIR])
        apps = {k: Mock(pid=i) for i, k in enumerate(('order', 'coupon', 'seckill', 'gateway'))}
        for tiered in (True, False):
            flags = [] if tiered else pair.lab.compilation_flags('smoke')
            command = chr(0).join(['java', *flags, '-Xmx384m', '-jar', 'app.jar', '--unused']).encode()
            with patch.object(pair.lab.Path, 'read_bytes', return_value=command):
                self.assertEqual({k: flags for k in apps}, pair.verify_running_compilers(apps, tiered))
                with self.assertRaises(RuntimeError):
                    pair.verify_running_compilers(apps, not tiered)

    def test_reconciles_unique_outcomes_before_reporting_protection_and_reuse(self):
        row = dict(planned=100, verified_payments=90, final_counts=dict(orders=93),
                   buyer_outcomes=dict(paid=90, both_unpaid=2, order_only=1, coupon_only=3, neither=4, not_launched=0),
                   delta=dict(created_sent=98, created_skipped=6, created_acked=93, created_reused=1, early_intake=0),
                   gateway_evidence=dict(payment_protection=dict(pay_concurrency_rejected=2, intake_shed_total=11)),
                   settlement_states=dict(ledger=dict(locked=2)))
        row['delta'].update({'denial_' + key: 0 for key in pair.DENIAL_REASONS})
        row['delta']['denial_severe_latency'] = 1
        observed = pair.reconcile_delivery(row, True, False)
        self.assertEqual(1, observed['reserve_denial']['unattributed'])
        self.assertEqual((90, 5, 4), (observed['paid'], observed['extra_sends'], observed['mixed_outcomes']))
        with self.assertRaises(RuntimeError):
            pair.reconcile_delivery(row, False, False)
        row['delta'].update(created_reused=0, early_intake=15)
        self.assertEqual(15, pair.reconcile_delivery(row, False, True)['early_intake'])
        for change in [dict(created_acked=92), dict(created_sent=92), dict(created_skipped=-1), dict(early_intake=-1),
                       dict(denial_recent_cut=2), dict(denial_severe_latency=-1)]:
            with self.assertRaises(RuntimeError):
                pair.reconcile_delivery(row | dict(delta=row['delta'] | change), False, True)
        with self.assertRaises(RuntimeError):
            pair.reconcile_delivery(row | dict(planned=101), False, True)

    def test_measure_attaches_writer_mode_before_interpreting_live_counts(self):
        for enabled, idle in [(False, True), (False, False), (True, False)]:
            with self.subTest(enabled=enabled, idle=idle):
                trial = pair.EventTrial.__new__(pair.EventTrial)
                trial.idle_pair = idle
                trial.experiment = pair.IDLE_PAIR if idle else pair.EVENT_PAIR
                trial.data = {}
                trial.enabled = enabled
                trial.fetch_times = [1.0, 3.0]

                def stage(*args):
                    trial.fetch_times.extend([10.0, 40.5])
                    delta = dict(ack_batches=1, ack_rows=2, sales_entry_batches=1, sales_entry_messages=2,
                                 mixed_ack_rounds=int(enabled), mixed_ack_groups=2 * int(enabled),
                                 mixed_ack_rows=2 * int(enabled), sales_batches=0, sales_rows=0, sales_rereads=0)
                    if idle:
                        delta.update({f'consumer_{k}_fetch_{n}': 1 for k in cloud_background.GROUPS for n in range(8)})
                    return dict(delta=delta, timers={'order': {}}, sql_statements={}, kind='probe')

                with patch.object(pair.WalletCapacityCheckout, 'measure', side_effect=stage):
                    measured = trial.measure(2, 'probe', 10, 30)
                self.assertEqual(enabled, measured['batch_enabled'])
                self.assertEqual(int(enabled), measured['event_counts']['mixed_ack']['rounds'])
                self.assertEqual(2, measured['event_counts']['ack_rows'])
                self.assertEqual(idle, 'consumer_activity' in measured)
                if idle:
                    self.assertEqual(30.5, measured['consumer_seconds'])
                    self.assertEqual(8, measured['consumer_activity']['legacy']['fetch'])

    def test_acknowledgment_only_runs_first_without_fast_sales_or_extra_delay(self):
        a, b = sample(False), sample(True)
        self.assertEqual(('ack', 'baseline'), pair.PROFILES[pair.ACK_PAIR])
        a['experiment'] = pair.ACK_PAIR
        b.update(experiment=pair.ACK_PAIR, batch_profile='ack', outbox_wake_delay_ms=25)
        counts = b['stages'][1]['event_counts']
        with self.assertRaises(RuntimeError):
            pair.paired_rates(a, b)
        counts['sales_fast_rows'] = 0
        self.assertEqual([10], pair.paired_rates(a, b))
        for change in [dict(outbox_wake_delay_ms=75), dict(experiment=pair.EVENT_PAIR), dict(batch_profile='batch')]:
            with self.assertRaises(RuntimeError):
                pair.paired_rates(a, b | change)
        counts['mixed_ack']['rounds'] = 0
        with self.assertRaises(RuntimeError):
            pair.paired_rates(a, b)

    def test_common_paid_rates_only(self):
        a, b = sample(False), sample(True)
        with self.assertRaisesRegex(RuntimeError, 'Both arms must reconcile'):
            pair.paired_rates(a | dict(reconciled=True, passed=False), b)
        a['stages'].append(dict(a['stages'][1], rate=20))
        self.assertEqual([10], pair.paired_rates(a, b))
        b['stages'][1]['steady']['eligible'] = False
        self.assertEqual([], pair.paired_rates(a, b))

    def test_unmatched_configuration_or_observation_fails_closed(self):
        a, b = sample(False), sample(True)
        for change in [dict(revision='other'), dict(batch_profile='baseline'), dict(partitions=1),
                       dict(durability={}), dict(passed=False), dict(outbox_wake_delay_ms=25)]:
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                pair.paired_rates(a, b | change)
        for change in [dict(owner_result_reads=0),
                       dict(seconds=31), dict(batch_enabled=False)]:
            invalid = copy.deepcopy(b)
            invalid['stages'][1].update(change)
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                pair.paired_rates(a, invalid)
        missing = copy.deepcopy(b)
        missing['stages'][1]['cost_evidence']['complete'] = False
        self.assertEqual([], pair.paired_rates(a, missing))
        for k in ('outbox_commits', 'sales_fast_rows', 'sales_entry_batches', 'ack_batches'):
            invalid = copy.deepcopy(b)
            invalid['stages'][1]['event_counts'][k] = 0
            with self.assertRaises(RuntimeError):
                pair.paired_rates(a, invalid)
        b['stages'].append(b['stages'][1])
        with self.assertRaises(RuntimeError):
            pair.paired_rates(a, b)

    def test_idle_comparison_guards_compatibility_settings_eight_consumers_and_offsets(self):
        def arm(ext):
            d = {f'consumer_{k}_fetch_{i}': (2 if ext else 10) for k in cloud_background.GROUPS for i in range(8)}
            data = sample(False) | dict(experiment=pair.IDLE_PAIR, batch_profile='idle' if ext else 'baseline', outbox_wake_delay_ms=25,
                background_order_flags=cloud_background.settings(ext), empty_offsets={k: [0] * 8 for k in cloud_background.TOPICS},
                idle_consumers=dict(seconds=4.1, activity={k: dict(fetch=8) for k in cloud_background.GROUPS}),
                end_offsets=dict(legacy=[0] * 8, sql=[0] * 8, current=[38] * 8))
            data['stages'][0]['final_counts'] = dict(orders=1)
            data['stages'][1].update(final_counts=dict(orders=300), delta=d, consumer_seconds=30.5, consumer_activity=cloud_background.activity(d))
            return data

        self.assertEqual(('baseline', 'idle'), pair.PROFILES[pair.IDLE_PAIR])
        a, b = arm(False), arm(True)
        self.assertEqual([10], pair.paired_rates(a, b))
        for change in [dict(background_order_flags=cloud_background.settings(False)), dict(outbox_wake_delay_ms=75), dict(batch_profile='batch'),
                       dict(idle_consumers=dict(seconds=3.5, activity={k: dict(fetch=8) for k in cloud_background.GROUPS})),
                       dict(empty_offsets=dict(legacy=[1] + [0] * 7, sql=[0] * 8, current=[0] * 8)),
                       dict(end_offsets=dict(legacy=[0] * 8, sql=[1] + [0] * 7, current=[38] * 8)),
                       dict(end_offsets=dict(legacy=[0] * 8, sql=[0] * 8, current=[10] * 8))]:
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                pair.paired_rates(a, b | change)
        for mutate in [lambda d: d['stages'][1].update(batch_enabled=True), lambda d: d['stages'][1]['event_counts'].update(sales_fast_rows=1),
                       lambda d: d['stages'][1]['event_counts']['mixed_ack'].update(rounds=1), lambda d: d['stages'][1]['delta'].pop('consumer_legacy_fetch_7'),
                       lambda d: d['stages'][1]['consumer_activity']['sql'].update(fetch=1), lambda d: d['stages'][1].update(consumer_seconds=0),
                       lambda d: d['stages'].append(copy.deepcopy(d['stages'][1]))]:
            bad = copy.deepcopy(b)
            mutate(bad)
            with self.assertRaises(RuntimeError):
                pair.paired_rates(a, bad)
        t = pair.EventTrial.__new__(pair.EventTrial)
        t.experiment, t.arm, t.enabled, t.idle_pair, t.name = pair.IDLE_PAIR, 'idle', False, True, 'checkout-abcdef012345'
        t.ports, t.fetch_times, t.data = dict(order=23183), [], dict(background_order_flags=cloud_background.settings(True), stages=[])
        t.phase, t.check_apps, t.save, t.sql = Mock(), Mock(), Mock(), Mock()
        with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: ['--base=1']):
            self.assertEqual(['--base=1', *cloud_background.settings(True)], t.service_options('order', 'order', 23183))
            self.assertEqual(['--base=1'], t.service_options('seckill', 'seckill', 23182))
        before = {f'consumer_{k}_fetch_{i}': 1 for k in cloud_background.GROUPS for i in range(8)}
        after, empty, end = {k: v + 3 for k, v in before.items()}, {k: [0] * 8 for k in cloud_background.TOPICS}, dict(legacy=[0] * 8, sql=[0] * 8, current=[38] * 8)
        with patch.object(pair.WalletCapacityCheckout, 'launch'), patch.object(pair.lab, 'fetch', return_value='m'), \
                patch.object(pair.cloud_background, 'counters', side_effect=[before, after]), patch.object(pair.time, 'sleep'), \
                patch.object(pair.cloud_background, 'observe_offsets', return_value=empty) as obs, patch.object(pair.time, 'monotonic', side_effect=[10.0, 14.5]):
            t.launch()
            obs.assert_called_once_with(t.name)
            self.assertEqual((empty, 24), (t.data['empty_offsets'], t.data['idle_consumers']['activity']['legacy']['fetch']))
        t.data['passed'] = True
        t.data['stages'] = [dict(final_counts=dict(orders=300), verified_payments=300)]
        with patch.object(pair.WalletCapacityCheckout, 'run'), patch.object(pair.cloud_paths, 'verify_sales_links', return_value={}), \
                patch.object(pair.cloud_background, 'observe_offsets', return_value=end) as end_obs:
            t.run()
            end_obs.assert_called_once_with(t.name, 300)
            self.assertEqual((end, True), (t.data['end_offsets'], t.data['passed']))
            self.assertTrue(t.data['reconciled'])

    def test_kafka_poll_pair_options_and_verification(self):
        first, reverse = pair.KAFKA_POLL_PAIRS
        self.assertEqual(('baseline', 'kafkapoll'), pair.PROFILES[first])
        self.assertEqual(('kafkapoll', 'baseline'), pair.PROFILES[reverse])
        for suite in pair.KAFKA_POLL_PAIRS:
            for arm in pair.PROFILES[suite]:
                def init(trial, stack):
                    trial.data = {}
                with patch.object(pair.WalletCapacityCheckout, '__init__', init):
                    trial = pair.EventTrial(None, arm, suite)
                enabled = arm == 'kafkapoll'
                self.assertTrue(trial.data['fast_crypto'])
                self.assertEqual(enabled, trial.data['kafka_poll_opt'])
                self.assertEqual(1 if enabled else 8, trial.data['compatibility_workers'])
                with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                    seckill = trial.service_options('seckill', 'seckill', 23182)
                    coupon = trial.service_options('coupon', 'coupon', 23181)
                expected_seckill = ['--mall.seckill.kafka-durable.skip-caught-up-lane-sync=' + str(enabled).lower()]
                if enabled:
                    expected_seckill.append('--mall.seckill.kafka.cancel-concurrency=1')
                expected_seckill.append('--mall.checkout.fast-crypto=true')
                self.assertEqual(expected_seckill, seckill)
                self.assertEqual(pair.coupon_fetch_flags(enabled, wallet=True) + ['--mall.checkout.fast-crypto=true'], coupon)
        pair.verify_kafka_poll(dict(delta=dict(gateway_offsets_skipped=12, fence_lane_syncs_skipped=45)), True)
        pair.verify_kafka_poll(dict(delta=dict(gateway_offsets_skipped=0, fence_lane_syncs_skipped=0)), False)
        for bad in (dict(gateway_offsets_skipped=0, fence_lane_syncs_skipped=5),
                    dict(gateway_offsets_skipped=5, fence_lane_syncs_skipped=0)):
            with self.assertRaises(RuntimeError):
                pair.verify_kafka_poll(dict(delta=bad), True)
        with self.assertRaises(RuntimeError):
            pair.verify_kafka_poll(dict(delta=dict(gateway_offsets_skipped=1, fence_lane_syncs_skipped=0)), False)

    def test_order_fast_pair_options_and_verification(self):
        first, reverse = pair.ORDER_FAST_PAIRS
        self.assertEqual(('baseline', 'orderfast'), pair.PROFILES[first])
        self.assertEqual(('orderfast', 'baseline'), pair.PROFILES[reverse])
        pair.verify_order_fast(dict(planned=10, delta=dict(pooled_http_requests=10, direct_coupon_binds=10, active_flag_skipped=9)), True)
        pair.verify_order_fast(dict(planned=10, delta=dict(direct_coupon_binds=0, active_flag_skipped=0)), False)
        for bad in (dict(pooled_http_requests=9, direct_coupon_binds=10, active_flag_skipped=9),
                    dict(pooled_http_requests=10, direct_coupon_binds=9, active_flag_skipped=9),
                    dict(pooled_http_requests=10, direct_coupon_binds=10, active_flag_skipped=8)):
            with self.assertRaises(RuntimeError):
                pair.verify_order_fast(dict(planned=10, delta=bad), True)
        with self.assertRaises(RuntimeError):
            pair.verify_order_fast(dict(planned=10, delta=dict(direct_coupon_binds=1, active_flag_skipped=0)), False)

    def test_low_write_pair_options_and_verification(self):
        first, reverse = pair.LOW_WRITE_PAIRS
        self.assertEqual(('baseline', 'lowwrite'), pair.PROFILES[first])
        self.assertEqual(('lowwrite', 'baseline'), pair.PROFILES[reverse])
        good_on = dict(submit_local=10, submit_redis=0, submit_scoped_local=10,
                       wallet_eviction_omitted=10, wallet_eviction_error=0, wallet_redis=0,
                       guarded_redemption_rows=8, guarded_redemption_batches=2)
        good_off = dict(submit_local=0, submit_redis=10, submit_scoped_local=0,
                        wallet_eviction_omitted=0, wallet_eviction_error=0, wallet_redis=0,
                        guarded_redemption_rows=0, guarded_redemption_batches=0)
        pair.verify_low_write(dict(planned=10, delta=good_on), True)
        pair.verify_low_write(dict(planned=10, delta=good_off), False)
        for key, bad_val in (('submit_local', 9), ('submit_redis', 1), ('submit_scoped_local', 9),
                             ('wallet_eviction_omitted', 9), ('wallet_eviction_error', 1),
                             ('guarded_redemption_rows', 0), ('guarded_redemption_batches', 0)):
            with self.assertRaises(RuntimeError):
                pair.verify_low_write(dict(planned=10, delta=good_on | {key: bad_val}), True)
        for key, bad_val in (('submit_local', 1), ('submit_redis', 9), ('submit_scoped_local', 1),
                             ('wallet_eviction_omitted', 1), ('guarded_redemption_rows', 1)):
            with self.assertRaises(RuntimeError):
                pair.verify_low_write(dict(planned=10, delta=good_off | {key: bad_val}), False)

    def test_lean_poll_pair_options_and_assignments(self):
        first, reverse = pair.LEAN_POLL_PAIRS
        self.assertEqual(('baseline', 'leanpoll'), pair.PROFILES[first])
        self.assertEqual(('leanpoll', 'baseline'), pair.PROFILES[reverse])
        for arm, enabled in (('baseline', False), ('leanpoll', True)):
            t = pair.EventTrial.__new__(pair.EventTrial)
            t.experiment, t.arm, t.idle_pair, t.batch_profile = first, arm, True, arm
            t.data = dict(background_order_flags=cloud_background.settings(True), fast_crypto=True,
                          kafka_poll_opt=True, order_fast_opt=True, low_write_opt=True, lean_poll_opt=enabled,
                          compatibility_workers=1, early_intake=False, reuse_created=enabled,
                          coupon_flags=pair.coupon_fetch_flags(True, wallet=True))
            self.assertEqual([2] if enabled else [1, 1], t.expected_wallet_assignment())
            self.assertEqual([16] if enabled else [4, 4, 4, 4], t.expected_sales_assignment())
            self.assertEqual(['--mall.seckill.sales.fast-insert=true'], t.batch_service_options('seckill'))
            with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                seckill = t.service_options('seckill', 'seckill', 23182)
                coupon = t.service_options('coupon', 'coupon', 23181)
            self.assertEqual(enabled, '--spring.kafka.listener.concurrency=1' in seckill)
            self.assertEqual(enabled, '--mall.seckill.admission-poll-ms=2000' in seckill)
            self.assertEqual(enabled, '--spring.kafka.listener.concurrency=1' in coupon)
            self.assertEqual(enabled, '--mall.coupon.redis-wallet.recovery-ms=1000' in coupon)

    def test_async_batch_pair_keeps_buyer_path_concurrency_and_batches_async_consumers(self):
        first, reverse = pair.ASYNC_BATCH_PAIRS
        self.assertEqual(('baseline', 'asyncbatch'), pair.PROFILES[first])
        self.assertEqual(('asyncbatch', 'baseline'), pair.PROFILES[reverse])
        for arm, enabled in (('baseline', False), ('asyncbatch', True)):
            t = pair.EventTrial.__new__(pair.EventTrial)
            t.experiment, t.arm, t.idle_pair, t.batch_profile = first, arm, True, arm
            t.data = dict(background_order_flags=cloud_background.settings(True), fast_crypto=True,
                          kafka_poll_opt=True, order_fast_opt=True, low_write_opt=True, async_batch_opt=enabled,
                          compatibility_workers=1, early_intake=False, reuse_created=enabled,
                          coupon_flags=pair.coupon_fetch_flags(True, wallet=True))
            self.assertEqual([1, 1], t.expected_wallet_assignment())
            self.assertEqual([16] if enabled else [4, 4, 4, 4], t.expected_sales_assignment())
            self.assertEqual(['--mall.seckill.sales.fast-insert=true'], t.batch_service_options('seckill'))
            with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                seckill = t.service_options('seckill', 'seckill', 23182)
                coupon = t.service_options('coupon', 'coupon', 23181)
                order = t.service_options('order', 'order', 23183)
            self.assertEqual(enabled, '--mall.seckill.sales.concurrency=1' in seckill)
            self.assertEqual(enabled, '--mall.seckill.sales.fetch-wait-ms=100' in seckill)
            self.assertEqual(enabled, '--mall.seckill.admission-poll-ms=2000' in seckill)
            self.assertEqual(enabled, '--mall.coupon.settlement.redemption-concurrency=1' in coupon)
            self.assertEqual(enabled, '--mall.coupon.settlement.redemption-fetch-wait-ms=100' in coupon)
            self.assertNotIn('--spring.kafka.listener.concurrency=1', coupon)
            self.assertNotIn('--mall.order.payment.merchant-workers=1', order)

    def test_lean_broker_pair_converges_durable_and_idle_consumers_while_keeping_wallet_and_merchant(self):
        first, reverse = pair.LEAN_BROKER_PAIRS
        self.assertEqual(('baseline', 'leanbroker'), pair.PROFILES[first])
        self.assertEqual(('leanbroker', 'baseline'), pair.PROFILES[reverse])
        for arm, enabled in (('baseline', False), ('leanbroker', True)):
            t = pair.EventTrial.__new__(pair.EventTrial)
            t.experiment, t.arm, t.idle_pair, t.batch_profile = first, arm, True, arm
            t.data = dict(
                background_order_flags=cloud_background.settings(True, wait_ms=2000 if enabled else 500),
                fast_crypto=True, kafka_poll_opt=True, order_fast_opt=True, low_write_opt=True,
                async_batch_opt=True, lean_broker_opt=enabled, durable_concurrency=4 if enabled else 8,
                compatibility_workers=1, early_intake=False, reuse_created=True,
                coupon_flags=pair.coupon_fetch_flags(True, wallet=True, wait_ms=2000 if enabled else 500))
            self.assertEqual([1, 1], t.expected_wallet_assignment())
            self.assertEqual([2, 2, 2, 2] if enabled else [1] * 8, t.expected_order_assignment())
            self.assertEqual([16], t.expected_sales_assignment())
            self.assertEqual(['--mall.order.outbox-combined-ack=true'], t.batch_service_options('order'))
            self.assertEqual(['--mall.seckill.sales.fast-insert=true'], t.batch_service_options('seckill'))
            with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                seckill = t.service_options('seckill', 'seckill', 23182)
                coupon = t.service_options('coupon', 'coupon', 23181)
                order = t.service_options('order', 'order', 23183)
            self.assertEqual(enabled, '--mall.order.kafka-durable.concurrency=4' in order)
            self.assertEqual(enabled, '--mall.order.kafka.idle-fetch-wait-ms=2000' in order)
            self.assertEqual(enabled, '--mall.order.kafka.isolated-fetch-wait-ms=2000' in order)
            self.assertEqual(enabled, '--spring.kafka.listener.concurrency=1' in coupon)
            self.assertEqual(enabled, '--mall.coupon.redis-wallet.concurrency=2' in coupon)
            self.assertEqual(enabled, '--spring.kafka.consumer.properties[fetch.max.wait.ms]=2000' in seckill)
            self.assertIn('--mall.coupon.settlement.redemption-concurrency=1', coupon)
            self.assertIn('--mall.seckill.sales.concurrency=1', seckill)
            self.assertNotIn('--mall.order.payment.merchant-workers=1', order)

    def test_idle_converge_pair_keeps_all_three_buyer_groups_and_paired_rates_validates_stacked_arms(self):
        first, reverse = pair.IDLE_CONVERGE_PAIRS
        self.assertEqual(('baseline', 'idleconverge'), pair.PROFILES[first])
        self.assertEqual(('idleconverge', 'baseline'), pair.PROFILES[reverse])
        for arm, enabled in (('baseline', False), ('idleconverge', True)):
            t = pair.EventTrial.__new__(pair.EventTrial)
            t.experiment, t.arm, t.idle_pair, t.batch_profile = first, arm, True, arm
            t.data = dict(
                background_order_flags=cloud_background.settings(True, wait_ms=2000 if enabled else 500),
                fast_crypto=True, kafka_poll_opt=True, order_fast_opt=True, low_write_opt=True,
                async_batch_opt=True, idle_converge_opt=enabled, durable_concurrency=8,
                compatibility_workers=1, early_intake=False, reuse_created=True,
                coupon_flags=pair.coupon_fetch_flags(True, wallet=True, wait_ms=2000 if enabled else 500))
            self.assertEqual([1, 1], t.expected_wallet_assignment())
            self.assertEqual([1] * 8, t.expected_order_assignment())
            self.assertEqual([16], t.expected_sales_assignment())
            with patch.object(pair.WalletCapacityCheckout, 'service_options', side_effect=lambda *args: []):
                seckill = t.service_options('seckill', 'seckill', 23182)
                coupon = t.service_options('coupon', 'coupon', 23181)
                order = t.service_options('order', 'order', 23183)
            self.assertIn('--mall.order.kafka-durable.lean-allocation-check=' + str(enabled).lower(), order)
            self.assertIn('--mall.coupon.lock.direct-insert=' + str(enabled).lower(), coupon)
            self.assertNotIn('--mall.order.kafka-durable.concurrency=4', order)
            self.assertEqual(enabled, '--spring.kafka.listener.concurrency=1' in coupon)
            self.assertEqual(enabled, '--mall.coupon.redis-wallet.concurrency=2' in coupon)
            self.assertEqual(enabled, '--spring.kafka.consumer.properties[fetch.max.wait.ms]=2000' in seckill)

        def stacked_arm(suite, profile, durable_conc, extra_data, extra_delta):
            delta = dict(
                direct_verified=300, compact_issued=300, compact_verified=300,
                gateway_offsets_skipped=10, fence_lane_syncs_skipped=10,
                pooled_http_requests=300, direct_coupon_binds=300, active_flag_skipped=299,
                submit_local=300, submit_redis=0, submit_scoped_local=300,
                wallet_eviction_omitted=300, wallet_eviction_error=0, wallet_redis=0,
                guarded_redemption_rows=300, guarded_redemption_batches=50,
                consumer_legacy_fetch_0=5, consumer_sql_fetch_0=5,
                **{f'consumer_current_fetch_{i}': 10 for i in range(durable_conc)},
                **extra_delta,
            )
            row = copy.deepcopy(sample(True)['stages'][1])
            row.update(
                final_counts=dict(orders=300),
                delta=delta,
                consumer_seconds=30.0,
                consumer_activity=cloud_background.stage(dict(kind='probe', delta=delta), 1, durable_conc),
            )
            return sample(True) | dict(
                experiment=suite, batch_profile=profile, outbox_wake_delay_ms=100,
                early_intake=False, reuse_created=True, guarded_capture_percent=0,
                fast_crypto=True, kafka_poll_opt=True, order_fast_opt=True,
                low_write_opt=True, async_batch_opt=True, compatibility_workers=1,
                durable_concurrency=durable_conc,
                background_order_flags=cloud_background.settings(True, wait_ms=2000 if profile != 'baseline' else 500),
                coupon_flags=pair.coupon_fetch_flags(True, wallet=True, wait_ms=2000 if profile != 'baseline' else 500),
                empty_offsets={k: [0] * 8 for k in cloud_background.TOPICS},
                idle_consumers=dict(seconds=4.1, activity={k: dict(fetch=8) for k in cloud_background.GROUPS}),
                end_offsets=dict(legacy=[0] * 8, sql=[0] * 8, current=[38] * 8),
                stages=[dict(kind='single', final_counts=dict(orders=1)), row],
            ) | extra_data

        lb_ctrl = stacked_arm(pair.LEAN_BROKER_PAIRS[0], 'baseline', 8, dict(lean_broker_opt=False), {})
        lb_trial = stacked_arm(pair.LEAN_BROKER_PAIRS[0], 'leanbroker', 4, dict(lean_broker_opt=True), {})
        self.assertEqual([10], pair.paired_rates(lb_ctrl, lb_trial))

        ic_ctrl = stacked_arm(
            first, 'baseline', 8, dict(idle_converge_opt=False),
            dict(lean_allocation_checks=0, direct_single_inserts=0, direct_settlement_inserts=0))
        ic_trial = stacked_arm(
            first, 'idleconverge', 8, dict(idle_converge_opt=True),
            dict(lean_allocation_checks=200, direct_single_inserts=180, direct_settlement_inserts=300))
        self.assertEqual([10], pair.paired_rates(ic_ctrl, ic_trial))
        with self.assertRaises(RuntimeError):
            bad = copy.deepcopy(ic_trial)
            bad['stages'][1]['delta']['direct_settlement_inserts'] = 299
            pair.paired_rates(ic_ctrl, bad)

        lq_first, lq_rev = pair.LOCAL_QUOTA_PAIRS
        self.assertEqual(('baseline', 'localquota'), pair.PROFILES[lq_first])
        self.assertEqual(('localquota', 'baseline'), pair.PROFILES[lq_rev])
        lq_ctrl = stacked_arm(
            lq_first, 'baseline', 8,
            dict(idle_converge_opt=True, local_quota_opt=False,
                 background_order_flags=cloud_background.settings(True, wait_ms=2000),
                 coupon_flags=pair.coupon_fetch_flags(True, wallet=True, wait_ms=2000)),
            dict(lean_allocation_checks=200, direct_single_inserts=180, direct_settlement_inserts=300,
                 local_bucket_checked=0, local_bucket_denied=0,
                 quota_combined_checked=1800, quota_combined_reused=1800))
        lq_trial = stacked_arm(
            lq_first, 'localquota', 8,
            dict(idle_converge_opt=True, local_quota_opt=True,
                 background_order_flags=cloud_background.settings(True, wait_ms=2000),
                 coupon_flags=pair.coupon_fetch_flags(True, wallet=True, wait_ms=2000)),
            dict(lean_allocation_checks=200, direct_single_inserts=180, direct_settlement_inserts=300,
                 local_bucket_checked=1800, local_bucket_denied=0,
                 quota_combined_checked=1800, quota_combined_reused=1800))
        self.assertEqual([10], pair.paired_rates(lq_ctrl, lq_trial))
        with self.assertRaises(RuntimeError):
            bad_lq = copy.deepcopy(lq_trial)
            bad_lq['stages'][1]['delta']['local_bucket_checked'] = 1799
            pair.paired_rates(lq_ctrl, bad_lq)
