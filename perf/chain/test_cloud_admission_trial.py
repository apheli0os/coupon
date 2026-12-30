import unittest
from types import SimpleNamespace
from unittest.mock import Mock

import cloud_admission_trial as trial


def settings(prepared):
    data = dict(suite='component-admit-pair', arm=trial.ARMS[int(prepared)], combined_binding=True)
    trial.configure(data)
    return data


def metrics(prepared):
    active = int(prepared)
    payload = {service: (f'mall_{service}_kafka_durable_activity_partitions 1\n'
                         f'mall_{service}_kafka_durable_topic_partitions 8\n')
               for service in ('order', 'seckill')}
    payload['order'] += ('mall_order_coupon_bind_guarded 1\nmall_order_coupon_bind_enabled 0\n'
                         'mall_order_payment_capture_enabled 0\nmall_order_payment_capture_guarded_percent 100')
    coupon = ['mall_coupon_lock_combined_prefetch 1', 'mall_coupon_settlement_guarded_enabled 0',
              'mall_coupon_reconcile_page_size 256']
    for index in (1, 2):
        coupon.append('kafka_consumer_coordinator_assigned_partitions'
                      f'{{client_id="consumer-coupon-issue-v2-group-{index}"}} 4')
    gauges = dict(batch_limit=64 if prepared else 32, batch_wake_size=8, batch_linger_ms=12 * active,
                  batch_collect_first=active, preflight_enabled=active, ledger_bucket_view_enabled=active,
                  ledger_delivery_prepared=active, reuse_created=active, reuse_verified=active,
                  optimistic_confirm=active, batch_quota_read=active, expedite_await_pending_signal_enabled=0,
                  expedite_reserve_enabled=0, fused_bucket_enabled=0, wallet_grouping=0)
    if prepared:
        gauges.update(wallet_prepared=1, wallet_bound_total=8, ledger_prepared=1, ledger_lookups_total=0,
                      ledger_inserts_total=8, ledger_summaries_total=0, ledger_confirmations_total=3,
                      ledger_bucket_reads_total=4, ledger_bucket_fresh_total=4, ledger_delivery_reads_total=6)
    coupon += [f'{trial.PREFIX}{name} {v}' for name, v in gauges.items()]
    for path, n in [('batch_quota_read', 4), ('optimistic_confirm', 8)]:
        coupon.append(f'mall_checkout_optimization_hits_total{{path="{path}"}} {n * active}')

    def tagged(metric, label, values):
        for key, count in values.items():
            coupon.append(f'{trial.PREFIX}{metric}{{{label}="{key}"}} {count}')

    tagged('credit_attempts_count', 'scope', dict(single=2, mixed=1))
    tagged('credit_attempts_sum', 'scope', dict(single=4, mixed=4))
    tagged('operations_total', 'outcome', dict(accepted=8, delivered=8, replayed=2, retry=0, dispatch_failed=0,
           dispatch_created=8 * active, dispatch_decoded=8 * (1-active), linger_target=0, linger_deadline=4 * active,
           linger_interrupted=0, admission_split=0))
    tagged('wallet_snapshot_total', 'source', dict(verified=6 * active, decoded=8 - 6 * active))
    tagged('wait_seconds_count', 'phase', dict(admission_linger=4 * active))
    tagged('batch_size_count', 'phase', dict(admission=4, delivery=5))
    tagged('batch_size_sum', 'phase', dict(admission=8, delivery=8))
    tagged('preflight_requests_total', 'outcome', dict(fresh=8 * active, history=0, failed=0))
    payload['coupon'] = '\n'.join(coupon)
    return payload


def sample(delta):
    timers = {'mall_coupon_issue_wait:' + phase: dict(count=4, mean_ms=2) for phase in
              ('admission_locked', 'confirmation_locked', 'admission_prelock')}
    return dict(activity='10', template='11', first=570000000, planned=8, paid=8, launched=8, interrupted=False,
                calls=dict(claim=8), path_delta=delta, timers=dict(coupon=timers), reports=dict(checkout=dict(peak=5)))


class AdmissionTrialTest(unittest.TestCase):
    def test_runtime_gauges_do_not_accept_configuration_alone(self):
        for prepared in (True, False):
            data = settings(prepared)
            payload = metrics(prepared)
            trial.counters(payload, data)
            self.assertEqual(data['admission_settings'], data['observed_admission'])
            self.assertEqual(data['issuer_assignment'], [4, 4])
            for metric in ('batch_limit', 'batch_wake_size', 'batch_linger_ms', 'batch_collect_first', 'preflight_enabled',
                           'ledger_bucket_view_enabled', 'ledger_delivery_prepared', 'reuse_created', 'reuse_verified',
                           'optimistic_confirm', 'batch_quota_read', 'fused_bucket_enabled', 'expedite_await_pending_signal_enabled'):
                with self.subTest(metric=metric, prepared=prepared), self.assertRaises(RuntimeError):
                    trial.counters(payload | dict(coupon=payload['coupon'].replace(trial.PREFIX + metric, 'missing')), data)
            for metric in ('mall_coupon_issue_partition_routed_total 1', 'mall_coupon_issue_publisher_capacity 128',
                           'mall_coupon_issue_ahead_enabled 1', 'mall_coupon_issue_admission_workers 4'):
                with self.assertRaises(RuntimeError):
                    trial.counters(payload | dict(coupon=payload['coupon'] + '\n' + metric), data)
            for service, before, after in [('order', 'capture_enabled 0', 'capture_enabled 1'),
                                           ('order', 'bind_enabled 0', 'bind_enabled 1'),
                                           ('seckill', 'activity_partitions 1', 'activity_partitions 8'),
                                           ('coupon', 'group-1"} 4', 'group-1"} 8'),
                                           ('coupon', 'settlement_guarded_enabled 0', 'settlement_guarded_enabled 1')]:
                with self.subTest(service=service, before=before), self.assertRaises(RuntimeError):
                    trial.counters(payload | {service: payload[service].replace(before, after)}, data)
            with self.assertRaises(RuntimeError):
                trial.counters(metrics(not prepared), data)

    def test_separates_grouping_from_prepared_work_and_allows_expedited_wallet_delivery(self):
        data = settings(True)
        delta = trial.counters(metrics(True), data)
        result = trial.evidence(sample(delta), data)
        self.assertTrue(result['path_exercised'])
        self.assertEqual((result['verified_snapshots'], result['decoded_snapshots']), (6, 2))
        self.assertEqual((result['admission_groups'], result['admission_rows']), (4, 8))
        solo = delta | dict(admission_count=8, ledger_bucket_reads=8, fresh_views=8, hits_batch_quota_read=8)
        observed = trial.evidence(sample(solo), data)
        self.assertTrue(observed['bundle_observed'])
        self.assertFalse(observed['grouped'] or observed['path_exercised'])
        priority = delta | dict(snapshot_verified=0, snapshot_decoded=8, delivery_reads=0)
        self.assertFalse(trial.evidence(sample(priority), data)['path_exercised'])
        base = settings(False)
        row = sample(trial.counters(metrics(False), base))
        self.assertFalse(trial.evidence(row, base)['path_exercised'])
        row['path_delta']['snapshot_verified'] = 1
        row['path_delta']['snapshot_decoded'] -= 1
        with self.assertRaises(RuntimeError):
            trial.evidence(row, base)

    def test_rejects_short_or_conflicting_work_counters(self):
        data = settings(True)
        delta = trial.counters(metrics(True), data)
        for changed in (dict(ledger_inserts=7), dict(wallet_bound=7), dict(ledger_bucket_reads=3), dict(fresh_views=3),
                        dict(ledger_confirmations=0), dict(hits_optimistic_confirm=0), dict(accepted=7),
                        dict(delivered=7), dict(preflight_fresh=7), dict(preflight_history=1), dict(admission_count=0),
                        dict(linger_deadline=0), dict(dispatch_created=7), dict(dispatch_decoded=1), dict(delivery_sum=9)):
            with self.subTest(changed=changed), self.assertRaises(RuntimeError):
                trial.evidence(sample(delta | changed), data)
        with self.assertRaises(RuntimeError):
            trial.evidence(sample(delta) | dict(reports=dict(checkout=dict(peak=513))), data)

    def test_layout_ownership_and_interrupted_unpaid_wallet_links_are_checked_separately(self):
        data = settings(True)
        delta = trial.counters(metrics(True), data)
        row = sample(delta) | dict(interrupted=True, paid=3, verified_payments=3, settlement_states=dict(ledger=dict(settled=3)),
                                 final_counts=dict(quota=8, issues=5, received=5, wallet=5, closed=2, orders=4, records=4))
        row['admission_path'] = trial.evidence(row, data)
        row['layout_path'] = trial.layout.attempts(row, 2)
        self.assertFalse(row['admission_path']['path_exercised'])
        runner = SimpleNamespace(data=data, lanes=1, arm=data['arm'], sql=Mock(side_effect=[
            'bucket 0 4 3 3\nbucket 1 4 2 2\nissue 0 3 3 3\nissue 1 2 2 2', '0 6 4 4 4 0 3 4', '5', '4']))
        trial.layout.audit(runner, row, row['final_counts'])
        trial.audit(runner, row)
        self.assertTrue(row['layout_path']['both_buckets_used'])
        self.assertEqual(row['admission_path']['verified_wallet_links'], 5)
        self.assertEqual(row['admission_path']['payments'], 3)
        with self.assertRaisesRegex(RuntimeError, 'ownership'):
            trial.audit(runner, row)
