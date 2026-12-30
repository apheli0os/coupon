import unittest
from unittest.mock import Mock, patch

import cloud_claim_pressure as pressure
import cloud_lock_trial as trial
import cloud_wallet as wallet


def rpc(operation, count, status='200', target='mall-coupon-service'):
    tags = f'{{destination="{target}",operation="{operation}",status="{status}"}}'
    return f'mall_internal_http_seconds_count{tags} {count}\nmall_internal_http_seconds_sum{tags} {count * .002}'


def payload(enabled, active=True):
    gauges = dict(enabled=int(enabled), workers=int(enabled), batch_limit=16, queue_limit=64, wait_ms=120, linger_ms=2)
    order = dict.fromkeys(trial.COUNTS, 0)
    coupon = dict(batches=0, rows=0, fallbacks=0)
    if active:
        order['singles'] = 12
        if enabled:
            order.update(batches=3, batch_rows=10, committed_batches=2, batched=8, fallback=2, singles=4, bypass=1)
            coupon.update(batches=2, rows=8, fallbacks=1)
    queue = 12 if enabled and active else 0
    lines = [f'{trial.ORDER}{key} {v}' for key, v in gauges.items()]
    lines += [f'{trial.ORDER}{key}_total {v}' for key, v in order.items()]
    lines += [f'{trial.ORDER}queue_exit_total{{reason="{reason}"}} {int(queue and reason == "timeout")}'
              for reason in trial.EXITS]
    lines += [f'{trial.ORDER}queue_seconds_count {queue}', f'{trial.ORDER}queue_seconds_sum {queue * .001}']
    service = [f'{trial.COUPON}{key}_total {v}' for key, v in coupon.items()]
    service += [f'{trial.COUPON}enabled {int(enabled)}', f'{trial.COUPON}duration_seconds_count {order["batches"]}',
                f'{trial.COUPON}duration_seconds_sum {order["batches"] * .006}',
                f'mall_coupon_lock_requests_total{{outcome="locked"}} {order["singles"]}']
    if active:
        lines.append(rpc('lockCoupon', order['singles']))
        if enabled:
            lines.append(rpc('lockCouponBatch', order['batches']))
        service.append(rpc('getOrder', 12, target='mall-order-service'))
    return dict(order='\n'.join(lines), coupon='\n'.join(service),
                seckill=rpc('findByActivity', 12, target='mall-order-service') if active else '')


def sample(enabled=True):
    data = dict(grouped_lock=enabled)
    initial = trial.counters(payload(enabled, False), data)
    end = trial.counters(payload(enabled), data)
    row = dict(launched=12, planned=12, calls=dict(apply=12), interrupted=False, bind_path=dict(bound=12),
               path_delta={k: end[k] - value for k, value in initial.items()})
    return row, data


class LockTrialTest(unittest.TestCase):
    def test_both_gauges_and_fixed_queue_limits_are_required(self):
        for enabled in (False, True):
            raw = payload(enabled)
            for side, name, change in [('order', 'workers', 'missing'), ('order', 'wait_ms 120', 'wait_ms 240'),
                                       ('order', 'linger_ms 2', 'linger_ms 8'), ('order', 'batch_limit 16', 'batch_limit 8'),
                                       ('order', 'queue_limit 64', 'queue_limit 32'), ('order', 'timeout', 'missing'),
                                       ('coupon', 'enabled', 'invalid'), ('coupon', 'duration_seconds_sum', 'missing')]:
                with self.subTest(side=side, name=name), self.assertRaises(RuntimeError):
                    trial.counters(raw | {side: raw[side].replace(name, change)}, dict(grouped_lock=enabled))
            other = payload(not enabled)
            with self.assertRaises(RuntimeError):
                trial.counters(raw | dict(coupon=other['coupon']), dict(grouped_lock=enabled))
            with self.assertRaises(RuntimeError):
                trial.counters(raw | dict(order=other['order']), dict(grouped_lock=enabled))

    def test_first_rpc_and_fallback_rows_are_included_once_and_only_commits_are_effective(self):
        for enabled in (False, True):
            row, data = sample(enabled)
            path = trial.evidence(row, data)
            self.assertIs(path['path_exercised'], enabled)
            self.assertEqual(path['rpc_per_buyer'], round(7 / 12, 6) if enabled else 1)
            self.assertEqual(path['internal_rpc_per_buyer'], round(31 / 12, 6) if enabled else 3)
            self.assertEqual(path['rpc_total_ms'], 14 if enabled else 24)
            self.assertEqual(path['batch_ratio'], round(8 / 12, 6) if enabled else 0)
            self.assertEqual((path['fallback'], path['service_fallbacks']), (2, 1) if enabled else (0, 0))
            self.assertEqual(path['batch_service_ms'], 18 if enabled else 0)
            self.assertEqual((path['single_rpc_ms'], path['batch_rpc_ms']), (8, 6) if enabled else (24, 0))
        row['path_delta'].update(lock_committed_batches=0, lock_batched=0, lock_fallback=10,
                                 lock_single_rpc=12, lock_singles=12, lock_single_locked=12,
                                 lock_service_batches=0, lock_service_rows=0, lock_service_fallbacks=3)
        result = trial.evidence(row, data)
        self.assertFalse(result['path_exercised'])
        self.assertEqual(1.25, result['rpc_per_buyer'])

    def test_rollback_mismatch_excess_remote_calls_or_hidden_retries_fail(self):
        row, data = sample()
        for key, value in [('batches', 4), ('batch_rows', 12), ('committed_batches', 1), ('fallback', 1),
                           ('failures', 1), ('bypass', 2), ('exit_interrupted', 1), ('queued', 11),
                           ('service_calls', 4), ('service_fallbacks', 2), ('service_rows', 7), ('batch_rpc', 0),
                           ('single_rpc', 5), ('batch_rpc_errors', 1), ('single_locked', 3), ('queue_ns', -1)]:
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                trial.evidence(row | dict(path_delta=row['path_delta'] | {'lock_' + key: value}), data)

    def test_early_claim_pressure_does_not_become_a_lock_failure_or_a_successful_window(self):
        row, data = sample()
        counts = dict.fromkeys(row['path_delta'], 0)
        counts.update(claim_path_throttled=1, claim_path_admission_overflow=1, claim_path_admission_timeout=0,
                      claim_path_sentinel_rejected=0)
        row.update(interrupted=True, launched=2, calls=dict(claim=2, buy=2), bind_path=dict(bound=0),
                   path_delta=counts, throttling=dict(claim=1))
        admission = pressure.evidence(row)
        result = trial.evidence(row, data)
        self.assertTrue(admission['consistent'])
        self.assertEqual(1, admission['server']['admission_overflow'])
        self.assertFalse(result['path_exercised'])
        self.assertIsNone(result['batch_ratio'])
        self.assertEqual((0, 0), (result['rpc_per_buyer'], result['failures']))

    def test_interrupted_stage_rereads_both_services_and_reconciles_an_unknown_batch_commit(self):
        row, data = sample()
        initial = dict.fromkeys(row['path_delta'], 0)
        final = row['path_delta'] | dict(lock_committed_batches=1, lock_batched=4, lock_failures=4,
                                         lock_batch_rpc_errors=1)
        row.update(interrupted=True, planned=13, launched=13, captured=7, calls=dict(claim=13, apply=12, pay=8),
                   split=dict(one=dict(times=dict(bind=dict(count=8)))),
                   reports=dict(checkout=dict(peak=12)), path_delta=initial, template_closed=True, expiry_confirmed=True,
                   claim_pressure=dict(client=dict(claim=1)), verified_payments=8, posted_without_capture_receipt=1,
                   final_counts=dict(orders=13, charges=8, postings=8, settlements=12, wallet=12, received=12,
                                     issues=12, records=13, stock=13, quota=13, sold=13, contributions=13),
                   settlement_states=wallet.lab.settlement_summary('ledger 0 4 0\nledger 1 8 0\nwallet 3 4 0\nwallet 1 8 0'),
                   unpaid_recovery=dict(complete=True, returned=5))
        job = object.__new__(wallet.Wallet)
        job.data = data | dict(observed_bind_batches=False, observed_bind_workers=0)
        job.capture_trial = job.layout_balanced = job.admission_pair = False
        job.measure_binding = job.lock_pair = True
        job.interrupted_lock_initial = initial
        job.ports = dict(order=1, coupon=2, seckill=3)
        keys = (*wallet.bind.COUNTERS, 'queue_ns', 'queued', *('queue_' + key for key in wallet.bind.EXITS))
        before = dict.fromkeys(('bind_' + key for key in keys), 0)
        job.order_counters = Mock(return_value=before | dict(bind_singles=8))
        job.finish_counters(row, before)
        self.assertNotIn('lock_path', row)
        with patch.object(wallet.lab, 'fetch', return_value=''), patch.object(trial, 'counters', return_value=final):
            job.finish_counters(row, job.interrupted_bind_initial, settled=True)
        wallet.bind.settlement(row)
        trial.settlement(row)
        path = row['lock_path']
        self.assertEqual((4, 8, 4), (path['batch_rows'], path['service_rows'], path['failures']))
        self.assertEqual(1, path['payments']['missing_client_receipts'])
        self.assertEqual(5, path['inventory']['returned'])
        self.assertEqual(1, row['claim_pressure']['client']['claim'])
        self.assertEqual(initial, row['path_delta'])
        for bad in (dict(settlements=11), dict(stock=12), dict(contributions=11), dict(wallet=11)):
            with self.assertRaises(RuntimeError):
                trial.settlement(row | dict(final_counts=row['final_counts'] | bad))
