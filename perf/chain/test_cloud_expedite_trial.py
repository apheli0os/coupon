import unittest
from unittest.mock import Mock, patch

import cloud_expedite_trial as trial
import cloud_wallet as wallet


def payload(enabled):
    fields = [f'reserve_enabled {int(enabled)}', 'reserve_capacity 2', 'reserve_held 0']
    fields += [f'operations_total{{outcome="{outcome}"}} 0'
               for outcome in (*trial.RESERVE, 'coalesced', 'clock_deferred', 'delivered')]
    fields += [f'duration_seconds_count{{phase="{phase}"}} 0' for phase in ('request', 'worker_queue', 'worker')]
    return '\n'.join(trial.PREFIX + field for field in fields)


def stage():
    delta = dict(green_reserve_attempt=7, green_reserve_started=3, green_reserve_pending=3, green_reserve_released=4,
                 green_worker_queue_count=3, green_worker_count=3, green_request_count=10, green_order_validations=4,
                 green_queue_pending=1, green_worker_queue=1, green_entry_permit=1, green_receipt_fallback=1,
                 green_credited=1, green_replayed=1, green_delivered=2, green_already_delivered=1, green_leased=0,
                 green_receipt_hit=1, green_coalesced=0, green_failed=0, green_wait_deferred=1, green_timeout=0,
                 green_clock_deferred=0,
                 receipt_direct=0, receipt_notified=0, receipt_timeout=0, remote_order_reads=11, quote_fallback=7)
    timers = {'mall_coupon_issue_expedite_duration:worker_queue': dict(count=3, mean_ms=2)}
    return dict(path_delta=delta, interrupted=False, calls=dict(expedite=10, receipt=8),
                reserve_held_samples=[0, 1, 2, 0], timers=dict(coupon=timers),
                client_receipts=dict(expedite=dict(PENDING=5, DELIVERED=4)), pressure=dict(client_throttled=1))


class ExpediteTrialTest(unittest.TestCase):
    def test_runtime_configuration_and_counters_are_verified_even_in_the_control(self):
        for enabled in (False, True):
            raw = payload(enabled)
            counts = trial.counters(raw, enabled)
            self.assertEqual(0, trial.held(raw, enabled))
            self.assertTrue(all(v == 0 for v in counts.values()))
            for fault in (raw.replace('capacity 2', 'capacity 3'), raw.replace('reserve_pending', 'other'),
                          raw.replace('started"} 0', 'started"} 1.5'), raw.replace('worker_queue', 'other')):
                with self.assertRaises(RuntimeError):
                    trial.counters(fault, enabled)
            with self.assertRaises(RuntimeError):
                trial.counters(raw, not enabled)
            for value in (-1, 1.5, 3):
                with self.assertRaises(RuntimeError):
                    trial.held(raw.replace('held 0', 'held ' + str(value)), enabled)
        with self.assertRaises(RuntimeError):
            trial.held(payload(False).replace('held 0', 'held 1'), False)
        for outcome in trial.RESERVE:
            with self.assertRaises(RuntimeError):
                trial.counters(payload(False).replace(outcome + '"} 0', outcome + '"} 1'), False)

    def test_prevalidation_pending_is_separate_from_queue_rejection_and_delivered_replays(self):
        row = stage()
        delta = row['path_delta']
        result = trial.evidence(row, delta, True, 0)
        self.assertTrue(result['path_exercised'])
        self.assertEqual((7, 3, 3, 4), tuple(result[k] for k in ('attempts', 'pending', 'started', 'released')))
        self.assertEqual((2, 1, 1), tuple(result[k] for k in ('peak_held_sample', 'credited', 'replayed')))
        self.assertEqual((11, 4, 7), tuple(result[k] for k in ('remote_order_reads', 'order_validations', 'quote_reads')))
        self.assertEqual(8, result['receipt_reads'])
        self.assertEqual(2, result['timings']['worker_queue']['mean_ms'])
        self.assertFalse(trial.evidence(row, delta | dict(green_reserve_attempt=4, green_reserve_pending=0), True, 0)
                         ['path_exercised'])
        baseline = delta | {'green_' + key: 0 for key in trial.RESERVE}
        self.assertFalse(trial.evidence(row | dict(reserve_held_samples=[0, 0]), baseline, False, 0)['path_exercised'])

    def test_missing_permits_hidden_lookups_duplicate_workers_and_responses_are_rejected(self):
        row = stage()
        delta = row['path_delta']
        for change in (dict(green_reserve_attempt=8), dict(green_reserve_released=3), dict(green_reserve_started=2),
                       dict(green_worker_count=2), dict(green_request_count=9), dict(green_credited=2),
                       dict(green_worker_queue=2), dict(green_order_validations=5), dict(green_queue_pending=2),
                       dict(green_receipt_hit=5), dict(green_coalesced=-1), dict(receipt_direct=1),
                       dict(remote_order_reads=10)):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                trial.evidence(row, delta | change, True, 0)
        for fault in (dict(reserve_held_samples=[1, 0]), dict(pressure=dict(client_throttled=0)),
                      dict(client_receipts=dict(expedite=dict(PENDING=4, DELIVERED=5)))):
            with self.assertRaises(RuntimeError):
                trial.evidence(row | fault, delta, True, 0)
        with self.assertRaises(RuntimeError):
            trial.evidence(row, delta, True, 1)

    def test_post_measurement_drain_keeps_original_inflight_and_queue_timing(self):
        runner = object.__new__(wallet.Wallet)
        runner.data = dict(reserve_before_validation=True)
        runner.check_apps = Mock()
        runner.reserve_held = 1
        row = stage()
        end = row['path_delta']
        row['path_delta'] = end | dict(green_reserve_released=3, green_worker_count=2)
        row['reserve_held_samples'][-1] = 1

        def finish():
            runner.reserve_held = 0
            return {}, end

        runner.diagnostics_snapshot = finish
        with patch.object(wallet.lab, 'until', side_effect=lambda run, *args: self.assertTrue(run())):
            runner.observe_expedite(row, dict.fromkeys(end, 0))
        self.assertEqual(2, row['path_delta']['green_worker_count'])
        self.assertEqual(3, row['expedite_path']['worker_runs'])
        self.assertEqual(1, row['expedite_path']['held_after_client'])
        self.assertEqual(0, row['expedite_path']['held_after_drain'])
        runner.check_apps.assert_called_once()

    def test_interrupted_calls_preserve_partial_receipts_and_distinguish_late_charges(self):
        row = stage()
        row.update(interrupted=True, launched=13, planned=300, captured=8, verified_payments=9,
                   posted_without_capture_receipt=1, final_counts=dict(charges=9, postings=9),
                   settlement_states=dict(ledger=dict(settled=9)), reports=dict(checkout=dict(stop_at=dict(reason='late'))))
        row['client_receipts']['expedite']['PENDING'] = 4
        row['expedite_path'] = trial.evidence(row, row['path_delta'], True, 0)
        trial.settlement(row)
        payment = row['expedite_path']['payments']
        self.assertEqual((8, 9, 1), tuple(payment[k] for k in ('captured', 'verified', 'missing_client_receipts')))
        self.assertIsNone(row['expedite_path']['window'])
        self.assertIsNone(row['expedite_path']['debt'])
        self.assertEqual('late', row['expedite_path']['cutoff']['reason'])
