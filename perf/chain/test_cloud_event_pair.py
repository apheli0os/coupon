import copy
import unittest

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
