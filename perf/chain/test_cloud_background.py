import os
import unittest
from contextlib import ExitStack
from unittest.mock import patch

import cloud_background as background
import cloud_checkout as lab
import cloud_paths as paths


class BackgroundTests(unittest.TestCase):
    def test_only_compatibility_consumers_change_and_gateway_always_stays(self):
        with ExitStack() as stack, patch.dict(os.environ, GITHUB_SHA='a' * 40, RUNNER_ENVIRONMENT='github-hosted',
                                              RUNNER_OS='Linux'), patch('os.sched_getaffinity', return_value={0, 1, 2, 3},
                                                                        create=True):
            for second in (False, True):
                with patch.object(lab, 'SECOND_STACK', second), patch.object(lab, 'PORTS', lab.listener_ports(second)[0]):
                    runner = paths.PathRunner(stack, 'gateway', 'checkout-background')
                    self.assertIn('gateway', runner.ports)
                    self.assertTrue(runner.data['creation_pair'] and runner.data['coupon_trial'])
                    runner.jwt = 'test'
                    env = runner.driver_environment()
                    self.assertEqual('true', env['CHECKOUT_CREATION_PAIR'])
                    self.assertEqual('true', env['CHECKOUT_COUPON_TRIAL'])
                    self.assertEqual('gateway', env['CHECKOUT_ROUTE'])
                    self.assertEqual('off', runner.data['payment_priority'])
                    for name, port in runner.ports.items():
                        actual = runner.service_options(name, name, port)
                        extra = [v for v in actual if v.startswith('--mall.order.kafka.')]
                        self.assertEqual(background.settings(second) if name == 'order' else [], extra)
                    with self.assertRaises(RuntimeError):
                        paths.PathRunner(stack, 'direct', 'checkout-background')
        self.assertIn('--mall.order.kafka.fetch-min-bytes=32768', background.settings(False))
        self.assertIn('--mall.order.kafka.durable-fetch-min-bytes=16384', background.settings(False))
        self.assertEqual(2, sum(option.endswith('wait-ms=500') for option in background.settings(True)))
        self.assertEqual(2, sum(option.endswith('min-bytes=1') for option in background.settings(True)))

    @staticmethod
    def payload(compatibility=8):
        lines = []
        for group in background.GROUPS.values():
            workers = 8 if group == background.GROUPS['current'] else compatibility
            for index in range(workers):
                tags = 'client_id="consumer-' + group + '-' + str(index) + '",'
                lines.append('kafka_consumer_coordinator_assigned_partitions{' + tags + '} ' + str(8 // workers))
                lines.append('kafka_consumer_fetch_manager_fetch_total{' + tags + '} 25.0')
                lines.append('kafka_consumer_fetch_manager_records_consumed_total{' + tags + '} 0')
                lines.append('kafka_consumer_fetch_manager_records_consumed_total{' + tags + 'topic="orders"} 300')
        return '\n'.join(lines)

    def test_counts_exact_clients_without_topic_subtotals(self):
        raw = self.payload()
        series = background.counters(raw)
        self.assertEqual(24, len(series))
        without_totals = '\n'.join(line for line in raw.splitlines() if 'records_consumed_total' not in line)
        self.assertEqual(series, background.counters(without_totals))
        self.assertEqual(600, sum(series.values()))
        for bad in (raw.replace('} 1', '} 0', 1), raw + '\n' + raw.splitlines()[1],
                    raw.replace('} 25.0', '} NaN', 1), raw.replace('group-0', 'group-90', 1),
                    raw.replace('fetch_total', 'fetch_rate', 1)):
            with self.assertRaises(RuntimeError):
                background.counters(bad)

    def test_single_compatibility_reader_owns_all_partitions_but_live_group_stays_split(self):
        raw = self.payload(1)
        before = background.counters(raw, 1)
        self.assertEqual(10, len(before))
        after = {k: v + 3 for k, v in before.items()}
        observed = background.idle(before, after, 4.1, 1)['activity']
        self.assertEqual(dict(legacy=dict(fetch=3), sql=dict(fetch=3), current=dict(fetch=24)), observed)
        self.assertEqual(observed, background.stage(dict(kind='probe', delta=dict.fromkeys(before, 3)), 1))
        for broken in (self.payload(), raw.replace('} 8', '} 7', 1), raw.replace('} 1', '} 8', 1)):
            with self.assertRaises(RuntimeError):
                background.counters(broken, 1)
        with self.assertRaises(RuntimeError):
            background.counters(raw)
        with self.assertRaises(RuntimeError):
            background.stage(dict(kind='probe', delta=before))

    def test_idle_interval_requires_empty_topics_and_stable_consumer_identities(self):
        before = background.counters(self.payload())
        after = {key: n + (10 if '_fetch_' in key else 0) for key, n in before.items()}
        idle = background.idle(before, after, 4.5)
        self.assertEqual(80, idle['activity']['current']['fetch'])
        for bad in (before, dict(after, consumer_current_fetch_1=-1),
                    dict(after, consumer_sql_fetch_0=24), dict(after, other=1)):
            with self.assertRaises(RuntimeError):
                background.idle(before, bad, 4.5)
        with self.assertRaises(RuntimeError):
            background.idle(before, after, 1)

    def test_fresh_broker_offsets_prove_compatibility_topics_remained_empty(self):
        raw = '\n'.join(f'{name}:{part}:0' for name in background.TOPICS.values() for part in range(8))
        self.assertEqual([0] * 8, background.offsets(raw, None)['current'])
        busy = raw.replace(background.TOPICS['current'] + ':1:0', background.TOPICS['current'] + ':1:42')
        self.assertEqual(42, background.offsets(busy, 42)['current'][1])
        for bad, expected in ((busy, None), (busy, 43), (raw + '\nseckill-topic:0:0', 0),
                              (raw.replace('seckill-topic:1:0', 'seckill-topic:1:1'), 0),
                              (raw.replace('seckill-admission-v2:2:0', 'seckill-admission-v2:2:8'), 0),
                              (raw.split('\n', 1)[1], 0)):
            with self.assertRaises(RuntimeError):
                background.offsets(bad, expected)

    def test_stage_cannot_count_missing_or_reset_fetch_counters(self):
        delta = background.counters(self.payload())
        row = dict(kind='probe', delta=delta)
        self.assertEqual(dict(fetch=200), background.stage(row)['legacy'])
        with self.assertRaises(RuntimeError):
            background.stage(dict(row, delta=dict(delta, consumer_legacy_fetch_3=-1)))
        delta.pop('consumer_current_fetch_4')
        with self.assertRaises(RuntimeError):
            background.stage(row)
