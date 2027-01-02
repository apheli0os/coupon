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

    @staticmethod
    def durable_payload(wait_ms=80, group_offsets=True, commit_ns=True, ids=range(1, 9)):
        lines = [
            f'mall_order_kafka_durable_listener_fetch_wait_ms {wait_ms}.0',
            f'mall_order_kafka_durable_group_offsets {int(group_offsets)}.0',
            'mall_order_kafka_durable_segment_limit 16.0',
            'mall_order_kafka_durable_batched_orders_total 120.0',
            'mall_order_kafka_durable_created_batches_total 15.0',
            'mall_order_kafka_durable_segment_fallbacks_total 2.0',
            'mall_order_kafka_durable_batch_deadlock_retries_total 1.0',
        ]
        for idx, size in enumerate(background.DURABLE_SIZES, 1):
            lines.append(f'mall_order_kafka_durable_listener_batches_total{{size="{size}",}} {idx * 10}.0')
        for other in (background.GROUPS['legacy'], background.GROUPS['sql'], background.GROUP + '-dlq'):
            tags = f'client_id="consumer-{other}-0",'
            lines.extend([
                f'kafka_consumer_coordinator_assigned_partitions{{{tags}}} 1.0',
                f'kafka_consumer_coordinator_commit_total{{{tags}}} 99.0',
                f'kafka_consumer_fetch_manager_records_consumed_total{{{tags}}} 888.0',
                f'kafka_consumer_commit_sync_time_ns_total{{{tags}}} 77777.0',
            ])
        for cid in ids:
            tags = f'client_id="consumer-{background.GROUP}-{cid}",'
            lines.extend([
                f'kafka_consumer_coordinator_assigned_partitions{{{tags}}} 1.0',
                f'kafka_consumer_coordinator_commit_total{{{tags}}} {cid * 3}.0',
                f'kafka_consumer_fetch_manager_records_consumed_total{{{tags}}} {cid * 15}.0',
                f'kafka_consumer_fetch_manager_records_consumed_total{{{tags}topic="{background.TOPIC}",}} 999.0',
            ])
            if commit_ns:
                ns = '1.5e6' if cid == 1 else f'{cid * 100000}.0'
                lines.append(f'kafka_consumer_commit_sync_time_ns_total{{{tags}}} {ns}')
        return '\n'.join(lines)

    def test_durable_counters_reads_assigned_group_with_optional_commit_ns(self):
        raw = self.durable_payload(wait_ms=80, group_offsets=True, commit_ns=True)
        got = background.durable_counters(raw, 80, True)
        self.assertEqual(got, background.durable_counters(raw, 80, 1))
        self.assertEqual(33, len(got))
        self.assertTrue(all(k.startswith('durable_') and type(v) is int for k, v in got.items()))
        self.assertEqual(
            dict(durable_listener_one=10, durable_listener_small=20, durable_listener_medium=30,
                 durable_listener_full=40, durable_listener_large=50, durable_batched_orders=120,
                 durable_created_batches=15, durable_segment_fallbacks=2, durable_batch_deadlock_retries=1),
            {k: got[k] for k in got if not k.startswith(('durable_commits_', 'durable_records_', 'durable_commit_ns_'))},
        )
        self.assertEqual(sum(cid * 3 for cid in range(1, 9)),
                         sum(v for k, v in got.items() if k.startswith('durable_commits_')))
        self.assertEqual(sum(cid * 15 for cid in range(1, 9)),
                         sum(v for k, v in got.items() if k.startswith('durable_records_')))
        self.assertEqual(1500000, got['durable_commit_ns_1'])
        self.assertEqual(800000, got['durable_commit_ns_8'])

        without_ns = background.durable_counters(self.durable_payload(0, False, False), 0, False)
        self.assertEqual(25, len(without_ns))
        self.assertFalse(any(k.startswith('durable_commit_ns_') for k in without_ns))

    def test_durable_counters_rejects_mismatch_missing_duplicate_negative_and_pollution(self):
        raw = self.durable_payload(wait_ms=80, group_offsets=True, commit_ns=True)
        for wait_ms, offsets in ((-1, True), (20, True), (101, True), (True, True), (80, 2), (0, True), (80, False)):
            with self.assertRaises(RuntimeError):
                background.durable_counters(raw, wait_ms, offsets)
        lines = raw.splitlines()
        ns_line = next(line for line in lines if line.startswith('kafka_consumer_commit_sync_time_ns_total{')
                       and background.GROUP + '-8"' in line)
        rec_line = next(line for line in lines if line.startswith('kafka_consumer_fetch_manager_records_consumed_total{')
                        and background.GROUP + '-1"' in line and 'topic="' not in line)
        samples = []
        readings = background.durable_counters(raw.replace(rec_line + '\n', '', 1), 80, True, samples)
        self.assertFalse(any(k.startswith('durable_records_') for k in readings))
        self.assertEqual(set(samples[0]), {str(i) for i in range(2, 9)})
        self.assertNotIn('1', samples[0])
        with self.assertRaises(RuntimeError):
            background.durable_counters(raw + '\n' + rec_line, 80, True, [])
        commit_line = next(line for line in lines if line.startswith('kafka_consumer_coordinator_commit_total{')
                           and background.GROUP + '-1"' in line)
        bad_payloads = (
            raw.replace('segment_limit 16.0', 'segment_limit 32.0', 1),
            raw.replace('mall_order_kafka_durable_group_offsets 1.0\n', '', 1),
            raw + '\nmall_order_kafka_durable_segment_limit 16.0',
            raw.replace('size="large",} 50.0', 'size="extra",} 50.0', 1),
            raw + '\nmall_order_kafka_durable_listener_batches_total{size="one",} 10.0',
            raw + '\nmall_order_kafka_durable_listener_batches_total 1.0',
            raw.replace('mall_order_kafka_durable_batched_orders_total 120.0\n', '', 1),
            raw + '\nmall_order_kafka_durable_created_batches_total 15.0',
            raw.replace('segment_fallbacks_total 2.0', 'segment_fallbacks_total -1.0', 1),
            raw.replace('batch_deadlock_retries_total 1.0', 'batch_deadlock_retries_total 1.5', 1),
            raw.replace('batched_orders_total 120.0', 'batched_orders_total{topic="x",} 120.0', 1),
            raw.replace(f'consumer-{background.GROUP}-1",}} 1.0', f'consumer-{background.GROUP}-1",}} 2.0', 1),
            raw.replace(f'consumer-{background.GROUP}-1",}} 1.0',
                        f'consumer-{background.GROUP}-1",topic="x",}} 1.0', 1),
            raw + '\n' + commit_line,
            raw.replace(rec_line, rec_line.replace('15.0', '-1.0'), 1),
            raw.replace(rec_line + '\n', '', 1),
            raw + f'\nkafka_consumer_coordinator_commit_total{{client_id="consumer-{background.GROUP}-99",}} 1.0',
            raw + '\nkafka_consumer_coordinator_commit_total 1.0',
            raw.replace(rec_line, rec_line.replace('",}', '",partition="0",}'), 1),
            raw.replace(ns_line, '', 1),
            raw.replace(ns_line, ns_line.replace('800000.0', 'NaN'), 1),
        )
        for bad in bad_payloads:
            with self.assertRaises(RuntimeError):
                background.durable_counters(bad, 80, True)
