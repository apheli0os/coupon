import json
import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch

import cloud_merchant_drain as drain
import cloud_redemption as redeem


def payload(guarded, completed=0):
    counters = dict(guarded_enabled=int(guarded), guarded_batches_total=min(completed, 2) if guarded else 0,
                    guarded_rows_total=sum(n for _, n in redeem.WAVES[:completed]) if guarded else 0,
                    guarded_fallbacks_total=int(guarded and completed == 3), redemption_duration_seconds_count=completed,
                    redemption_duration_seconds_sum=completed * 0.02)
    lines = [f'mall_coupon_settlement_{key} {value}' for key, value in counters.items()]
    lines += [f'kafka_consumer_coordinator_assigned_partitions{{client_id="consumer-{redeem.GROUP}-{i}"}} 4'
              for i in (1, 2)]
    return '\n'.join(lines)


def offsets():
    return '\n'.join(f'{redeem.TOPIC}:{p}:0' for p in range(8))


class RedemptionTest(unittest.TestCase):
    def test_fixed_receipt_owner_and_replay_range(self):
        first, count = redeem.WAVES[-1]
        events = redeem.messages(first, count).splitlines()
        self.assertEqual(len(events), count)
        self.assertEqual(redeem.messages(first, redeem.REPLAY).splitlines(), events[:redeem.REPLAY])
        for i in (0, 1, count-1):
            header, key, body = events[i].split('\t')
            row = json.loads(body)
            self.assertEqual(header, '__TypeId__:com.mall.common.message.OrderPaidMessage')
            self.assertEqual(str(first+i), key)
            self.assertEqual(row['orderId'], key)
            self.assertEqual(row['userId'], first+i)
            self.assertEqual(row['couponId'], first+i+10000000)
        with self.assertRaises(RuntimeError):
            redeem.messages(first+1, count)

    def test_only_paid_coupon_group_can_prove_replay(self):
        report = '\n'.join(f'{redeem.GROUP} {redeem.TOPIC} {i} 8 8 0' for i in range(8))
        self.assertFalse(drain.synced(report, 64))
        self.assertTrue(drain.synced(report, 64, redeem.GROUP, redeem.TOPIC))
        self.assertFalse(drain.synced(report, 63, redeem.GROUP, redeem.TOPIC))
        self.assertFalse(drain.synced(report.replace('8 8 0', '7 8 1'), 64, redeem.GROUP, redeem.TOPIC))

    def test_fresh_offsets_and_the_actual_guarded_timer_are_required(self):
        self.assertEqual([0] * 8, redeem.initial_offsets(offsets()))
        for changed in (offsets().replace(':3:0', ':3:1'), offsets().replace(':1:0', ':3:0'),
                        offsets().replace(redeem.TOPIC, 'other'), offsets().splitlines()[0]):
            with self.assertRaises(RuntimeError):
                redeem.initial_offsets(changed)
        for guarded in (False, True):
            text = payload(guarded, 2)
            assignment, actual, values = redeem.service_snapshot(text, guarded)
            self.assertEqual((assignment, actual, values['service_calls']), ([4, 4], guarded, 2))
            with self.assertRaises(RuntimeError):
                redeem.service_snapshot(text, not guarded)
            for broken in (text.replace('} 4', '} 8'), text.replace('duration_seconds_count', 'unknown'),
                           text.replace('guarded_rows_total', 'unknown'), text.replace('count 2', 'count 1.1')):
                with self.assertRaises(RuntimeError):
                    redeem.service_snapshot(broken, guarded)
        with self.assertRaises(RuntimeError):
            redeem.service_snapshot(payload(False, 1).replace('rows_total 0', 'rows_total 17'), False)

    def test_visibility_before_console_exit_never_creates_negative_drain_or_inferred_throughput(self):
        points = [[0, 0], [200, 110], [800, 500], [1450, 900], [1500, 1000]]
        for exit_ms, tail, early, independent in [(100, 1400, False, True), (250, 1250, False, False),
                                                  (1550, 0, True, False)]:
            row = redeem.visible_window(points, exit_ms, 1000)
            self.assertEqual((1500, tail, early, independent), (row['feed_to_visible_ms'],
                             row['producer_exit_to_visible_ms'], row['visible_by_producer_exit'],
                             row['middle_after_producer']))
            self.assertNotIn('producer_exit_to_visible_tps', row)

    def simulate(self, suite, reference=None, durability='all'):
        second = reference is not None
        guarded = redeem.arm_settings(suite, second)['guarded_redemption']
        env = dict(GITHUB_SHA='d'*40, MODE=redeem.MODE, SUITE=suite, GITHUB_EVENT_NAME='workflow_dispatch',
                   CHECKOUT_SECOND_STACK=str(second).lower(), GITHUB_RUN_ID='812', GITHUB_RUN_ATTEMPT='2')
        completed = 0
        stack_ports = redeem.lab.listener_ports(second)
        ports = stack_ports[0]
        with ExitStack() as stack:
            stack.enter_context(patch.dict(redeem.os.environ, env))
            stack.enter_context(patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True))
            stack.enter_context(patch.object(redeem.lab, 'SECOND_STACK', second))
            stack.enter_context(patch.object(redeem.lab, 'PORTS', ports))
            stack.enter_context(patch.object(redeem.lab, 'LAB_PORTS', tuple(ports.values())))
            runner = redeem.Redemption(stack)
            runner.dependencies = Mock(side_effect=lambda: runner.data.update(durability=dict(acks=durability)))
            runner.application_environment = runner.start_service = runner.check_apps = runner.save = Mock()
            runner.prepare = Mock()
            runner.check = Mock(return_value=True)
            runner.sql = Mock(side_effect=['512', '16384'])
            runner.mutations = lambda: dict.fromkeys(redeem.TABLES, (sum(n for _, n in redeem.WAVES[:completed]),) * 2)

            def kafka(tool, args):
                nonlocal completed
                if tool == 'topics':
                    return 'PartitionCount: 8 ReplicationFactor: 3'
                if tool == 'get-offsets':
                    return offsets()
                self.assertEqual((tool, args), ('consumer-groups', ['--describe', '--group', redeem.GROUP]))
                n = (512, 16896, 16960)[completed] // 8
                completed += 1
                return '\n'.join(f'{redeem.GROUP} {redeem.TOPIC} {p} {n} {n} 0' for p in range(8))

            def snapshot(sql):
                statements = {'COMMIT:other': completed, 'ROLLBACK:other': int(guarded and completed == 3),
                              'UPDATE:coupon_settlement': completed if guarded else min(completed, 2),
                              'UPDATE:user_coupon': min(completed, 2)}
                return {'mall_coupon:' + key: [count, count*1000000, count, 0] for key, count in statements.items()}

            runner.kafka = kafka
            stack.enter_context(patch.object(redeem.lab, 'check_host'))
            stack.enter_context(patch.object(redeem.lab, 'check_loopback'))
            stack.enter_context(patch.object(redeem.lab, 'OUTPUT', Mock(read_text=Mock(return_value=json.dumps(reference)))))
            stack.enter_context(patch.object(redeem.Path, 'read_text', return_value='32768 60999'))
            stack.enter_context(patch.object(redeem.lab, 'until', side_effect=lambda check, *args: self.assertTrue(check())))
            stack.enter_context(patch.object(redeem.lab, 'fetch', side_effect=lambda *_: payload(guarded, completed)))
            stack.enter_context(patch.object(redeem.profile, 'statement_snapshot', side_effect=snapshot))
            stack.enter_context(patch.object(redeem.time, 'monotonic', side_effect=[0, 1, 2, 3, 4, 5, 6, 7]))
            stack.enter_context(patch('builtins.print'))
            stack.enter_context(patch.object(redeem, 'messages', return_value='fixture'))
            pool = stack.enter_context(patch.object(redeem, 'ThreadPoolExecutor'))
            task = pool.return_value.__enter__.return_value.submit.return_value
            task.result.side_effect = [0.7, 0.7, 3.9, 3.9, 6.5]
            runner.run()
            actual = runner.service_options('coupon', 'coupon', ports['coupon'])
            standard = redeem.lab.Runner.service_options(runner, 'coupon', 'coupon', ports['coupon'])
            expected = standard + ['--spring.kafka.listener.concurrency=2', '--mall.kafka.topic.partitions=8',
                                   '--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true']
            if suite in redeem.PAIRS:
                expected.append('--mall.coupon.settlement.guarded-redemption=' + str(guarded).lower())
            self.assertEqual(actual, expected)
            self.assertEqual(runner.prepare.call_count, 2)
            return runner.data

    def test_serial_arms_have_independent_ports_metrics_and_replay_without_new_writes(self):
        original = self.simulate('component-redemption')
        self.assertNotIn('reference', original)
        self.assertFalse(original['observed_guarded_redemption'])
        for suite, order in redeem.PAIRS.items():
            first = self.simulate(suite)
            second = self.simulate(suite, first)
            self.assertEqual(first, second['reference'])
            self.assertEqual((23181, 24181), (first['coupon_port'], second['coupon_port']))
            self.assertEqual(list(second['comparison']), list(order))
            for arm in (first, second):
                guarded = arm['arm'] == 'guarded'
                wave, bulk, replay = arm['stages']
                self.assertEqual([512, 16896, 16960], [r['committed_offsets'] for r in arm['stages']])
                self.assertEqual(20, bulk['evidence']['service']['total_ms'])
                self.assertEqual(100, bulk['producer_exit_to_visible_ms'])
                self.assertEqual(guarded, wave['evidence']['path_exercised'])
                self.assertEqual(guarded, replay['evidence']['fallback_exercised'])
                self.assertEqual(guarded, replay['evidence']['transactions']['rollbacks'])
                self.assertEqual(dict.fromkeys(redeem.TABLES, 0), replay['writes'])
                self.assertNotIn('feed_to_visible_tps', replay)
                self.assertEqual(500, replay['producer_exit_to_offsets_ms'])

    def test_wrong_reference_or_unaccounted_replay_is_rejected(self):
        suite = 'component-redemption-reverse'
        first = self.simulate(suite)
        current = self.simulate(suite, first)
        for bad in (dict(revision='other'), dict(run_id='811'), dict(run_attempt='3'), dict(passed=False),
                    dict(cpu_set={}), dict(observed_guarded_redemption=False), dict(arm='locked'), dict(reference={}),
                    dict(initial_offsets=[1]*8), dict(stages=first['stages'][:2])):
            with self.assertRaises(RuntimeError):
                redeem.verify_reference(first | bad, current)
        replay = first['stages'][-1]
        for bad in (dict(writes=dict.fromkeys(redeem.TABLES, 1)), dict(committed_offsets=16896),
                    dict(feed_to_visible_tps=64), dict(producer_exit_to_offsets_ms=-1),
                    dict(delta=replay['delta'] | dict(guarded_rows=1)),
                    dict(delta=replay['delta'] | dict(guarded_fallbacks=0)),
                    dict(sql={'mall_coupon:COMMIT:other': dict(count=2)})):
            with self.assertRaises(RuntimeError):
                redeem.verify_reference(first | dict(stages=[*first['stages'][:2], replay | bad]), current)
        with self.assertRaisesRegex(RuntimeError, 'durability'):
            self.simulate(suite, first, 'one')
        with self.assertRaises(RuntimeError):
            self.simulate('component-redemption-pair', first)
        with self.assertRaises(RuntimeError):
            redeem.arm_settings('component-redemption', True)
