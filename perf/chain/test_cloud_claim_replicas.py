import unittest
from unittest.mock import Mock, patch

import cloud_checkout as lab
import cloud_claim_replicas as issuer


class IssuerReplicaTest(unittest.TestCase):
    def test_bucket_routing_requires_healthy_metadata_and_observed_traffic(self):
        report = 'mall_coupon_issue_partition_enabled 1.0\nmall_coupon_issue_partition_routed_total 311'
        self.assertEqual(311, issuer.partition_counter(report, 'bucket'))
        self.assertEqual(0, issuer.partition_counter('', 'native'))
        for text, mode in [(report, 'native'), ('', 'bucket'), (report.replace('1.0', '0'), 'bucket')]:
            with self.assertRaises(RuntimeError):
                issuer.partition_counter(text, mode)
        for layout, width in [('handoff', 8), ('twin', 1), ('single', 8)]:
            with self.assertRaises(RuntimeError):
                issuer.Replicas(None, layout, width, 'bucket')

    def test_wait_samples_keep_table_totals_separate_and_aggregate_only_observed_edges(self):
        stopper = Mock()
        stopper.wait.side_effect = [False, False, False, True]
        sql = Mock(side_effect=['mall_coupon\tcoupon_template\tprimary\t3', '',
                                'mall_coupon\tcoupon_template\tprimary\t2\nmall_coupon\tcoupon_template_bucket\tother\t1'])
        observation = issuer.sample_waits(stopper, sql)
        self.assertEqual(3, observation['samples'])
        self.assertEqual(2, observation['with_waits'])
        self.assertEqual({'mall_coupon:coupon_template:primary': 5, 'mall_coupon:coupon_template_bucket:other': 1},
                         observation['edges'])
        with self.assertRaises(RuntimeError):
            issuer.Replicas(None, 'single', 8)
        with self.assertRaises(RuntimeError):
            issuer.Replicas(None, 'handoff', 1)

    def test_real_members_use_unique_workers_and_preserve_total_connection_and_consumer_budgets(self):
        for count in (1, 2):
            for name, port, worker in [('coupon', lab.PORTS['coupon'], 1), ('peer', lab.PEER_PORT, 2),
                                       ('returned', lab.PEER_PORT, 3)]:
                base = lab.flags('coupon', 1)
                if count == 1 and name != 'coupon':
                    with self.assertRaises(RuntimeError):
                        issuer.options(base, 'coupon', name, port, count)
                    continue
                args = issuer.options(base, 'coupon', name, port, count)
                self.assertEqual([f'--server.port={port}'], [v for v in args if v.startswith('--server.port=')])
                self.assertEqual([f'--spring.datasource.hikari.maximum-pool-size={16 // count}'],
                                 [v for v in args if 'maximum-pool-size' in v])
                self.assertIn(f'--spring.kafka.listener.concurrency={2 // count}', args)
                self.assertIn(f'--mall.worker-id={worker}', args)
                self.assertIn('--server.address=127.0.0.1', args)
            config = issuer.options(lab.flags('gateway', 1), 'gateway', 'gateway', lab.PORTS['gateway'], count)
            self.assertEqual(count, sum('instances.mall-coupon-service[' in v for v in config))
            self.assertTrue(any('readiness' in v for v in config))
        with self.assertRaises(RuntimeError):
            issuer.options([], 'coupon', 'peer', lab.PORTS['order'], 2)

    def test_replacement_reuses_issuer_environment_after_gateway_overwrites_its_settings(self):
        runner = issuer.Replicas.__new__(issuer.Replicas)
        runner.replicas = 2
        runner.members = {'coupon': lab.PORTS['coupon']}
        runner.data = {'worker_ids': [1]}
        runner.app_environment = {'SPRING_APPLICATION_JSON': 'issuer', 'KAFKA_CONCURRENCY': '2'}
        launches = {}

        def launch(service, name, port, recording):
            launches[name] = runner.app_environment.copy()
            if name == 'bad-start':
                raise RuntimeError('boot failed')

        with patch.object(lab.Runner, 'start_service', side_effect=launch):
            runner.start_service('coupon', 'coupon', lab.PORTS['coupon'], [])
            runner.app_environment['SPRING_APPLICATION_JSON'] = 'gateway'
            runner.start_service('gateway', 'gateway', lab.PORTS['gateway'], [])
            runner.add_peer('returned', 3)
            self.assertEqual([1, 2, 3], runner.data['worker_ids'])
            self.assertEqual(launches['coupon'], launches['peer'])
            self.assertEqual(launches['coupon'], launches['returned'])
            self.assertNotEqual(launches['returned'], launches['gateway'])
            self.assertEqual(launches['gateway'], runner.app_environment)
            with self.assertRaises(RuntimeError):
                runner.add_peer('bad-start', 4)
            self.assertEqual(launches['gateway'], runner.app_environment)

    def test_quota_ownership_and_kafka_assignments_are_observed_after_rebalance(self):
        node = dict(capacity=128, sentinel=128, assigned=[4], connections=8)
        self.assertTrue(issuer.validate_members([node, node], 2))
        self.assertTrue(issuer.validate_members([dict(node, assigned=[8])], 2))
        self.assertTrue(issuer.validate_members([dict(node, assigned=[4, 4], connections=16)], 1))
        for bad in [dict(node, sentinel=1024), dict(node, capacity=256), dict(node, connections=16),
                    dict(node, assigned=[]), dict(node, assigned=[8])]:
            self.assertFalse(issuer.validate_members([node, bad], 2))

    def test_both_nodes_must_accept_real_work_and_reconcile(self):
        row = dict(qualified=True, kind='probe', quota_headers=5, accepted=5, delivered=5, delta=dict(routed_coupon=2, routed_peer=3))
        issuer.verify_route(row, ['coupon', 'peer'])
        self.assertEqual({'coupon': 2, 'peer': 3}, row['routed'])
        with self.assertRaises(RuntimeError):
            issuer.verify_route(dict(row, quota_headers=0), ['coupon', 'peer'])
        for delta in [dict(routed_coupon=5, routed_peer=0), dict(routed_coupon=1, routed_peer=2)]:
            with self.assertRaises(RuntimeError):
                issuer.verify_route(dict(row, delta=delta), ['coupon', 'peer'])

    def test_recovery_is_distinct_from_zero_interruption(self):
        observer = dict(seen=117, failures=1, consecutive=23, elapsed_ms=30100)
        self.assertTrue(issuer.recovered(observer))
        for change in (dict(seen=4), dict(consecutive=4), dict(elapsed_ms=418)):
            self.assertFalse(issuer.recovered(dict(observer, **change)))
