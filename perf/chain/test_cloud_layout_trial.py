import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

import cloud_layout_trial as layout


def counts(single=0, rows=0, mixed=0, mixed_rows=0):
    return dict(issuer_routed=0, credit_single_count=single, credit_single_sum=rows,
                credit_mixed_count=mixed, credit_mixed_sum=mixed_rows)


def metrics(lanes):
    payload = {service: (f'mall_{service}_kafka_durable_activity_partitions {lanes}\n'
                         f'mall_{service}_kafka_durable_topic_partitions 8\n')
               for service in ('seckill', 'order')}
    payload['coupon'] = ('mall_coupon_issue_optimistic_confirm 0\nmall_coupon_issue_batch_quota_read 0\n'
                         'mall_coupon_lock_combined_prefetch 1\n'
                         'mall_coupon_issue_expedite_await_pending_signal_enabled 0\n'
                         'mall_coupon_issue_credit_attempts_count{scope="single"} 0\n'
                         'mall_coupon_issue_credit_attempts_sum{scope="single"} 0\n'
                         'mall_coupon_issue_credit_attempts_count{scope="mixed"} 0\n'
                         'mall_coupon_issue_credit_attempts_sum{scope="mixed"} 0\n')
    return payload


def totals(n, issues=None, orders=None):
    issued = n if issues is None else issues
    sold = n if orders is None else orders
    return dict(quota=n, closed=2, issues=issued, wallet=issued, received=issued, orders=sold, records=sold)


def partition_rows(lanes, n):
    return '\n'.join(f'{k} {(6+k)%8} {size} {size} {size} 0 {size-1} {size}'
                     for k in range(lanes) if (size := (n + lanes - k - 1) // lanes))


def bucket_rows(n):
    return '\n'.join(f'{kind} {index} {size} {size} {size}' for kind in ('bucket', 'issue')
                     for index, size in enumerate(((n+1)//2, n//2)) if size or kind == 'bucket')


class WalletLayoutTest(unittest.TestCase):
    def test_both_runtime_widths_and_native_issuer_are_required(self):
        for name, (lanes, width) in layout.ARMS.items():
            data = dict(arm=name, buckets=width, partitions=lanes, issuer_partitioning='native')
            payload = metrics(lanes)
            self.assertEqual(layout.counters(payload, lanes, data), counts())
            for key in ('order', 'seckill'):
                self.assertEqual(data['observed_layout'][key], dict(activity_partitions=lanes, topic_partitions=8))
                for fault in (payload[key].replace(f'activity_partitions {lanes}', 'activity_partitions 4'),
                              payload[key].replace('topic_partitions 8', 'topic_partitions 16'), ''):
                    with self.assertRaisesRegex(RuntimeError, 'partition layout'):
                        layout.counters(payload | {key: fault}, lanes, data)
            for changed in (data | dict(partitions=4), data | dict(buckets=8), data | dict(issuer_partitioning='bucket')):
                with self.assertRaises(RuntimeError):
                    layout.counters(payload, lanes, changed)
            coupon = payload['coupon']
            for invalid in (coupon + 'mall_coupon_issue_partition_enabled 0',
                            coupon + 'mall_coupon_issue_partition_routed_total 1',
                            coupon.replace('optimistic_confirm 0', 'optimistic_confirm 1'),
                            coupon.replace('batch_quota_read 0', 'batch_quota_read 1'),
                            coupon.replace('combined_prefetch 1', 'combined_prefetch 0'),
                            coupon.replace('signal_enabled 0', 'signal_enabled 1'), coupon.replace('mixed', 'other')):
                with self.assertRaises(RuntimeError):
                    layout.counters(payload | dict(coupon=invalid), lanes, data)

    def test_confirmation_attempts_are_distinct_from_credited_claims(self):
        row = dict(path_delta=counts(2, 4, 2, 6), paid=8)
        attempts = layout.attempts(row, 2)
        self.assertEqual(attempts['confirmation_attempts']['mixed'], dict(batches=2, rows=6))
        self.assertFalse(attempts['path_exercised'])
        self.assertFalse(layout.attempts(row | dict(path_delta=counts()), 1)['path_exercised'])
        for invalid in (counts(1, 7), counts(1, 6, 2, 3), counts(0, 8), counts(1, 8) | dict(issuer_routed=1)):
            with self.assertRaises(RuntimeError):
                layout.attempts(row | dict(path_delta=invalid), 2)
        with self.assertRaisesRegex(RuntimeError, 'Single quota'):
            layout.attempts(row, 1)

    def test_two_quota_rows_must_match_their_own_issues_including_interrupted_work(self):
        def audit(raw, width=2, issued=5):
            return layout.quota_evidence(Mock(return_value=raw), '471', 570000000, 8, width, totals(8, issued))

        raw = 'bucket 0 4 3 3\nbucket 1 4 2 2\nissue 0 3 3 3\nissue 1 2 2 2'
        self.assertEqual(audit(raw), [[0, 4, 3, 3], [1, 4, 2, 2]])
        self.assertEqual(audit('issue 0 5 5 5', 1), [])
        self.assertEqual(audit('', issued=0), [])
        for bad in ('issue 0 3 3 3\nissue 1 2 2 2', raw.replace('0 4 3 3', '0 4 3 2'),
                    raw.replace('1 4 2 2', '1 5 2 2'), raw.replace('issue 0 3 3 3', 'issue 0 3 2 3'),
                    raw.replace('0 4 3 3', '0 4 2 2').replace('1 4 2 2', '1 4 3 3'),
                    raw.replace('issue 1 2 2 2', 'issue 1 2 2 1'), raw.replace('bucket 1', 'bucket 0')):
            with self.assertRaises(RuntimeError):
                audit(bad)
        with self.assertRaisesRegex(RuntimeError, 'single quota'):
            audit('bucket 0 8 5 5\nissue 0 5 5 5', 1)

    def test_kafka_rotation_offset_and_slot_ownership(self):
        self.assertEqual([layout.base_partition(k) for k in ('1', '10', '101', '1000', '94905')], [7, 6, 2, 6, 6])

        def audit(raw):
            return layout.order_evidence(Mock(return_value=raw), '94905', '471', 570000000, 20, 8, totals(20))

        raw = partition_rows(8, 20)
        base, rows = audit(raw)
        self.assertEqual(base, 6)
        self.assertEqual([p['partition'] for p in rows], [6, 7, 0, 1, 2, 3, 4, 5])
        self.assertEqual([p['orders'] for p in rows], [3] * 4 + [2] * 4)
        for malformed in ('0 7 3 3 3 0 2 3', '0 6 3 3 3 0 2 2', '0 6 3 2 3 0 2 3', '0 6 3 3 2 0 2 3',
                          '0 6 3 3 3 -1 2 3', '0 6 3 3 3 0 1 3', '0 6 3 3 3 0 2 3\n0 6 3 3 3 0 2 3', ''):
            with self.assertRaises(RuntimeError):
                audit(raw.replace('0 6 3 3 3 0 2 3', malformed).strip())
        with self.assertRaises(RuntimeError):
            audit(partition_rows(1, 20))

    def test_only_actual_usage_of_the_varied_dimension_counts(self):
        for arm, (lanes, width) in layout.ARMS.items():
            for n in (1, 20):
                raw = bucket_rows(n) if width == 2 else f'issue 0 {n} {n} {n}'
                sql = Mock(side_effect=[raw, partition_rows(lanes, n)])
                runner = SimpleNamespace(arm=arm, lanes=lanes, data=dict(buckets=width), sql=sql)
                row = dict(activity='94905', template='471', first=570000000, planned=n, layout_path={})
                layout.audit(runner, row, totals(n))
                self.assertEqual(row['layout_path']['path_exercised'], n > 1 and arm in ('quota-2', 'lanes-8'))
                self.assertEqual(len(row['layout_path']['order_partitions']), min(lanes, n))
                self.assertEqual(len(row['layout_path']['bucket_counts']), 2 if width == 2 else 0)

    def test_interrupted_cohort_reconciles_all_issued_coupons_and_orders_independently(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.create_function('IF', 3, lambda condition, yes, no: yes if condition else no)
        db.create_function('MOD', 2, lambda a, b: a % b)
        db.create_function('CONCAT', -1, lambda *args: ''.join(map(str, args)))
        db.executescript("""
            ATTACH DATABASE ':memory:' AS mall_coupon;
            ATTACH DATABASE ':memory:' AS mall_order;
            CREATE TABLE mall_coupon.coupon_template_bucket(template_id,bucket_id,quota,issued,confirmed);
            CREATE TABLE mall_coupon.coupon_claim_issue(template_id,user_id,request_key,delivered_at);
            CREATE TABLE mall_order.seckill_kafka_durable_record(activity_id,user_id,request_key,
                kafka_partition,kafka_offset,allocation_slot,stock_bucket);
        """)

        def sql(query):
            return '\n'.join(' '.join(map(str, values)) for values in db.execute(query))

        runner = SimpleNamespace(arm='lanes-8', lanes=8, data=dict(buckets=2), sql=sql)
        row = dict(activity='94905', template='471', first=570000000, planned=20, interrupted=True, layout_path={})
        layout.audit(runner, row, totals(20, 0, 0))
        self.assertFalse(row['layout_path']['path_exercised'])
        row['layout_path'] = {}
        db.executescript("""
            INSERT INTO mall_coupon.coupon_template_bucket VALUES (471,0,10,1,1),(471,1,10,1,1);
            INSERT INTO mall_coupon.coupon_claim_issue VALUES
                (471,570000000,'checkout-471-570000000',1),(471,570000001,'checkout-471-570000001',1);
            INSERT INTO mall_order.seckill_kafka_durable_record VALUES
                (94905,570000000,'checkout-471-570000000',6,14,1,8),
                (94905,570000001,'checkout-471-570000001',7,14,2,1),
                (94905,570000008,'checkout-471-570000008',6,16,9,0);
        """)
        layout.audit(runner, row, totals(20, 2, 3))
        self.assertTrue(row['layout_path']['path_exercised'])
        self.assertEqual([p['orders'] for p in row['layout_path']['order_partitions']], [2, 1])
        for fault in ('allocation_slot=2', 'allocation_slot=9', 'allocation_slot=25', 'stock_bucket=1',
                      'stock_bucket=16', 'kafka_offset=16', 'kafka_offset=NULL', 'kafka_partition=7',
                      "request_key='stale'", 'user_id=570000024'):
            db.execute(f'UPDATE mall_order.seckill_kafka_durable_record SET {fault} WHERE user_id=570000000')
            with self.assertRaisesRegex(RuntimeError, 'partition, offset or slot'):
                layout.audit(runner, row, totals(20, 2, 3))
            db.rollback()
        db.execute('UPDATE mall_order.seckill_kafka_durable_record SET kafka_offset=kafka_offset+1')
        with self.assertRaisesRegex(RuntimeError, 'changed after audit'):
            layout.audit(runner, row, totals(20, 2, 3))
        db.rollback()
        for fault in ('delivered_at=NULL', "request_key='stale'", 'user_id=570000024'):
            db.execute(f'UPDATE mall_coupon.coupon_claim_issue SET {fault} WHERE user_id=570000000')
            with self.assertRaisesRegex(RuntimeError, 'issue ownership'):
                layout.audit(runner, row, totals(20, 2, 3))
            db.rollback()
