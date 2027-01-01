import json
import unittest

import cloud_merchant_drain as drain


class MerchantDrainTest(unittest.TestCase):
    def test_width_is_the_only_option_and_must_be_unique(self):
        flag = '--mall.order.payment.merchant-batch-size='
        settings = ['before', flag+'8', 'after']
        self.assertEqual(['before', flag+'16', 'after'], drain.merchant_options(settings, 16))
        self.assertEqual(settings, drain.merchant_options(settings, 8))
        self.assertEqual(['before', flag+'32', 'after'], drain.merchant_options(settings, 32))
        for options, width in (([], 8), (settings * 2, 16), (settings, 18), ([flag+'16'], 8)):
            with self.assertRaises(RuntimeError):
                drain.merchant_options(options, width)

    def test_reference_must_match_head_resources_and_complete_replay(self):
        config = dict(revision='d'*40, cpu_set='servers', workers=2, partitions=8, scope='staged')
        rows = [dict(audited=True, sent=n, delta=dict(posted=0)) for n in (512, 16384, 64)]
        base = dict(config, workload='merchant-drain', phase='finished', passed=True, batch_limit=8, stages=rows)
        drain.verify_reference(base, config)
        for change in (dict(passed=False), dict(batch_limit=16), dict(stages=rows[:-1]),
                       dict(revision='e'*40), dict(workers=4)):
            with self.assertRaises(RuntimeError):
                drain.verify_reference(dict(base, **change), config)
        rows[-1]['delta']['posted'] = 1
        with self.assertRaises(RuntimeError):
            drain.verify_reference(base, config)

    def test_batch_records_require_real_transactions_and_a_separate_drain_interval(self):
        txn = dict(count=1024, total_ms=2048)
        row = dict(replay=False, expected_posts=16384, producer_exit_ms=600, middle=dict(start=[620, 1700]),
                   delta=dict(bulk_batches=1024, bulk_orders=16384, posted=16384),
                   ledger_rows_added=16384, handler_inserts=16384,
                   timers=dict(mall_order_payment_merchant_transaction=txn,
                               **{'mall_order_db_payment_commit:apply:ok': txn}),
                   sql={'mall_order:INSERT:order_payment_ledger': txn})
        drain.batch_evidence(row, 16)
        self.assertEqual((16, 0.125), (row['posts_per_commit'], row['transaction_ms_per_post']))
        for bad, limit in ((row, 8), (dict(row, middle=None), 16),
                           (dict(row, producer_exit_ms=900), 16), (dict(row, replay=True), 16)):
            with self.assertRaises(RuntimeError):
                drain.batch_evidence(bad, limit)

    def test_visible_window_is_sampled_without_producer_startup_or_unearned_tail(self):
        points = [[0, 0], [4000, 0], [4200, 102], [5000, 511], [6200, 910], [6700, 1000]]
        self.assertEqual(dict(start=points[2], end=points[4], tps=404), drain.progress_window(points, 1000))
        self.assertIsNone(drain.progress_window([[0, 0], [1000, 1000]], 1000))
        for invalid in (points[:-1], [*points[:3], [4800, 101], *points[3:]],
                        [*points[:3], [4200, 290], *points[3:]]):
            with self.assertRaises(RuntimeError):
                drain.progress_window(invalid, 1000)

    def test_all_offsets_must_match_the_topic_and_the_input(self):
        rows = [f'{drain.GROUP} {drain.TOPIC} {i} 8 8 0 consumer host id' for i in range(8)]
        self.assertTrue(drain.synced('\n'.join(rows), 64))
        for mismatch in (rows[1:], [*rows, rows[1]], [*rows[:-1], rows[-1].replace('8 8 0', '8 9 1')],
                         [*rows[:-1], rows[-1].replace('8 8 0', '8 9 0')], [*rows[:-1], rows[-1].replace('8 8 0', '- 8 -')]):
            self.assertFalse(drain.synced('\n'.join(mismatch), 64))
        self.assertFalse(drain.synced('\n'.join(rows), 63))

    def test_one_singleton_may_have_a_separate_digest_but_not_a_missing_transaction_or_row(self):
        txn = dict(count=2049, total_ms=1234)
        row = dict(replay=False, expected_posts=16384, producer_exit_ms=10, middle=dict(start=[20, 1700]),
                   delta=dict(bulk_batches=2048, bulk_orders=16383, posted=16384),
                   ledger_rows_added=16384, handler_inserts=16384,
                   timers=dict(mall_order_payment_merchant_transaction=txn,
                               **{'mall_order_db_payment_commit:apply:ok': txn}),
                   sql={'mall_order:INSERT:order_payment_ledger': dict(count=2048)})
        drain.batch_evidence(row, 8)
        self.assertEqual(1, row['insert_digest_gap'])
        for change in (dict(handler_inserts=16383), dict(ledger_rows_added=16383),
                       dict(delta=dict(row['delta'], bulk_batches=2047)),
                       dict(sql={'mall_order:INSERT:order_payment_ledger': dict(count=2047)})):
            with self.assertRaises(RuntimeError):
                drain.batch_evidence(dict(row, **change), 8)

    def test_no_second_ledger_or_accidental_skip_on_duplicate(self):
        counts = dict(posted=0, failed=0, invalid=0, quarantined=0, split=0, poll_records=64, bulk_orders=0)
        drain.validate_counts(counts, 0, 64)
        for key in counts:
            with self.assertRaises(RuntimeError):
                drain.validate_counts(dict(counts, **{key: counts[key] + 1}), 0, 64)

    def test_bounded_replay_matches_the_initial_order_and_owner(self):
        first, count = drain.WAVES[-1]
        events = drain.messages(first, drain.REPLAYS).splitlines()
        self.assertEqual(len(events), 64)
        for uid, event in enumerate(events, first):
            key, payload = event.split('|')
            self.assertEqual(str(uid), key)
            self.assertEqual(json.loads(payload), dict(userId=uid, orderId=key))
        for a, n in ((first + 1, count), (first, count + 1), (first, 0)):
            with self.assertRaises(RuntimeError):
                drain.messages(a, n)
