import json
import unittest

import cloud_merchant_drain as drain


class MerchantDrainTest(unittest.TestCase):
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
