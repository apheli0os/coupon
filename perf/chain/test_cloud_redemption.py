import json
import unittest

import cloud_merchant_drain as drain
import cloud_redemption as redeem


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
