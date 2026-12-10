import json
import struct
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

from scripts import refund_coupon_recovery as recovery


class RefundCouponRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.receipt = {"user_id": 13, "order_id": "order-a", "coupon_id": 41, "merchant_id": 81}
        self.settlement = {"order_id": "order-a", "user_coupon_id": 41, "issuer_merchant_id": 81, "order_merchant_id": 81,
                           "status": 1, "refund_id": None}
        self.wallet = {"id": 41, "merchant_id": 81, "order_id": "order-a", "status": 1, "use_time": "paid"}
        self.kafka = Mock()
        self.message = Mock()
        self.message.topic.return_value = recovery.DLQ
        self.message.partition.return_value = 1
        self.message.offset.return_value = 9
        self.message.error.return_value = None
        self.message.key.return_value = b"order-a"
        self.message.value.return_value = b"\xff\x00"
        self.message.headers.return_value = [
            ("kafka_dlt-original-topic", recovery.SOURCE.encode()),
            ("kafka_dlt-original-consumer-group", recovery.GROUP.encode()),
            ("kafka_dlt-original-partition", struct.pack(">i", 1)),
            ("kafka_dlt-original-offset", struct.pack(">q", 703)),
            ("kafka_dlt-original-timestamp", struct.pack(">q", 123456)),
            ("kafka_dlt-exception-message", b"invalid_json"),
        ]
        self.kafka.Consumer.return_value.poll.return_value = self.message
        self.config = {"layout": "ordinary", "kafka": {"bootstrap.servers": "unused:9092"},
                       "order": [{"database": "order"}], "coupon": [{"database": "coupon"}]}
        self.connect = MagicMock()

    def test_exact_dlq_preview_and_replay_rebuild_from_authoritative_identity(self):
        target = Mock()
        target.topic.return_value = recovery.SOURCE
        target.offset.return_value = 705
        target.partition.return_value = 1

        def deliver(topic, value, key, **kwargs):
            self.assertEqual(recovery.SOURCE, topic)
            self.assertEqual({"userId": 13, "orderId": "order-a", "refundId": "order-a"}, json.loads(value))
            self.assertEqual(b"order-a", key)
            self.assertEqual(1, kwargs["partition"])
            self.assertIn(("mall-refund-replay-source", b"order-refunded-topic/1/703"), kwargs["headers"])
            kwargs["on_delivery"](None, target)

        self.kafka.Producer.return_value.produce.side_effect = deliver
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_config(directory)
            evidence = Path(directory) / "evidence.json"
            recovery.run(self.args(path, "inspect", "1", "9", "--archive", str(evidence)), self.kafka, self.connect)
            self.assertEqual("/wA=", json.loads(evidence.read_text())["value_base64"])
            self.kafka.Consumer.return_value.close.assert_called_once()
            with (
                patch.object(recovery, "read_receipt", return_value=self.receipt),
                patch.object(recovery, "read_coupon", return_value=("PENDING", [self.settlement], [self.wallet])),
                patch.object(recovery, "emit") as emit,
            ):
                self.message.value.return_value = b'{"userId":"13","orderId":"order-a"}'
                recovery.run(self.args(path, "dlq", "1", "9", "13", "order-a"), self.kafka, self.connect)
                self.kafka.Producer.assert_not_called()
                with self.assertRaisesRegex(ValueError, "confirmation differs"):
                    recovery.run(self.args(path, "dlq", "1", "9", "13", "order-a", "--execute", "other"), self.kafka, self.connect)
                self.kafka.Producer.assert_not_called()
                recovery.run(self.args(path, "dlq", "1", "9", "13", "order-a", "--execute", "order-a"), self.kafka, self.connect)
                self.assertEqual("BROKER_ACK", emit.call_args.args[0])
                self.assertEqual({"topic": recovery.SOURCE, "partition": 1, "offset": 705}, emit.call_args.kwargs["target"])

    def test_historical_pending_then_terminal_and_shard_routing(self):
        self.config.update(layout="sharded", order=[{"database": "order_0"}, {"database": "order_1"}],
                           coupon=[{"database": "coupon_0"}, {"database": "coupon_1"}])
        self.assertEqual(({"database": "order_1"}, "_1"), recovery.route(self.config, "order", 13))
        self.assertEqual(({"database": "coupon_0"}, "_3"), recovery.route(self.config, "coupon", 11))
        self.assertEqual("PENDING", recovery.classify(self.receipt, [self.settlement], [self.wallet]))
        returned = {**self.wallet, "order_id": None, "status": 0, "use_time": None}
        settled = {**self.settlement, "status": 3, "refund_id": "order-a"}
        terminal = recovery.classify(self.receipt, [settled], [returned])
        self.assertEqual("ALREADY_REFUNDED", terminal)
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_config(directory)
            with (
                patch.object(recovery, "read_receipt", return_value=self.receipt),
                patch.object(recovery, "read_coupon",
                             side_effect=[("PENDING", [self.settlement], [self.wallet]), (terminal, [settled], [returned])]),
                patch.object(recovery, "publish", return_value={"topic": recovery.SOURCE, "partition": 0, "offset": 62}) as publish,
            ):
                args = self.args(path, "ledger", "13", "order-a", "--execute", "order-a")
                recovery.run(args, self.kafka, self.connect)
                recovery.run(args, self.kafka, self.connect)
                publish.assert_called_once_with(self.kafka, self.config["kafka"], self.receipt, None)
                self.kafka.Consumer.assert_not_called()

    def test_identity_mismatch_and_legacy_or_no_coupon_classification(self):
        self.message.value.return_value = b'{"userId":14,"orderId":"order-a"}'
        with self.assertRaisesRegex(ValueError, "original userId differs"):
            recovery.corroborate(self.message, 13, "order-a")
        self.message.value.return_value = b'{"userId":14,"userId":13,"orderId":"order-a"}'
        with self.assertRaisesRegex(ValueError, "duplicate fields"):
            recovery.corroborate(self.message, 13, "order-a")
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [self.settlement], [{**self.wallet, "merchant_id": 82}]))
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [], [self.wallet]))
        platform = {**self.wallet, "merchant_id": None}
        self.assertEqual("PENDING_LEGACY", recovery.classify(self.receipt, [], [platform]))
        self.assertEqual("LEGACY_RELEASED", recovery.classify(self.receipt, [], [{**platform, "order_id": "other", "status": 3}]))
        self.assertEqual("NO_COUPON", recovery.classify({**self.receipt, "coupon_id": None}, [], []))

    def test_refund_user_identity_accepts_both_exact_wire_encodings(self):
        user = 2**63 - 1
        for token in (str(user), f'"{user}"'):
            with self.subTest(token=token):
                payload = f'{{"userId":{token},"orderId":"00013","refundId":"00013"}}'.encode()
                recovery.corroborate_bytes(b"00013", payload, user, "00013")
                with self.assertRaisesRegex(ValueError, "original userId differs"):
                    recovery.corroborate_bytes(b"00013", payload, user - 1, "00013")

    def test_refund_user_identity_rejects_ambiguous_invalid_or_untrusted_types(self):
        for token in ('9223372036854775808', '"9223372036854775808"', '0', '"0"', '-1', '"-1"',
                      '13.0', '13e0', '"13.0"', '"13e0"', 'true', 'false', 'null', '""', '" "',
                      '"013"', '"+13"', '" 13"', '"13 "', '"\\u0661\\u0663"', '"1_3"'):
            with self.subTest(token=token), self.assertRaisesRegex(ValueError, "original userId differs"):
                recovery.corroborate_bytes(b"order-a", f'{{"userId":{token}}}'.encode(), 13, "order-a")
        for name in ("orderId", "refundId"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, f"original {name} differs"):
                recovery.corroborate_bytes(b"00013", f'{{"{name}":13}}'.encode(), 13, "00013")

    def test_finds_physical_dlq_offset_from_the_original_position(self):
        consumer = self.kafka.Consumer.return_value
        consumer.get_watermark_offsets.return_value = (9, 10)
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_config(directory)
            with patch.object(recovery, "emit") as emit:
                recovery.run(self.args(path, "find", "1", "703", "--limit", "1"), self.kafka, self.connect)
                self.assertEqual("DLQ_RECORD", emit.call_args_list[0].args[0])
                self.assertEqual(9, emit.call_args_list[0].kwargs["source"]["dlq_offset"])
                self.assertEqual("DLQ_SCAN", emit.call_args_list[1].args[0])
                self.assertEqual(10, emit.call_args_list[1].kwargs["next_dlq_offset"])
                consumer.close.assert_called_once()

    def test_original_coupon_conflicts_and_cancelled_legacy_reconcile_like_consumer(self):
        competing = {**self.settlement, "user_coupon_id": 42}
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [self.settlement, competing], [self.wallet]))
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [{**self.settlement, "order_id": "ORDER-A"}], [self.wallet]))
        refunded = {**self.settlement, "status": 3, "refund_id": "order-a"}
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [refunded], [self.wallet]))
        reused = {**self.wallet, "order_id": "new-order"}
        self.assertEqual("ALREADY_REFUNDED", recovery.classify(self.receipt, [refunded], [reused]))
        unexpected = {**self.wallet, "id": 42, "status": 0}
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [refunded], [reused, unexpected]))
        cancelled = {**competing, "status": 2}
        platform = {**self.wallet, "merchant_id": None}
        self.assertEqual("PENDING_LEGACY", recovery.classify(self.receipt, [cancelled], [platform]))
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [{**cancelled, "user_coupon_id": 41}], [platform]))
        self.assertEqual("NO_COUPON", recovery.classify({**self.receipt, "coupon_id": None}, [cancelled], []))

    def test_authoritative_receipt_requires_paid_full_channel_refund(self):
        when = "2026-11-30 10:30:00"
        row = {**self.receipt, "paid_at": when, "refunded_at": when, "channel_refunded_at": when,
               "captured_amount": 9, "refunded_amount": 9, "channel_amount": 9, "order_status": 1,
               "pay_time": when, "state": "REFUNDED"}
        connection = self.connect.return_value.__enter__.return_value = Mock()
        with patch.object(recovery, "query", return_value=[row]) as query:
            self.assertEqual(row, recovery.read_receipt(self.config, self.connect, 13, "order-a"))
            connection.start_transaction.assert_called_once_with(readonly=True, consistent_snapshot=True)
            self.assertIn("seckill_order o", query.call_args.args[1])
            row["refunded_amount"] = 8
            with self.assertRaisesRegex(ValueError, "full refund unconfirmed"):
                recovery.read_receipt(self.config, self.connect, 13, "order-a")

    def write_config(self, directory):
        path = Path(directory) / "connection.json"
        path.write_text(json.dumps(self.config), encoding="utf-8")
        return path

    def args(self, path, *arguments):
        return recovery.parser().parse_args([str(path), *arguments])


if __name__ == "__main__":
    unittest.main()
