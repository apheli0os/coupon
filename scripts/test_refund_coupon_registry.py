import json
import struct
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts import refund_coupon_recovery as recovery


class RefundCouponRegistryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.connection = self.root / "connection.json"
        self.connection.write_text(json.dumps({"layout": "ordinary", "kafka": {"bootstrap.servers": "fixture:9092"}}))
        self.db = self.root / "registry.sqlite"
        self.kafka = Mock()
        self.consumer = self.kafka.Consumer.return_value
        self.metadata = SimpleNamespace(cluster_id="fixture-cluster", topics={
            recovery.DLQ: SimpleNamespace(error=None, partitions={0: object()}),
        })
        self.consumer.list_topics.return_value = self.metadata
        self.consumer.get_watermark_offsets.return_value = (0, 0)
        self.emitted = self.enterContext(patch.object(recovery, "emit"))

    def test_discovers_missing_case_deduplicates_and_honors_verified_closure(self):
        self.invoke("discover")
        self.assertEqual("CLEAR", self.stage("REGISTRY_STATUS")["health"])
        self.consumer.get_watermark_offsets.return_value = (0, 2)
        self.consumer.poll.side_effect = [self.record(0, 703), self.record(1, 703)]
        self.invoke("discover", "--limit", "1")
        self.assertEqual("SCAN_INCOMPLETE", self.stage("REGISTRY_STATUS")["health"])
        self.assertEqual(1, self.stage("DLQ_PAGE")["next_offset"])
        self.invoke("discover", "--limit", "1")
        self.assertEqual(0, self.stage("REGISTRY_STATUS")["scan_remaining_offsets"])
        self.assertEqual(1, self.stage("REGISTRY_STATUS")["open_count"])
        self.assertGreaterEqual(self.stage("REGISTRY_STATUS")["oldest_open_age_seconds"], 1)
        self.assertEqual(3, self.invoke("status", "--alert", "--max-open-age-seconds", "0"))
        self.assertEqual("OPEN", self.stage("REGISTRY_STATUS")["health"])
        self.invoke("cases")
        case = self.stage("REGISTRY_PAGE")["items"][0]
        self.assertEqual((703, 0, 1, 2), (case["source_offset"], case["first_dlq_offset"], case["last_dlq_offset"], case["copies"]))

        self.consumer.poll.side_effect = [self.record(1, 703)] * 3
        with (
            patch.object(recovery, "read_receipt", return_value={"order_id": "fixture", "coupon_id": None}),
            patch.object(recovery, "read_coupon", side_effect=[("PENDING", [], []), ("ALREADY_REFUNDED", [], [])]),
        ):
            with self.assertRaisesRegex(ValueError, "key differs"):
                self.invoke("close", "0", "703", "13", "wrong", "--operator", "ops", "--audit-ref", "proof")
            with self.assertRaisesRegex(ValueError, "verified terminal"):
                self.invoke("close", "0", "703", "13", "fixture", "--operator", "ops", "--audit-ref", "proof")
            self.invoke("close", "0", "703", "13", "fixture", "--operator", "ops", "--audit-ref", "proof")
        self.assertEqual(case["id"], self.stage("CASE_CLOSED")["case_id"])
        self.kafka.Producer.assert_not_called()
        self.consumer.get_watermark_offsets.return_value = (0, 3)
        self.consumer.poll.side_effect = [self.record(2, 703)]
        self.invoke("discover")
        self.assertEqual("CLEAR", self.stage("REGISTRY_STATUS")["health"])
        self.assertEqual(1, self.stage("REGISTRY_STATUS")["closed_count"])
        self.assertIsNone(self.stage("REGISTRY_STATUS")["oldest_open_age_seconds"])
        self.invoke("cases", "--state", "closed")
        closed = self.stage("REGISTRY_PAGE")["items"][0]
        self.assertEqual((3, "proof"), (closed["copies"], closed["audit_ref"]))

    def test_retention_loss_remains_visible_until_audit_acknowledgement(self):
        self.invoke("discover")
        self.consumer.get_watermark_offsets.return_value = (4, 4)
        self.invoke("discover")
        self.assertEqual(4, self.stage("DLQ_PAGE")["next_offset"])
        self.assertEqual("EVIDENCE_GAP", self.stage("REGISTRY_STATUS")["health"])
        self.assertEqual(0, self.stage("REGISTRY_STATUS")["open_count"])
        self.invoke("discover")
        self.invoke("gaps")
        gap, = self.stage("REGISTRY_PAGE")["items"]
        self.assertEqual((0, 4, "retention_crossed_checkpoint"), (gap["start_offset"], gap["end_offset"], gap["reason"]))
        self.assertEqual(3, self.invoke("status", "--alert"))
        self.invoke("acknowledge-gap", str(gap["id"]), "--operator", "ops", "--audit-ref", "ledger-review")
        self.assertEqual(0, self.invoke("status", "--alert"))
        self.assertEqual("CLEAR", self.stage("REGISTRY_STATUS")["health"])
        self.invoke("gaps", "--state", "closed")
        self.assertEqual("ledger-review", self.stage("REGISTRY_PAGE")["items"][0]["audit_ref"])

    def test_scanner_failure_rolls_back_case_and_checkpoint_together(self):
        self.invoke("discover")
        self.consumer.get_watermark_offsets.return_value = (0, 2)
        self.consumer.poll.side_effect = [self.record(0, 703), RuntimeError("interrupted")]
        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            self.invoke("discover")
        self.invoke("status")
        self.assertEqual(0, self.stage("REGISTRY_STATUS")["partitions"][0]["next_offset"])
        self.assertEqual(0, self.stage("REGISTRY_STATUS")["open_count"])
        self.consumer.poll.side_effect = [self.record(0, 703), self.record(1, 705)]
        self.invoke("discover")
        self.invoke("cases", "--limit", "1")
        page_one = self.stage("REGISTRY_PAGE")
        self.assertEqual(703, page_one["items"][0]["source_offset"])
        self.invoke("cases", "--after", str(page_one["next_after"]))
        self.assertEqual(705, self.stage("REGISTRY_PAGE")["items"][0]["source_offset"])
        self.metadata.cluster_id = "other-cluster"
        with self.assertRaisesRegex(ValueError, "different Kafka cluster"):
            self.invoke("discover")

    def test_inconsistent_duplicates_and_malformed_headers_leave_evidence_gaps(self):
        invalid = self.record(2, 705)
        invalid.headers.return_value = []
        self.consumer.get_watermark_offsets.return_value = (0, 3)
        self.consumer.poll.side_effect = [self.record(0, 703), self.record(1, 703, b"other bytes"), invalid]
        self.invoke("discover")
        self.assertEqual(1, self.stage("REGISTRY_STATUS")["open_count"])
        self.assertEqual(2, self.stage("REGISTRY_STATUS")["open_gap_count"])
        self.invoke("gaps")
        reasons = {item["reason"] for item in self.stage("REGISTRY_PAGE")["items"]}
        self.assertEqual({"source_evidence_conflict", "invalid_dlq_metadata"}, reasons)

    def invoke(self, command, *options):
        args = recovery.parser().parse_args([str(self.connection), command, "--registry", str(self.db), *options])
        return recovery.run(args, self.kafka, Mock())

    def stage(self, name):
        return next(call.kwargs for call in reversed(self.emitted.call_args_list) if call.args == (name,))

    def record(self, physical, original, data=b"\xff"):
        message = Mock()
        message.error.return_value = None
        message.topic.return_value = recovery.DLQ
        message.partition.return_value = 0
        message.offset.return_value = physical
        message.timestamp.return_value = (1, recovery.registry.now_ms() - 15_000)
        message.key.return_value = b"fixture"
        message.value.return_value = data
        message.headers.return_value = [
            ("kafka_dlt-original-topic", recovery.SOURCE.encode()),
            ("kafka_dlt-original-consumer-group", recovery.GROUP.encode()),
            ("kafka_dlt-original-partition", struct.pack(">i", 0)),
            ("kafka_dlt-original-offset", struct.pack(">q", original)),
            ("kafka_dlt-original-timestamp", struct.pack(">q", 123456)),
            ("kafka_dlt-exception-message", b"invalid_json"),
        ]
        return message


if __name__ == "__main__":
    unittest.main()
