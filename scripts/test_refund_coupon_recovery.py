import io
import json
import sqlite3
import struct
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

from scripts import refund_coupon_recovery as recovery
from scripts import refund_v1_convergence as convergence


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
            self.assertEqual({"userId": 13, "orderId": "order-a", "refundId": "order-a", "couponBound": True, "couponId": 41},
                             json.loads(value))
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

    def test_identity_mismatch_and_no_coupon_classification(self):
        self.message.value.return_value = b'{"userId":14,"orderId":"order-a"}'
        with self.assertRaisesRegex(ValueError, "original userId differs"):
            recovery.corroborate_bytes(self.message.key(), self.message.value(), 13, "order-a")
        self.message.value.return_value = b'{"userId":14,"userId":13,"orderId":"order-a"}'
        with self.assertRaisesRegex(ValueError, "duplicate fields"):
            recovery.corroborate_bytes(self.message.key(), self.message.value(), 13, "order-a")
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [self.settlement], [{**self.wallet, "merchant_id": 82}]))
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [], [self.wallet]))
        platform = {**self.wallet, "merchant_id": None}
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [], [platform]))
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [], [{**platform, "order_id": "other", "status": 3}]))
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

    def test_malformed_or_conflicting_coupon_fields_do_not_prevent_replay_and_closure(self):
        for fields in (
                {"couponId": 41}, {"couponId": None}, {"couponBound": None}, {"couponBound": "yes", "couponId": 41},
                {"couponBound": True}, {"couponBound": False, "couponId": 41}, {"couponBound": False},
                {"couponBound": True, "couponId": 99},
                *({"couponBound": True, "couponId": value} for value in (
                    None, True, 0, -1, 2**63, 41.0, "041", " 41", "41 ", "\u0664\u0661", str(2**63)))):
            with self.subTest(fields=fields), tempfile.TemporaryDirectory() as directory:
                path = self.write_config(directory)
                registry_path = Path(directory) / "cases.sqlite"
                payload = json.dumps({"userId": 13, "orderId": "order-a", "refundId": "order-a", **fields}).encode()
                self.message.value.return_value = payload
                source = recovery.coordinates(self.message)
                identity = recovery.source_identity(source)
                digest = recovery.evidence_digest(source, b"order-a", payload)
                with recovery.registry.open_registry(registry_path, initialize=True) as database, database:
                    recovery.registry.bind_cluster(database, "fixture", 2)
                    recovery.registry.register(database, identity, 9, source["timestamp_ms"], source["reason"],
                                               digest, recovery.registry.now_ms())
                with (
                    patch.object(recovery, "dlq_metadata", return_value=("fixture", [0, 1])),
                    patch.object(recovery, "read_receipt", return_value=self.receipt),
                    patch.object(recovery, "read_coupon", side_effect=[
                        ("PENDING", [self.settlement], [self.wallet]), ("ALREADY_REFUNDED", [], [])]),
                    patch.object(recovery, "publish", return_value={"offset": 10}) as publish,
                    patch.object(recovery, "emit") as emit,
                ):
                    replay = self.args(path, "dlq", "1", "9", "13", "order-a", "--execute", "order-a")
                    recovery.run(replay, self.kafka, self.connect)
                    publish.assert_called_once_with(self.kafka, self.config["kafka"], self.receipt, source)
                    close = self.args(path, "close", "1", "703", "13", "order-a", "--registry", str(registry_path),
                                      "--operator", "ops", "--audit-ref", "ticket")
                    recovery.run(close, self.kafka, self.connect)
                    self.assertEqual("CASE_CLOSED", emit.call_args.args[0])
                with recovery.registry.open_registry(registry_path, readonly=True) as database:
                    self.assertEqual("ALREADY_REFUNDED", recovery.registry.get_case(database, identity)["outcome"])

    def test_publisher_emits_explicit_no_coupon_and_null_id(self):
        target = Mock(topic=lambda: recovery.SOURCE, partition=lambda: 0, offset=lambda: 7)
        producer = self.kafka.Producer.return_value
        producer.produce.side_effect = lambda *args, **kwargs: kwargs["on_delivery"](None, target)
        recovery.publish(self.kafka, {}, {**self.receipt, "coupon_id": None}, None)
        self.assertEqual({"userId": 13, "orderId": "order-a", "refundId": "order-a",
                          "couponBound": False, "couponId": None}, json.loads(producer.produce.call_args.args[1]))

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

    def test_original_coupon_conflicts_and_cancelled_history_reconcile_like_consumer(self):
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
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [cancelled], [platform]))
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(self.receipt, [{**cancelled, "user_coupon_id": 41}], [platform]))
        no_coupon = {**self.receipt, "coupon_id": None}
        self.assertEqual("NO_COUPON", recovery.classify(no_coupon, [cancelled], []))
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(no_coupon, [cancelled], [self.wallet]))
        self.assertEqual("IDENTITY_MISMATCH", recovery.classify(no_coupon, [self.settlement], []))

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


class SqliteShard(sqlite3.Connection):
    def __enter__(self):
        return self

    def __exit__(self, kind, value, trace):
        self.close()

    def start_transaction(self, *, readonly, consistent_snapshot):
        self.execute(f"PRAGMA query_only = {int(readonly)}")
        self.execute("BEGIN")

    def cursor(self, dictionary=False):
        return super().cursor(factory=SqliteCursor)


class SqliteCursor(sqlite3.Cursor):
    def __enter__(self):
        return self

    def __exit__(self, kind, value, trace):
        self.close()

    def execute(self, sql, parameters=()):
        self.connection.statements.append(sql)
        return super().execute(sql.replace("%s", "?").replace("FOR UPDATE", "")
                               .replace(" AS BINARY)", " AS BLOB)"), parameters)


class V1ConvergenceTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.statements = []
        self.path = Path(directory) / "connection.json"
        self.config = {"layout": "ordinary", "order": [{"database": str(Path(directory) / "order")}],
                       "coupon": [{"database": str(Path(directory) / "coupon")}]}

    def create_shards(self):
        sharded = self.config["layout"] == "sharded"
        for service in ("order", "coupon"):
            for settings in self.config[service]:
                with self.connect(**settings) as connection:
                    for suffix in ("_0", "_1", "_2", "_3") if sharded else ("",):
                        if service == "order":
                            connection.execute(f"""
                                CREATE TABLE seckill_order{suffix} (
                                    user_id BIGINT, order_id TEXT COLLATE NOCASE PRIMARY KEY, status INT, coupon_id BIGINT,
                                    merchant_id BIGINT, total_amount INT, discount_amount INT, pay_amount INT, pay_time TEXT)
                                """)
                            connection.executescript("""
                                CREATE TABLE IF NOT EXISTS order_payment_ledger (
                                    user_id BIGINT, order_id TEXT COLLATE NOCASE, state TEXT, paid_at TEXT,
                                    refunded_at TEXT, captured_amount INT, refunded_amount INT, PRIMARY KEY (user_id, order_id));
                                CREATE TABLE IF NOT EXISTS local_channel_charge (
                                    user_id BIGINT, order_id TEXT COLLATE NOCASE, captured_amount INT, refunded_at TEXT,
                                    PRIMARY KEY (user_id, order_id));
                                """)
                        else:
                            connection.executescript(f"""
                                CREATE TABLE user_coupon{suffix} (
                                    id BIGINT PRIMARY KEY, user_id BIGINT, order_id TEXT COLLATE NOCASE, merchant_id BIGINT,
                                    status INT, template_id BIGINT, use_time TEXT);
                                CREATE TABLE coupon_settlement{suffix} (
                                    id BIGINT PRIMARY KEY, user_id BIGINT, order_id TEXT COLLATE NOCASE, user_coupon_id BIGINT,
                                    template_id BIGINT, issuer_merchant_id BIGINT, order_merchant_id BIGINT, status INT, refund_id TEXT,
                                    order_amount INT, discount_amount INT, pay_amount INT, lock_time TEXT,
                                    settle_time TEXT, create_time TEXT, update_time TEXT,
                                    UNIQUE (order_id, user_coupon_id));
                                """)
        self.path.write_text(json.dumps(self.config), encoding="utf-8")

    def connect(self, database):
        connection = sqlite3.connect(database, factory=SqliteShard)
        connection.database = database
        connection.statements = self.statements
        connection.row_factory = lambda cursor, values: dict(zip((column[0] for column in cursor.description), values))
        return connection

    def on_shard(self, service, user, sql, parameters=()):
        settings, suffix = recovery.route(self.config, service, user)
        with self.connect(**settings) as connection:
            cursor = connection.execute(sql.format(suffix=suffix), parameters)
            rows = cursor.fetchall() if cursor.description else []
            connection.commit()
            return rows

    def seed(self, user, coupon, order, *, merchant=None, wallet_status=1, order_status=1, order_coupon=None):
        self.on_shard("coupon", user, "INSERT INTO user_coupon{suffix} VALUES (?,?,?,?,?,31,'used')",
                      (coupon, user, order, merchant, wallet_status))
        if order_status is not None:
            self.on_shard("order", user, "INSERT INTO seckill_order{suffix} VALUES (?,?,?,?,71,10,1,9,'paid')",
                          (user, order, order_status, order_coupon))

    def run_cli(self, *flags):
        args = recovery.parser().parse_args([str(self.path), "converge-v1", *flags])
        with patch.object(recovery, "emit") as emit:
            result = recovery.run(args, None, self.connect)
        return result, [(call.args[0], call.kwargs) for call in emit.call_args_list]

    def seed_released(self, user, coupon, order, *, binding=None, wallet_status=0, refunded=True, payment_order=None):
        self.on_shard("coupon", user, "INSERT INTO user_coupon{suffix} VALUES (?,?,?,?,?,31,?)",
                      (coupon, user, binding, None, wallet_status, None if binding is None else "reused"))
        self.on_shard("order", user, "INSERT INTO seckill_order{suffix} VALUES (?,?,1,?,71,10,1,9,'paid')",
                      (user, order, coupon))
        self.on_shard("order", user, "INSERT INTO order_payment_ledger VALUES (?,?,?,'paid',?,9,?)",
                      (user, payment_order or order, "REFUNDED" if refunded else "SETTLED",
                       "refunded" if refunded else None, 9 if refunded else 0))
        self.on_shard("order", user, "INSERT INTO local_channel_charge VALUES (?,?,9,?)",
                      (user, order, "refunded" if refunded else None))

    def execute_cli(self):
        return self.run_cli("--execute", "--operator", "ops", "--audit-ref", "ticket-42")

    def settlements(self, user):
        return self.on_shard("coupon", user, "SELECT * FROM coupon_settlement{suffix}")

    def test_dry_run_writes_nothing_and_execute_is_audited_and_idempotent(self):
        self.create_shards()
        self.seed(13, 41, "paid")
        self.assertEqual(1, self.run_cli()[0])
        result, stages = self.run_cli("--check-clean")
        self.assertEqual(3, result)
        candidate = stages[0][1]
        self.assertEqual(("V1_CANDIDATE", "BACKFILLABLE"), (stages[0][0], candidate["outcome"]))
        self.assertEqual("bound V1 wallet", candidate["reason"])
        self.assertFalse(any("FOR UPDATE" in sql for sql in self.statements))
        self.assertEqual([], self.settlements(13))
        self.assertEqual([{"coupon_id": None}], self.on_shard("order", 13, "SELECT coupon_id FROM seckill_order{suffix}"))
        with self.assertRaisesRegex(ValueError, "operator and audit reference required"):
            self.run_cli("--execute", "--operator", "ops")
        self.statements.clear()
        with patch.object(self, "connect", wraps=self.connect) as connect:
            result, stages = self.execute_cli()
        self.assertEqual(2, connect.call_count)
        locked = [sql for sql in self.statements if "FOR UPDATE" in sql]
        for table in ("seckill_order", "user_coupon", "coupon_settlement"):
            self.assertTrue(any(f"FROM {table}" in sql for sql in locked), locked)
        self.assertEqual(0, result)
        stage, audit = stages[1]
        self.assertEqual(("V1_BACKFILLED", "ops", "ticket-42"), (stage, audit["operator"], audit["audit_ref"]))
        self.assertEqual(candidate["settlement_id"], audit["settlement_id"])
        self.assertTrue(0 < audit["settlement_id"] < 2**63)
        self.assertEqual({"backfillable_count": 1, "backfilled_count": 1, "conflict_count": 0, "ready_for_v2_cutover": True}, stages[-1][1])
        self.assertEqual([{"coupon_id": 41}], self.on_shard("order", 13, "SELECT coupon_id FROM seckill_order{suffix}"))
        rows = self.settlements(13)
        row, = rows
        self.assertEqual((1, None, 71, 31, 10, 1, 9, "used", "paid"), tuple(row[field] for field in (
            "status", "issuer_merchant_id", "order_merchant_id", "template_id",
            "order_amount", "discount_amount", "pay_amount", "lock_time", "settle_time")))
        self.assertEqual(0, self.run_cli("--check-clean")[0])
        self.assertEqual(0, self.execute_cli()[1][-1][1]["backfilled_count"])
        self.assertEqual(rows, self.settlements(13))

    def test_sharded_configuration_scans_all_shards_and_paginates_by_wallet_id(self):
        self.config["layout"] = "sharded"
        for service in ("order", "coupon"):
            self.config[service].append({"database": self.config[service][0]["database"] + "_1"})
        self.create_shards()
        for user in range(8, 16):
            self.seed(user, 41, f"paid-{user}", order_coupon=41)
        self.seed(13, 42, "second-page")
        with patch.object(convergence, "V1_PAGE_SIZE", 1), patch.object(self, "connect", wraps=self.connect) as connect:
            result, stages = self.execute_cli()
        self.assertEqual(4, connect.call_count)
        self.assertEqual(0, result)
        self.assertEqual(9, stages[-1][1]["backfilled_count"])
        for user in range(8, 16):
            rows = self.settlements(user)
            self.assertEqual([user] * (2 if user == 13 else 1), [row["user_id"] for row in rows])
            self.assertIn(f"paid-{user}", [row["order_id"] for row in rows])
        self.assertEqual(0, self.run_cli("--check-clean")[0])

    def test_refuses_merchant_locked_cancelled_missing_multiple_and_conflicting_order_identity(self):
        self.create_shards()
        self.seed(1, 41, "merchant", merchant=71)
        self.seed(2, 42, "locked", wallet_status=3)
        self.seed(3, 43, "cancelled-settlement")
        self.seed(4, 44, "missing-order", order_status=None)
        self.seed(5, 45, "cancelled-order", order_status=2)
        self.seed(6, 46, "different-coupon", order_coupon=99)
        self.seed(7, 47, "multiple")
        self.seed(7, 48, "multiple", order_status=None)
        self.seed(8, 49, "other-active")
        self.on_shard("coupon", 3, """
            INSERT INTO coupon_settlement{suffix} (id,user_id,order_id,user_coupon_id,status)
            VALUES (1,3,'cancelled-settlement',43,2),(2,8,'other-active',99,1)
            """)
        original = self.settlements(3)
        result, stages = self.execute_cli()
        self.assertEqual(3, result)
        self.assertEqual({"backfillable_count": 0, "backfilled_count": 0, "conflict_count": 9, "ready_for_v2_cutover": False}, stages[-1][1])
        self.assertTrue(all(stage == "V1_CANDIDATE" and item["outcome"] == "CONFLICT" for stage, item in stages[:-1]))
        self.assertEqual({
            ("merchant", 41): "original wallet is not a used platform coupon",
            ("locked", 42): "original wallet is not a used platform coupon",
            ("cancelled-settlement", 43): "existing settlement conflicts with original order or wallet",
            ("missing-order", 44): "owning order missing",
            ("cancelled-order", 45): "paid order or original coupon identity differs",
            ("different-coupon", 46): "paid order or original coupon identity differs",
            ("multiple", 47): "original order must have exactly one bound wallet",
            ("multiple", 48): "original order must have exactly one bound wallet",
            ("other-active", 49): "existing settlement conflicts with original order or wallet",
        }, {(item["order_id"], item["coupon_id"]): item["reason"] for _, item in stages[:-1]})
        self.assertEqual(original, self.settlements(3))

    def test_execute_and_check_clean_are_mutually_exclusive(self):
        with redirect_stderr(io.StringIO()) as stderr, self.assertRaises(SystemExit) as failure:
            self.run_cli("--execute", "--check-clean")
        self.assertEqual(2, failure.exception.code)
        self.assertIn("not allowed with argument --execute", stderr.getvalue())

    def test_already_refunded_v1_backfills_released_expired_and_legally_reused_wallets(self):
        self.create_shards()
        self.seed_released(13, 41, "released")
        self.seed_released(14, 42, "expired", wallet_status=2)
        self.seed_released(15, 43, "previous", binding="reused", wallet_status=1)
        self.on_shard("coupon", 15, """
            INSERT INTO coupon_settlement{suffix} (id,user_id,order_id,user_coupon_id,status) VALUES (1,15,'reused',43,1)
            """)
        wallets = self.on_shard("coupon", 13, "SELECT * FROM user_coupon{suffix} ORDER BY id")
        result, stages = self.run_cli("--check-clean")
        self.assertEqual(3, result)
        self.assertEqual([("BACKFILLABLE", "already-refunded V1 order")] * 3,
                         [(item["outcome"], item["reason"]) for _, item in stages[:-1]])
        self.statements.clear()
        result, stages = self.execute_cli()
        self.assertEqual(0, result)
        self.assertEqual(3, stages[-1][1]["backfilled_count"])
        self.assertTrue(any("local_channel_charge" in sql and "FOR UPDATE" in sql for sql in self.statements))
        rows = self.on_shard("coupon", 13, """
            SELECT user_coupon_id, status, refund_id, issuer_merchant_id, order_merchant_id, update_time
            FROM coupon_settlement{suffix} WHERE status = 3 ORDER BY user_coupon_id
            """)
        self.assertEqual([(41, 3, "released", None, 71, "refunded"),
                          (42, 3, "expired", None, 71, "refunded"),
                          (43, 3, "previous", None, 71, "refunded")], [tuple(row.values()) for row in rows])
        self.assertEqual(wallets, self.on_shard("coupon", 13, "SELECT * FROM user_coupon{suffix} ORDER BY id"))
        self.assertEqual((0, [("V1_CONVERGENCE_SUMMARY", {
            "backfillable_count": 0, "backfilled_count": 0, "conflict_count": 0, "ready_for_v2_cutover": True,
        })]), self.run_cli("--check-clean"))
        self.assertEqual(0, self.execute_cli()[1][-1][1]["backfilled_count"])

    def test_unrefunded_orphaned_order_and_corrupted_bound_wallets_block_cutover(self):
        self.create_shards()
        self.seed_released(13, 41, "orphaned-order", refunded=False)
        self.seed(14, 42, "corrupt-unused", wallet_status=0, order_coupon=42)
        self.seed(15, 43, "corrupt-expired", wallet_status=2)
        for flags in [("--check-clean",), ("--execute", "--operator", "ops", "--audit-ref", "ticket")]:
            with self.subTest(flags=flags):
                result, stages = self.run_cli(*flags)
                self.assertEqual(3, result)
                self.assertEqual([
                    ("corrupt-unused", "CONFLICT", "original wallet is not a used platform coupon"),
                    ("corrupt-expired", "CONFLICT", "original wallet is not a used platform coupon"),
                    ("orphaned-order", "CONFLICT", "original paid full refund unconfirmed"),
                ], [(item["order_id"], item["outcome"], item["reason"]) for _, item in stages[:-1]])
                self.assertEqual([], self.settlements(13))

    def test_order_scan_requires_exact_matching_settlement_and_full_refund_identity(self):
        self.create_shards()
        self.seed_released(13, 41, "settlement-case")
        self.seed_released(14, 42, "payment-case", payment_order="PAYMENT-CASE")
        self.seed(15, 43, "settled-different-coupon", order_coupon=99)
        self.on_shard("coupon", 13, """
            INSERT INTO coupon_settlement{suffix} (id,user_id,order_id,user_coupon_id,status)
            VALUES (1,13,'SETTLEMENT-CASE',41,3),(2,15,'settled-different-coupon',43,1)
            """)
        result, stages = self.run_cli("--check-clean")
        self.assertEqual(3, result)
        self.assertEqual([
            ("payment-case", "original paid full refund unconfirmed"),
            ("settled-different-coupon", "existing settlement conflicts with original order or wallet"),
            ("settlement-case", "existing settlement conflicts with original order or wallet"),
        ], [(item["order_id"], item["reason"]) for _, item in stages[:-1]])

    def test_recovers_if_coupon_commit_fails_after_the_order_binding_commits(self):
        self.create_shards()
        self.seed(13, 41, "paid")

        def commit(connection):
            if connection.database == self.config["coupon"][0]["database"]:
                raise ConnectionError("coupon commit unavailable")
            sqlite3.Connection.commit(connection)

        with patch.object(SqliteShard, "commit", commit), self.assertRaisesRegex(ConnectionError, "coupon commit unavailable"):
            self.execute_cli()
        self.assertEqual([{"coupon_id": 41}], self.on_shard("order", 13, "SELECT coupon_id FROM seckill_order{suffix}"))
        self.assertEqual([], self.settlements(13))
        self.assertEqual(3, self.run_cli("--check-clean")[0])
        result, stages = self.execute_cli()
        self.assertEqual(0, result)
        self.assertEqual(1, stages[-1][1]["backfilled_count"])
        self.assertEqual(1, len(self.settlements(13)))

    def test_case_insensitive_sql_identity_cannot_hide_an_unsettled_wallet(self):
        self.create_shards()
        self.seed(13, 41, "paid")
        self.on_shard("coupon", 13, """
            INSERT INTO coupon_settlement{suffix} (id,user_id,order_id,user_coupon_id,status) VALUES (1,13,'PAID',41,1)
            """)
        result, stages = self.run_cli("--check-clean")
        self.assertEqual(3, result)
        self.assertEqual("existing settlement conflicts with original order or wallet", stages[0][1]["reason"])
        self.assertEqual(1, stages[-1][1]["conflict_count"])
        self.assertEqual(0, self.execute_cli()[1][-1][1]["backfilled_count"])

    def test_deterministic_id_collision_keeps_order_unmodified(self):
        self.create_shards()
        self.seed(13, 41, "paid")
        settlement_id = self.run_cli()[1][0][1]["settlement_id"]
        self.on_shard("coupon", 13, "INSERT INTO coupon_settlement{suffix} (id,order_id,user_coupon_id) VALUES (?,'other',99)",
                      (settlement_id,))
        result, stages = self.execute_cli()
        self.assertEqual(3, result)
        self.assertEqual("deterministic settlement ID collision", stages[0][1]["reason"])
        self.assertEqual([{"coupon_id": None}], self.on_shard("order", 13, "SELECT coupon_id FROM seckill_order{suffix}"))


if __name__ == "__main__":
    unittest.main()
