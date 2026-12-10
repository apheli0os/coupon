import argparse
import base64
import hashlib
import json
import os
import re
import struct
import time
from pathlib import Path

if __package__:
    from . import refund_coupon_registry as registry
else:
    import refund_coupon_registry as registry


SOURCE = "order-refunded-topic"
DLQ = "order-refunded-topic.coupon.DLQ"
GROUP = "coupon-order-refunded-group"
REFUND_TYPE = b"com.mall.common.message.OrderRefundedMessage"
REASONS = {"wrong_type", "missing_value", "invalid_json", "wrong_shape", "invalid_identifiers", "order_conflict"}
TERMINAL = {"ALREADY_REFUNDED", "LEGACY_RELEASED", "NO_COUPON"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def route(config, service, user_id):
    sharded = config["layout"] == "sharded"
    database = (user_id // 4) % 2
    return (
        config[service][database if sharded else 0],
        f"_{user_id % 4}" if sharded else "",
    )


def query(connection, sql, parameters):
    with connection.cursor(dictionary=True) as cursor:
        cursor.execute(sql, parameters)
        return cursor.fetchall()


def read_receipt(config, connect, user_id, order_id):
    settings, suffix = route(config, "order", user_id)
    with connect(**settings) as connection:
        connection.start_transaction(readonly=True, consistent_snapshot=True)
        rows = query(connection, f"""
            SELECT l.user_id, l.order_id, l.paid_at, l.refunded_at, l.refund_notify_at,
                   l.captured_amount, l.refunded_amount, l.state,
                   c.captured_amount AS channel_amount, c.refunded_at AS channel_refunded_at,
                   o.status AS order_status, o.pay_time, o.coupon_id, o.merchant_id
            FROM order_payment_ledger l
            JOIN local_channel_charge c ON c.user_id = l.user_id AND c.order_id = l.order_id
            JOIN seckill_order{suffix} o ON o.user_id = l.user_id AND o.order_id = l.order_id
            WHERE l.user_id = %s AND l.order_id = %s
            """, (user_id, order_id))
    require(len(rows) == 1, "authoritative payment or original order missing")
    receipt = rows[0]
    require(receipt["user_id"] == user_id and receipt["order_id"] == order_id, "original identity differs")
    require(receipt["state"] == "REFUNDED" and receipt["paid_at"] is not None
            and receipt["order_status"] == 1 and receipt["pay_time"] == receipt["paid_at"]
            and receipt["refunded_at"] is not None and receipt["channel_refunded_at"] == receipt["refunded_at"]
            and receipt["captured_amount"] == receipt["refunded_amount"] == receipt["channel_amount"],
            "original paid full refund unconfirmed")
    return receipt


def read_coupon(config, connect, receipt):
    user_id, order_id, coupon_id = (receipt[name] for name in ("user_id", "order_id", "coupon_id"))
    settings, suffix = route(config, "coupon", user_id)
    with connect(**settings) as connection:
        connection.start_transaction(readonly=True, consistent_snapshot=True)
        settlements = query(connection, f"""
            SELECT order_id, user_coupon_id, issuer_merchant_id, order_merchant_id, status, refund_id
            FROM coupon_settlement{suffix}
            WHERE user_id = %s AND order_id = %s
            ORDER BY id
            """, (user_id, order_id))
        wallets = query(connection, f"""
            SELECT id, merchant_id, order_id, status, expire_time, use_time, update_time
            FROM user_coupon{suffix}
            WHERE user_id = %s AND (id = %s OR order_id = %s)
            ORDER BY id
            """, (user_id, coupon_id, order_id))
    return classify(receipt, settlements, wallets), settlements, wallets


def classify(receipt, settlements, wallets):
    coupon_id, order_id, merchant = (receipt[name] for name in ("coupon_id", "order_id", "merchant_id"))
    active = [row for row in settlements if row["status"] != 2]
    if coupon_id is None:
        return "NO_COUPON" if not active and not wallets else "IDENTITY_MISMATCH"
    if len(wallets) != 1 or wallets[0]["id"] != coupon_id:
        return "IDENTITY_MISMATCH"
    wallet = wallets[0]
    issuer, binding, status = (wallet[name] for name in ("merchant_id", "order_id", "status"))
    if issuer is not None and issuer != merchant:
        return "IDENTITY_MISMATCH"
    released = (binding is None and status in (0, 2) and wallet["use_time"] is None
                or binding is not None and bool(binding.strip()) and binding != order_id and status in (1, 3))
    if not active and issuer is None:
        if released:
            return "LEGACY_RELEASED"
        cancelled_original = any(row["user_coupon_id"] == coupon_id for row in settlements)
        return "PENDING_LEGACY" if binding == order_id and status == 1 and not cancelled_original else "IDENTITY_MISMATCH"
    if len(active) != 1:
        return "IDENTITY_MISMATCH"
    row = active[0]
    if (row["order_id"], row["user_coupon_id"], row["issuer_merchant_id"], row["order_merchant_id"]) != (
            order_id, coupon_id, issuer, merchant):
        return "IDENTITY_MISMATCH"
    if row["status"] == 3 and row["refund_id"] == order_id and released:
        return "ALREADY_REFUNDED"
    if row["status"] in (0, 1) and row["refund_id"] is None and binding == order_id and status == {0: 3, 1: 1}[row["status"]]:
        return "PENDING"
    return "IDENTITY_MISMATCH"


def decoded_header(headers, name, format_string=None):
    values = [value for key, value in headers if key == name]
    require(len(values) == 1 and values[0] is not None, f"missing or duplicate {name}")
    if format_string:
        require(len(values[0]) == struct.calcsize(format_string), f"invalid size of {name}")
        return struct.unpack(format_string, values[0])[0]
    return values[0].decode("utf-8")


def coordinates(message):
    headers = message.headers() or []
    topic = decoded_header(headers, "kafka_dlt-original-topic")
    group = decoded_header(headers, "kafka_dlt-original-consumer-group")
    partition = decoded_header(headers, "kafka_dlt-original-partition", ">i")
    offset = decoded_header(headers, "kafka_dlt-original-offset", ">q")
    reason = decoded_header(headers, "kafka_dlt-exception-message")
    require(message.topic() == DLQ and topic == SOURCE and group == GROUP, "unexpected source topic or group")
    require(partition == message.partition() and offset >= 0 and reason in REASONS, "unexpected isolation metadata")
    return {"topic": topic, "group": group, "partition": partition, "offset": offset, "reason": reason,
            "timestamp_ms": decoded_header(headers, "kafka_dlt-original-timestamp", ">q"),
            "dlq_partition": message.partition(), "dlq_offset": message.offset()}


def corroborate(message, user_id, order_id):
    corroborate_bytes(message.key(), message.value(), user_id, order_id)


def corroborate_bytes(key_bytes, value, user_id, order_id):
    require(key_bytes == order_id.encode(), "original key differs from the ledger order")
    try:
        payload = json.loads(value or b"", object_pairs_hook=unique_fields)
    except (UnicodeError, json.JSONDecodeError):
        return
    if not isinstance(payload, dict):
        return
    if "userId" in payload:
        require(positive_user_id(payload["userId"]) == user_id, "original userId differs from the ledger")
    for key in ("orderId", "refundId"):
        actual = payload.get(key)
        missing = actual is None or isinstance(actual, str) and not actual.strip()
        require(missing or (type(actual) is str and actual == order_id), f"original {key} differs from the ledger")


def positive_user_id(value):
    if type(value) is str and re.fullmatch(r"[1-9][0-9]{0,18}", value):
        value = int(value)
    return value if type(value) is int and 0 < value < 2**63 else None


def unique_fields(pairs):
    fields = dict(pairs)
    require(len(fields) == len(pairs), "duplicate fields in source identity")
    return fields


def kafka_settings(config):
    settings = config["kafka"]
    require("bootstrap.servers" in settings and all(
        key in ("bootstrap.servers", "security.protocol") or key.startswith(("ssl.", "sasl.")) for key in settings
    ), "Kafka config only accepts connection properties")
    return settings


def read_dead_letter(kafka, settings, partition, offset):
    consumer = dlq_reader(kafka, settings)
    try:
        return exact_message(kafka, consumer, partition, offset)
    finally:
        consumer.close()


def exact_message(kafka, consumer, partition, offset):
    consumer.assign([kafka.TopicPartition(DLQ, partition, offset)])
    message = consumer.poll(10)
    require(message is not None and message.error() is None, "DLQ position unavailable")
    require(message.partition() == partition and message.offset() == offset, "requested DLQ position has no exact record")
    return message


def dlq_reader(kafka, settings):
    return kafka.Consumer({**settings, "group.id": "refund-coupon-ops-reader", "enable.auto.commit": False,
                           "enable.auto.offset.store": False, "allow.auto.create.topics": False,
                           "isolation.level": "read_committed", "auto.offset.reset": "error"})


def find_dead_letter(kafka, settings, args):
    require(args.from_dlq is None or args.from_dlq >= 0, "invalid DLQ scan start")
    require(1 <= args.limit <= 10_000, "scan limit outside 1..10000")
    consumer = dlq_reader(kafka, settings)
    try:
        partition = kafka.TopicPartition(DLQ, args.partition)
        low, high = consumer.get_watermark_offsets(partition, timeout=10)
        next_offset = low if args.from_dlq is None else args.from_dlq
        require(low <= next_offset <= high, "start offset outside retained DLQ")
        consumer.assign([kafka.TopicPartition(DLQ, args.partition, next_offset)])
        deadline = time.monotonic() + 10
        for _ in range(args.limit):
            if next_offset >= high or time.monotonic() >= deadline:
                break
            message = consumer.poll(max(0, deadline - time.monotonic()))
            if message is None:
                break
            require(message.error() is None, "DLQ scan interrupted")
            next_offset = min(high, message.offset() + 1)
            if message.offset() < high and coordinates(message)["offset"] == args.offset:
                describe(message)
        emit("DLQ_SCAN", next_dlq_offset=next_offset, retained_from=low, snapshot_end=high)
    finally:
        consumer.close()


def publish(kafka, settings, receipt, source):
    order_id = receipt["order_id"]
    user_id = receipt["user_id"]
    payload = json.dumps({"userId": user_id, "orderId": order_id, "refundId": order_id}, separators=(",", ":")).encode()
    producer = kafka.Producer({**settings, "acks": "all", "enable.idempotence": True, "partitioner": "murmur2_random",
                               "delivery.timeout.ms": 10000, "allow.auto.create.topics": False})
    acknowledgements = []
    audit_source = "ledger" if source is None else f"{SOURCE}/{source['partition']}/{source['offset']}"
    producer.produce(SOURCE, payload, order_id.encode(), partition=-1 if source is None else source["partition"],
                     headers=[("__TypeId__", REFUND_TYPE), ("mall-refund-replay-source", audit_source.encode())],
                     on_delivery=lambda error, message: acknowledgements.append((error, message)))
    producer.flush(12)
    require(acknowledgements and acknowledgements[0][0] is None, "broker acknowledgement unconfirmed")
    message = acknowledgements[0][1]
    require(message.topic() == SOURCE and message.offset() >= 0
            and (source is None or message.partition() == source["partition"]), "unexpected broker acknowledgement")
    return {"topic": SOURCE, "partition": message.partition(), "offset": message.offset()}


def archive(path, message, source):
    evidence = {"source": source}
    for field in ("key", "value"):
        data = getattr(message, field)()
        evidence[field + "_base64"] = None if data is None else base64.b64encode(data).decode("ascii")
    with open(path, "x", encoding="utf-8", opener=lambda name, flags: os.open(name, flags, 0o600)) as stream:
        json.dump(evidence, stream)
        stream.write("\n")


def emit(stage, **fields):
    print(json.dumps({"stage": stage, "timestamp_ms": time.time_ns() // 1_000_000, **fields}, default=str), flush=True)


def describe(message):
    source = coordinates(message)
    value = message.value()
    emit("DLQ_RECORD", source=source, value_sha256=None if value is None else hashlib.sha256(value).hexdigest())
    return source


def dlq_metadata(consumer):
    metadata = consumer.list_topics(DLQ, timeout=10)
    topic = metadata.topics.get(DLQ)
    require(metadata.cluster_id and topic is not None and topic.error is None and topic.partitions,
            "DLQ cluster or partition metadata unavailable")
    return metadata.cluster_id, sorted(topic.partitions)


def source_identity(source):
    return tuple(source[name] for name in ("group", "topic", "partition", "offset"))


def evidence_digest(source, key, value):
    parts = [source["reason"], source["timestamp_ms"]]
    parts.extend(None if data is None else hashlib.sha256(data).hexdigest() for data in (key, value))
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest()


def scan_dlq_page(kafka, consumer, database, partition, limit):
    location = kafka.TopicPartition(DLQ, partition)
    with database:
        database.execute("BEGIN IMMEDIATE")
        observed = registry.now_ms()
        offset = registry.cursor(database, partition)
        low, high = consumer.get_watermark_offsets(location, timeout=10)
        require(0 <= low <= high, "invalid DLQ watermarks")
        if low > offset:
            registry.add_gap(database, partition, offset, low, "retention_crossed_checkpoint", observed)
            offset = low
        if high < offset:
            registry.add_gap(database, partition, high, offset, "checkpoint_ahead_of_broker", observed)
        examined = 0
        if offset < high:
            consumer.assign([kafka.TopicPartition(DLQ, partition, offset)])
            deadline = time.monotonic() + 10
            while offset < high and examined < limit and time.monotonic() < deadline:
                message = consumer.poll(max(0, deadline - time.monotonic()))
                if message is None:
                    break
                if message.error() is not None:
                    low, high = consumer.get_watermark_offsets(location, timeout=10)
                    require(offset < low <= high, "DLQ poll failed before checkpoint advancement")
                    registry.add_gap(database, partition, offset, low, "retention_crossed_checkpoint", observed)
                    offset = low
                    break
                require(message.topic() == DLQ and message.partition() == partition and message.offset() >= offset,
                        "unexpected DLQ page record")
                physical = min(message.offset(), high)
                if physical > offset:
                    registry.add_gap(database, partition, offset, physical, "unreadable_dlq_offsets", observed)
                offset = physical
                if offset == high:
                    break
                try:
                    source = coordinates(message)
                    timestamp = message.timestamp()[1]
                    registry.register(database, source_identity(source), offset, timestamp if timestamp >= 0 else observed,
                                      source["reason"], evidence_digest(source, message.key(), message.value()), observed)
                except ValueError:
                    registry.add_gap(database, partition, offset, offset + 1, "invalid_dlq_metadata", observed)
                examined += 1
                offset += 1
        registry.observe(database, partition, offset, high, observed)
    emit("DLQ_PAGE", partition=partition, next_offset=offset, snapshot_end=high, examined=examined)


def bounded_page(args):
    require(1 <= args.limit <= 10_000, "page limit outside 1..10000")


def registry_status(database, max_age, max_stale):
    require(max_age >= 0 and max_stale > 0, "invalid alert thresholds")
    with database:
        database.execute("BEGIN")
        status = registry.summary(database)
    if status["open_gap_count"]:
        health = "EVIDENCE_GAP"
    elif status["oldest_observation_age_seconds"] is None or status["oldest_observation_age_seconds"] > max_stale:
        health = "SCAN_STALE"
    elif (status["scan_remaining_offsets"] or status["unobserved_partitions"] or status["unexpected_partitions"]
          or any(row["next_offset"] > row["snapshot_end"] for row in status["partitions"])):
        health = "SCAN_INCOMPLETE"
    elif status["open_count"]:
        health = "OPEN"
    else:
        health = "CLEAR"
    overdue = status["oldest_open_age_seconds"] is not None and status["oldest_open_age_seconds"] >= max_age
    alert = health in {"EVIDENCE_GAP", "SCAN_STALE", "SCAN_INCOMPLETE"} or overdue
    emit("REGISTRY_STATUS", health=health, alert=alert, **status)
    return alert


def discover(args, config, kafka):
    bounded_page(args)
    consumer = dlq_reader(kafka, kafka_settings(config))
    try:
        cluster_id, partitions = dlq_metadata(consumer)
        with registry.open_registry(args.registry, initialize=True) as database:
            registry.bind_cluster(database, cluster_id, len(partitions))
            for partition in partitions:
                scan_dlq_page(kafka, consumer, database, partition, args.limit)
            registry_status(database, 86_400, 900)
    finally:
        consumer.close()


def audit_identity(args):
    require(0 < len(args.operator.strip()) <= 128 and 0 < len(args.audit_ref.strip()) <= 512, "operator and audit reference required")


def close_registered_case(args, config, kafka, connect):
    audit_identity(args)
    validate_business_identity(args)
    require(args.partition >= 0 and args.offset >= 0, "invalid original source position")
    identity = (GROUP, SOURCE, args.partition, args.offset)
    consumer = dlq_reader(kafka, kafka_settings(config))
    try:
        cluster_id, _ = dlq_metadata(consumer)
        with registry.open_registry(args.registry) as database:
            registry.verify_cluster(database, cluster_id)
            case = registry.get_case(database, identity)
            require(case is not None, "source not registered by discovery")
            if args.archive:
                evidence = json.loads(args.archive.read_text(encoding="utf-8"))
                source = evidence["source"]
                key, value = (None if evidence[field] is None else base64.b64decode(evidence[field], validate=True)
                              for field in ("key_base64", "value_base64"))
            else:
                message = exact_message(kafka, consumer, args.partition, case["last_dlq_offset"])
                source, key, value = coordinates(message), message.key(), message.value()
            require(identity == source_identity(source) and case["digest"] == evidence_digest(source, key, value),
                    "closure evidence differs from the registered source")
            receipt = read_receipt(config, connect, args.user_id, args.order_id)
            corroborate_bytes(key, value, args.user_id, args.order_id)
            outcome, _, _ = read_coupon(config, connect, receipt)
            require(outcome in TERMINAL, "closure requires verified terminal settlement and wallet state")
            changed = registry.close_case(database, case["id"], outcome, args.operator, args.audit_ref)
            emit("CASE_CLOSED" if changed else "CASE_ALREADY_CLOSED", case_id=case["id"], source=source, outcome=outcome)
    finally:
        consumer.close()


def local_registry_command(args):
    with registry.open_registry(args.registry, readonly=args.command != "acknowledge-gap") as database:
        if args.command == "status":
            return 3 if registry_status(database, args.max_open_age_seconds, args.max_stale_seconds) and args.alert else 0
        if args.command == "acknowledge-gap":
            audit_identity(args)
            require(registry.acknowledge_gap(database, args.gap_id, args.operator, args.audit_ref), "open evidence gap not found")
            emit("GAP_ACKNOWLEDGED", gap_id=args.gap_id)
        else:
            bounded_page(args)
            require(args.after >= 0, "invalid page cursor")
            items, next_after = registry.page(database, args.command, args.state, args.after, args.limit)
            emit("REGISTRY_PAGE", kind=args.command, items=items, next_after=next_after)
    return 0


def validate_business_identity(args):
    require(0 < args.user_id < 2**63 and re.fullmatch(r"[!-~]{1,64}", args.order_id), "invalid original business identity")


def parser():
    root = argparse.ArgumentParser()
    root.add_argument("connection", type=Path)
    subcommands = root.add_subparsers(dest="command", required=True)
    inspect = subcommands.add_parser("inspect")
    dead_letter = subcommands.add_parser("dlq")
    find = subcommands.add_parser("find")
    for command in (inspect, dead_letter, find):
        command.add_argument("partition", type=int)
        command.add_argument("offset", type=int)
    find.add_argument("--from-dlq", type=int)
    find.add_argument("--limit", type=int, default=500)
    inspect.add_argument("--archive", type=Path)
    for command in (dead_letter, subcommands.add_parser("ledger")):
        command.add_argument("user_id", type=int)
        command.add_argument("order_id")
        command.add_argument("--execute", metavar="REFUND_ID")
    scan = subcommands.add_parser("discover")
    scan.add_argument("--limit", type=int, default=500)
    status = subcommands.add_parser("status")
    status.add_argument("--alert", action="store_true")
    status.add_argument("--max-open-age-seconds", type=int, default=86_400)
    status.add_argument("--max-stale-seconds", type=int, default=900)
    lists = [subcommands.add_parser(name) for name in ("cases", "gaps")]
    for listing in lists:
        listing.add_argument("--state", choices=("open", "closed", "all"), default="open")
        listing.add_argument("--after", type=int, default=0)
        listing.add_argument("--limit", type=int, default=100)
    close = subcommands.add_parser("close")
    close.add_argument("partition", type=int)
    close.add_argument("offset", type=int)
    close.add_argument("user_id", type=int)
    close.add_argument("order_id")
    close.add_argument("--archive", type=Path)
    acknowledge = subcommands.add_parser("acknowledge-gap")
    acknowledge.add_argument("gap_id", type=int)
    for command in (scan, status, *lists, close, acknowledge):
        command.add_argument("--registry", required=True, type=Path)
    for command in (close, acknowledge):
        command.add_argument("--operator", required=True)
        command.add_argument("--audit-ref", required=True)
    return root


def run(args, kafka, connect):
    if args.command in ("status", "cases", "gaps", "acknowledge-gap"):
        return local_registry_command(args)
    config = json.loads(args.connection.read_text(encoding="utf-8"))
    require(config.get("layout") in ("ordinary", "sharded"), "invalid layout")
    if args.command == "discover":
        return discover(args, config, kafka)
    if args.command == "close":
        return close_registered_case(args, config, kafka, connect)
    source, message = None, None
    if args.command in ("inspect", "dlq", "find"):
        require(args.partition >= 0 and args.offset >= 0, "partition and offset must be nonnegative")
        if args.command == "find":
            return find_dead_letter(kafka, kafka_settings(config), args)
        message = read_dead_letter(kafka, kafka_settings(config), args.partition, args.offset)
        source = describe(message)
    if args.command == "inspect":
        if args.archive:
            archive(args.archive, message, source)
        return
    validate_business_identity(args)
    try:
        receipt = read_receipt(config, connect, args.user_id, args.order_id)
        if message is not None:
            corroborate(message, args.user_id, args.order_id)
    except ValueError as failure:
        emit("PREVIEW", source=source, user_id=args.user_id, order_id=args.order_id, outcome="IDENTITY_MISMATCH")
        raise failure
    outcome, settlements, wallets = read_coupon(config, connect, receipt)
    emit("PREVIEW", source=source, order=receipt, refund_id=receipt["order_id"], outcome=outcome,
         settlements=settlements, wallets=wallets)
    require(outcome != "IDENTITY_MISMATCH", "settlement or wallet identity differs")
    if args.execute is None:
        return
    require(args.execute == receipt["order_id"], "confirmation differs from the authoritative refund ID")
    if outcome in ("PENDING", "PENDING_LEGACY"):
        emit("REPLAY_ATTEMPT", source=source, user_id=receipt["user_id"], refund_id=args.execute)
        target = publish(kafka, kafka_settings(config), receipt, source)
        emit("BROKER_ACK", source=source, user_id=receipt["user_id"], refund_id=args.execute, target=target)
    else:
        emit("ALREADY_TERMINAL", source=source, user_id=receipt["user_id"], refund_id=args.execute, outcome=outcome)


if __name__ == "__main__":
    arguments = parser().parse_args()
    try:
        if arguments.command in ("status", "cases", "gaps", "acknowledge-gap"):
            raise SystemExit(local_registry_command(arguments))
        import confluent_kafka

        mysql_connect = None
        if arguments.command in ("dlq", "ledger", "close"):
            from mysql.connector import connect as mysql_connect
        raise SystemExit(run(arguments, confluent_kafka, mysql_connect))
    except ValueError as failure:
        emit("REJECTED", reason=str(failure))
        raise SystemExit(2) from None
