import hashlib
import json
from contextlib import ExitStack, contextmanager

if __package__:
    from .refund_coupon_db import confirmed_paid_refund, execute, positive_id, query, released_from_order, shard_for, table_suffix, valid_order_id
else:
    from refund_coupon_db import confirmed_paid_refund, execute, positive_id, query, released_from_order, shard_for, table_suffix, valid_order_id


V1_PAGE_SIZE = 500


class CandidateConflict(Exception):
    pass


def check(condition, reason):
    if not condition:
        raise CandidateConflict(reason)


class ShardConnections:
    def __init__(self, config, connect, resources):
        self.config = config
        self.connect = connect
        self.resources = resources
        self.connections = {}

    def get(self, service, database):
        key = service, database
        if key not in self.connections:
            connection = self.connect(**self.config[service][database])
            self.resources.callback(connection.close)
            self.connections[key] = connection
        return self.connections[key]


@contextmanager
def transaction(connection, write=False):
    connection.start_transaction(readonly=not write, consistent_snapshot=not write)
    try:
        yield connection
    finally:
        if connection.in_transaction:
            connection.rollback()


def pages(connection, select, column):
    after = None
    while True:
        predicate = "" if after is None else f" AND {column} > %s"
        parameters = (V1_PAGE_SIZE,) if after is None else (after, V1_PAGE_SIZE)
        with transaction(connection):
            rows = query(connection, f"{select}{predicate} ORDER BY {column} LIMIT %s", parameters)
        if rows:
            yield rows
        if len(rows) < V1_PAGE_SIZE:
            return
        after = rows[-1][column.rsplit(".", 1)[-1]]


def bound_wallet_pages(connection, suffix):
    return pages(connection, f"""
        SELECT w.id, w.user_id, w.order_id, w.id AS coupon_id
        FROM user_coupon{suffix} w
        WHERE w.order_id IS NOT NULL AND {missing_wallet_settlement(suffix)}
        """, "w.id")


def missing_wallet_settlement(suffix):
    return f"""NOT EXISTS (
            SELECT 1 FROM coupon_settlement{suffix} s
            WHERE s.user_id = w.user_id AND s.order_id = w.order_id
              AND CAST(s.order_id AS BINARY) = CAST(w.order_id AS BINARY)
              AND s.user_coupon_id = w.id AND s.status != 2
          )"""


def uncovered_order_pages(orders, coupons, suffix):
    for page in pages(orders, f"""
        SELECT user_id, order_id, coupon_id
        FROM seckill_order{suffix}
        WHERE status = 1 AND coupon_id IS NOT NULL
        """, "order_id"):
        settlements = ", ".join(["(%s, %s, %s)"] * len(page))
        wallets = ", ".join(["(%s, %s)"] * len(page))
        settlement_keys = tuple(value for row in page for value in identity(row))
        wallet_keys = tuple(value for row in page for value in identity(row)[:2])
        with transaction(coupons):
            settlement_rows = query(coupons, f"""
                SELECT user_id, order_id, user_coupon_id AS coupon_id
                FROM coupon_settlement{suffix}
                WHERE status != 2 AND (user_id, order_id, user_coupon_id) IN ({settlements})
                """, settlement_keys)
            wallet_rows = query(coupons, f"""
                SELECT w.user_id, w.order_id
                FROM user_coupon{suffix} w
                WHERE (w.user_id, w.order_id) IN ({wallets}) AND {missing_wallet_settlement(suffix)}
                """, wallet_keys)
        settled = {identity(row) for row in settlement_rows}
        scanned_wallet_orders = {(row["user_id"], row["order_id"]) for row in wallet_rows}
        yield [row for row in page if identity(row) not in settled and identity(row)[:2] not in scanned_wallet_orders]


def identity(row):
    return row["user_id"], row["order_id"], row["coupon_id"]


def check_refund(orders, order, lock):
    user_id, order_id, _ = identity(order)
    payments = query(orders, f"""
        SELECT l.state, l.paid_at, l.refunded_at, l.captured_amount, l.refunded_amount,
               c.captured_amount AS channel_amount, c.refunded_at AS channel_refunded_at
        FROM order_payment_ledger l
        JOIN local_channel_charge c ON c.user_id = l.user_id AND c.order_id = l.order_id
          AND CAST(c.order_id AS BINARY) = CAST(l.order_id AS BINARY)
        WHERE l.user_id = %s AND l.order_id = %s
          AND CAST(l.order_id AS BINARY) = CAST(%s AS BINARY) {lock}
        """, (user_id, order_id, order_id))
    check(len(payments) == 1 and confirmed_paid_refund(order, payments[0]), "original paid full refund unconfirmed")
    return payments[0]["refunded_at"]


def backfill(connections, database, table, candidate, released, write):
    user_id, order_id, coupon_id = identity(candidate)
    check(positive_id(user_id) and positive_id(coupon_id) and valid_order_id(order_id),
          "invalid original order or coupon identity")
    check((database, table) == shard_for(connections.config, user_id),
          "candidate is outside its owning shard")
    suffix = table_suffix(connections.config, table)
    lock = "FOR UPDATE" if write else ""
    with (transaction(connections.get("order", database), write) as orders,
          transaction(connections.get("coupon", database), write) as coupons):
        order_rows = query(orders, f"""
            SELECT user_id, order_id, status, coupon_id, merchant_id, total_amount, discount_amount, pay_amount, pay_time
            FROM seckill_order{suffix} WHERE user_id = %s AND order_id = %s {lock}
            """, (user_id, order_id))
        check(len(order_rows) == 1, "owning order missing")
        order = order_rows[0]
        check((order["user_id"], order["order_id"], order["status"]) == (user_id, order_id, 1)
              and (order["coupon_id"] == coupon_id or (not released and order["coupon_id"] is None)),
              "paid order or original coupon identity differs")
        settlements = query(coupons, f"""
            SELECT user_coupon_id, status FROM coupon_settlement{suffix}
            WHERE order_id = %s AND (user_id = %s OR user_coupon_id = %s) {lock}
            """, (order_id, user_id, coupon_id))
        check(not any(row["user_coupon_id"] == coupon_id or row["status"] != 2 for row in settlements),
              "existing settlement conflicts with original order or wallet")
        wallets = query(coupons, f"""
            SELECT id, order_id, merchant_id, status, template_id, use_time
            FROM user_coupon{suffix} WHERE user_id = %s AND (id = %s OR order_id = %s) {lock}
            """, (user_id, coupon_id, order_id))
        refunded_at = None
        if released:
            refunded_at = check_refund(orders, order, lock)
            check(len(wallets) == 1 and wallets[0]["id"] == coupon_id and wallets[0]["merchant_id"] is None
                  and released_from_order(wallets[0], order_id), "original wallet is not a released platform coupon")
        else:
            check(len(wallets) == 1, "original order must have exactly one bound wallet")
            wallet = wallets[0]
            check((wallet["id"], wallet["order_id"], wallet["merchant_id"], wallet["status"]) == (coupon_id, order_id, None, 1),
                  "original wallet is not a used platform coupon")
        return write_settlement(orders, coupons, suffix, order, wallets[0], refunded_at, lock)


def write_settlement(orders, coupons, suffix, order, wallet, refunded_at, lock):
    user_id, order_id = order["user_id"], order["order_id"]
    coupon_id = wallet["id"]
    amounts = tuple(order[name] for name in ("total_amount", "discount_amount", "pay_amount"))
    used_at = order["pay_time"] if refunded_at is not None else wallet["use_time"] or order["pay_time"]
    paid_at = order["pay_time"] or used_at
    check(all(amount is not None for amount in amounts) and paid_at is not None, "paid amounts or timestamps missing")
    encoded_identity = json.dumps([user_id, order_id, coupon_id], separators=(",", ":")).encode()
    settlement_id = (int.from_bytes(hashlib.sha256(encoded_identity).digest()[:8], "big") & (2**63 - 1)) or 1
    check(not query(coupons, f"SELECT id FROM coupon_settlement{suffix} WHERE id = %s {lock}", (settlement_id,)),
          "deterministic settlement ID collision")
    if not lock:
        return settlement_id

    status, refund_id = (3, order_id) if refunded_at is not None else (1, None)
    inserted = execute(coupons, f"""
        INSERT INTO coupon_settlement{suffix}
            (id, user_id, order_id, user_coupon_id, template_id, issuer_merchant_id, order_merchant_id, status,
             refund_id, order_amount, discount_amount, pay_amount, lock_time, settle_time, create_time, update_time)
        VALUES (%s, %s, %s, %s, %s, NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (settlement_id, user_id, order_id, coupon_id, wallet["template_id"], order["merchant_id"], status, refund_id,
              *amounts, used_at, paid_at, used_at, refunded_at or paid_at))
    check(inserted == 1, "settlement insert did not write exactly one row")
    if order["coupon_id"] is None:
        updated = execute(orders, f"""
            UPDATE seckill_order{suffix} SET coupon_id = %s
            WHERE user_id = %s AND order_id = %s AND status = 1 AND coupon_id IS NULL
              AND CAST(order_id AS BINARY) = CAST(%s AS BINARY)
            """, (coupon_id, user_id, order_id, order_id))
        check(updated == 1, "owning order changed before backfill")
    orders.commit()
    coupons.commit()
    return settlement_id


def candidates(connections):
    sharded = connections.config["layout"] == "sharded"
    for database in range(2 if sharded else 1):
        coupons = connections.get("coupon", database)
        orders = connections.get("order", database)
        for table in range(4 if sharded else 1):
            suffix = table_suffix(connections.config, table)
            for page in bound_wallet_pages(coupons, suffix):
                for row in page:
                    yield database, table, row, False
            for page in uncovered_order_pages(orders, coupons, suffix):
                for row in page:
                    yield database, table, row, True


def converge(args, config, connect, emit):
    backfillable_count = backfilled_count = conflict_count = 0
    with ExitStack() as resources:
        connections = ShardConnections(config, connect, resources)
        for database, table, candidate, released in candidates(connections):
            fields = {key: candidate[key] for key in ("user_id", "order_id", "coupon_id")}
            try:
                settlement_id = backfill(connections, database, table, candidate, released, args.execute)
            except CandidateConflict as failure:
                conflict_count += 1
                emit("V1_CANDIDATE", outcome="CONFLICT", reason=str(failure), **fields)
                continue
            backfillable_count += 1
            reason = "already-refunded V1 order" if released else "bound V1 wallet"
            emit("V1_CANDIDATE", outcome="BACKFILLABLE", reason=reason, settlement_id=settlement_id, **fields)
            if args.execute:
                backfilled_count += 1
                emit("V1_BACKFILLED", settlement_id=settlement_id, operator=args.operator, audit_ref=args.audit_ref, **fields)
    ready = conflict_count == 0 and backfillable_count == backfilled_count
    emit("V1_CONVERGENCE_SUMMARY", backfillable_count=backfillable_count, backfilled_count=backfilled_count,
         conflict_count=conflict_count, ready_for_v2_cutover=ready)
    if ready:
        return 0
    return 3 if args.execute or args.check_clean else 1
