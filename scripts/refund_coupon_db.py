import re


def shard_for(config, user_id):
    return ((user_id // 4) % 2, user_id % 4) if config["layout"] == "sharded" else (0, 0)


def table_suffix(config, table):
    return f"_{table}" if config["layout"] == "sharded" else ""


def route(config, service, user_id):
    database, table = shard_for(config, user_id)
    return config[service][database], table_suffix(config, table)


def execute(connection, sql, parameters):
    with connection.cursor() as cursor:
        cursor.execute(sql, parameters)
        return cursor.rowcount


def query(connection, sql, parameters):
    with connection.cursor(dictionary=True) as cursor:
        cursor.execute(sql, parameters)
        return cursor.fetchall()


def positive_id(value):
    if type(value) is str and re.fullmatch(r"[1-9][0-9]{0,18}", value):
        value = int(value)
    return value if type(value) is int and 0 < value < 2**63 else None


def valid_order_id(order_id):
    return isinstance(order_id, str) and re.fullmatch(r"[!-~]{1,64}", order_id) is not None


def confirmed_paid_refund(order, payment):
    return (payment["state"] == "REFUNDED" and payment["paid_at"] is not None
            and order["pay_time"] == payment["paid_at"] and payment["refunded_at"] is not None
            and payment["channel_refunded_at"] == payment["refunded_at"]
            and payment["captured_amount"] is not None
            and payment["captured_amount"] == payment["refunded_amount"] == payment["channel_amount"])


def released_from_order(wallet, order_id):
    binding, status = wallet["order_id"], wallet["status"]
    if binding is None:
        return status in (0, 2) and wallet["use_time"] is None
    return bool(binding.strip()) and binding != order_id and status in (1, 3)
