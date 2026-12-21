from pathlib import Path

SQL = Path(__file__).resolve().parent
ORDER_RES = SQL.parent / "mall-order-service/src/main/resources"


def require(value, error):
    if not value:
        raise RuntimeError(error)


def verify():
    flyway = (ORDER_RES / "db/migration/V10__kafka_durable_record.sql").read_text(encoding="utf-8").strip()
    manual = (SQL / "migration-v11-kafka-durable.sql").read_text(encoding="utf-8").strip()
    existing_shards = (SQL / "migration-v11-kafka-durable-sharded.sql").read_text(encoding="utf-8").strip()
    fresh = (SQL / "init.sql").read_text(encoding="utf-8")
    sharding = (SQL / "sharding-init.sql").read_text(encoding="utf-8")
    yaml = (ORDER_RES / "sharding.yaml").read_text(encoding="utf-8")

    expected_physical = (
        flyway.replace(
            "CREATE TABLE IF NOT EXISTS seckill_kafka_durable_record",
            "CREATE TABLE IF NOT EXISTS mall_order.seckill_kafka_durable_record",
            1,
        ).replace(
            "CREATE TABLE IF NOT EXISTS seckill_kafka_durable_quarantine",
            "CREATE TABLE IF NOT EXISTS mall_order.seckill_kafka_durable_quarantine",
            1,
        )
    )
    require(manual == expected_physical, "Manual v11 migration differs from Flyway V10")
    require(existing_shards == expected_physical.replace("mall_order.", "mall_order_0."),
            "Existing sharded v11 must create only the two authoritative tables on ds0")
    require(expected_physical in fresh, "Fresh init.sql differs from manual v11 migration")
    require(
        "CREATE TABLE IF NOT EXISTS mall_order_0.seckill_kafka_durable_record LIKE mall_order.seckill_kafka_durable_record;"
        in sharding,
        "sharding-init.sql missing seckill_kafka_durable_record",
    )
    require(
        "CREATE TABLE IF NOT EXISTS mall_order_0.seckill_kafka_durable_quarantine LIKE mall_order.seckill_kafka_durable_quarantine;"
        in sharding,
        "sharding-init.sql missing seckill_kafka_durable_quarantine",
    )
    require("- ds0.seckill_kafka_durable_record" in yaml, "sharding.yaml missing ds0.seckill_kafka_durable_record")
    require("- ds0.seckill_kafka_durable_quarantine" in yaml, "sharding.yaml missing ds0.seckill_kafka_durable_quarantine")
    for token in (
        "PRIMARY KEY (order_id)",
        "UNIQUE KEY uk_kd_request (activity_id, user_id, request_key)",
        "UNIQUE KEY uk_kd_slot_version (activity_id, admission_epoch, allocation_slot, allocation_version)",
        "UNIQUE KEY uk_kd_active_buyer (activity_id, active_user)",
        "UNIQUE KEY uk_kd_active_slot (activity_id, active_slot)",
        "KEY idx_kd_activity_seq (activity_id, allocation_seq)",
        "UNIQUE KEY uk_kd_quarantine_coord (kafka_partition, kafka_offset)",
        "KEY idx_kd_quarantine_request (activity_id, user_id, request_key)",
        "_ascii'CREATED'",
        "_ascii'RELEASED'",
        "_ascii'QUARANTINED'",
    ):
        require(token in flyway, f"Missing required DDL token: {token}")
    print("Kafka durable v11/V10 schemas agree for fresh, sharded, manual and Flyway layouts.")


if __name__ == "__main__":
    verify()
