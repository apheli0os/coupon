import argparse
import re
import subprocess
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MIGRATION = (ROOT / "sql/migration-v7.sql").read_text(encoding="utf-8")
FRESH = (ROOT / "sql/init.sql").read_text(encoding="utf-8")
NEW_TABLES = {
    "coupon_merchant_account", "seckill_release_receipt", "local_channel_charge", "order_payment_ledger",
    "coupon_experiment", "coupon_experiment_slot", "coupon_experiment_member", "sku_inventory",
    "sku_activity_allocation", "seckill_admission_inventory", "seckill_admission_receipt",
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def static_contract():
    definitions = dict(re.findall(
        r"CREATE TABLE IF NOT EXISTS mall_\w+\.(\w+)\s*(\([\s\S]*?\) ENGINE=InnoDB)", FRESH
    ))
    migration_tables = re.findall(
        r"CALL mall_v7_create_table\([^,]+, '(\w+)', '(\([\s\S]*?\) ENGINE=InnoDB)", MIGRATION
    )
    require({name for name, _ in migration_tables} == NEW_TABLES, "New table coverage mismatch")
    for name, ddl in migration_tables:
        require(" ".join(ddl.split()) == " ".join(definitions[name].split()), "DDL mismatch: " + name)
    require("legacy_quota BOOLEAN NOT NULL DEFAULT TRUE" in definitions["sku_activity_allocation"],
            "Pre-upgrade writers must retain unknown quota provenance")
    require("'sku_activity_allocation','legacy_quota','BOOLEAN NOT NULL DEFAULT TRUE'" in MIGRATION,
            "Existing V5 allocations must receive the provenance column")
    require("cutover_pending BOOLEAN NOT NULL DEFAULT FALSE" in definitions["seckill_admission_inventory"]
            and "'seckill_admission_inventory','cutover_pending','BOOLEAN NOT NULL DEFAULT FALSE'" in MIGRATION,
            "Existing admission inventory must retain its original cutover state")
    migration_dir = ROOT / "mall-seckill-service/src/main/resources/db/migration"
    procedure = (migration_dir / "V8__stage_seckill_admission_v1.sql").read_text(encoding="utf-8").strip()
    require(FRESH.count("USE mall_seckill;\n" + procedure) == 1,
            "Fresh installation must install the V8 admission procedure in mall_seckill")
    print("Fresh installation matches 11 migrated tables and the V8 admission procedure.")


def legacy(service, versions):
    folder = ROOT / ("mall-" + service + "-service/src/main/resources/db/migration")
    return "\n".join(next(folder.glob(f"V{version}__*.sql")).read_text(encoding="utf-8") for version in versions)


class TemporaryLayout:
    def __init__(self, container, layout):
        self.container = container
        self.layout = layout
        self.prefix = "v7_" + uuid.uuid4().hex[:16] + "_"
        self.created = []
        self.shards = list(range(8)) if layout == "sharded" else [0]

    def names(self, shard):
        suffix = "" if self.layout == "single" else "_" + str(shard // 4)
        table_suffix = "" if self.layout == "single" else "_" + str(shard % 4)
        return "mall_coupon" + suffix, "mall_order" + suffix, table_suffix

    def sql(self, command, error=None):
        isolated = re.sub(r"\bmall_(?:coupon|order|seckill)(?![a-z]|_layout)", lambda m: self.prefix + m[0], command)
        completed = subprocess.run(
            ["docker", "exec", "-i", self.container, "sh", "-c",
             'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -u root --batch --skip-column-names --default-character-set=utf8mb4'],
            input=isolated.encode(), capture_output=True, timeout=120,
        )
        message = completed.stderr.decode(errors="replace")
        if error:
            require(completed.returncode != 0 and error in message, "Expected " + error + ", got " + message)
        else:
            require(completed.returncode == 0, message)
        return completed.stdout.decode().strip()

    def setup(self):
        databases = {"mall_seckill"}
        for shard in self.shards:
            coupon, order, _ = self.names(shard)
            databases.update([coupon, order])
        for db in sorted(databases):
            self.sql("CREATE DATABASE " + db + " CHARACTER SET utf8mb4;")
            self.created.append(db)
        self.sql("USE mall_seckill;\n" + legacy("seckill", [1, 2]))
        if self.layout == "single":
            self.sql("USE mall_seckill;\n" + legacy("seckill", [3, 4, 5]))
            self.sql("UPDATE mall_seckill.sku_inventory SET verified=TRUE,available=5,total_stock=105;")
            self.sql("INSERT INTO mall_seckill.seckill_admission_inventory(activity_id,remaining,revision,frozen) "
                     "VALUES (2001,71,4,TRUE);")
        for shard in self.shards:
            coupon, order, suffix = self.names(shard)
            if shard % 4 == 0:
                self.sql("USE " + coupon + ";\n" + legacy("coupon", [1, 2, 3]))
                self.sql("USE " + order + ";\n" + legacy("order", [1, 2]))
            if suffix:
                for db, table in [(coupon, "user_coupon"), (coupon, "coupon_settlement"), (order, "seckill_order")]:
                    self.sql(f"CREATE TABLE {db}.{table}{suffix} LIKE {db}.{table};")
            self.sql(f"INSERT INTO {order}.seckill_order{suffix} "
                     "(order_id,user_id,activity_id,seckill_price,total_amount,create_time,pay_time) "
                     f"VALUES ('old-{shard}',{shard + 8},2001,10,10,NOW(),'2026-01-01 01:02:03');")

    def activity(self, activity_id, quantity):
        self.sql("INSERT INTO mall_seckill.seckill_activity "
                 "(id,name,product_code,product_name,seckill_price,original_price,total_stock,start_time,end_time,create_time,update_time) "
                 f"SELECT {activity_id},name,product_code,product_name,seckill_price,original_price,{quantity},"
                 "start_time,end_time,create_time,update_time FROM mall_seckill.seckill_activity WHERE id=2001;")

    def run(self):
        coupon, _, _ = self.names(0)
        _, last_db, last_suffix = self.names(self.shards[-1])
        old = f"{last_db}.seckill_order{last_suffix}"
        migrate = f"SET @mall_order_layout='{self.layout}';\n" + MIGRATION
        self.sql("SET @mall_order_layout=NULL;\n" + MIGRATION, error="Set @mall_order_layout")
        self.sql(f"ALTER TABLE {old} ADD INDEX idx_pending_events (order_id);")
        self.sql(migrate, error="Unexpected index definition")
        require(self.sql(f"SELECT COUNT(merchant_id),COUNT(*) FROM {old};") == "0\t1", "DDL did not persist across failure")
        self.sql(f"ALTER TABLE {old} DROP INDEX idx_pending_events;")
        if self.layout == "single":
            self.activity(2002, 2)
            self.sql(migrate, error="Existing SKU has unaccounted historical activities")
            require(self.sql("SELECT legacy_quota FROM mall_seckill.sku_activity_allocation WHERE activity_id=2001") == "1",
                    "A verified SKU does not establish the provenance of an old V5 allocation")
            require(self.sql("SELECT remaining,revision,frozen,cutover_pending FROM mall_seckill.seckill_admission_inventory "
                             "WHERE activity_id=2001") == "71\t4\t1\t0",
                    "Adding the cutover flag changed existing admission inventory")
        else:
            self.sql(migrate)
            self.activity(2002, 2)
        self.sql("INSERT INTO mall_seckill.sku_activity_allocation(activity_id,product_code,quantity,legacy_quota) "
                 "VALUES (2002,'SKU-2026-001',2,FALSE);")
        self.activity(2003, 1)
        self.sql("INSERT INTO mall_seckill.sku_activity_allocation(activity_id,product_code,quantity) "
                 "VALUES (2003,'SKU-2026-001',1);")
        self.sql("INSERT INTO mall_seckill.seckill_admission_inventory(activity_id,remaining,cutover_pending) "
                 "VALUES (2002,2,TRUE);")
        self.sql(migrate)
        self.sql("UPDATE mall_seckill.sku_inventory SET verified=TRUE,available=5,total_stock=108;")
        _, first_order, _ = self.names(0)
        self.sql(f"UPDATE {first_order}.coupon_experiment_slot SET active_experiment='live' WHERE slot_id=1;")
        self.sql(f"INSERT INTO {coupon}.coupon_merchant_account VALUES (9,17,SHA2('x',256),UUID());")
        self.sql(migrate)
        require(self.sql("SELECT total_stock,available,verified,merchant_id IS NULL FROM mall_seckill.sku_inventory")
                == "108\t5\t1\t1", "Rerun overwrote verified stock")
        require(self.sql("SELECT activity_id,quantity,legacy_quota FROM mall_seckill.sku_activity_allocation ORDER BY activity_id")
                == "2001\t100\t1\n2002\t2\t0\n2003\t1\t1",
                "Rerun changed an historical, explicitly allocated or unknown-writer quota")
        require(self.sql("SELECT remaining,cutover_pending FROM mall_seckill.seckill_admission_inventory "
                         "WHERE activity_id=2002") == "2\t1", "Rerun cleared a pending admission cutover")
        require(self.sql(f"SELECT active_experiment FROM {first_order}.coupon_experiment_slot") == "live",
                "Rerun reset a live experiment")
        require(self.sql(f"SELECT merchant_id FROM {coupon}.coupon_merchant_account WHERE user_id=9") == "17",
                "Rerun touched a merchant account")
        require(self.sql(f"SELECT COUNT(merchant_id), COUNT(*) FROM {coupon}.coupon_template") == "0\t2",
                "Inferred owner for a historical coupon")
        for shard in self.shards:
            cdb, odb, suffix = self.names(shard)
            order = f"{odb}.seckill_order{suffix}"
            self.sql(f"SELECT merchant_id FROM {cdb}.user_coupon{suffix} LIMIT 0; "
                     f"SELECT issuer_merchant_id,order_merchant_id,refund_id FROM {cdb}.coupon_settlement{suffix} LIMIT 0;")
            expected = "2001\t1\t2026-01-01 01:02:03.000000"
            require(self.sql(f"SELECT activity_id,merchant_id IS NULL,pay_time FROM {order} WHERE order_id='old-{shard}'")
                    == expected, "Old order changed")
            self.sql(f"INSERT INTO {order} (order_id,user_id,activity_id,merchant_id,seckill_price,total_amount,create_time,pay_time) "
                     "VALUES ('new',7,NULL,42,1,1,NOW(),'2026-01-01 01:02:03.123456');")
            require(self.sql(f"SELECT MICROSECOND(pay_time),merchant_id FROM {order} WHERE order_id='new'") == "123456\t42",
                    "Ordinary order timestamp or funding owner lost")
            if shard % 4 == 0:
                for name in ("local_channel_charge", "order_payment_ledger", "coupon_experiment_member", "seckill_release_receipt"):
                    self.sql(f"SELECT 1 FROM {odb}.{name} LIMIT 0;")
        receipt = "INSERT INTO mall_seckill.seckill_admission_receipt (order_id,activity_id,user_id,request_key,payload) "
        self.sql(receipt + "VALUES ('a',0,11,'a','{}'),('b',0,11,'b','{}'),('c',7,11,'c','{}');")
        self.sql(receipt + "VALUES ('d',7,11,'d','{}');", error="Duplicate entry")
        print(f"MySQL {self.layout}: interrupted DDL resumed, two complete executions, {len(self.shards)} order tables checked.")

    def cleanup(self):
        for name in self.created:
            require(re.fullmatch(r"v7_[0-9a-f]{16}_", self.prefix) and re.fullmatch(r"mall_(coupon|order|seckill)(_[01])?", name),
                    "Unexpected test schema")
            self.sql("DROP DATABASE " + name)

    def fresh_demo(self):
        self.sql("CREATE DATABASE mall_seckill CHARACTER SET utf8mb4;")
        self.created.append("mall_seckill")
        for table in ("seckill_activity", "sku_inventory", "sku_activity_allocation"):
            start = FRESH.index("CREATE TABLE IF NOT EXISTS mall_seckill." + table + " (")
            self.sql(FRESH[start:FRESH.index(";", start) + 1])
        seed = FRESH[FRESH.index("START TRANSACTION;\n\nSET @mall_demo_sku_unused"):]
        self.sql(seed)
        state = ("SELECT s.total_stock,s.available,s.verified,a.quantity,a.legacy_quota "
                 "FROM mall_seckill.sku_inventory s JOIN mall_seckill.sku_activity_allocation a "
                 "ON s.product_code=a.product_code WHERE a.activity_id=2001")
        require(self.sql(state) == "100\t0\t1\t100\t0", "Fresh demo lacks a native, funded quota")
        self.sql("UPDATE mall_seckill.sku_inventory SET total_stock=120,available=20,verified=FALSE;"
                 "UPDATE mall_seckill.sku_activity_allocation SET legacy_quota=TRUE;")
        self.sql(seed)
        require(self.sql(state) == "120\t20\t0\t100\t1", "Rerun overwrote the existing demo activity")
        self.sql("DELETE FROM mall_seckill.sku_activity_allocation WHERE activity_id=2001;"
                 "DELETE FROM mall_seckill.seckill_activity WHERE id=2001;")
        self.sql(seed)
        require(self.sql("SELECT total_stock,available FROM mall_seckill.sku_inventory") == "120\t20"
                and self.sql("SELECT COUNT(*) FROM mall_seckill.seckill_activity") == "0",
                "Existing SKU received a new demo quota")
        self.sql("UPDATE mall_seckill.sku_inventory SET product_code='old-catalog-record';")
        self.sql("USE mall_seckill;\n" + legacy("seckill", [1]))
        self.sql(seed)
        require(self.sql("SELECT COUNT(*) FROM mall_seckill.sku_inventory WHERE product_code='SKU-2026-001'") == "0"
                and self.sql("SELECT COUNT(*) FROM mall_seckill.sku_activity_allocation") == "0",
                "Replaying initialization inferred a native quota for a legacy activity")
        print("Fresh demo: new allocation, historical activity and pre-existing SKU checked.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mysql-container")
    arguments = parser.parse_args()
    static_contract()
    if arguments.mysql_container:
        for chosen in ("single", "sharded"):
            fixture = TemporaryLayout(arguments.mysql_container, chosen)
            try:
                fixture.setup()
                fixture.run()
            finally:
                fixture.cleanup()
        demo = TemporaryLayout(arguments.mysql_container, "single")
        try:
            demo.fresh_demo()
        finally:
            demo.cleanup()
