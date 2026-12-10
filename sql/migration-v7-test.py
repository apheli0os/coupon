from __future__ import annotations

import argparse
import re
import subprocess
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MIGRATION = (ROOT / "sql/migration-v7.sql").read_text(encoding="utf-8")
FRESH = (ROOT / "sql/init.sql").read_text(encoding="utf-8")
UNICODE = "utf8mb4_unicode_ci"
MYSQL_DEFAULT = "utf8mb4_0900_ai_ci"
INNODB = "ENGINE=InnoDB"
UTF8MB4 = INNODB + " DEFAULT CHARSET=utf8mb4"
FRESH_TABLE_OPTIONS = {
    "coupon_merchant_account": UTF8MB4,
    "seckill_release_receipt": UTF8MB4,
    "local_channel_charge": UTF8MB4,
    "order_payment_ledger": UTF8MB4,
    "coupon_experiment": INNODB,
    "coupon_experiment_slot": INNODB,
    "coupon_experiment_member": INNODB,
    "sku_inventory": INNODB,
    "sku_activity_allocation": INNODB,
    "seckill_admission_inventory": INNODB,
    "seckill_admission_receipt": INNODB,
}
SHARED_TABLES = ("seckill_activity", "sku_inventory", "sku_activity_allocation")
AMBIGUOUS = "V7 ambiguous product_code under utf8mb4_unicode_ci"
NEW_PRODUCT = "V7-Cafe"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def static_contract():
    fresh_tables = re.findall(
        r"^CREATE TABLE IF NOT EXISTS mall_\w+\.(\w+)\s*(\(.*?^\))\s*([^;]*);",
        FRESH, re.MULTILINE | re.DOTALL,
    )
    definitions = {name: (body, options) for name, body, options in fresh_tables}
    require(len(definitions) == len(fresh_tables), "Duplicate fresh table definition")
    migration_tables = re.findall(
        r"CALL mall_v7_create_table\([^,]+, '(\w+)', '(\(.*?^\))\s*([^']*)'\);",
        MIGRATION, re.MULTILINE | re.DOTALL,
    )
    require(len(migration_tables) == len(FRESH_TABLE_OPTIONS)
            and {name for name, _, _ in migration_tables} == FRESH_TABLE_OPTIONS.keys(),
            "New table coverage mismatch")
    for name, ddl, options in migration_tables:
        fresh_ddl, fresh_options = definitions[name]
        require(" ".join(ddl.split()) == " ".join(fresh_ddl.split()), "DDL mismatch: " + name)
        require(" ".join(options.split()) == UTF8MB4, "Migration table options changed: " + name)
        require(" ".join(fresh_options.split()) == FRESH_TABLE_OPTIONS[name],
                "Fresh table options changed: " + name)
    require("legacy_quota BOOLEAN NOT NULL DEFAULT TRUE" in definitions["sku_activity_allocation"][0],
            "Pre-upgrade writers must retain unknown quota provenance")
    require("'sku_activity_allocation','legacy_quota','BOOLEAN NOT NULL DEFAULT TRUE'" in MIGRATION,
            "Existing V5 allocations must receive the provenance column")
    require("cutover_pending BOOLEAN NOT NULL DEFAULT FALSE" in definitions["seckill_admission_inventory"][0]
            and "'seckill_admission_inventory','cutover_pending','BOOLEAN NOT NULL DEFAULT FALSE'" in MIGRATION,
            "Existing admission inventory must retain its original cutover state")
    print("Static checks passed: 11 table bodies and both sets of table options checked.")


def legacy(service, versions):
    folder = ROOT / ("mall-" + service + "-service/src/main/resources/db/migration")
    return "\n".join(next(folder.glob(f"V{version}__*.sql")).read_text(encoding="utf-8") for version in versions)


def mysql_command(container: str | None, port: int | None) -> list[str]:
    options = ["--user=root", "--batch", "--skip-column-names", "--default-character-set=utf8mb4"]
    if container:
        return ["docker", "exec", "-i", container, "sh", "-c",
                'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql "$@"', "mysql", *options]
    return ["mysql", "--no-defaults", *options, "--protocol=TCP", "--host=127.0.0.1", f"--port={port}"]


class TemporaryLayout:
    def __init__(self, command: list[str], layout: str, collation: str):
        self.command = command
        self.layout = layout
        self.collation = collation
        self.prefix = "v7_" + uuid.uuid4().hex[:16] + "_"
        self.owns_prefix = False
        self.shards = list(range(8)) if layout == "sharded" else [0]
        self.migration = f"SET @mall_order_layout='{self.layout}';\n" + MIGRATION

    def names(self, shard):
        suffix = "" if self.layout == "single" else "_" + str(shard // 4)
        table_suffix = "" if self.layout == "single" else "_" + str(shard % 4)
        return "mall_coupon" + suffix, "mall_order" + suffix, table_suffix

    def sql(self, command: str, error: str | None = None) -> str:
        isolated = re.sub(r"\bmall_(?:coupon|order|seckill)(?![a-z]|_layout)", lambda m: self.prefix + m[0], command)
        sql = f"SET SESSION default_collation_for_utf8mb4='{MYSQL_DEFAULT}';\n" + isolated
        completed = subprocess.run(
            self.command, input=sql, encoding="utf-8", capture_output=True, timeout=120,
        )
        message = completed.stderr
        if error:
            require(completed.returncode != 0 and error in message, "Expected " + error + ", got " + message)
        else:
            require(completed.returncode == 0, message)
        return completed.stdout.strip()

    def database_names(self) -> list[str]:
        databases = {"mall_seckill"}
        for shard in self.shards:
            coupon, order, _ = self.names(shard)
            databases.update([coupon, order])
        return sorted(databases)

    def database_defaults(self) -> dict[str, str]:
        rows = self.sql("SELECT SCHEMA_NAME,DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA "
                        f"WHERE LEFT(SCHEMA_NAME,{len(self.prefix)})='{self.prefix}'")
        return dict(line.split("\t") for line in rows.splitlines())

    def claim_empty_prefix(self):
        require(re.fullmatch(r"v7_[0-9a-f]{16}_", self.prefix), "Unexpected test schema prefix")
        require(not self.database_defaults(), "Test schema prefix already exists: " + self.prefix)
        self.owns_prefix = True

    def create_databases(self):
        self.claim_empty_prefix()
        for db in self.database_names():
            self.sql(f"CREATE DATABASE {db} CHARACTER SET utf8mb4 COLLATE {self.collation};")

    def assert_collations(self, sku_collation: str | None):
        defaults = self.database_defaults()
        expected_defaults = {self.prefix + name: self.collation for name in self.database_names()}
        require(defaults == expected_defaults,
                f"Unexpected database defaults: {defaults}. Expected: {expected_defaults}")
        collations = {SHARED_TABLES[0]: MYSQL_DEFAULT}
        if sku_collation is not None:
            collations.update(dict.fromkeys(SHARED_TABLES[1:], sku_collation))
        actual = self.sql("SELECT TABLE_NAME,CHARACTER_SET_NAME,COLLATION_NAME FROM information_schema.COLUMNS "
                          "WHERE TABLE_SCHEMA='mall_seckill' AND COLUMN_NAME='product_code' ORDER BY TABLE_NAME")
        expected = "\n".join(f"{name}\tutf8mb4\t{collation}" for name, collation in sorted(collations.items()))
        require(actual == expected, f"Unexpected physical product columns:\n{actual}\nExpected:\n{expected}")

    def setup(self):
        self.create_databases()
        self.sql("USE mall_seckill;\n" + legacy("seckill", [1, 2]))
        if self.layout == "single":
            self.sql("USE mall_seckill;\n" + legacy("seckill", [3, 4, 5]))
            self.sql("UPDATE mall_seckill.sku_inventory SET verified=TRUE,available=5,total_stock=105;")
            self.sql("UPDATE mall_seckill.sku_activity_allocation SET closed=TRUE WHERE activity_id=2001;")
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
        self.assert_collations(self.collation if self.layout == "single" else None)

    def activity(self, activity_id: int, quantity: int, product: str = "SKU-2026-001"):
        key = f"CONVERT(X'{product.encode().hex()}' USING utf8mb4)"
        self.sql("INSERT INTO mall_seckill.seckill_activity "
                 "(id,name,product_code,product_name,seckill_price,original_price,total_stock,start_time,end_time,create_time,update_time) "
                 f"SELECT {activity_id},name,{key},product_name,seckill_price,original_price,{quantity},"
                 "start_time,end_time,create_time,update_time FROM mall_seckill.seckill_activity WHERE id=2001;")

    def ledger_state(self) -> str:
        _, order, _ = self.names(0)
        return self.sql(
            "USE mall_seckill; "
            "SELECT HEX(product_code),product_name,merchant_id,price,total_stock,available,verified "
            "FROM sku_inventory ORDER BY HEX(product_code); "
            "SELECT activity_id,HEX(product_code),quantity,closed,legacy_quota "
            "FROM sku_activity_allocation ORDER BY activity_id; "
            "SELECT activity_id,remaining,revision,frozen,cutover_pending "
            "FROM seckill_admission_inventory ORDER BY activity_id; "
            "SELECT order_id,activity_id,user_id,HEX(request_key),active_user,active,payload,retry_at,delivery_pending "
            "FROM seckill_admission_receipt ORDER BY order_id; "
            f"SELECT slot_id,active_experiment FROM {order}.coupon_experiment_slot ORDER BY slot_id;"
        )

    def expect_blocked(self, error: str):
        before = self.ledger_state()
        orders = self.order_state()
        self.sql(self.migration, error=error)
        require(self.ledger_state() == before, "Blocked migration changed the ledger: " + error)
        require(self.order_state() == orders, "Blocked migration changed orders: " + error)

    def interrupt_structure(self):
        _, last_db, last_suffix = self.names(self.shards[-1])
        old = f"{last_db}.seckill_order{last_suffix}"
        self.sql("SET @mall_order_layout=NULL;\n" + MIGRATION, error="Set @mall_order_layout")
        self.sql(f"ALTER TABLE {old} ADD INDEX idx_pending_events (order_id);")
        self.sql(self.migration, error="Unexpected index definition")
        require(self.sql(f"SELECT COUNT(merchant_id),COUNT(*) FROM {old};") == "0\t1", "DDL did not persist across failure")
        self.sql(f"ALTER TABLE {old} DROP INDEX idx_pending_events;")

    def reject_conflicting_keys(self):
        self.activity(2010, 7, NEW_PRODUCT)
        self.activity(2011, 9, NEW_PRODUCT)
        self.activity(2012, 3, "v7-cafe")
        orders = self.order_state()
        self.sql(self.migration, error=AMBIGUOUS)
        require(self.order_state() == orders, "Initial preflight changed orders")
        _, order, _ = self.names(0)
        require(self.sql("SELECT COUNT(*) FROM mall_seckill.sku_inventory; "
                         "SELECT COUNT(*) FROM mall_seckill.sku_activity_allocation; "
                         f"SELECT COUNT(*) FROM {order}.coupon_experiment_slot")
                == ("1\n1\n0" if self.layout == "single" else "0\n0\n0"),
                "Preflight populated business tables")
        self.assert_collations(self.collation if self.layout == "single" else MYSQL_DEFAULT)

        self.sql("DELETE FROM mall_seckill.seckill_activity WHERE id=2012;")
        for alias in ("V7-Café", NEW_PRODUCT + " "):
            self.activity(2012, 3, alias)
            self.expect_blocked(AMBIGUOUS)
            self.sql("DELETE FROM mall_seckill.seckill_activity WHERE id=2012;")

        self.sql("INSERT INTO mall_seckill.sku_inventory(product_code,product_name,price,total_stock,available) "
                 "VALUES ('V7-CAFE','Catalog SKU',1,9,9);")
        self.expect_blocked(AMBIGUOUS)
        self.sql("DELETE FROM mall_seckill.sku_inventory WHERE HEX(product_code)=HEX('V7-CAFE');")

        self.sql("INSERT INTO mall_seckill.sku_activity_allocation(activity_id,product_code,quantity,closed) "
                 "VALUES (2010,'V7-CAFE',7,TRUE);")
        self.expect_blocked(AMBIGUOUS)
        self.sql("UPDATE mall_seckill.sku_activity_allocation SET product_code='Other SKU' WHERE activity_id=2010;")
        self.expect_blocked("V7 quota product_code disagrees with activity 2010")
        self.sql("DELETE FROM mall_seckill.sku_activity_allocation WHERE activity_id=2010;")

        if self.layout == "sharded" or self.collation == MYSQL_DEFAULT:
            self.activity(2013, 3, "V7-ẞ")
            self.activity(2014, 4, "V7-ss")
            self.expect_blocked("V7 distinct product_code keys collide on the utf8mb4_0900_ai_ci SKU primary key")
            self.sql("DELETE FROM mall_seckill.seckill_activity WHERE id IN (2013,2014);")

        self.sql(f"CREATE TRIGGER {order}.v7_reject_slot BEFORE INSERT ON {order}.coupon_experiment_slot "
                 "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture aborts experiment slot insert';")
        self.expect_blocked("fixture aborts experiment slot insert")
        self.sql(f"DROP TRIGGER {order}.v7_reject_slot;")

    def run(self):
        coupon, first_order, _ = self.names(0)
        self.interrupt_structure()
        self.reject_conflicting_keys()
        if self.layout == "single":
            require(self.sql("SELECT total_stock,available,verified FROM mall_seckill.sku_inventory;"
                             "SELECT quantity,closed,legacy_quota FROM mall_seckill.sku_activity_allocation "
                             "WHERE activity_id=2001") == "105\t5\t1\n100\t1\t1",
                    "A blocked backfill changed verified stock or the closed V5 allocation")
            require(self.sql("SELECT remaining,revision,frozen,cutover_pending FROM mall_seckill.seckill_admission_inventory "
                             "WHERE activity_id=2001") == "71\t4\t1\t0",
                    "Adding the cutover flag changed existing admission inventory")
        else:
            self.sql(self.migration)
            require(self.sql("SELECT total_stock,available,verified FROM mall_seckill.sku_inventory "
                             "WHERE product_code='SKU-2026-001'") == "100\t0\t0",
                    "First historical SKU must stay unavailable until verified")
            self.sql("UPDATE mall_seckill.sku_activity_allocation SET closed=TRUE WHERE activity_id=2001;")
        self.activity(2002, 2)
        self.expect_blocked("Existing SKU has unaccounted historical activities")
        self.sql("INSERT INTO mall_seckill.sku_activity_allocation(activity_id,product_code,quantity,legacy_quota) "
                 "VALUES (2002,'SKU-2026-001',2,FALSE);")
        self.activity(2003, 1)
        self.sql("INSERT INTO mall_seckill.sku_activity_allocation(activity_id,product_code,quantity) "
                 "VALUES (2003,'SKU-2026-001',1);")
        self.sql("INSERT INTO mall_seckill.seckill_admission_inventory(activity_id,remaining,cutover_pending) "
                 "VALUES (2002,2,TRUE);")
        self.sql(self.migration)
        self.sql("UPDATE mall_seckill.sku_inventory SET verified=TRUE,available=5,total_stock=108 "
                 "WHERE product_code='SKU-2026-001';")
        self.sql(f"UPDATE {first_order}.coupon_experiment_slot SET active_experiment='live' WHERE slot_id=1;")
        self.sql(f"INSERT INTO {coupon}.coupon_merchant_account VALUES (9,17,SHA2('x',256),UUID());")
        self.insert_orders_and_receipts()
        ledger = self.ledger_state()
        orders = self.order_state()
        self.sql(self.migration)
        self.sql(self.migration)
        require(self.ledger_state() == ledger, "Completed reruns changed the ledger")
        require(self.order_state() == orders, "Completed reruns changed orders")
        require(self.sql("SELECT product_code,total_stock,available,verified,merchant_id IS NULL "
                         "FROM mall_seckill.sku_inventory ORDER BY HEX(product_code)")
                == "SKU-2026-001\t108\t5\t1\t1\nV7-Cafe\t16\t0\t0\t1",
                "Verified or newly aggregated stock changed")
        require(self.sql("SELECT activity_id,product_code,quantity,closed,legacy_quota "
                         "FROM mall_seckill.sku_activity_allocation ORDER BY activity_id")
                == "2001\tSKU-2026-001\t100\t1\t1\n2002\tSKU-2026-001\t2\t0\t0\n"
                   "2003\tSKU-2026-001\t1\t0\t1\n2010\tV7-Cafe\t7\t0\t1\n2011\tV7-Cafe\t9\t0\t1",
                "Rerun changed an historical, explicitly allocated or unknown-writer quota")
        require(self.sql("SELECT remaining,cutover_pending FROM mall_seckill.seckill_admission_inventory "
                         "WHERE activity_id=2002") == "2\t1", "Rerun cleared a pending admission cutover")
        require(self.sql(f"SELECT active_experiment FROM {first_order}.coupon_experiment_slot") == "live",
                "Rerun reset a live experiment")
        require(self.sql(f"SELECT merchant_id FROM {coupon}.coupon_merchant_account WHERE user_id=9") == "17",
                "Rerun touched a merchant account")
        require(self.sql(f"SELECT COUNT(merchant_id), COUNT(*) FROM {coupon}.coupon_template") == "0\t2",
                "Inferred owner for a historical coupon")
        self.assert_collations(self.collation if self.layout == "single" else MYSQL_DEFAULT)
        print(f"MySQL {self.layout} / {self.collation}: aliases, missing quota and DML rollback checked; "
              f"two complete reruns, 2 SKU rows, 5 quota rows and {len(self.shards)} order tables checked.")

    def order_state(self) -> str:
        queries = []
        for shard in self.shards:
            _, db, suffix = self.names(shard)
            queries.append("SELECT order_id,user_id,activity_id,merchant_id,event_flags,seckill_price,total_amount,"
                           "DATE_FORMAT(pay_time,'%Y-%m-%d %H:%i:%s.%f') "
                           f"FROM {db}.seckill_order{suffix} ORDER BY order_id;")
        return self.sql("\n".join(queries))

    def insert_orders_and_receipts(self):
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
        self.sql("UPDATE mall_seckill.seckill_admission_receipt SET retry_at='2026-01-01 01:02:03.123' "
                 "WHERE order_id='c';")

    def cleanup(self):
        if not self.owns_prefix:
            return
        databases = self.database_defaults()
        for name in databases:
            require(re.fullmatch(r"v7_[0-9a-f]{16}_", self.prefix)
                    and name.startswith(self.prefix)
                    and re.fullmatch(r"[a-zA-Z0-9_]+", name), "Unexpected test schema: " + name)
            self.sql(f"DROP DATABASE IF EXISTS `{name}`;")
        require(not self.database_defaults(), "Test schemas remain under " + self.prefix)

    def fresh_demo(self):
        if self.collation == UNICODE:
            self.claim_empty_prefix()
        else:
            self.create_databases()
        self.sql(FRESH)
        self.assert_collations(self.collation)
        seed = FRESH[FRESH.index("START TRANSACTION;\n\nSET @mall_demo_sku_unused"):]
        state = ("SELECT s.total_stock,s.available,s.verified,a.quantity,a.legacy_quota "
                 "FROM mall_seckill.sku_inventory s JOIN mall_seckill.sku_activity_allocation a "
                 "ON s.product_code=a.product_code WHERE a.activity_id=2001")
        require(self.sql(state) == "100\t0\t1\t100\t0", "Fresh demo lacks a native, funded quota")
        ledger = self.ledger_state()
        self.sql(FRESH)
        self.sql(self.migration)
        self.sql(self.migration)
        require(self.ledger_state() == ledger, "Init or V7 rerun changed the fresh ledger")
        self.assert_collations(self.collation)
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
        print(f"MySQL fresh init / {self.collation}: native quota, init replay, two V7 reruns and historical seed guards checked.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--mysql-container")
    target.add_argument("--mysql-port", type=int, help="Port of an isolated local MySQL 8 instance")
    arguments = parser.parse_args()
    static_contract()
    if arguments.mysql_container or arguments.mysql_port is not None:
        command = mysql_command(arguments.mysql_container, arguments.mysql_port)
        for collation in (UNICODE, MYSQL_DEFAULT):
            for layout in ("single", "sharded"):
                fixture = TemporaryLayout(command, layout, collation)
                try:
                    fixture.setup()
                    fixture.run()
                finally:
                    fixture.cleanup()
            demo = TemporaryLayout(command, "single", collation)
            try:
                demo.fresh_demo()
            finally:
                demo.cleanup()
