from __future__ import annotations

import argparse
import re
import runpy
import sqlite3
from pathlib import Path


SQL = Path(__file__).resolve().parent
V7 = runpy.run_path(str(SQL / "migration-v7-test.py"))
require = V7["require"]
NAME = "idx_settlement_template"
TABLE = "coupon_settlement"
FLYWAY = SQL.parent / "mall-coupon-service/src/main/resources/db/migration/V8__settlement_template_index.sql"
MANUAL = SQL / "migration-v12.sql"


def plan(db, template):
    query = "SELECT COUNT(*) FROM coupon_settlement WHERE template_id = ?"
    access = db.execute("EXPLAIN QUERY PLAN " + query, (template,)).fetchone()[3]
    steps = 0

    def count_step():
        nonlocal steps
        steps += 1
        return 0

    db.set_progress_handler(count_step, 1)
    try:
        n = db.execute(query, (template,)).fetchone()[0]
    finally:
        db.set_progress_handler(None, 0)
    return n, steps, access


def offline_plan():
    table = re.search(r"CREATE TABLE IF NOT EXISTS mall_coupon\.coupon_settlement \((.*?)\) ENGINE=",
                      V7["FRESH"], re.DOTALL)
    require(table, "Missing settlement table")
    keys = re.findall(r"^\s*(UNIQUE )?KEY (\w+) \(([^)]*)\)", table[1], re.MULTILINE)
    db = sqlite3.connect(":memory:", cached_statements=0)
    try:
        db.execute("PRAGMA temp_store = MEMORY")
        db.execute("CREATE TABLE coupon_settlement (id INTEGER PRIMARY KEY, user_id INTEGER, order_id TEXT, "
                   "user_coupon_id INTEGER, template_id INTEGER NOT NULL, status INTEGER, lock_time INTEGER)")
        db.executemany("INSERT INTO coupon_settlement VALUES (?,?,?,?,?,?,?)",
                       ((i, i % 701, str(i), i, i % 50, 1, 0) for i in range(20000)))
        db.executemany("INSERT INTO coupon_settlement VALUES (?,?,?,?,?,?,?)",
                       ((20000+i, buyer, 'target'+str(i), 20000+i, 200, i % 3, 0)
                        for i, buyer in enumerate((71, 71, 72, 73, 999999))))
        for unique, name, columns in keys:
            if name != NAME:
                db.execute(f"CREATE {unique}INDEX {name} ON coupon_settlement({columns})")
        before = plan(db, 200)
        print("In-memory SQLite before", before)
        require(before[0] == 5 and "SCAN" in before[2], "Failed to reproduce unindexed count")
        require([k for k in keys if k[1] == NAME] == [("", NAME, "template_id")],
                "Expected one non-unique single-column settlement template index")
        db.execute(f"CREATE INDEX {NAME} ON coupon_settlement(template_id)")
        after = plan(db, 200)
        require(before[0] == after[0] and plan(db, 201)[0] == 0 and plan(db, 3)[0] == 400, "Template count mismatch")
        require(db.execute("SELECT COUNT(*) FROM coupon_settlement WHERE template_id=200 AND user_id BETWEEN 71 AND 73")
                .fetchone()[0] == 4, "Must count extra buyers outside a benchmark cohort")
        require("SEARCH" in after[2] and NAME in after[2] and "COVERING" in after[2]
                and after[1] < before[1], "Missing covering access path")
        print("In-memory SQLite after ", after)
    finally:
        db.close()


def contract():
    offline_plan()
    manual = MANUAL.read_text(encoding="utf8")
    flyway = FLYWAY.read_text(encoding="utf8")
    shards = (SQL / "sharding-init.sql").read_text(encoding="utf8")
    for db in ("mall_coupon_0", "mall_coupon_1"):
        require(f"{db}.coupon_settlement_', i, ' LIKE mall_coupon.coupon_settlement" in shards,
                "Physical settlement shards must inherit the fresh index")
    for script in (manual, flyway):
        require(script.count(f"ADD INDEX {NAME} (template_id), ALGORITHM=INPLACE, LOCK=NONE") == 1,
                "Expected a single online secondary index definition")
        require(all(s in script for s in ("information_schema.statistics", "information_schema.columns",
                                         "is_visible = 'YES'", "index_type = 'BTREE'", "seq_in_index = 1",
                                         "sub_part IS NULL", "column_name = 'template_id'", "engine = 'InnoDB'")),
                "Missing index compatibility check")
        require(not re.search(r"\b(?:ALTER\s+COLUMN|DROP\s+(?:TABLE|INDEX|DATABASE)|INSERT|UPDATE|DELETE|TRUNCATE)\b",
                              script, re.I), "Migration must preserve business rows and existing indexes")
    require("DATABASE()" in flyway and "PREPARE" in flyway and "DEALLOCATE PREPARE" in flyway, "Flyway scope")
    require(all(s in manual for s in ("@mall_order_layout", "SQL SECURITY INVOKER", "DIV 4", "MOD 4",
                                      "'single'", "'sharded'", "SIGNAL SQLSTATE '45000'")), "Manual layout guard")
    require(manual.index('REPEAT') < manual.index('NOT validate_only AND usable_keys = 0')
            < manual.index('SET validate_only = NOT validate_only'), 'Preflight before any index build')
    metadata_cases(manual, flyway)
    print("V12 fresh, Flyway, single and sharded contracts passed.")


def metadata_cases(manual, flyway):
    def classification(script):
        start = script.index("SELECT COUNT(CASE WHEN LOWER(index_name)")
        sql = script[start:script.index(") AS definitions;", start) + len(") AS definitions")]
        sql = re.sub(r"\bINTO\b[^\n]+", "", sql)
        sql = sql.replace("DATABASE()", "'mall_coupon'").replace("target_schema", "'mall_coupon'")
        sql = sql.replace("target_table", "'coupon_settlement'")
        return ' '.join(sql.split())

    sql = classification(flyway)
    require(sql == classification(manual), "Manual and Flyway index checks differ")
    db = sqlite3.connect(":memory:")
    try:
        db.execute("ATTACH DATABASE ':memory:' AS information_schema")
        db.execute("CREATE TABLE information_schema.statistics (table_schema,table_name,index_name,seq_in_index,"
                   "column_name,non_unique,is_visible,index_type,sub_part)")
        named = (NAME, 1, 'template_id', 1, 'YES', 'BTREE', None)
        alias = ('existing', *named[1:])
        tail = ('existing', 2, 'user_id', *named[3:])
        cases = [
            ([], (0, 0, 0)),
            ([named], (0, 1, 1)),
            ([alias, tail], (0, 1, 1)),
            ([(NAME, 1, 'user_id', *named[3:])], (1, 0, 0)),
            ([(NAME, 1, 'template_id', 0, 'YES', 'BTREE', None)], (1, 1, 1)),
            ([('old', 1, 'template_id', 1, 'NO', 'BTREE', None)], (0, 1, 0)),
            ([('other', 1, 'user_id', *named[3:]), ('other', 2, 'template_id', *named[3:])], (0, 0, 0)),
            ([named, (NAME, *tail[1:])], (1, 1, 1)),
        ]
        for parts, expected in cases:
            db.execute("DELETE FROM information_schema.statistics")
            db.executemany("INSERT INTO information_schema.statistics VALUES ('mall_coupon','coupon_settlement',?,?,?,?,?,?,?)",
                           parts)
            db.execute("INSERT INTO information_schema.statistics VALUES ('mall_coupon_0','coupon_settlement',?,?,?,?,?,?,?)",
                       named)
            require(db.execute(sql).fetchone() == expected, "Incorrect index classification " + repr(parts))
    finally:
        db.close()


class SettlementFixture(V7["TemporaryLayout"]):
    def targets(self):
        for shard in self.shards:
            schema, _, suffix = self.names(shard)
            yield f"{schema}.{TABLE}{suffix}"

    def upgrade(self, error=None):
        return self.sql(f"SET @mall_order_layout='{self.layout}';\n" + MANUAL.read_text(encoding="utf8"), error)

    def has_key(self, table):
        schema, name = table.split(".")
        rows = self.sql("SELECT column_name,non_unique,is_visible,index_type FROM information_schema.statistics "
                        f"WHERE table_schema='{schema}' AND table_name='{name}' AND index_name='{NAME}'")
        require(rows in ('', 'template_id\t1\tYES\tBTREE'), "Unexpected key " + rows)
        return bool(rows)

    def populate_plan_sample(self, table):
        values = [f"({i},{i},'order-{i}',{i},{i},1,1.00,0.10,0.90,NOW(),NOW(),NOW())" for i in range(1000, 1256)]
        values.append("(2000,999999,'stray',2000,11,2,1.00,0.10,0.90,NOW(),NOW(),NOW())")
        self.sql(f"INSERT INTO {table} (id,user_id,order_id,user_coupon_id,template_id,status,order_amount,"
                 "discount_amount,pay_amount,lock_time,create_time,update_time) VALUES " + ",".join(values) + ";")

    def verify_plan(self, table, indexed):
        self.sql(f"ANALYZE TABLE {table};")
        query = f"SELECT COUNT(*) FROM {table} WHERE template_id=11"
        plan = self.sql("EXPLAIN FORMAT=TRADITIONAL " + query).split("\t")
        require(len(plan) == 12, "Unexpected EXPLAIN fields " + repr(plan))
        require(self.sql(query) == "3" and self.sql(query + " AND user_id BETWEEN 17 AND 18") == "2",
                "Settlement count failed to retain cross-user evidence")
        if indexed:
            require(plan[4] in ("ref", "range") and plan[6] == NAME and "Using index" in plan[11],
                    "Missing covering settlement lookup " + repr(plan))
        else:
            require(plan[4] == "ALL" and plan[6] == "NULL", "Unexpected original plan " + repr(plan))

    def exercise(self):
        self.claim_empty_prefix()
        self.sql(V7["FRESH"])
        if self.layout == 'sharded':
            self.sql((SQL / "sharding-init.sql").read_text(encoding="utf8"))
        targets = list(self.targets())
        require(all(self.has_key(table) for table in targets), "Missing fresh settlement key")
        self.sql("SET @mall_order_layout=NULL;\n" + MANUAL.read_text(encoding="utf8"), "Set @mall_order_layout")
        require(not self.upgrade(), "Unnecessary index build on fresh layout")
        for table in targets:
            self.sql(f"ALTER TABLE {table} DROP INDEX {NAME};"
                     f"INSERT INTO {table} (id,user_id,order_id,user_coupon_id,template_id,status,order_amount,"
                     "discount_amount,pay_amount,lock_time,create_time,update_time) VALUES "
                     "(101,17,'a',501,11,1,1.00,0.10,0.90,NOW(),NOW(),NOW()),"
                     "(102,18,'b',502,11,1,1.00,0.10,0.90,NOW(),NOW(),NOW());")
        self.populate_plan_sample(targets[0])
        self.verify_plan(targets[0], False)
        snapshot = ''.join(f"SELECT * FROM {table} ORDER BY id;" for table in targets)
        before = self.sql(snapshot)
        last = targets[-1]
        self.sql(f"ALTER TABLE {last} ADD INDEX {NAME} (user_id);")
        self.upgrade('Unexpected index definition')
        require(not any(self.has_key(t) for t in targets[:-1]), "DDL ran before the last shard was validated")
        self.sql(f"ALTER TABLE {last} DROP INDEX {NAME}, ADD INDEX hidden_template (template_id) INVISIBLE;")
        self.upgrade('No visible template index')
        self.sql(f"ALTER TABLE {last} DROP INDEX hidden_template;")
        self.upgrade()
        require(all(self.has_key(t) for t in targets) and not self.upgrade(), "Upgrade failed or was not idempotent")
        self.verify_plan(targets[0], True)
        self.sql(f"ALTER TABLE {last} DROP INDEX {NAME}, ADD INDEX reuse_key (template_id,user_id);")
        require(not self.upgrade() and not self.has_key(last), "Unexpected duplicate leading key")
        if self.layout == 'single':
            flyway = "USE mall_coupon;\n" + FLYWAY.read_text(encoding="utf8")
            self.sql(flyway)
            require(not self.has_key(last), "Flyway failed to reuse a visible key")
            self.sql(f"ALTER TABLE {last} DROP INDEX reuse_key;")
            self.sql(flyway)
            self.sql(flyway)
            require(self.has_key(last), "Missing Flyway settlement key")
            self.verify_plan(last, True)
        require(self.sql(snapshot) == before, "Settlement data changed")
        print(f"MySQL {self.layout} settlement migration and retry passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mysql-container", help="A disposable MySQL 8 container used by the isolated CI drill")
    args = parser.parse_args()
    contract()
    if args.mysql_container:
        command = V7["mysql_command"](args.mysql_container, None)
        for layout in ('single', 'sharded'):
            fixture = SettlementFixture(command, layout, V7["UNICODE"])
            try:
                fixture.exercise()
            finally:
                fixture.cleanup()
