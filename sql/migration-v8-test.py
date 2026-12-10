from __future__ import annotations

import argparse
import re
import runpy
from dataclasses import dataclass
from pathlib import Path


SQL = Path(__file__).resolve().parent
V7 = runpy.run_path(str(SQL / "migration-v7-test.py"))
TemporaryLayout = V7["TemporaryLayout"]
require = V7["require"]
mysql_command = V7["mysql_command"]
MIGRATION = (SQL / "migration-v8.sql").read_text(encoding="utf-8")


@dataclass(frozen=True)
class Index:
    service: str
    table: str
    name: str
    columns: tuple[str, ...]
    primary: str
    flyway: str

    def ddl(self, table, name=None, columns=None):
        return f"ALTER TABLE {table} ADD INDEX {name or self.name} ({', '.join(columns or self.columns)});"


ORDER = Index("order", "seckill_order", "idx_cancel_restore_time", ("status", "stock_restored", "create_time"),
              "order_id", "V9__stock_restore_scan_index.sql")
COUPON = Index("coupon", "user_coupon", "idx_template_user", ("template_id", "user_id"),
               "id", "V6__coupon_reconciliation_index.sql")


def static_contract():
    fresh_shards = (SQL / "sharding-init.sql").read_text(encoding="utf-8")
    for index in (ORDER, COUPON):
        columns = ", ".join(index.columns)
        base_table = f"mall_{index.service}.{index.table}"
        fresh_definition = re.search(rf"CREATE TABLE IF NOT EXISTS {re.escape(base_table)} \((.*?)\) ENGINE=",
                                     V7["FRESH"], re.DOTALL)
        require(fresh_definition and f"KEY {index.name} ({columns})" in fresh_definition.group(1),
                "Missing fresh key for " + base_table)
        require(f"LIKE {base_table}" in fresh_shards, "Shards must inherit indexes from " + base_table)
        flyway = SQL.parent / f"mall-{index.service}-service/src/main/resources/db/migration" / index.flyway
        online_ddl = f"ADD INDEX {index.name} ({columns}), ALGORITHM=INPLACE, LOCK=NONE"
        require(online_ddl in flyway.read_text(encoding="utf-8"), "Unexpected Flyway DDL: " + index.flyway)
        shape = ", ".join(f"'{column}'" for column in index.columns)
        require(f"'{index.name}',\n                JSON_ARRAY({shape}), '{index.primary}'" in MIGRATION,
                "Manual index differs: " + index.name)
    print("V8 static checks passed: fresh, LIKE, manual, and both Flyway definitions.")


class ReconciliationLayout(TemporaryLayout):
    def targets(self):
        for shard in self.shards:
            coupon, order, suffix = self.names(shard)
            yield ORDER, f"{order}.{ORDER.table}{suffix}"
            yield COUPON, f"{coupon}.{COUPON.table}{suffix}"

    def upgrade(self, error=None, layout=None):
        return self.sql(f"SET @mall_order_layout={layout or repr(self.layout)};\n" + MIGRATION, error)

    def metadata(self, table):
        schema, name = table.split(".")
        rows = self.sql("SELECT index_name,seq_in_index,column_name,non_unique,is_visible,index_type,"
                        "COALESCE(sub_part,''),COALESCE(collation,'') FROM information_schema.statistics "
                        f"WHERE table_schema='{schema}' AND table_name='{name}' ORDER BY index_name,seq_in_index")
        indexes = {}
        for line in rows.splitlines():
            index, *fields = line.split("\t")
            indexes.setdefault(index, []).append(tuple(fields))
        return indexes

    def assert_index(self, table, index, allowed_name=None):
        metadata = self.metadata(table)
        shape = [(str(pos), column, "1", "YES", "BTREE", "", "A") for pos, column in enumerate(index.columns, 1)]
        shapes = [shape]
        if metadata.get("PRIMARY") == [("1", index.primary, "0", "YES", "BTREE", "", "A")]:
            shapes.append(shape + [(str(len(shape) + 1), index.primary, "1", "YES", "BTREE", "", "A")])
        matching = [name for name, parts in metadata.items() if parts in shapes]
        require(matching == [allowed_name or index.name], f"{table}: expected one {index.name}, found {matching}")
        if allowed_name is None:
            require(metadata[index.name] == shape, "Canonical index has an unexpected explicit column: " + table)
        return metadata

    def rows(self):
        return self.sql("\n".join(f"SELECT * FROM {table} ORDER BY {index.primary};"
                                  for index, table in self.targets()))

    def fresh(self):
        self.claim_empty_prefix()
        self.sql(V7["FRESH"])
        if self.layout == "sharded":
            self.sql((SQL / "sharding-init.sql").read_text(encoding="utf-8"))
        for index, table in self.targets():
            self.assert_index(table, index)
        require(not self.upgrade(), "Fresh schema unexpectedly needed indexes")
        if self.layout == "sharded":
            self.sql(f"ALTER TABLE mall_order.{ORDER.table} DROP INDEX {ORDER.name};")
            require(not self.upgrade() and ORDER.name not in self.metadata(f"mall_order.{ORDER.table}"),
                    "Sharded upgrade modified the coexisting single layout")
            _, shard = list(self.targets())[-1]
            self.sql(f"ALTER TABLE {shard} DROP INDEX {COUPON.name};")
            self.upgrade(layout="'single'")
            self.assert_index(f"mall_order.{ORDER.table}", ORDER)
            require(COUPON.name not in self.metadata(shard), "Single upgrade modified the coexisting shard layout")
            self.upgrade()
            self.assert_index(shard, COUPON)
        else:
            order = f"mall_order.{ORDER.table}"
            self.sql(f"ALTER TABLE {order} DROP INDEX {ORDER.name}, DROP PRIMARY KEY, ADD PRIMARY KEY (user_id);")
            self.sql(ORDER.ddl(order, "not_the_primary_tail", (*ORDER.columns, ORDER.primary)))
            prior_alias = self.metadata(order)["not_the_primary_tail"]
            self.upgrade()
            require(self.assert_index(order, ORDER)["not_the_primary_tail"] == prior_alias,
                    "An index ending in a non-primary column was misclassified or changed")
            coupon = f"mall_coupon.{COUPON.table}"
            self.sql(f"ALTER TABLE {coupon} RENAME INDEX {COUPON.name} TO exact_coupon_alias;")
            require(not self.upgrade(), "An exact alias was not reused")
            self.assert_index(coupon, COUPON, "exact_coupon_alias")
            self.sql(COUPON.ddl(coupon, "redundant_coupon_alias", (*COUPON.columns, COUPON.primary)))
            duplicate_aliases = self.metadata(coupon)
            self.upgrade(error="Conflicting index definitions")
            require(self.metadata(coupon) == duplicate_aliases, "A conflicting equivalent index was changed")
        print(f"MySQL fresh {self.layout}: {2 * len(self.shards)} indexes match, upgrade is a no-op.")

    def historical(self):
        self.setup()
        self.sql(self.migration)
        for index, table in self.targets():
            if index == COUPON:
                self.sql(f"INSERT INTO {table} (id,user_id,template_id,status,expire_time,create_time,update_time) VALUES "
                         "(101,99,17,0,'2028-01-01','2026-12-01','2026-12-01'),"
                         "(102,99,17,0,'2028-01-01','2026-12-01','2026-12-01');")

    def check_upgrade(self):
        self.historical()
        rows_before = self.rows()
        targets = list(self.targets())
        indexes_before = {table: self.metadata(table) for _, table in targets}
        _, first = targets[0]
        _, last = targets[-1]
        for layout in ("NULL", "'unexpected'", "'SINGLE'", "'sharded '"):
            self.upgrade(error="Set @mall_order_layout", layout=layout)
        wrong_layout = "'sharded'" if self.layout == "single" else "'single'"
        self.upgrade(error="Missing required InnoDB table", layout=wrong_layout)
        self.sql(f"RENAME TABLE {last} TO {last}_backup;")
        self.upgrade(error="Missing required InnoDB table")
        self.sql(f"RENAME TABLE {last}_backup TO {last};")
        self.sql(f"ALTER TABLE {first} ADD UNIQUE INDEX prior_unique_restore ({', '.join(ORDER.columns)});")
        self.upgrade(error="Conflicting index definitions")
        require("prior_unique_restore" in self.metadata(first), "Conflicting unique index was changed")
        self.sql(f"ALTER TABLE {first} DROP INDEX prior_unique_restore;")
        require({table: self.metadata(table) for _, table in targets} == indexes_before,
                "Invalid layouts, missing last table or conflicting unique key changed legacy indexes")

        self.sql(COUPON.ddl(last, columns=reversed(COUPON.columns)))
        self.upgrade(error="Unexpected index definition")
        for index, table in targets[:-1]:
            self.assert_index(table, index)
        require(self.rows() == rows_before, "Interrupted run changed business rows")
        self.sql(f"ALTER TABLE {last} DROP INDEX {COUPON.name};")

        alternate = "existing_restore_key"
        self.sql(f"ALTER TABLE {first} DROP INDEX {ORDER.name};")
        self.sql(ORDER.ddl(first, alternate, (*ORDER.columns, ORDER.primary)))
        aliases = {first: alternate}
        if self.layout == "sharded":
            _, early_coupon = targets[1]
            self.sql(f"ALTER TABLE {early_coupon} DROP INDEX {COUPON.name};")
            self.sql(COUPON.ddl(early_coupon, "existing_coupon_key", (*COUPON.columns, COUPON.primary)))
            aliases[early_coupon] = "existing_coupon_key"
        self.sql(ORDER.ddl(first, columns=("status DESC", "stock_restored", "create_time")))
        self.upgrade(error="Unexpected index definition")
        self.sql(f"ALTER TABLE {first} DROP INDEX {ORDER.name};")

        self.sql(COUPON.ddl(last, "hidden_template_user").rstrip(";") + " INVISIBLE;")
        self.upgrade(error="Conflicting index definitions")
        self.sql(f"ALTER TABLE {last} DROP INDEX hidden_template_user;")
        self.sql(COUPON.ddl(last, columns=(*COUPON.columns, COUPON.primary)))
        self.upgrade(error="Unexpected index definition")
        self.sql(f"ALTER TABLE {last} DROP INDEX {COUPON.name};")
        self.sql(COUPON.ddl(last, "prior_template_user_status", (*COUPON.columns, "status")))
        indexes_before[last] = self.metadata(last)

        self.upgrade()
        for _ in range(2):
            require(not self.upgrade(), "Completed upgrade must not build indexes again")
        for index, table in targets:
            alias = aliases.get(table)
            actual = self.assert_index(table, index, alias)
            del actual[alias or index.name]
            require(actual == indexes_before[table], "Existing index metadata changed in " + table)
        require(self.rows() == rows_before, "Upgrade changed business rows")
        print(f"MySQL historical {self.layout}: {len(targets)} tables, wrong layout, partial DDL, conflict, "
              "equivalent aliases with PK tails, two no-op reruns, legacy indexes and business rows checked.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--mysql-container")
    target.add_argument("--mysql-port", type=int, help="Port of an isolated local MySQL 8 instance")
    arguments = parser.parse_args()
    static_contract()
    if arguments.mysql_container or arguments.mysql_port is not None:
        command = mysql_command(arguments.mysql_container, arguments.mysql_port)
        for layout in ("single", "sharded"):
            for test in (ReconciliationLayout.fresh, ReconciliationLayout.check_upgrade):
                fixture = ReconciliationLayout(command, layout, V7["UNICODE"])
                try:
                    test(fixture)
                finally:
                    fixture.cleanup()
