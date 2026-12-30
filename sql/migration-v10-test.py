from pathlib import Path

SQL = Path(__file__).resolve().parent
COUPON = SQL.parent / "mall-coupon-service/src/main/resources"
TABLES = ("coupon_claim_issue", "coupon_stock_operation")
CREDITED_EVENT_DDL = (
    "credited_event_due_at DATETIME(3) NULL",
    "credited_event_sent_at DATETIME(3) NULL",
    "credited_event_lease_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL",
    "credited_event_attempts INT UNSIGNED NOT NULL DEFAULT 0",
    "KEY idx_issue_credited_due (credited_event_due_at, claim_id)",
)


def require(value, error):
    if not value:
        raise RuntimeError(error)


def content(name):
    return (SQL / name).read_text(encoding="utf-8").strip()


def verify_credited_schema(fresh, sharding, yaml):
    credited = content("migration-v15.sql")
    flyway = (COUPON / "db/migration/V10__coupon_credited_events.sql").read_text(encoding="utf-8")
    require(credited == flyway.strip(), "Coupon credited Flyway DDL drift")
    require("ALGORITHM=INSTANT" in credited and "ALGORITHM=INPLACE, LOCK=NONE" in credited,
            "Coupon credited migration requires online DDL")
    for definition in CREDITED_EVENT_DDL:
        addition = "ADD INDEX " + definition[4:] if definition.startswith("KEY ") else "ADD COLUMN " + definition
        require(f"    {definition},\n" in fresh and addition in credited, f"Missing DDL: {definition}")
    notice = credited[credited.index("CREATE TABLE IF NOT EXISTS coupon_credit_notice"):]
    require(notice.replace("coupon_credit_notice", "mall_coupon.coupon_credit_notice", 1) in fresh,
            "Fresh coupon credit notice schema drift")
    require("CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_credit_notice LIKE mall_coupon.coupon_credit_notice;" in sharding,
            "Missing sharded coupon credit notice initialization")
    require("      coupon_credit_notice:\n        actualDataNodes: ds0.coupon_credit_notice\n" in yaml,
            "Coupon credit notice must route to the issuer shard")


def verify():
    ddl = "\n\n".join(content(f"components/{table.replace('_', '-')}.sql") for table in TABLES)
    fresh = content("init.sql")
    sharding = content("sharding-init.sql")
    yaml = (COUPON / "sharding.yaml").read_text(encoding="utf-8")
    flyway = (COUPON / "db/migration/V7__coupon_issue_and_stock_operations.sql").read_text(encoding="utf-8")
    require(ddl == flyway.strip(), "Issuer Flyway DDL drift")
    require(ddl.count(";") == len(TABLES), "Unexpected SQL statement in issuer DDL")
    verify_credited_schema(fresh, sharding, yaml)
    original_fresh = fresh
    for definition in CREDITED_EVENT_DDL:
        original_fresh = original_fresh.replace(f"    {definition},\n", "", 1)
    notice_start = original_fresh.index("CREATE TABLE IF NOT EXISTS mall_coupon.coupon_credit_notice")
    notice_end = original_fresh.index(";\n\n", notice_start) + 3
    original_fresh = original_fresh[:notice_start] + original_fresh[notice_end:]
    for table in TABLES:
        require(f"CREATE TABLE IF NOT EXISTS {table} (" in ddl, f"Missing {table}")
        require(f"CREATE TABLE IF NOT EXISTS mall_coupon_0.{table} LIKE mall_coupon.{table};" in sharding,
                f"Missing sharded initialization of {table}")
        require(f"      {table}:\n        actualDataNodes: ds0.{table}\n" in yaml, f"Not in issuer shard: {table}")
    for file, schema in (("migration-v10.sql", "mall_coupon"), ("migration-v10-sharded.sql", "mall_coupon_0")):
        physical = ddl.replace("CREATE TABLE IF NOT EXISTS ", f"CREATE TABLE IF NOT EXISTS {schema}.")
        require(content(file) == physical, f"Physical layout mismatch: {file}")
        if schema == "mall_coupon":
            require(physical in original_fresh, "Fresh initialization differs from the manual issuer upgrade")
    for value in ("ADMIN", "MERCHANT", "PENDING", "APPLIED"):
        require(f"= _ascii'{value}'" in ddl, f"Unstable stock CHECK charset on CREATE TABLE LIKE: {value}")
    for identity in ("PRIMARY KEY (claim_id)", "UNIQUE KEY uk_issue_request (template_id, user_id, request_key)",
                     "UNIQUE KEY uk_issue_ordinal (template_id, user_id, user_ordinal)",
                     "PRIMARY KEY (operation_id)", "UNIQUE KEY uk_stock_request (template_id,request_key)",
                     "UNIQUE KEY uk_stock_total (template_id,after_total)"):
        require(identity in ddl, f"Missing identity: {identity}")
    print("Coupon issuance and stock schemas agree for fresh, sharded, manual and Flyway layouts.")


if __name__ == "__main__":
    verify()
