import os
import sqlite3
import time
from contextlib import contextmanager


SCHEMA = """
CREATE TABLE IF NOT EXISTS cluster (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    cluster_id TEXT NOT NULL,
    partition_count INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS checkpoint (
    partition_id INTEGER PRIMARY KEY,
    next_offset INTEGER NOT NULL,
    snapshot_end INTEGER NOT NULL,
    observed_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS refund_case (
    id INTEGER PRIMARY KEY,
    source_group TEXT NOT NULL,
    source_topic TEXT NOT NULL,
    source_partition INTEGER NOT NULL,
    source_offset INTEGER NOT NULL,
    first_dlq_offset INTEGER NOT NULL,
    last_dlq_offset INTEGER NOT NULL,
    first_seen_ms INTEGER NOT NULL,
    reason TEXT NOT NULL,
    digest TEXT NOT NULL,
    copies INTEGER NOT NULL DEFAULT 1,
    closed_ms INTEGER,
    outcome TEXT,
    operator TEXT,
    audit_ref TEXT,
    UNIQUE (source_group, source_topic, source_partition, source_offset)
);
CREATE TABLE IF NOT EXISTS evidence_gap (
    id INTEGER PRIMARY KEY,
    partition_id INTEGER NOT NULL,
    start_offset INTEGER NOT NULL,
    end_offset INTEGER NOT NULL,
    reason TEXT NOT NULL,
    observed_ms INTEGER NOT NULL,
    acknowledged_ms INTEGER,
    operator TEXT,
    audit_ref TEXT,
    UNIQUE (partition_id, start_offset, end_offset, reason)
);
"""


def now_ms():
    return time.time_ns() // 1_000_000


@contextmanager
def open_registry(path, initialize=False, readonly=False):
    if initialize:
        os.close(os.open(path, os.O_CREAT | os.O_RDWR, 0o600))
    elif not path.is_file():
        raise ValueError("DLQ registry does not exist")
    mode = "ro" if readonly else "rw"
    database = sqlite3.connect(path.resolve().as_uri() + f"?mode={mode}", uri=True, timeout=20)
    database.row_factory = sqlite3.Row
    try:
        if initialize:
            database.executescript(SCHEMA)
        yield database
    finally:
        database.close()


def bind_cluster(database, cluster_id, partition_count):
    with database:
        database.execute("INSERT OR IGNORE INTO cluster VALUES (1, ?, ?)", (cluster_id, partition_count))
        verify_cluster(database, cluster_id)
        database.execute("UPDATE cluster SET partition_count = ?", (partition_count,))


def verify_cluster(database, cluster_id):
    bound = database.execute("SELECT cluster_id FROM cluster").fetchone()
    if bound is None or bound["cluster_id"] != cluster_id:
        raise ValueError("registry belongs to a different Kafka cluster or has no completed discovery")


def get_case(database, identity):
    return database.execute("""
        SELECT * FROM refund_case
        WHERE source_group = ? AND source_topic = ? AND source_partition = ? AND source_offset = ?
        """, identity).fetchone()


def add_gap(database, partition, start, end, reason, observed):
    database.execute("""
        INSERT OR IGNORE INTO evidence_gap (partition_id, start_offset, end_offset, reason, observed_ms)
        VALUES (?, ?, ?, ?, ?)
        """, (partition, start, end, reason, observed))


def register(database, identity, physical_offset, timestamp, reason, digest, observed):
    case = get_case(database, identity)
    if case is None:
        database.execute("""
            INSERT INTO refund_case (
                source_group, source_topic, source_partition, source_offset,
                first_dlq_offset, last_dlq_offset, first_seen_ms, reason, digest
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (*identity, physical_offset, physical_offset, timestamp, reason, digest))
        return
    if case["digest"] != digest:
        add_gap(database, identity[2], physical_offset, physical_offset + 1, "source_evidence_conflict", observed)
        return
    database.execute("""
        UPDATE refund_case
        SET copies = copies + 1, last_dlq_offset = ?, first_seen_ms = MIN(first_seen_ms, ?)
        WHERE id = ?
        """, (physical_offset, timestamp, case["id"]))


def cursor(database, partition):
    row = database.execute("SELECT next_offset FROM checkpoint WHERE partition_id = ?", (partition,)).fetchone()
    return row["next_offset"] if row is not None else 0


def observe(database, partition, offset, high, observed):
    database.execute("""
        INSERT INTO checkpoint VALUES (?, ?, ?, ?)
        ON CONFLICT(partition_id) DO UPDATE SET
            next_offset = excluded.next_offset, snapshot_end = excluded.snapshot_end, observed_ms = excluded.observed_ms
        """, (partition, offset, high, observed))


def summary(database):
    cluster = database.execute("SELECT * FROM cluster").fetchone()
    partitions = [dict(row) for row in database.execute("SELECT * FROM checkpoint ORDER BY partition_id")]
    cases = database.execute("""
        SELECT COUNT(*) AS total, COUNT(closed_ms) AS closed,
               MIN(CASE WHEN closed_ms IS NULL THEN first_seen_ms END) AS oldest
        FROM refund_case
        """).fetchone()
    gaps = database.execute("SELECT COUNT(*) FROM evidence_gap WHERE acknowledged_ms IS NULL").fetchone()[0]
    current = now_ms()
    return {
        "open_count": cases["total"] - cases["closed"],
        "closed_count": cases["closed"],
        "oldest_open_age_seconds": None if cases["oldest"] is None else max(0, (current - cases["oldest"]) // 1000),
        "open_gap_count": gaps,
        "unobserved_partitions": [] if cluster is None else sorted(
            set(range(cluster["partition_count"])) - {row["partition_id"] for row in partitions}),
        "unexpected_partitions": [] if cluster is None else [
            row["partition_id"] for row in partitions if row["partition_id"] >= cluster["partition_count"]],
        "scan_remaining_offsets": sum(max(0, row["snapshot_end"] - row["next_offset"]) for row in partitions),
        "oldest_observation_age_seconds": max((max(0, current - row["observed_ms"]) // 1000 for row in partitions), default=None),
        "partitions": partitions,
    }


def page(database, kind, state, after, limit):
    if kind == "gaps":
        rows = database.execute("""
            SELECT * FROM evidence_gap
            WHERE id > ? AND (? = 'all' OR (acknowledged_ms IS NULL) = (? = 'open'))
            ORDER BY id LIMIT ?
            """, (after, state, state, limit + 1))
    else:
        rows = database.execute("""
            SELECT id, source_group, source_topic, source_partition, source_offset, first_dlq_offset,
                   last_dlq_offset, first_seen_ms, reason, copies, closed_ms, outcome, operator, audit_ref
            FROM refund_case
            WHERE id > ? AND (? = 'all' OR (closed_ms IS NULL) = (? = 'open'))
            ORDER BY id LIMIT ?
            """, (after, state, state, limit + 1))
    items = [dict(row) for row in rows]
    return items[:limit], items[limit - 1]["id"] if len(items) > limit else None


def close_case(database, case_id, outcome, operator, audit_ref):
    with database:
        return database.execute("""
            UPDATE refund_case
            SET closed_ms = ?, outcome = ?, operator = ?, audit_ref = ?
            WHERE id = ? AND closed_ms IS NULL
            """, (now_ms(), outcome, operator, audit_ref, case_id)).rowcount == 1


def acknowledge_gap(database, gap_id, operator, audit_ref):
    with database:
        return database.execute("""
            UPDATE evidence_gap
            SET acknowledged_ms = ?, operator = ?, audit_ref = ?
            WHERE id = ? AND acknowledged_ms IS NULL
            """, (now_ms(), operator, audit_ref, gap_id)).rowcount == 1
