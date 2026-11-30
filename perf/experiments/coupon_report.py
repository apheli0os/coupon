import argparse
import json
import os
import re
import subprocess
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, localcontext
from uuid import UUID


@dataclass(frozen=True)
class Source:
    database: str
    login_path: str = ""

    def rows(self, sql):
        command = [os.getenv("BENCH_MYSQL_CLI", "mysql")]
        if self.login_path:
            command.append("--login-path=" + self.login_path)
        elif os.getenv("BENCH_MYSQL_USER"):
            command.append("--user=" + os.environ["BENCH_MYSQL_USER"])
        command.extend(["--database=" + self.database, "--batch", "--skip-column-names",
                        "--raw", "--connect-timeout=5", "--default-character-set=utf8mb4"])
        result = subprocess.run(command, input=sql, text=True, capture_output=True, timeout=120, check=False)
        if result.returncode:
            raise ValueError(f"{self.database}: {result.stderr.strip()}")
        return [line.split("\t") for line in result.stdout.splitlines()]


def parse_sources(specs):
    sources = []
    for spec in specs:
        name, _, login = spec.partition(":")
        if name not in {"mall_order", "mall_order_0", "mall_order_1"} or not re.fullmatch(r"[\w.-]*", login):
            raise ValueError("Expected mall_order[:login-path] or mall_order_0 and mall_order_1")
        sources.append(Source(name, login))
    names = sorted(s.database for s in sources)
    if names not in (["mall_order"], ["mall_order_0", "mall_order_1"]):
        raise ValueError("Supply the single database or both distinct order shards")
    return sorted(sources, key=lambda source: source.database)


def query_groups(experiment, cutoff):
    return f"""
        SELECT treatment, COUNT(*), SUM(exposed), SUM(purchases > 0), SUM(purchases),
               SUM(captured), SUM(refunded), SUM(contribution), SUM(contribution * contribution)
        FROM (
            SELECT totals.*, captured - refunded - purchases * @purchase_cost - treatment * exposed * @offer_cost AS contribution
            FROM (
                SELECT m.user_id, m.treatment, IF(m.exposed_at <= '{cutoff}', 1, 0) AS exposed,
                       COUNT(p.order_id) AS purchases, COALESCE(SUM(p.captured_amount), 0) AS captured,
                       COALESCE(SUM(IF(p.refunded_at < m.refund_until AND p.refunded_at <= '{cutoff}', p.refunded_amount, 0)), 0) AS refunded
                FROM coupon_experiment_member m
                LEFT JOIN order_payment_ledger p ON p.user_id = m.user_id AND p.paid_at >= m.assigned_at
                    AND p.paid_at < m.purchase_until AND p.paid_at <= '{cutoff}'
                WHERE m.experiment_id = '{experiment}' AND m.assigned_at <= '{cutoff}'
                GROUP BY m.user_id, m.treatment, m.exposed_at, m.refund_until
            ) totals
        ) outcomes
        GROUP BY treatment;"""


def summarize(rows):
    groups = [[Decimal(0) for _ in range(8)] for _ in range(2)]
    for variant, *metrics in rows:
        if variant not in ("0", "1") or len(metrics) != 8:
            raise ValueError("Unexpected aggregate")
        for i, value in enumerate(metrics):
            groups[int(variant)][i] += Decimal(value)
    arms = {}
    for label, (n, exposures, buyers, orders, captured, refunded, net, _) in zip(("control", "treatment"), groups):
        arms[label] = dict(assigned=int(n), exposed=int(exposures), buyers=int(buyers), orders=int(orders),
                           captured=captured, refunded=refunded, net_contribution=net,
                           paid_conversion=buyers / n if n else None, net_per_assigned=net / n if n else None)
    control, treatment = arms.values()
    differences = {}
    for label, column in (("paid_conversion", "paid_conversion"), ("net_per_assigned", "net_per_assigned")):
        if control[column] is None or treatment[column] is None:
            differences[label] = None
            continue
        difference = treatment[column] - control[column]
        interval = None
        if all(row[0] >= 30 for row in groups):
            if label == "paid_conversion":
                sufficient = all(min(row[2], row[0] - row[2]) >= 10 for row in groups)
                variance = sum((arm[column] * (1 - arm[column])) / row[0] for arm, row in zip(arms.values(), groups))
            else:
                sufficient = True
                variance = sum(max(Decimal(0), row[7] - row[6] ** 2 / row[0]) / (row[0] - 1) / row[0] for row in groups)
            if sufficient and variance > 0:
                half = Decimal("1.96") * variance.sqrt()
                interval = [difference - half, difference + half]
        differences[label] = dict(difference=difference, approximate_ci95=interval)
    return {"groups": arms, "treatment_minus_control": differences}


def report(experiment, sources, provisional):
    experiment = str(UUID(experiment))
    policy = sources[0].rows("SELECT report_after, cost_per_purchase, cost_per_offer "
                              f"FROM coupon_experiment WHERE experiment_id = '{experiment}';")
    if len(policy) != 1:
        raise ValueError("Experiment does not exist on its registry database")
    report_after, cost_order, cost_offer = policy[0]
    as_of = min(datetime.fromisoformat(s.rows("SELECT CURRENT_TIMESTAMP(6);")[0][0]) for s in sources)
    mature = as_of >= datetime.fromisoformat(report_after)
    if not mature and not provisional:
        raise ValueError(f"Some refund windows remain open until {report_after}; use --provisional for a progress view")
    cutoff = as_of.isoformat(" ", timespec="microseconds")
    sql = f"SET @purchase_cost = {Decimal(cost_order)}, @offer_cost = {Decimal(cost_offer)};\n" + query_groups(experiment, cutoff)
    with localcontext() as context:
        context.prec = 50
        result = summarize(row for source in sources for row in source.rows(sql))
    return dict(experiment_id=experiment, as_of=cutoff, mature=mature, report_after=report_after,
                databases=[s.database for s in sources], **result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("experiment")
    parser.add_argument("--source", action="append", required=True, metavar="DB[:LOGIN-PATH]")
    parser.add_argument("--provisional", action="store_true")
    args = parser.parse_args()
    try:
        print(json.dumps(report(args.experiment, parse_sources(args.source), args.provisional), default=str, indent=2))
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, str(error) + "\n")
