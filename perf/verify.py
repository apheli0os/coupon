#!/usr/bin/env python3
"""
压测后正确性校验：确认高并发下没有超卖 / 超领 / 重复落单。

校验项：
  1. 券模板 received <= total（不超领）
  2. 秒杀活动 soldCount <= totalStock（不超卖）
  3. DB 用户券行数、模板已领数和每人限领数
  4. 有效订单件数、独立活动受理数和全部历史订单数
  5. Redis 剩余库存 >= 0，且 已售 + 剩余 == 总量（无丢失/无多扣）

用法：
  python3 perf/verify.py --template-id 1 --activity-id 1 --report perf/reports/seckill_xxx.json
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import urllib.request
from pathlib import Path
from bench_auth import issue_token


def http_get(url: str, token: str) -> dict:
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(request, timeout=10) as r:
        obj = json.loads(r.read().decode("utf-8"))
    if obj.get("code") != 0:
        raise RuntimeError(f"GET {url} 失败: {obj}")
    return obj["data"]


def mysql_scalar(sql: str) -> str:
    cmd = ["docker", "compose", "exec", "-T", "mysql", "sh", "-c",
           'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -N -B -e "$1"', "mysql-client", sql]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    if out.returncode != 0:
        raise RuntimeError(f"MySQL 查询失败: {out.stderr.strip()}")
    return out.stdout.strip()


def redis_cmd(*args: str) -> str:
    cmd = ["docker", "compose", "exec", "-T", "redis", "redis-cli", *args]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    if out.returncode != 0:
        raise RuntimeError(f"Redis 命令失败: {out.stderr.strip()}")
    return out.stdout.strip()


def check(cond: bool, label: str, detail: str, results: list[tuple[bool, str]]) -> None:
    results.append((cond, f"{'PASS' if cond else 'FAIL'}  {label}: {detail}"))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--coupon-base", default="http://localhost:8081")
    p.add_argument("--seckill-base", default="http://localhost:8082")
    p.add_argument("--auth-base", default="http://localhost:8080")
    p.add_argument("--template-id", type=int, required=True)
    p.add_argument("--activity-id", type=int, required=True)
    p.add_argument("--report", help="压测报告 JSON，用于对比 success 数")
    p.add_argument("--wait-mq", type=int, default=10, help="等待 MQ 落库秒数")
    a = p.parse_args()

    import time
    print(f"等待 MQ 异步落库 {a.wait_mq}s ...")
    time.sleep(a.wait_mq)

    results: list[tuple[bool, str]] = []
    token = issue_token(a.auth_base, 9900000, "ADMIN")
    tpl = http_get(f"{a.coupon_base}/api/coupon/templates/{a.template_id}", token)
    act = http_get(f"{a.seckill_base}/api/seckill/activities/{a.activity_id}", token)

    total_coupon = int(tpl["total"])
    received = int(mysql_scalar(f"SELECT received FROM mall_coupon.coupon_template WHERE id={a.template_id}"))
    total_stock = int(act["totalStock"])
    sold = int(mysql_scalar(f"SELECT sold_count FROM mall_seckill.seckill_activity WHERE id={a.activity_id}"))

    check(received <= total_coupon, "券不超领",
          f"received={received}, total={total_coupon}", results)
    check(sold <= total_stock, "秒杀不超卖（活动计数）",
          f"soldCount={sold}, totalStock={total_stock}", results)

    db_coupons = int(mysql_scalar(
        f"SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id={a.template_id};") or 0)
    db_orders = int(mysql_scalar(
        f"SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id={a.activity_id};") or 0)
    active_units = int(mysql_scalar(
        f"SELECT COALESCE(SUM(quantity),0) FROM mall_order.seckill_order "
        f"WHERE activity_id={a.activity_id} AND status IN (0,1)"))
    dup_orders = int(mysql_scalar(
        f"SELECT COUNT(*) FROM (SELECT user_id FROM mall_order.seckill_order "
        f"WHERE activity_id={a.activity_id} AND status != 2 GROUP BY user_id HAVING COUNT(*)>1) t;") or 0)
    dup_coupons = int(mysql_scalar(
        f"SELECT COUNT(*) FROM (SELECT user_id FROM mall_coupon.user_coupon "
        f"WHERE template_id={a.template_id} GROUP BY user_id HAVING COUNT(*)>{int(tpl['perUserLimit'])}) t;") or 0)

    check(db_coupons <= total_coupon, "券不超领（DB 实际行数）",
          f"rows={db_coupons}, total={total_coupon}", results)
    check(db_coupons == received, "模板计数已追平", f"rows={db_coupons}, received={received}", results)
    check(active_units <= total_stock, "有效订单数量未超库存",
          f"active_units={active_units}, totalStock={total_stock}", results)
    check(dup_orders == 0, "秒杀无重复有效订单", f"重复用户组={dup_orders}", results)
    check(dup_coupons == 0, "用户领券未超过模板上限", f"超限用户组={dup_coupons}", results)

    prefix = f"seckill:{{{a.activity_id}}}"
    buckets = json.loads(redis_cmd("--json", "MGET", *(f"{prefix}:stock:{i}" for i in range(16))))
    complete = len(buckets) == 16 and all(isinstance(v, str) and v.isascii() and v.isdigit() for v in buckets)
    check(complete, "16 个库存桶均存在且非负", str(buckets), results)
    due = int(redis_cmd("ZCARD", f"{prefix}:reservations:due"))
    check(due == 0, "预占及释放回执待办清空", str(due), results)
    check(sold == active_units, "销量已追平", f"sold={sold}, active_units={active_units}", results)
    if complete:
        remain = sum(map(int, buckets))
        check(active_units + remain == total_stock, "库存守恒",
              f"active_units={active_units}, remain={remain}, total={total_stock}", results)

    if a.report:
        rep = json.loads(Path(a.report).read_text(encoding="utf-8"))
        success = rep["summary"]["success"]
        codes = rep.get("biz_codes", {})
        print(f"压测报告: success={success}, 业务码={list(codes.items())[:6]}")
        if rep.get("meta", {}).get("scenario") in ("seckill", "gateway"):
            check(db_orders == success, "独立活动受理数与全部订单行数吻合",
                  f"report_success={success}, db_orders={db_orders}", results)
        elif rep.get("meta", {}).get("scenario") == "coupon":
            check(db_coupons == success, "独立模板受理数与用户券行数吻合",
                  f"report_success={success}, db_coupons={db_coupons}", results)

    print("\n" + "=" * 72)
    for ok, line in results:
        print(line)
    print("=" * 72)
    failed = [line for ok, line in results if not ok]
    if failed:
        print(f"\n{len(failed)} 项未对平。检查消费、销量事件和补偿是否已追平，再核对差额。")
        sys.exit(1)
    print("\n全部校验通过：高并发下未发现超卖 / 超领 / 重复落单。")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"校验异常: {e}", file=sys.stderr)
        sys.exit(2)
