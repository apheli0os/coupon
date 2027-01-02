import re
import time

from cloud_checkout import require, settlement_matches


def completed_returns(row, counts, settlement, returned, available, correlated, allow_plain=False):
    case = row.get('cost_case')
    if not allow_plain:
        require(case is None, 'Cost case expiry is only valid for component-wallet-cost')
    else:
        require(case in ('plain', 'held', 'live'), 'Unexpected cost case')
    plain = allow_plain and case == 'plain'
    initial = row['final_counts']
    original = row['settlement_states']
    verified = row['verified_payments']
    cancelled = initial['orders'] - verified
    locked = original['ledger']['locked']
    if any(counts[name] != initial[name] for name in ('orders', 'charges', 'postings', 'issues', 'wallet',
                                                     'settlements', 'records', 'stock', 'received', 'quota')):
        return False
    if not settlement_matches(settlement, counts, verified, plain=plain):
        return False
    expected_unused = 0 if plain else initial['wallet'] - verified
    return (counts['quarantine'] == settlement['ledger']['locked'] == 0
            and counts['charges'] == counts['postings'] == counts['contributions'] == counts['sold'] == verified
            and settlement['ledger']['cancelled'] == original['ledger']['cancelled'] + locked
            and settlement['ledger']['refunded'] == original['ledger']['refunded']
            and settlement['wallet']['unused'] + settlement['wallet']['expired'] == expected_unused
            and returned == cancelled and correlated == locked and available == row['planned'] - verified)


def cohort(row):
    activity = str(row['activity'])
    template = str(row['template'])
    first = row['first']
    require(re.fullmatch('[1-9][0-9]{0,18}', activity) and re.fullmatch('[1-9][0-9]{0,18}', template)
            and type(first) is int and 510000000 <= first < 600000000
            and type(row['planned']) is int and 0 < row['planned'] < 100000, 'Unsafe expiry cohort')
    return activity, template, first


def seconds_until_due(runner, row):
    return order_deadline(runner, cohort(row)[0])


def order_deadline(runner, activity):
    require(re.fullmatch('[1-9][0-9]{0,18}', str(activity)), 'Invalid order activity')
    remaining = int(runner.sql(f"""
        SELECT COALESCE(MAX(TIMESTAMPDIFF(SECOND,NOW(),DATE_ADD(create_time, INTERVAL 15 MINUTE))),0)
          FROM mall_order.seckill_order WHERE activity_id={activity} AND status=0
    """).strip())
    require(remaining <= 901, 'Unexpected unpaid deadline')
    return max(0, remaining)


def bindings(runner, row, released):
    activity, template, first = cohort(row)
    condition = ("""o.status=2 AND s.status=2 AND w.status IN (0,2) AND w.order_id IS NULL"""
                 if released else """o.status=0 AND s.status=0 AND w.status=3 AND w.order_id=o.order_id""")
    data = runner.sql(f"""
        SELECT s.user_id,s.order_id,s.user_coupon_id FROM mall_coupon.coupon_settlement s
        JOIN mall_order.seckill_order o ON s.user_id=o.user_id AND s.order_id=o.order_id
        JOIN mall_coupon.user_coupon w ON w.user_id=s.user_id AND w.id=s.user_coupon_id
        WHERE s.template_id={template} AND w.template_id={template} AND o.activity_id={activity}
        AND o.user_id BETWEEN {first} AND {first + row['planned'] - 1} AND {condition}
    """)
    lines = [tuple(line.split()) for line in data.splitlines() if line.strip()]
    require(len(lines) == len(set(lines)) and all(len(k) == 3 for k in lines), 'Invalid coupon identities')
    return set(lines)


def snapshot(runner, row, expected, locked):
    activity, template, first = cohort(row)
    counts = runner.accounting(row)
    settlement = runner.settlement_states(template)
    result = runner.sql(f"""
        SELECT
          (SELECT COUNT(*) FROM mall_order.seckill_order o
             JOIN mall_order.seckill_kafka_durable_record d ON d.order_id=o.order_id
              AND d.user_id=o.user_id AND d.activity_id=o.activity_id
             JOIN mall_seckill.seckill_sold_contribution c ON c.activity_id=o.activity_id AND c.order_id=o.order_id
             WHERE o.activity_id={activity} AND o.user_id BETWEEN {first} AND {first + row['planned'] - 1}
              AND o.status=2 AND o.stock_restored=1 AND o.event_flags=0 AND d.state='RELEASED' AND c.quantity=0),
          (SELECT available FROM mall_seckill.sku_inventory i
             JOIN mall_seckill.sku_activity_allocation q ON q.product_code=i.product_code
             WHERE q.activity_id={activity} AND q.closed=1 AND q.legacy_quota=0
              AND i.product_code='BENCH-{first}' AND i.total_stock={row['planned']})
    """)
    returned, available = map(int, result.split())
    linked = len(locked.intersection(bindings(runner, row, True)))
    evidence = dict(returned=returned, available=available, unlocked=linked, still_locked=settlement['ledger']['locked'],
                    charges=counts['charges'], postings=counts['postings'], sold=counts['sold'])
    allow_plain = getattr(runner, 'data', {}).get('experiment') == 'component-wallet-cost'
    complete = completed_returns(row, counts, settlement, returned, available, linked, allow_plain=allow_plain)
    if complete:
        live = runner.verified_payments(row)
        complete = len(live) == len(expected) and set(live) == expected
    return dict(evidence, complete=complete)


def observe_returns(runner):
    rows = [r for r in runner.data['stages'] if r['final_counts']['orders'] > r['verified_payments']]
    if not rows:
        return
    qualified = runner.data.get('passed') is True and runner.data.get('measurement_valid') is True
    runner.data['passed'] = False
    runner.phase('unpaid orders past the payment deadline')
    allow_plain = getattr(runner, 'data', {}).get('experiment') == 'component-wallet-cost'
    targets = []
    for row in rows:
        if not allow_plain:
            require(row.get('cost_case') is None, 'Cost case expiry is only valid for component-wallet-cost')
        else:
            require(row.get('cost_case') in ('plain', 'held', 'live'), 'Unexpected cost case')
        require(row['expiry_confirmed'] and row['template_closed'], 'Missing initial closed activity evidence')
        remaining = seconds_until_due(runner, row)
        expected = set(runner.verified_payments(row))
        require(len(expected) == row['verified_payments'], 'Changed payment identity count before expiry')
        locked = bindings(runner, row, False)
        require(len(locked) == row['settlement_states']['ledger']['locked'], 'Invalid locked coupon ownership')
        row['unpaid_recovery'] = dict(remaining_seconds=remaining, complete=False)
        targets.append((row, expected, locked, time.monotonic() + remaining))
    runner.save()
    finish = time.monotonic() + max(row['unpaid_recovery']['remaining_seconds'] for row in rows) + 151
    while targets:
        runner.check_apps()
        pending = []
        for row, expected, locked, due in targets:
            check = row['unpaid_recovery']
            if time.monotonic() >= due:
                check.update(snapshot(runner, row, expected, locked))
            if not check['complete']:
                pending.append((row, expected, locked, due))
        runner.save()
        if not pending:
            runner.data['passed'] = qualified
            runner.phase('unpaid recovery verified')
            return
        require(time.monotonic() < finish, 'Unconfirmed cancellation, stock, coupon or payment after deadline')
        targets = pending
        time.sleep(min(30, max(5, min(t[3] for t in targets) - time.monotonic())))
