import cloud_checkout as lab

OUTCOMES = ('throttled', 'sentinel_rejected', 'admission_timeout', 'admission_overflow')
ENDPOINTS = frozenset(('claim', 'receipt', 'expedite', 'buy', 'result', 'quote', 'apply', 'pay'))


def counters(payload):
    result = {}
    for name in OUTCOMES:
        value = lab.value(payload, 'mall_coupon_issue_operations_total', f'outcome="{name}"')
        lab.require(value is not None and value >= 0 and value.is_integer(),
                    'Missing claim admission pressure ' + name)
        result['claim_path_' + name] = int(value)
    return result


def evidence(row):
    responses = row.get('throttling')
    lab.require(isinstance(responses, dict) and responses.keys() <= ENDPOINTS
                and all(type(n) is int and 0 < n <= row['calls'].get(key, 0) for key, n in responses.items()),
                'Invalid throttled endpoint counts')
    counts = {name: row['path_delta']['claim_path_' + name] for name in OUTCOMES}
    lab.require(all(type(n) is int and n >= 0 for n in counts.values()), 'Nonmonotone admission counters')
    attributed = sum(counts[k] for k in OUTCOMES if k != 'throttled')
    client = responses.get('claim', 0)
    return dict(server=counts, client=dict(responses), consistent=client == counts['throttled'] == attributed,
                client_minus_server=client-counts['throttled'], unexplained_server=counts['throttled']-attributed)
