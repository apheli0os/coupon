from cloud_checkout import require, value

SCRIPTS = ('revocation', 'hold')
CATEGORIES = {'remaining', 'execute', 'execute_fill', 'resource', 'resource_fill', 'modified', 'modified_fill'}


def snapshot(payload, enabled):
    prefix = 'mall_redis_issuer_'
    require(value(payload, prefix + 'pin_enabled') == int(enabled), 'Unexpected issuer script source')
    readings = {}
    for script in SCRIPTS:
        counters = {}
        for kind in ('loads', 'calls'):
            result = value(payload, prefix + 'pinned_' + kind + '_total', f'script="{script}"')
            require(result is not None and result >= 0 and result.is_integer(), 'Missing script counter ' + script)
            counters[kind] = int(result)
            readings[f'lua_{script}_{kind}'] = int(result)
        require(counters['loads'] <= int(enabled) and (not counters['calls'] or counters['loads'] == 1),
                'Unverified packaged script source')
    return readings


def verify_window(row, enabled):
    delta = row['delta']
    counts = {k: delta['lua_' + k + '_calls'] for k in SCRIPTS}
    require(all(type(n) is int and n >= 0 for n in counts.values()), 'Invalid pinned call delta')
    if not enabled:
        require(not any(counts.values()), 'Control executed a pinned script')
    elif not row['failures'] and not row['stop']:
        calls, keys = delta['auth_calls'], delta['auth_keys']
        require(0 < calls <= keys and 0 <= counts['revocation'] <= calls and
                counts['revocation'] <= keys - calls <= 15 * counts['revocation'],
                'Revocation grouping does not match pinned calls')
        if delta['admission_sum'] > delta['admission_count']:
            require(counts['hold'] > 0, 'Batched reservations did not use the bound script')
    return dict(pinned=enabled, calls=counts)


def profile(row):
    samples = row.get('jfr', {}).get('coupon', {})
    result = {}
    for kind in ('java', 'allocated'):
        total = samples.get(kind + '_total', {}).get('all')
        labels = samples.get(kind + '_lua')
        if labels is None:
            require(total is None, 'Missing script breakdown')
            result[kind] = None
            continue
        require(type(total) is int and total >= 0 and isinstance(labels, dict) and labels.keys() <= CATEGORIES
                and all(type(x) is int and x >= 0 for x in labels.values()) and total == sum(labels.values()),
                'Unreconciled script profile')
        result[kind] = dict(total=total, executor=total - labels.get('remaining', 0),
                            modified=labels.get('modified', 0) + labels.get('modified_fill', 0),
                            modified_fill=labels.get('modified_fill', 0),
                            other_resource=labels.get('resource', 0) + labels.get('resource_fill', 0))
    return result


def verify_run(data, enabled):
    require(data.get('pin_issuer_scripts') is enabled, 'Wrong script arm')
    loads = data.get('pinned_script_loads')
    require(isinstance(loads, dict) and loads.keys() == set(SCRIPTS)
            and all(type(n) is int and 0 <= n <= int(enabled) for n in loads.values()), 'Invalid script load evidence')
    for row in data['stages']:
        observed = verify_window(row, enabled)
        samples = profile(row)
        require(row.get('script_access') == observed and row.get('script_profile') == samples,
                'Missing script profile or calls')
        if row.get('qualified') and row.get('rate') == data.get('issuer_target') and row['kind'] in ('probe', 'repeat'):
            require(all(entry and entry['total'] > 0 for entry in samples.values()), 'Missing target script samples')
        for name in SCRIPTS:
            require(not observed['calls'][name] or loads[name] == 1, 'Execution without a successful load')
    if enabled and data['passed']:
        require(all(loads.values()) and all(any(r['script_access']['calls'][k] > 0 for r in data['stages']
                                                if r['kind'] != 'warmup') for k in SCRIPTS),
                'Pinned scripts did not run in measured cohorts')
