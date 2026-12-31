import math
import time

import cloud_claims as claims
from cloud_checkout import require


FIELDS = ('write', 'write_to_begin', 'tomcat', 'end_to_post', 'post_to_receipt', 'receipt',
          'begin_to_commit', 'commit_after_post', 'schedule_lag')
GROUPS = ('all', 'first_second', 'last_second', 'late_commit', 'late_receipt_only', 'polled')


class WalletHttpTrace:
    def __init__(self, directory):
        self.path = directory / 'wallet-http.log'
        self.offset = 0

    def options(self):
        return ['--server.tomcat.accesslog.enabled=true',
                '--server.tomcat.accesslog.directory=' + str(self.path.parent),
                '--server.tomcat.accesslog.rotate=false',
                '--server.tomcat.accesslog.prefix=wallet-http',
                '--server.tomcat.accesslog.suffix=.log',
                '--server.tomcat.accesslog.pattern=%{X-Bench-Index}i %{begin:msec}t %{end:msec}t %s']

    def read(self, base, count):
        rows = {}
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.path.exists() and self.path.stat().st_size > self.offset:
                with self.path.open('rb') as stream:
                    stream.seek(self.offset)
                    chunk = stream.read(16 * 1024 * 1024)
                complete = chunk.rfind(b'\n') + 1
                self.offset += complete
                for line in chunk[:complete].splitlines():
                    if line.startswith(b'- '):
                        continue
                    parts = line.split()
                    require(len(parts) == 4 and all(v.isdigit() for v in parts), 'Malformed wallet HTTP sample')
                    slot, begin, end, status = map(int, parts)
                    index = slot - base
                    require(0 <= index < count and index not in rows and begin <= end and status in (200, 202),
                            'Duplicate, stale or invalid wallet HTTP sample')
                    rows[index] = begin, end
                if len(rows) == count:
                    return rows
            time.sleep(.1)
        raise RuntimeError(f'Incomplete wallet HTTP sample count {len(rows)}/{count}')


def summarize(row, driver, timings, wallets, marks):
    traces = driver['http_trace']
    n = row['launched']
    require(n == len(driver['samples']) == len(traces) == len(timings) == row['wallet_rows'],
            'HTTP observation does not cover the reconciled cohort')
    reads = set(driver.get('read_indices', []))
    margin = row['wallet_clock']['margin_ms']
    groups = {name: [] for name in GROUPS}
    violations = {}
    reuse = 0
    for index, (buyer, sent, received, receipt) in enumerate(driver['samples']):
        write_us, post_us, reused = traces[index]
        require(type(write_us) is int and write_us >= 0 and type(post_us) is int and type(reused) is bool
                and buyer in wallets and int(receipt) == wallets[buyer], 'Invalid wallet POST trace')
        reuse += int(reused)
        write, post = write_us / 1000, post_us / 1000
        start, finish = timings[index]
        begin = start - driver['epoch']
        end = finish - driver['epoch']
        commit = marks[wallets[buyer]] - driver['epoch']
        for boundary, error in (('write_after_post', sent + write - (post + .001)),
                                ('post_after_receipt', post - (received + .001)),
                                ('begin_before_send', sent - (begin + margin)),
                                ('finish_before_begin', begin - end),
                                ('begin_after_post', begin - (post + margin)),
                                ('begin_after_commit', begin - (commit + margin))):
            if error > 0:
                count, worst = violations.get(boundary, (0, 0))
                violations[boundary] = (count + 1, max(worst, error))
        sample = (write, begin - sent - write, end - begin, post - end, received - post, received - sent,
                  commit - begin, commit - post, sent - index * 1000 / row['rate'])
        groups['all'].append(sample)
        if index < row['rate']:
            groups['first_second'].append(sample)
        if index >= n - row['rate']:
            groups['last_second'].append(sample)
        if commit + margin - sent > 500:
            groups['late_commit'].append(sample)
        elif not row.get('intake_only') and received - sent > 500:
            groups['late_receipt_only'].append(sample)
        if index in reads:
            groups['polled'].append(sample)
    if violations:
        row['http_clock_errors'] = {name: dict(count=count, max_excess_ms=round(worst, 6))
                                    for name, (count, worst) in violations.items()}
        raise RuntimeError('Inconsistent wallet HTTP clocks: ' + ', '.join(sorted(violations)))
    require(reuse == row['writes']['connections']['reused']['count'], 'Socket reuse trace mismatch')
    return {key: summarize_group(samples) for key, samples in groups.items()}


def summarize_group(samples):
    result = dict(count=len(samples), ms={})
    if samples:
        for name, values in zip(FIELDS, zip(*samples), strict=True):
            result['ms'][name] = dict(claims.quantiles(values), mean=round(sum(values) / len(values), 3),
                                      negative=sum(v < 0 for v in values))
    return result


def verify(row):
    evidence, clock = row['http_timing'], row['wallet_clock']
    n = row['launched']
    edge = min(row['rate'], n)
    expected = (n, edge, edge, n - clock['sent_half'], clock['late_receipts_after_timely_commit'],
                clock['polled_receipts'])
    require(set(evidence) == set(GROUPS), 'Wrong HTTP observation groups')
    for name, count in zip(GROUPS, expected, strict=True):
        group = evidence[name]
        ms = group['ms']
        require(group['count'] == count and set(ms) == (set(FIELDS) if count else set()),
                'Unmatched wallet HTTP group')
        if not count:
            continue
        for value in ms.values():
            require(all(math.isfinite(v) for v in value.values()) and 0 <= value['negative'] <= count
                    and value['p50'] <= value['p95'] <= value['p99'] <= value['p100'],
                    'Invalid HTTP timing distribution')
        require(abs(sum(ms[k]['mean'] for k in FIELDS[:5]) - ms['receipt']['mean']) <= .004,
                'Wallet HTTP stage means do not sum to receipt time')
