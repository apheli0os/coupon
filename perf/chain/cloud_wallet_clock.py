import math
import os
import re

import cloud_checkout as lab
import cloud_claims as claims
from cloud_checkout import require


LISTEN = ('component-wallet-listen', 'component-wallet-listen-reverse')
POOL = ('component-wallet-pool', 'component-wallet-pool-reverse')
GRACE = ('component-wallet-grace', 'component-wallet-grace-reverse')
INTAKE = ('component-wallet-intake', 'component-wallet-intake-reverse')
REFRESH = ('component-wallet-refresh', 'component-wallet-refresh-reverse')
PRIME = ('component-wallet-prime', 'component-wallet-prime-reverse')
CATCHUP = ('component-wallet-catchup', 'component-wallet-catchup-reverse')
SERVLET = ('component-wallet-servlet', 'component-wallet-servlet-reverse')
LADDERS = {'component-wallet-ladder': 'bounded', 'component-wallet-ramp': 'ramp'}
LANES = ('component-wallet-lanes', 'component-wallet-lanes-reverse')
REUSE = ('component-wallet-reuse', 'component-wallet-reuse-reverse')
PRIMED = (*CATCHUP, *SERVLET, *LADDERS, *LANES, *REUSE)
TARGET = ('component-wallet-target', 'component-wallet-target-reverse', *POOL, *PRIME, *PRIMED)
SUITES = (*INTAKE, *LISTEN, *TARGET, *GRACE, *REFRESH)
SETTINGS = """<?xml version="1.0" encoding="UTF-8"?>
<configuration version="2.0" label="Wallet commits" description="Per-grant post-commit marks" provider="checkout">
  <event name="mall.WalletCommitted">
    <setting name="enabled">true</setting>
    <setting name="stackTrace">false</setting>
    <setting name="threshold">0 ms</setting>
  </event>
</configuration>
"""
SAMPLE_EVENT = """  <event name="jdk.ExecutionSample">
    <setting name="enabled">true</setting>
    <setting name="period">20 ms</setting>
  </event>
"""
SAMPLE_GROUPS = ('java_total', 'java_area', 'java_jdbc', 'java_leaf', 'java_caller', 'java_application')


def sampling():
    value = os.getenv('WALLET_JAVA_SAMPLES', 'false')
    require(value in ('true', 'false'), 'Invalid wallet sampling setting')
    if value == 'true':
        require(os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch' and os.getenv('SUITE') in SUITES,
                'Execution sampling requires a manual measured wallet clock')
    return value == 'true'


def sample_span(row):
    duration = row['seconds'] * 1000
    observed = (row.get('stop_at') or {}).get('observed_ms', duration)
    require(type(observed) in (int, float) and math.isfinite(observed) and observed >= 0, 'Invalid sampling duration')
    return min(duration, math.ceil(observed))


def verify_samples(groups):
    if not groups:
        require(groups == {}, 'Invalid empty execution profile')
        return
    require(set(groups) == set(SAMPLE_GROUPS) and set(groups['java_total']) == {'all'}, 'Missing execution groups')
    for counts in groups.values():
        require(0 < len(counts) <= 16 and all(re.fullmatch(r'[a-zA-Z0-9.$_<>]{1,512}', k)
                and type(v) is int and v > 0 for k, v in counts.items()), 'Invalid execution samples')
    total = groups['java_total']['all']
    for group in SAMPLE_GROUPS[1:]:
        weight = sum(groups[group].values())
        require(weight == total or (group in SAMPLE_GROUPS[3:] and len(groups[group]) == 16 and weight < total),
                'Unbalanced execution samples')


def verify_execution(row):
    require(('execution' in row) == sampling(), 'Missing or unexpected execution profile')
    if 'execution' not in row:
        return
    profile = row['execution']
    require(profile['duration_ms'] == sample_span(row), 'Wrong execution sample interval')
    verify_samples(profile['groups'])
    if row['qualified'] and row['rate'] >= 600:
        require(profile['groups'], 'No Java samples in a qualified probe')


def java_samples(text):
    groups = {}
    for line in text.splitlines():
        fields = line.split('\t')
        require(len(fields) == 4 and fields[0] == '0' and fields[1] in SAMPLE_GROUPS
                and re.fullmatch('[1-9][0-9]{0,11}', fields[3]), 'Invalid execution sample row')
        _, category, label, value = fields
        counts = groups.setdefault(category, {})
        require(label not in counts, 'Duplicate execution label')
        counts[label] = int(value)
    verify_samples(groups)
    return groups


class CommitClock:
    def __init__(self, runner):
        lab.check_host()
        require(os.environ.get('SUITE') in SUITES and os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch'
                and runner.redis_wallet and runner.data['arm'] in
                ('intake2p', 'kafka2p', 'listen2p', 'pool2p', 'grace2p', 'prime2p', 'refresh2p',
                 'catchup2p', 'wide2p', 'lanes2p', 'reuse2p'),
                'Invalid wallet observation scope')
        self.pid = str(runner.apps['coupon'].pid)
        self.path = runner.directory / 'wallet-observation'
        self.path.mkdir()
        settings = self.path / 'commits.jfc'
        self.sample = sampling()
        config = SETTINGS
        sources = [str(lab.ROOT / 'perf/chain/WalletCommitClock.java')]
        if self.sample:
            config = config.replace('</configuration>', SAMPLE_EVENT + '</configuration>')
            sources.append(str(lab.ROOT / 'perf/chain/CheckoutProfile.java'))
        settings.write_text(config, encoding='utf8')
        lab.execute(['javac', '-proc:none', '-d', str(self.path), *sources])
        lab.execute(['jcmd', self.pid, 'JFR.start', 'name=commits', 'settings=' + str(settings), 'maxsize=64m'])

    def read(self, template, row, epoch):
        recording = self.path / 'commits.jfr'
        try:
            lab.execute(['jcmd', self.pid, 'JFR.dump', 'name=commits', 'filename=' + str(recording)])
            lines = lab.execute(['java', '-XX:ActiveProcessorCount=1', '-Xmx96m', '-cp', str(self.path),
                                 'WalletCommitClock', str(recording), str(template)])
            marks = parse_marks(lines)
            if self.sample:
                span = sample_span(row)
                samples = lab.execute(['java', '-XX:ActiveProcessorCount=1', '-Xmx160m', '-cp', str(self.path),
                                       'CheckoutProfile', str(recording), str(epoch), str(epoch + span)], timeout=60)
                row['execution'] = dict(duration_ms=span, groups=java_samples(samples))
            return marks
        finally:
            recording.unlink(missing_ok=True)


def parse_marks(lines):
    marks = {}
    for line in lines.splitlines():
        claim, observed = map(int, line.split())
        require(claim > 0 and observed > 0 and claim not in marks, 'Duplicate or invalid wallet commit mark')
        marks[claim] = observed
    return marks


def summarize_slow_writes(row, driver, wallets, marks, margin):
    evidence = dict(fresh=0, reused=0, committed=0, late_commit=0, late_receipt=0)
    seen = set()
    for index, elapsed, reused in driver['slow_writes']:
        require(type(index) is int and 0 <= index < len(driver['samples']) and index not in seen
                and type(reused) is bool and math.isfinite(elapsed) and elapsed > 100, 'Invalid slow socket handoff')
        seen.add(index)
        buyer, sent, finished, receipt = driver['samples'][index]
        evidence['reused' if reused else 'fresh'] += 1
        if receipt is not None:
            require(sent + elapsed <= finished + .001, 'Socket write completed after receipt')
            evidence['late_receipt'] += int(finished - sent > 500)
        if buyer in wallets:
            evidence['committed'] += 1
            upper = marks[wallets[buyer]] - driver['epoch'] + margin
            evidence['late_commit'] += int(upper - sent > 500)
    require(all(row['writes']['connections'][k]['over_100ms'] == evidence[k] for k in ('fresh', 'reused')),
            'Slow socket handoffs do not match transport counters')
    return evidence


def summarize_commits(row, driver, wallets, marks):
    require(len(marks) == len(wallets) == row['wallet_rows'] and set(marks) == set(wallets.values()),
            'Commit evidence differs from the original wallet IDs')
    wall, mono = driver['wall_span_ms'], driver['monotonic_span_ms']
    require(type(driver['epoch']) is int and type(wall) is int and wall >= 0 and math.isfinite(mono) and mono >= 0,
            'Invalid receipt clocks')
    skew = abs(wall - mono)
    margin = 1 + math.ceil(skew)
    rate, seconds = row['rate'], row['seconds']
    bins = [0] * seconds
    actual, scheduled = [], []
    reads = set(driver.get('read_indices', []))
    require(len(reads) == len(driver.get('read_indices', [])) <= driver.get('pending', 0)
            and (not reads or not row.get('intake_only'))
            and all(type(i) is int and 0 <= i < len(driver['samples']) and driver['samples'][i][3] is not None
                    for i in reads), 'Invalid wallet read evidence')
    read_leads = []
    direct_lag, poll_lag = [], []
    late_receipts = 0
    last = 0
    for index, (buyer, sent, finished, receipt) in enumerate(driver['samples']):
        claim = wallets.get(buyer)
        if receipt is not None:
            require(int(receipt) == claim, 'Receipt and commit identity mismatch')
        if claim is None:
            continue
        upper = marks[claim] - driver['epoch'] + margin
        require(upper >= sent, f'Wallet callback precedes request by {sent - upper:.3f} ms')
        if not row.get('intake_only') and receipt is not None:
            lead = upper - margin - finished
            if lead > margin:
                require(index in reads, f'Direct success precedes wallet callback by {lead:.3f} ms')
                read_leads.append(lead)
            delays = poll_lag if index in reads else direct_lag
            delays.append(max(0, margin - lead))
            if upper - sent <= 500 < finished - sent:
                late_receipts += 1
        actual.append(upper - sent)
        scheduled.append(upper - index * 1000 / rate)
        last = max(last, upper)
        if upper < seconds * 1000:
            bins[upper // 1000] += 1
    require(len(actual) == len(marks), 'Unmatched wallet commit')
    complete = row['launched'] == row['planned'] == len(actual) and not row['stop'] and not row['failures']
    return dict(count=len(actual), clock_skew_ms=round(skew, 4), margin_ms=margin,
                slow_writes=summarize_slow_writes(row, driver, wallets, marks, margin),
                direct_receipts=len(direct_lag), polled_receipts=len(poll_lag),
                direct_after_commit_ms=claims.quantiles(direct_lag), polled_after_commit_ms=claims.quantiles(poll_lag),
                late_receipts_after_timely_commit=late_receipts,
                read_before_callback=len(read_leads), max_read_lead_ms=round(max(read_leads, default=0), 3),
                sent_to_commit_ms=claims.quantiles(actual), planned_to_commit_ms=claims.quantiles(scheduled),
                sent_half=sum(v <= 500 for v in actual), planned_half=sum(v <= 500 for v in scheduled),
                window_commits=bins, tail_count=len(actual) - sum(bins),
                window_tps=round(sum(bins) / seconds, 3) if complete else None,
                drain_ms=max(0, last - seconds * 1000) if complete else None)


def verify(row):
    sample = row['wallet_clock']
    bins = sample['window_commits']
    count = sample['count']
    slow = sample['slow_writes']
    require(all(row['writes']['connections'][k]['over_100ms'] == slow[k] for k in ('fresh', 'reused'))
            and 0 <= slow['late_commit'] <= slow['committed'] <= min(count, slow['fresh'] + slow['reused'])
            and slow['late_commit'] <= count - sample['sent_half']
            and 0 <= slow['late_receipt'] <= slow['fresh'] + slow['reused'] <= row['launched'],
            'Inconsistent slow socket overlap')
    replies = 0 if row.get('intake_only') else row['observed_delivered']
    require(0 <= sample['direct_receipts'] <= replies == sample['direct_receipts'] + sample['polled_receipts']
            and 0 <= sample['read_before_callback'] <= sample['polled_receipts'] <= row.get('polls', 0)
            and 0 <= sample['late_receipts_after_timely_commit'] <= min(replies, sample['sent_half']),
            'Delivery receipt counts disagree with wallet observations')
    require(count == row['wallet_rows'] == sum(bins) + sample['tail_count']
            and len(bins) == row['seconds'] and all(type(v) is int and v >= 0 for v in bins)
            and 0 <= sample['planned_half'] <= sample['sent_half'] <= count
            and (sample['max_read_lead_ms'] > 0 if sample['read_before_callback'] else sample['max_read_lead_ms'] == 0)
            and sample['clock_skew_ms'] >= 0 and sample['margin_ms'] >= 1 + sample['clock_skew_ms'],
            'Invalid wallet clock evidence')
    complete = row['launched'] == row['planned'] == count and not row['stop'] and not row['failures']
    require(sample['window_tps'] == (round(sum(bins) / row['seconds'], 3) if complete else None)
            and ((complete and sample['drain_ms'] >= 0) or (not complete and sample['drain_ms'] is None)),
            'Incomplete stage cannot establish wallet throughput')
    return (complete and sample['clock_skew_ms'] <= 5 and sample['drain_ms'] <= 1000
            and sample['planned_half'] * 100 >= row['planned'] * 99)
