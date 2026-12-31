import math
import os

import cloud_checkout as lab
import cloud_claims as claims
from cloud_checkout import require


SUITES = ('component-wallet-intake', 'component-wallet-intake-reverse')
SETTINGS = """<?xml version="1.0" encoding="UTF-8"?>
<configuration version="2.0" label="Wallet commits" description="Per-grant post-commit marks" provider="checkout">
  <event name="mall.WalletCommitted">
    <setting name="enabled">true</setting>
    <setting name="stackTrace">false</setting>
    <setting name="threshold">0 ms</setting>
  </event>
</configuration>
"""


class CommitClock:
    def __init__(self, runner):
        lab.check_host()
        require(os.environ.get('SUITE') in SUITES and os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch'
                and runner.redis_wallet and runner.data['arm'] in ('intake2p', 'kafka2p'), 'Invalid wallet observation scope')
        self.pid = str(runner.apps['coupon'].pid)
        self.path = runner.directory / 'wallet-observation'
        self.path.mkdir()
        settings = self.path / 'commits.jfc'
        settings.write_text(SETTINGS, encoding='utf8')
        lab.execute(['javac', '-d', str(self.path), str(lab.ROOT / 'perf/chain/WalletCommitClock.java')])
        lab.execute(['jcmd', self.pid, 'JFR.start', 'name=commits', 'settings=' + str(settings), 'maxsize=64m'])

    def read(self, template):
        recording = self.path / 'commits.jfr'
        lab.execute(['jcmd', self.pid, 'JFR.dump', 'name=commits', 'filename=' + str(recording)])
        try:
            lines = lab.execute(['java', '-XX:ActiveProcessorCount=1', '-Xmx96m', '-cp', str(self.path),
                                 'WalletCommitClock', str(recording), str(template)])
            return parse_marks(lines)
        finally:
            recording.unlink(missing_ok=True)


def parse_marks(lines):
    marks = {}
    for line in lines.splitlines():
        claim, observed = map(int, line.split())
        require(claim > 0 and observed > 0 and claim not in marks, 'Duplicate or invalid wallet commit mark')
        marks[claim] = observed
    return marks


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
    last = 0
    for index, (buyer, sent, finished, receipt) in enumerate(driver['samples']):
        claim = wallets.get(buyer)
        if receipt is not None:
            require(int(receipt) == claim, 'Receipt and commit identity mismatch')
        if claim is None:
            continue
        upper = marks[claim] - driver['epoch'] + margin
        require(upper >= sent, f'Wallet callback precedes request by {sent - upper:.3f} ms')
        if not row.get('intake_only') and receipt is not None and upper > finished + 2 * margin:
            lead = upper - margin - finished
            require(index in reads, f'Direct success precedes wallet callback by {lead:.3f} ms')
            read_leads.append(lead)
        actual.append(upper - sent)
        scheduled.append(upper - index * 1000 / rate)
        last = max(last, upper)
        if upper < seconds * 1000:
            bins[upper // 1000] += 1
    require(len(actual) == len(marks), 'Unmatched wallet commit')
    complete = row['launched'] == row['planned'] == len(actual) and not row['stop'] and not row['failures']
    return dict(count=len(actual), clock_skew_ms=round(skew, 4), margin_ms=margin,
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
    require(count == row['wallet_rows'] == sum(bins) + sample['tail_count']
            and len(bins) == row['seconds'] and all(type(v) is int and v >= 0 for v in bins)
            and 0 <= sample['planned_half'] <= sample['sent_half'] <= count
            and 0 <= sample['read_before_callback'] <= min(row.get('polls', 0), count)
            and (sample['max_read_lead_ms'] > 0 if sample['read_before_callback'] else sample['max_read_lead_ms'] == 0)
            and sample['clock_skew_ms'] >= 0 and sample['margin_ms'] >= 1 + sample['clock_skew_ms'],
            'Invalid wallet clock evidence')
    complete = row['launched'] == row['planned'] == count and not row['stop'] and not row['failures']
    require(sample['window_tps'] == (round(sum(bins) / row['seconds'], 3) if complete else None)
            and ((complete and sample['drain_ms'] >= 0) or (not complete and sample['drain_ms'] is None)),
            'Incomplete stage cannot establish wallet throughput')
    return (complete and sample['clock_skew_ms'] <= 5 and sample['drain_ms'] <= 1000
            and sample['planned_half'] * 100 >= row['planned'] * 99)
