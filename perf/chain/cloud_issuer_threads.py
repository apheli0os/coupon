import argparse
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_claims as claims

THREAD_LIMITS = (256, 512, claims.WIDE_CLIENT)


def read_process(path):
    fields = {}
    for line in path.read_text(encoding='ascii', errors='replace').splitlines():
        key, _, value = line.partition(':')
        if key == 'Threads':
            fields['threads'] = int(value.strip())
        if key == 'VmRSS':
            size, unit = value.split()
            lab.require(unit == 'kB', 'Unexpected resident size unit')
            fields['rss_kib'] = int(size)
    lab.require(len(fields) == 2 and min(fields.values()) > 0, 'Missing JVM process counters')
    return fields


def observe(stop, path):
    readings = []
    while not stop.wait(.25):
        readings.append((time.time_ns() // 1_000_000, read_process(path)))
    return readings


def summarize(samples, start, end):
    selected = [values for instant, values in samples if start <= instant < end]
    if not selected:
        return dict(samples=0)
    return dict(samples=len(selected),
                peak_threads=max(x['threads'] for x in selected),
                peak_rss_mib=round(max(x['rss_kib'] for x in selected) / 1024, 1))


class ThreadExperiment(claims.ClaimRunner):
    def __init__(self, stack, limit):
        lab.require(limit in THREAD_LIMITS, 'Unsupported servlet budget')
        super().__init__(stack, 1, 2, False, 0, 75, None, 0, 'direct', direct_batch=64,
                         wallet='prepared', ledger='prepared', lock_plan='both')
        self.servlet_limit = limit
        self.process_samples = []
        self.data.update(variant=f'servlet-{limit}', servlet_limit=limit)

    def issue_traffic(self, row, first, rate, seconds):
        stop = threading.Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            observer = pool.submit(observe, stop, Path('/proc') / str(self.pids['coupon']) / 'status')
            try:
                raw = super().issue_traffic(row, first, rate, seconds)
            finally:
                stop.set()
            readings = observer.result(timeout=5)
        self.process_samples = readings
        return raw

    def audit_claims(self, row, first, driver, template):
        passed = super().audit_claims(row, first, driver, template)
        start = driver['epoch']
        end = start + row['seconds'] * 1000
        if driver['stop']:
            end = start + max((item[2] for item in driver['samples']), default=0)
        row['process_envelope'] = summarize(self.process_samples, start, end)
        self.process_samples = []
        if passed and not row.get('stop'):
            lab.require(row['process_envelope']['samples'] >= row['seconds'] * 2, 'Missing process observations')
        return passed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--threads', type=int, choices=THREAD_LIMITS, required=True)
    args = parser.parse_args()
    lab.check_host()
    with ExitStack() as stack:
        runner = ThreadExperiment(stack, args.threads)
        try:
            runner.run()
        except Exception as error:
            runner.diagnostics()
            print('Thread comparison stopped during', runner.data['phase'], type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)
        finally:
            claims.publish_summary(runner.data)


if __name__ == '__main__':
    main()
