import argparse
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

import cloud_checkout as lab
import cloud_claims as claims
import cloud_claim_replicas as replicas
import cloud_issuer_threads as issuer

RANGES = {'withdrawal': 808000000, 'return': 809000000}
RATE = 25
SECONDS = 60


def now_ms():
    return time.time_ns() / 1000000


def transition_windows(driver, start, end):
    begin = start - driver['epoch']
    finish = end - driver['epoch']
    samples = driver['samples']
    windows = {'before': 0, 'during': 0, 'after': 0}
    for _, sent, _, claim in samples:
        if claim:
            windows['before' if sent < begin else 'during' if sent < finish else 'after'] += 1
    acknowledged = sorted(done for _, _, done, claim in samples if claim)
    gaps = [b - a for a, b in zip(acknowledged, acknowledged[1:])]
    return dict(start_ms=round(begin, 3), end_ms=round(finish, 3), receipts=windows,
                max_receipt_gap_ms=round(max(gaps, default=0), 3))


def continuous(row):
    windows = row['windows']
    receipts = windows['receipts']
    return (0 < windows['start_ms'] < windows['end_ms'] < row['seconds'] * 1000
            and min(receipts['before'], receipts['after']) >= 10 and receipts['during'] > 0
            and sum(receipts.values()) == row['quota_headers'] == row['accepted'] == row['planned']
            and row['audited'] and not row['failures'] and not row['stop'] and row['delivered'] == row['planned']
            and row['scheduled_within_500ms'] * 100 >= 99 * row['planned'] and claims.qualified(row))


class LiveHandoff(replicas.Replicas):
    def __init__(self, stack, mode):
        lab.require(mode in ('standard', 'combined'), 'Invalid continuity variant')
        super().__init__(stack, 'handoff')
        self.data.update(continuity=mode, live_writes={})
        self.combined = mode == 'combined'
        if self.combined:
            self.flags.update(optimistic_confirm=1, batch_quota_read=1)
        self.boundaries = None
        self.cohorts = []

    def service_options(self, service, name, port):
        flags = super().service_options(service, name, port)
        if self.combined and service == 'coupon':
            flags += ['--mall.coupon.issue.prepared-ledger=true', '--mall.coupon.issue.prepared-wallet=true',
                      '--mall.coupon.issue.combined-preflight=true', '--mall.coupon.reconcile-bound-pages=true']
        return flags

    def issuer_counters(self, coupon):
        counters = super().issuer_counters(coupon)
        if self.combined:
            counters.update(issuer.preflight_counters(coupon, 'combined'))
            counters.update(claims.ledger_measurements(coupon, 'prepared'))
            counters['wallet_bound'] = claims.verify_wallet_arm(coupon, True)
            lab.require(not counters['preflight_failed'], 'Combined read failed during handoff')
        return counters

    def accepted(self):
        counts = {}
        for name, port in self.members.items():
            payload = lab.fetch(port, 'prometheus')
            value = self.issuer_counters(payload)['accepted']
            lab.require(value is not None and value >= 0, 'Missing issuer registrations')
            counts[name] = int(value)
        return counts

    def run_transition(self, kind, change):
        first = RANGES[kind]
        before = self.accepted()
        row = dict(kind=kind, planned=RATE * SECONDS, rate=RATE, seconds=SECONDS, audited=False, qualified=False)
        self.data['live_writes'][kind] = row
        self.boundaries = None
        row['before_members'] = self.data['membership']
        self.save()
        with ThreadPoolExecutor(max_workers=1) as pool:
            task = pool.submit(self.issue_traffic, row, first, RATE, SECONDS)

            def receiving():
                if task.done():
                    raise RuntimeError('Load stopped before transition')
                counts = self.accepted()
                return all(counts[node] >= baseline + 15 for node, baseline in before.items())

            try:
                lab.until(receiving, 15, 'No traffic on each active issuer')
                change()
                lab.until(self.ready, 60, 'Assignment did not settle during handoff')
                row['after_members'] = self.data['membership']
            finally:
                driver = json.loads(task.result(timeout=SECONDS + 30))
                self.audit_transition(first, row, driver)
        lab.require(self.boundaries is not None, 'No live issuer change')
        final = self.accepted()
        row['surviving_registrations'] = {name: count - before.get(name, 0) for name, count in final.items()}
        row['qualified'] = continuous(row) and all(n > 0 for n in row['surviving_registrations'].values())
        self.cohorts.append((row, first, driver, int(driver['template'])))
        self.save()
        lab.require(row['audited'] and not row['stop'] and not row['failures'], 'Unresolved live cohort')
        lab.require(row['quota_headers'] == row['planned'] == row['accepted'] == row['delivered'],
                    'Missing gateway or wallet evidence during handoff')

    def audit_transition(self, first, row, driver):
        lab.require(driver['port'] == lab.PORTS['gateway'] and driver['client_limit'] == 256
                    and 0 < driver['peak'] <= 256 and re.fullmatch(r'[1-9]\d{0,18}', driver['template']),
                    'Unexpected protected issuer traffic')
        row.update({key: driver[key] for key in ('stop', 'failures', 'quota_headers', 'delay_ms', 'peak')})
        row['launched'] = len(driver['samples'])
        if self.boundaries is not None:
            row['windows'] = transition_windows(driver, *self.boundaries)
        self.save()
        template = int(driver['template'])
        if row['stop']:
            time.sleep(3)
        self.drain(template, sum(1 for item in driver['samples'] if item[3]))
        row['audited'] = super().audit_claims(row, first, driver, template)
        self.save()

    def withdraw_peer(self, peer):
        start = now_ms()
        result = super().withdraw_peer(peer)
        self.boundaries = start, now_ms()
        return result

    def observe_exit(self, command, env, sample):
        observe = super().observe_exit
        self.run_transition('withdrawal', lambda: observe(command, env, sample))

    def add_peer(self, name, worker):
        if name != 'returned':
            return super().add_peer(name, worker)
        add = super().add_peer

        def rejoin():
            start = now_ms()
            add(name, worker)
            lab.until(self.ready, 60, 'Returning issuer never became ready')
            self.boundaries = start, now_ms()

        self.run_transition('return', rejoin)

    def exercise_handoff(self):
        super().exercise_handoff()
        lab.require(len(self.cohorts) == 2, 'Missing issuer transitions')
        for cohort in self.cohorts:
            lab.require(super().audit_claims(*cohort), 'Wallet changed after handoff')
        self.data['live_rechecked'] = True
        for name, row in self.data['live_writes'].items():
            print('Live issuance', name, json.dumps(row, allow_nan=False))
        self.save()
        lab.require(all(row['qualified'] for row, *_ in self.cohorts), 'Live issuance objective missed during handoff')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=('standard', 'combined'), required=True)
    args = parser.parse_args()
    lab.check_host()
    with ExitStack() as stack:
        runner = LiveHandoff(stack, args.mode)
        try:
            runner.run()
        except Exception as error:
            runner.diagnostics()
            print('Continuity stopped during', runner.data['phase'], type(error).__name__,
                  str(error)[:120] if isinstance(error, RuntimeError) else '')
            raise SystemExit(1)
        finally:
            claims.publish_summary(runner.data)


if __name__ == '__main__':
    main()
