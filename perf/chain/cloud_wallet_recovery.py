import os
import re
import time
from contextlib import ExitStack, contextmanager

import cloud_checkout as lab
import cloud_direct_wallet as trial
from cloud_checkout import require


FIRST = 807000000
MODE = 'component-wallet-restart'


def private_container(name, suffix):
    lab.check_host()
    require(os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch' and os.getenv('SUITE') == MODE
            and re.fullmatch('checkout-[0-9a-f]{12}', name) and suffix in ('1', '2', '3', 'redis'),
            'Expected an isolated wallet drill')
    image = 'redis:7.2-alpine' if suffix == 'redis' else 'apache/kafka:3.7.2'
    fields = lab.execute(['docker', 'inspect', '--format', '{{.Id}} {{.HostConfig.NetworkMode}} {{.Config.Image}}',
                          name + '-' + suffix]).split()
    require(len(fields) == 3 and re.fullmatch('[0-9a-f]{64}', fields[0]) and fields[1:] == [name, image],
            'Unexpected recovery container')
    return fields[0]


@contextmanager
def broker_outage(name):
    with ExitStack() as stack:
        for node in ('1', '2', '3'):
            cid = private_container(name, node)
            lab.execute(['docker', 'pause', cid])
            stack.callback(lab.execute, ['docker', 'unpause', cid])
        yield


def redis_identity(cid):
    output = lab.execute(['docker', 'exec', cid, 'redis-cli', '--raw', 'INFO', 'server'])
    require('run_id:' in output, 'Missing Redis process evidence')
    return next(line[7:] for line in output.splitlines() if line.startswith('run_id:'))


def restart_redis(name):
    cid = private_container(name, 'redis')
    original = redis_identity(cid)
    lab.execute(['docker', 'restart', '--timeout', '10', cid], timeout=35)
    cli = ['docker', 'exec', cid, 'redis-cli', '--raw']
    lab.until(lambda: lab.execute([*cli, 'PING']) == 'PONG', 20, 'Redis did not resume')
    require(redis_identity(cid) != original and lab.execute([*cli, 'CONFIG', 'SET', 'appendfsync', 'always']) == 'OK'
            and lab.execute([*cli, 'CONFIG', 'GET', 'appendonly']).splitlines() == ['appendonly', 'yes'],
            'Redis was not restarted with the original AOF')


def check_receipt(receipt, state):
    require(receipt and receipt.get('state') == state and receipt.get('claimId') == receipt.get('userCouponId'),
            'Unexpected recovery receipt')
    return trial.identity(receipt['claimId'])


def verify_recovery_counts(observation, cold):
    require(observation['inserted'] == 1 and observation['wallet_rows'] == 2
            and observation['remaining'] == 1 and observation['pending'] == 0, 'Wallet recovery imbalance')
    sent, fetched = observation['sent'], observation['fetched']
    require(sent == observation['redrives'] and observation['deferred'] == 0, 'Unconfirmed recovery send')
    if cold:
        require(observation['blocked'] >= 1 and sent == fetched == 1 and observation['stale'] == 0,
                'Missing send must recover with precisely one grant delivery')
    else:
        require(sent <= 1 and 1 <= fetched <= 2 and fetched - sent in (0, 1)
                and observation['stale'] == fetched - 1, 'Unexpected replay after ambiguous send')


class RecoveryTrial(trial.WalletTrial):
    def client_environment(self):
        return super().client_environment() | {'WALLET_RESTART': 'true'}

    def read(self, template, buyer, expected):
        received = self.invoke('--recovery', 'read', buyer, template)
        require(check_receipt(received, 'DELIVERED') == expected, 'Recovery changed the granted ID')

    def submit(self, template, buyer):
        return self.invoke('--recovery', 'submit', buyer, template)

    def wait_for_wallet(self, template, count):
        query = f'SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id={template}'
        lab.until(lambda: self.sql(query) == str(count), 40, 'Wallet did not reach its expected balance')
        self.drain_redis_wallet(template)

    def run_drill(self):
        require(not lab.SECOND_STACK and os.getenv('CHECKOUT_SECOND_STACK') == 'false'
                and os.getenv('SUITE') == MODE and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch',
                'The recovery drill requires a new isolated stack')
        self.data['variant'] = 'wallet-restart'
        self.prepare_wallet()
        require(self.data['queue_assignment'] == [1, 1], 'Expected two wallet consumers')
        self.data['cases'] = {}
        for case in ('cold', 'warm'):
            self.exercise_outage(case)
        self.data['passed'] = True
        self.phase('finished')

    def start_issuer(self, name):
        self.directory = self.directory / name
        self.directory.mkdir()
        self.start_service('coupon', 'coupon', lab.PORTS['coupon'], [])

    def delivery_assigned(self):
        return lab.assignments(lab.fetch(lab.PORTS['coupon'], 'prometheus'), 'coupon-wallet-grant-v1-group') == [1, 1]

    def wait_for_groups(self, phase):
        try:
            lab.until(lambda: self.ready() and self.delivery_assigned(), 60, phase + ' groups not ready')
        finally:
            print('Issuer readiness', phase, self.data.get('guards'), self.data.get('assignment'), flush=True)

    def exercise_outage(self, case):
        cold = case == 'cold'
        self.phase('committed voucher before outage')
        template = trial.identity(self.invoke('--recovery', 'create', FIRST)['template'])
        first = check_receipt(self.submit(template, FIRST), 'PENDING')
        self.wait_for_wallet(template, 1)
        self.read(template, FIRST, first)
        if cold:
            self.phase('fresh issuer without cached producer metadata')
            lab.stop_app(self.apps['coupon'])
            self.start_issuer('cold-producer')
            self.wait_for_groups('fresh producer')
        submitted = self.issuer_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'))
        self.phase('brokers paused before allocation')
        with broker_outage(self.name):
            second = check_receipt(self.submit(template, FIRST + 1), 'PENDING')
            require(first != second, 'Duplicate grant ID')
            before = self.verify_redis_template(template, 3, {FIRST: first}, FIRST, 2)
            require(before['wallet_rows'] == 1 and before['pending_grants'] == 1 and before['redis_grants'] == 2,
                    'Did not intercept a grant before its wallet transaction')
            paused = self.issuer_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'))
            blocked = paused['redis_kafka_deferred'] - submitted['redis_kafka_deferred']
            require(paused['redis_kafka_sent'] == submitted['redis_kafka_sent'], 'Unexpected broker confirmation during outage')
            print('Interrupted producer', case, 'deferred', blocked, flush=True)
            app = self.apps['coupon']
            require(app.poll() is None and app.pid == self.pids['coupon'], 'Expected the original isolated producer')
            app.kill()
            app.wait(timeout=10)
        self.phase('restart Redis and recover the outstanding grant')
        restart_redis(self.name)
        start = time.monotonic()
        self.start_issuer('restarted-' + case)
        healthy_ms = round((time.monotonic() - start) * 1000)
        lab.until(self.delivery_assigned, 60, 'Wallet partitions not assigned')
        assigned_ms = round((time.monotonic() - start) * 1000)
        self.wait_for_wallet(template, 2)
        self.read(template, FIRST, first)
        self.read(template, FIRST + 1, second)
        resumed_ms = round((time.monotonic() - start) * 1000)
        require(check_receipt(self.submit(template, FIRST + 1), 'DELIVERED') == second, 'Replay minted a new voucher')
        unknown = self.submit(template, FIRST + 2)
        require(unknown and unknown.get('state') == 'UNKNOWN' and unknown.get('claimId') is None
                and unknown.get('userCouponId') is None, 'Old activity granted stock after a process change')
        previous = self.verify_redis_template(template, 3, {FIRST: first, FIRST + 1: second}, FIRST, 2)
        counters = self.issuer_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'))
        observation = dict(healthy_ms=healthy_ms, assigned_ms=assigned_ms, resume_ms=resumed_ms,
                           wallet_rows=previous['wallet_rows'], remaining=previous['redis_remaining'],
                           pending=previous['pending_grants'], inserted=counters['redis_wallet_inserted_rows'],
                           redrives=counters['redis_kafka_redrive'], fetched=counters['redis_kafka_fetched'],
                           sent=counters['redis_kafka_sent'], stale=counters['redis_kafka_replayed_or_stale'],
                           deferred=counters['redis_kafka_deferred'], blocked=blocked)
        self.data['cases'][case] = observation
        self.save()
        print('Recovery evidence', case, observation, flush=True)
        self.wait_for_groups('restarted ' + case)
        observation['all_ready_ms'] = round((time.monotonic() - start) * 1000)
        later = self.issuer_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'))
        for key, counter in [('redrives', 'kafka_redrive'), ('fetched', 'kafka_fetched'), ('sent', 'kafka_sent'),
                             ('stale', 'kafka_replayed_or_stale'), ('deferred', 'kafka_deferred'),
                             ('inserted', 'wallet_inserted_rows')]:
            observation[key] = later['redis_' + counter]
        self.save()
        print('Recovery after all groups ready', case, observation, flush=True)
        verify_recovery_counts(observation, cold)
        self.phase('new activity with new Redis identity')
        fresh = trial.identity(self.invoke('--recovery', 'create', FIRST + 3)['template'])
        third = check_receipt(self.submit(fresh, FIRST + 3), 'PENDING')
        self.wait_for_wallet(fresh, 1)
        self.read(fresh, FIRST + 3, third)
        current = self.verify_redis_template(fresh, 3, {FIRST + 3: third}, FIRST + 3, 1)
        require(current['wallet_rows'] == 1 and current['redis_remaining'] == 2 and not current['pending_grants'],
                'Fresh allocation did not reconcile')
        observation.update(recovered=1, preserved=1, frozen=1, fresh=1)
        print('Wallet recovery verified', case, observation, flush=True)


if __name__ == '__main__':
    lab.check_host()
    with ExitStack() as resources:
        RecoveryTrial(resources, 'kafka2p').run_drill()
