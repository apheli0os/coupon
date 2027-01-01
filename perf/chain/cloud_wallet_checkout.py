import os
import secrets
from types import SimpleNamespace

import cloud_checkout as lab
import cloud_claims as claims
import cloud_direct_wallet as wallet
import cloud_expiry
import cloud_paths
from cloud_checkout import require


SUITE = 'component-wallet-checkout'
TRADE = 'component-wallet-trade'
TRADE_RATES = (10, 20, 40, 80, 160, 320)


def trade_schedule():
    return lab.boot_plan('smoke') + [('probe', rate, 30) for rate in TRADE_RATES]


def require_mode():
    lab.check_host()
    require(os.getenv('SUITE') in (SUITE, TRADE) and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch'
            and os.getenv('CHECKOUT_SECOND_STACK') == 'false' and not lab.SECOND_STACK
            and not os.getenv('CLAIM_DIRECT') and not os.getenv('CHECKOUT_ROUTE'),
            'Protected Redis wallet checkout requires its own hosted smoke stack')


class WalletCheckout(lab.Runner):
    redis_issuance = True

    def __init__(self, stack, lanes, mode):
        require_mode()
        require(mode == 'smoke' and lanes == 1, 'Only the protected single-lane smoke schedule is supported')
        super().__init__(stack, lanes, mode)
        self.data.update(experiment=os.environ['SUITE'], await_delivery=True)
        if self.data['experiment'] == TRADE:
            self.context_key = secrets.token_hex(32)
            self.measure_stages = True
            self.data.update(first_coupon_read_ms=400, await_posting=True, merge_merchant_poll=True,
                             focused_quote=True, quote_context=True, combined_binding=True, identity_reuse=True,
                             combined_quota=True, outbox_wake_delay_ms=25)

    def run(self):
        try:
            super().run()
        finally:
            stages = self.data['stages']
            if self.data['experiment'] == TRADE and stages and all(s.get('expiry_confirmed') for s in stages):
                cloud_expiry.observe_returns(self)

    def schedule(self):
        return trade_schedule() if self.data['experiment'] == TRADE else super().schedule()

    def dependencies(self):
        super().dependencies()
        cli = ['docker', 'exec', self.redis, 'redis-cli', '--raw', 'CONFIG']
        require(lab.execute([*cli, 'SET', 'appendfsync', 'always']) == 'OK'
                and lab.execute([*cli, 'GET', 'appendfsync']).splitlines() == ['appendfsync', 'always'],
                'Redis wallet requires synchronous AOF')
        self.data['durability']['redis'] = 'AOF always'
        self.sql((lab.ROOT / 'perf/chain/redis-wallet.sql').read_text(encoding='utf8'))

    def service_environment(self, service):
        env = super().service_environment(service)
        if self.data['experiment'] == TRADE and service in ('coupon', 'seckill'):
            env = dict(env, MALL_QUOTE_CONTEXT_KEY=self.context_key)
        if service != 'coupon':
            return env
        return env | {k: os.environ[k] for k in ('GITHUB_ACTIONS', 'RUNNER_ENVIRONMENT')} | dict(KAFKA_CONCURRENCY='2')

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if self.data['experiment'] == TRADE:
            if service in ('coupon', 'seckill'):
                options.append('--mall.checkout.quote-context.enabled=true')
            if service in ('coupon', 'seckill', 'order'):
                options.append('--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true')
            if service == 'gateway':
                options += ['--mall.gateway.combined-quota.enabled=true', '--mall.gateway.identity-cache.enabled=true']
            if service == 'coupon':
                options.append('--mall.coupon.lock.combined-prefetch=true')
            if service == 'seckill':
                options += ['--mall.seckill.result.await-creation=true', '--mall.seckill.result.extended-wait-percent=100']
            if service == 'order':
                options += ['--mall.order.coupon.guarded-bind=true', '--mall.order.outbox-wake-delay-ms=25']
                options[options.index('--mall.order.payment.merchant-batch-size=8')] = '--mall.order.payment.merchant-batch-size=16'
        if service == 'coupon':
            options[options.index('--spring.profiles.active=dev')] = '--spring.profiles.active=dev,redis-wallet-trial'
            options.extend(['--mall.coupon.redis-wallet.kafka=true', '--mall.coupon.redis-wallet.partitions=2'])
        return options

    def driver_environment(self):
        env = super().driver_environment()
        if self.data['experiment'] == TRADE:
            env['CHECKOUT_QUOTE_CONTEXT'] = 'true'
        keys = ('SUITE', 'RUNNER_OS', 'RUNNER_ENVIRONMENT', 'GITHUB_EVENT_NAME')
        return env | {k: os.environ[k] for k in keys} | dict(CHECKOUT_REDIS_ISSUANCE='true')

    def ready(self):
        if not super().ready():
            return False
        payload = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        self.data['wallet_assignment'] = lab.assignments(payload, 'coupon-wallet-grant-v1-group')
        return self.data['wallet_assignment'] == [1, 1]

    def observed_coupon_counters(self, payload):
        counters = {'redis_' + k: lab.value(payload, 'mall_coupon_redis_wallet_total', f'operation="{k}"') or 0
                    for k in wallet.QUEUE_METRICS}
        if self.data['experiment'] == TRADE:
            counters.update(cloud_paths.quote_counters(payload, True, ('used', 'fallback')))
        return counters

    def check_wallet(self, row, receipts):
        total = row['planned']
        expected = {int(item[0]): int(item[2]) for item in receipts}
        partial = row.get('paid', total) < total and row.get('status') == 'incomplete'
        require(len(receipts) == len(expected) == row.get('paid', total)
                and (partial or len(receipts) == total), 'Missing original checkout identities')
        template = wallet.identity(row['template'])
        snapshot = claims.ClaimRunner.template_evidence(self, template)
        _, proof = wallet.redis_wallet_evidence(self, snapshot, template, total, expected,
                                               row['first'], total, checkout=True, include_unused=partial)
        issued = row['final_counts']['wallet'] if partial else total
        require(proof['redis_grants'] == proof['wallet_rows'] == issued and not proof['pending_grants']
                and proof['redis_remaining'] == total - issued, 'Redis grants do not match the checkout cohort')
        row.update(proof)

    def inventory(self, row, receipts):
        if not super().inventory(row, receipts):
            return False
        self.check_wallet(row, receipts)
        return True

    def measure(self, index, kind, rate, seconds):
        row = super().measure(index, kind, rate, seconds)
        if row.get('status') == 'incomplete' and self.data['experiment'] == TRADE:
            require(row['template_closed'], 'Failed to stop new grants on an incomplete stage')
            return row
        require(row['audit_passed'] and row['template_closed'] and row['paid'] == row['planned'],
                'Unreconciled checkout for the Kafka wallet')
        wallet.verify_queue(row, True)
        return row

    def closed(self, row):
        if not super().closed(row):
            return False
        self.check_wallet(row, self.expected_receipts[row['activity']])
        wallet.verify_queue(row, True)
        print('Wallet checkout verified', {key: row[key] for key in
              ('kind', 'planned', 'paid', 'verified_payments', 'redis_grants', 'wallet_rows', 'pending_grants',
               'redis_remaining', 'settlement_states', 'final_counts')}, flush=True)
        return True


if __name__ == '__main__':
    lab.run_checkout(SimpleNamespace(lanes=1, mode='smoke'), WalletCheckout)
