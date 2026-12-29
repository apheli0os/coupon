import argparse
import json
import os
import sys
from contextlib import ExitStack

import cloud_checkout as lab
import cloud_claims as claims
import cloud_expiry
import cloud_issuer_threads as issuer


def verify_writes(row):
    if row['audit_passed'] and row['paid']:
        lab.require(row['delta']['wallet_bound'] >= row['paid'] and row['delta']['ledger_inserts'] >= row['paid'],
                    'Paid cohort did not exercise both write paths')


class IssuerCheckout(lab.Runner):
    def __init__(self, stack, arm, profile='64x128', wait_ms=12, buckets=1):
        lab.require(buckets == 1 or (buckets == 2 and arm == 'issued'), 'Unexpected protected coupon bucket setting')
        lab.require(wait_ms in (0, 12), 'Unsupported issuer wait')
        lab.require(profile in ('64x128', '64x256', '128x256') and (arm == 'issued' or profile == '64x128'),
                    'Unsupported protected profile')
        lab.require(arm in ('mapper', 'prepared', 'separate', 'combined', 'issued'), 'Unknown issuer comparison')
        preflight = arm in ('separate', 'combined', 'issued')
        super().__init__(stack, 1 if preflight else 8, 'warmed')
        self.data['issuer_sql'] = arm
        self.data['wallet_stack'] = os.environ.get('ISSUER_WALLET_STACK') == 'true'
        if self.data['wallet_stack']:
            lab.require(arm == 'issued' and buckets == 2 and profile == '64x256' and wait_ms == 12
                        and not lab.SECOND_STACK, 'Unexpected protected wallet settings')
        if arm == 'issued':
            self.data['buckets'] = buckets
            self.data['issuer_view'] = buckets == 2
            self.data['issuer_span'] = 4 if buckets == 2 else 0
            self.data['issuer_redo_mib'] = issuer.ISSUER_REDO_MIB
            self.data['issuer_initial_mib'] = 384
            self.data['issuer_producer_ms'] = issuer.ISSUER_PRODUCER_WAIT
        self.data.update(issuer_profile=profile, issuer_wait_ms=wait_ms)
        self.prepared = arm != 'mapper'
        if preflight:
            self.data['preflight_mode'] = 'combined' if arm == 'issued' else arm

    def service_options(self, service, name, port):
        base = super().service_options(service, name, port)
        if service == 'coupon' and self.prepared:
            base += ['--mall.coupon.issue.prepared-wallet=true', '--mall.coupon.issue.prepared-ledger=true']
            if self.data.get('preflight_mode'):
                base += ['--mall.coupon.issue.batch-quota-read=true', '--mall.coupon.issue.optimistic-confirm=true',
                         '--mall.coupon.reconcile-bound-pages=true',
                         '--mall.coupon.issue.combined-preflight=' + str(self.data['preflight_mode'] == 'combined').lower()]
            if self.data.get('issuer_sql') == 'issued':
                width, threads = self.data['issuer_profile'].split('x')
                if self.data.get('wallet_stack'):
                    base.append('--mall.coupon.issue.combine-wallets=true')
                base.append('--mall.coupon.issue.revocation-wait-us=1000')
                base.append(issuer.view_option(self.data.get('issuer_view', False)))
                base.append(issuer.producer_option(issuer.ISSUER_PRODUCER_WAIT))
                base += issuer.routing_options(self.data.get('issuer_span', 0))
                base.append('--spring.kafka.producer.compression-type=lz4')
                base.append('--mall.coupon.issue.batch-wake-size=' + str(issuer.ISSUER_WAKE_SIZE))
                base += [issuer.ISSUER_CACHE_FLAG, issuer.ISSUER_FETCH_FLAG,
                         '--server.tomcat.threads.max=' + threads, '--mall.coupon.issue.read-ahead=true',
                         '--mall.coupon.issue.reuse-created-dispatch=true', '--mall.coupon.issue.async-first-send=true',
                         '--mall.coupon.issue.reuse-verified-snapshots=true',
                         '--mall.coupon.issue.prepared-delivery-read=true',
                         '--mall.coupon.issue.first-send-capacity=128', '--mall.coupon.issue.batch-linger-ms=' + str(self.data['issuer_wait_ms']),
                         '--mall.coupon.issue.batch-size=' + width, '--mall.coupon.issue.fetch-wait-ms=75']
        return base

    def schedule(self):
        original = super().schedule()
        if self.data['issuer_sql'] != 'issued':
            return original
        lab.require(original[:2] == [('single', 1, 1), ('warmup', 5, 20)], 'Unexpected protected start')
        return [original[0], ('primer', 1, 20), ('primer', 3, 20), *original[1:]]

    def ready(self):
        return super().ready() and issuer.routing_ready(self.data.get('issuer_span', 0))

    def counters(self):
        counts = super().counters()
        coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        claims.verify_admission_arm(coupon, False)
        bound = claims.verify_wallet_arm(coupon, self.prepared)
        counts.update(claims.ledger_measurements(coupon, 'prepared' if self.prepared else 'mapper'))
        if self.data.get('preflight_mode'):
            counts.update(issuer.preflight_counters(coupon, self.data['preflight_mode']))
            counts.update(claims.reconcile_scans(coupon))
            for name in ('batch_quota_read', 'optimistic_confirm'):
                lab.require(lab.value(coupon, 'mall_coupon_issue_' + name) == 1, 'Unexpected protected quota mode')
        if self.data['issuer_sql'] == 'issued':
            if self.data.get('wallet_stack'):
                counts.update(issuer.wallet_group_counters(coupon, True))
            counts.update(issuer.dispatch_counters(coupon, True))
            self.data['issuer_bound_producer_ms'] = issuer.verify_producer(coupon, self.data['issuer_producer_ms'])
            counts.update(issuer.publisher_counters(coupon))
            if self.data['buckets'] == 2:
                counts['fresh_views'] = issuer.fresh_views(coupon)
                counts.update(issuer.credit_counters(coupon, self.data['issuer_span']))
            counts['delivery_reads'] = issuer.delivery_reads(coupon)
            counts.update(issuer.snapshot_counters(coupon, 'reuse'))
            counts.update(issuer.ahead_counters(coupon, 'ahead'))
            claims.linger_observation(coupon, self.data['issuer_wait_ms'])
            issuer.verify_issuer_fetch(coupon)
        if self.prepared:
            counts['wallet_bound'] = bound
        return counts

    def measure(self, index, kind, rate, seconds):
        if index == 1 and kind == 'primer' and self.data.get('issuer_sql') == 'issued':
            self.settle('after-cold-probe')
        row = super().measure(index, kind, rate, seconds)
        if self.prepared:
            verify_writes(row)
        if self.data.get('issuer_sql') == 'issued' and row['audit_passed']:
            if self.data['buckets'] == 2:
                issuer.verify_views(row['delta'], self.data['issuer_view'], int(row['paid'] > 0))
                issuer.verify_routing(row['delta'], self.data['issuer_span'], row['paid'])
            if self.data.get('wallet_stack'):
                lab.require(not any(value for key, value in row['delta'].items()
                                    if key.startswith('wallet_group_')), 'One-template checkout unexpectedly mixed claims')
            issuer.verify_publisher(row['delta'], row['paid'])
            lab.require(row['delta']['delivery_reads'] >= row['paid'], 'Unverified bound claim reads')
            lab.require(row['delta']['snapshot_verified'] == row['paid'] and row['delta']['snapshot_decoded'] == 0,
                        'Wallet snapshot evidence does not match protected checkout')
            lab.require(row['delta']['ahead_unavailable'] == 0, 'Read ahead failed during checkout')
            lab.require(row['delta']['dispatch_created'] == row['paid'] and row['delta']['dispatch_decoded'] == 0,
                        'Paid checkout did not use the committed first send')
        if self.data.get('preflight_mode'):
            delta = row['delta']
            lab.require(delta['preflight_failed'] == 0, 'Unexpected protected preflight failure')
            if self.data['preflight_mode'] == 'separate':
                lab.require(delta['preflight_fresh'] == delta['preflight_history'] == 0, 'Control used preflight')
        return row

    def save(self):
        output = lab.OUTPUT.with_name('checkout-issuer-' + self.data['issuer_sql'] + '.json')
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(self.data, indent=2, allow_nan=False), encoding='utf8')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--issuer-buckets', type=int, choices=(1, 2), default=1)
    parser.add_argument('--wait-ms', type=int, choices=(0, 12), default=12)
    parser.add_argument('--profile', choices=('64x128', '64x256', '128x256'), default='64x128')
    parser.add_argument('--arm', choices=('mapper', 'prepared', 'separate', 'combined', 'issued'), required=True)
    args = parser.parse_args()
    lab.check_host()
    with ExitStack() as stack:
        runner = IssuerCheckout(stack, args.arm, args.profile, args.wait_ms, args.issuer_buckets)
        try:
            runner.run()
            if args.arm == 'issued':
                runner.data['issuer_logs'] = issuer.observe_segments(runner.name, 'lz4')
                runner.save()
                cloud_expiry.observe_returns(runner)
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Stopped during', runner.data['phase'], type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)
        finally:
            lab.publish_summary(runner.data)


if __name__ == '__main__':
    main()
