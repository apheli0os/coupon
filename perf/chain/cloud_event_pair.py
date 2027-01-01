import json
import os
import time
from contextlib import ExitStack

import cloud_background
import cloud_checkout as lab
import cloud_paths
from cloud_checkout import require
from cloud_orders import wait_for_reuse
from cloud_wallet_capacity import ACK_PAIR, EVENT_PAIR, IDLE_PAIR, WalletCapacityCheckout, require_mode, stage_stop_reasons


PROFILES = {EVENT_PAIR: ('baseline', 'batch'), ACK_PAIR: ('ack', 'baseline'), IDLE_PAIR: ('baseline', 'idle')}
TRIALS = {EVENT_PAIR: 'batch', ACK_PAIR: 'ack', IDLE_PAIR: 'idle'}
PROBES = (10, 20)


def valid_offsets(offsets, empty, expected=0):
    return (isinstance(offsets, dict) and set(offsets) == set(cloud_background.TOPICS)
            and all(isinstance(offsets[k], list) and len(offsets[k]) == 8 and all(type(v) is int and v >= 0 for v in offsets[k])
                    for k in cloud_background.TOPICS) and sum(offsets['legacy']) == sum(offsets['sql']) == 0
            and (sum(offsets['current']) == 0 if empty else sum(offsets['current']) >= expected))


def validate_arms(control, trial):
    require(control.get('passed') is True and trial.get('passed') is True, 'Both arms must reconcile')
    for key in ('revision', 'partitions', 'cpu_set', 'durability', 'inflight_limit', 'payment_priority', 'sales_policy'):
        require(control.get(key) is not None and control[key] == trial.get(key), 'Mismatched event comparison: ' + key)
    suite = control.get('experiment')
    require(suite in PROFILES and trial.get('experiment') == suite and control['batch_profile'] == 'baseline'
            and trial['batch_profile'] == TRIALS[suite], 'Unexpected comparison arms')
    require((control['outbox_wake_delay_ms'], trial['outbox_wake_delay_ms']) ==
            (25, 75 if suite == EVENT_PAIR else 25), 'Unexpected outbox delays')
    if suite == IDLE_PAIR:
        require(control.get('background_order_flags') == cloud_background.settings(False)
                and trial.get('background_order_flags') == cloud_background.settings(True), 'Unexpected background settings')
        for arm in (control, trial):
            idle, orders = arm.get('idle_consumers'), sum((r.get('final_counts') or {}).get('orders', 0) for r in arm['stages'])
            act = idle.get('activity') if isinstance(idle, dict) else None
            require(isinstance(idle, dict) and isinstance(idle.get('seconds'), (int, float)) and idle['seconds'] >= 4
                    and isinstance(act, dict) and set(act) == set(cloud_background.GROUPS)
                    and all(isinstance(act[k], dict) and type(act[k].get('fetch')) is int and act[k]['fetch'] > 0 for k in cloud_background.GROUPS)
                    and valid_offsets(arm.get('empty_offsets'), True) and valid_offsets(arm.get('end_offsets'), False, orders),
                    'Incomplete idle consumer or topic offset evidence')


def event_counts(row):
    delta = row['delta']
    sql = row['sql_statements']
    commits = {schema: sql.get('mall_' + schema + ':COMMIT:other', {}).get('count')
               for schema in ('coupon', 'seckill', 'order')}
    confirmed = row['timers']['order'].get('mall_order_db_connection_commit:outbox:ok', {}).get('count')
    result = dict(commits=commits, outbox_commits=confirmed, sales_fast_batches=delta['sales_batches'],
                  sales_fast_rows=delta['sales_rows'], sales_rereads=delta['sales_rereads'],
                  mixed_ack=cloud_paths.verify_mixed_ack(row, bool(row['batch_enabled'])))
    for key in ('ack_batches', 'ack_rows', 'sales_entry_batches', 'sales_entry_messages'):
        require(type(delta[key]) is int and delta[key] >= 0, 'Event counter reset: ' + key)
        result[key] = delta[key]
    return result


def paired_rates(control, trial):
    validate_arms(control, trial)

    def qualifying(data):
        rates = {}
        for row in data['stages']:
            if row['kind'] != 'probe' or not lab.eligible(row) or stage_stop_reasons(row):
                continue
            require(row['cost_evidence']['complete'] and row['owner_result_reads'] >= row['paid'],
                    'Checkout observations or order owner reads incomplete')
            require(row['rate'] in PROBES and row['rate'] not in rates, 'Repeated or unexpected probe rate')
            mixed = data['batch_profile'] in ('batch', 'ack')
            require(row['batch_enabled'] == mixed, 'Swapped event observations')
            counts = row['event_counts']
            require(all(isinstance(v, int) and v > 0 for v in counts['commits'].values())
                    and (counts['outbox_commits'] or 0) > 0, 'Missing transaction observations')
            require((counts['sales_fast_rows'] > 0) == (data['batch_profile'] == 'batch'), 'Unexpected sales fast path')
            require((counts['mixed_ack']['rounds'] > 0) == mixed, 'Mixed writer mismatch')
            require(0 < counts['ack_batches'] <= counts['ack_rows']
                    and 0 < counts['sales_entry_batches'] <= counts['sales_entry_messages']
                    and counts['sales_entry_messages'] >= row['paid'], 'Unverified event batches')
            if data['experiment'] == IDLE_PAIR:
                require(isinstance(row.get('consumer_seconds'), (int, float)) and row['consumer_seconds'] > 0
                        and row.get('consumer_activity') == cloud_background.stage(row),
                        'Incomplete background consumer observations')
            rates[row['rate']] = row
        return rates

    a, b = qualifying(control), qualifying(trial)
    shared = sorted(a.keys() & b.keys())
    for rate in shared:
        left, right = a[rate], b[rate]
        require((left['seconds'], left['paid']) == (right['seconds'], right['paid']),
                'Mismatched checkout populations')
    return shared


def counter(payload, name):
    value = lab.value(payload, name + '_total')
    require(value is not None and value >= 0 and value.is_integer(), 'Invalid event counter: ' + name)
    return int(value)


class EventTrial(WalletCapacityCheckout):
    def __init__(self, stack, profile, suite):
        require(suite in PROFILES and profile in PROFILES[suite], 'Unknown event arm')
        self.experiment = suite
        self.arm = profile
        self.enabled = profile in ('batch', 'ack')
        self.idle_pair = suite == IDLE_PAIR
        super().__init__(stack)
        if self.idle_pair:
            self.data['background_order_flags'] = cloud_background.settings(profile == 'idle')
            self.fetch_times = []

    def resolve_profile(self):
        return self.arm

    def check_mode(self):
        require_mode(self.experiment)

    def schedule(self):
        return [s for s in super().schedule() if s[0] != 'probe' or s[1] in PROBES]

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if self.idle_pair and service == 'order':
            options.extend(self.data['background_order_flags'])
        return options

    def launch(self):
        super().launch()
        if self.idle_pair:
            self.phase('idle consumer baseline')
            before, start = cloud_background.counters(lab.fetch(self.ports['order'], 'prometheus')), time.monotonic()
            time.sleep(4)
            self.check_apps()
            after = cloud_background.counters(lab.fetch(self.ports['order'], 'prometheus'))
            self.data.update(idle_consumers=cloud_background.idle(before, after, time.monotonic() - start),
                             empty_offsets=cloud_background.observe_offsets(self.name))
            self.save()

    def observed_order_counters(self, payload):
        values = super().observed_order_counters(payload)
        values.update(cloud_paths.mixed_ack_counts(payload, self.enabled))
        values.update(ack_batches=counter(payload, 'mall_order_outbox_ack_batches'),
                      ack_rows=counter(payload, 'mall_order_outbox_ack_rows'))
        if self.idle_pair:
            self.fetch_times.append(time.monotonic())
            values.update(cloud_background.counters(payload))
        return values

    def counters(self):
        counts = super().counters()
        sales = lab.fetch(self.ports['seckill'], 'prometheus')
        counts.update(cloud_paths.sales_counters(sales, self.arm == 'batch'))
        counts.update(sales_entry_batches=counter(sales, 'mall_seckill_sales_entry_batches'),
                      sales_entry_messages=counter(sales, 'mall_seckill_sales_entry_messages'))
        return counts

    def run(self):
        super().run()
        self.data['passed'] = False
        for row in self.data['stages']:
            row['sales_links'] = cloud_paths.verify_sales_links(
                self.sql, row, row['final_counts']['orders'], row['verified_payments'])
        if self.idle_pair:
            self.phase('order topic isolation check')
            self.data['end_offsets'] = cloud_background.observe_offsets(
                self.name, sum(row['final_counts']['orders'] for row in self.data['stages']))
        self.data['passed'] = True

    def measure(self, index, kind, rate, seconds):
        if self.idle_pair:
            self.fetch_times.clear()
        row = super().measure(index, kind, rate, seconds)
        row['batch_enabled'] = self.enabled
        row['event_counts'] = event_counts(row)
        if self.idle_pair:
            require(len(self.fetch_times) == 2 and self.fetch_times[1] > self.fetch_times[0], 'Incomplete consumer interval')
            row['consumer_seconds'] = round(self.fetch_times[1] - self.fetch_times[0], 3)
            row['consumer_activity'] = cloud_background.stage(row)
        return row


def main():
    suite = os.getenv('SUITE')
    require(suite in PROFILES, 'Unsupported event comparison')
    require_mode(suite)
    result = dict(revision=os.environ['GITHUB_SHA'], experiment=suite, stages=[], arms={}, passed=False)
    try:
        for profile in PROFILES[suite]:
            if result['arms']:
                ephemeral = tuple(map(int, lab.Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
                wait_for_reuse(lab.LAB_PORTS, ephemeral)
            with ExitStack() as stack:
                runner = EventTrial(stack, profile, suite)
                result['arms'][profile] = runner.data
                try:
                    runner.run()
                    require(runner.data['passed'], 'No verified checkout tier for ' + profile)
                except Exception:
                    runner.diagnostics()
                    raise
        result['matched_rates'] = paired_rates(result['arms']['baseline'], result['arms'][TRIALS[suite]])
        require(result['matched_rates'], 'No matched event cost sample')
        result.update(phase='finished', passed=True)
        print('Verified event comparison', result['matched_rates'], flush=True)
    finally:
        lab.OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        lab.OUTPUT.write_text(json.dumps(result, allow_nan=False), encoding='utf-8')


if __name__ == '__main__':
    main()
