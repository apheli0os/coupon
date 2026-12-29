from cloud_checkout import require

COUNTS = ('launched', 'finished', 'fresh', 'reused', 'responses', 'failures')
METRICS = {*COUNTS, 'inflight_end', 'inflight_peak'}


def verify_bin(values, before=0, interval=False):
    fields = METRICS | {'from_ms', 'to_ms'} if interval else METRICS
    require(isinstance(values, dict) and values.keys() == fields and
            all(type(n) is int and n >= 0 for n in values.values()), 'Invalid client write counters')
    require(values['finished'] == values['fresh'] + values['reused'], 'Unattributed socket write')
    issued = before + values['launched']
    require(values['inflight_end'] == issued - values['responses'] - values['failures']
            and max(before, values['inflight_end']) <= values['inflight_peak'] <= min(512, issued),
            'Invalid capture client occupancy')


def verify_http_trace(row):
    trace = row.get('http_trace')
    require(isinstance(trace, dict) and set(trace) == {'bucket_ms', 'first_second', 'cutoff', 'total'}
            and trace['bucket_ms'] == 100 and isinstance(trace['first_second'], list)
            and len(trace['first_second']) == 10, 'Missing first-second write evidence')
    totals = row['per_second']['totals']
    cutoff, total = trace['cutoff'], trace['total']
    for group, values, outstanding in (('window', cutoff, 'cutoff_inflight'), ('total', total, 'final_inflight')):
        verify_bin(values)
        require(values['launched'] == totals[group + '_arrivals'] == totals[group + '_calls']
                and values['responses'] == totals[group + '_paid']
                and values['failures'] == totals[group + '_failures'] and values['inflight_end'] == totals[outstanding]
                and values['responses'] <= values['finished'] <= values['launched'],
                'Client writes disagree with capture timeline')
    require(all(cutoff[k] <= total[k] for k in (*COUNTS, 'inflight_peak'))
            and total['launched'] == row['launched'] and total['responses'] == row['completed']
            and total['inflight_end'] == 0 and total['inflight_peak'] == row['peak'],
            'Incomplete final capture trace')
    before = 0
    cumulative = dict.fromkeys(COUNTS, 0)
    for i, part in enumerate(trace['first_second']):
        verify_bin(part, before, True)
        require((part['from_ms'], part['to_ms']) == (100 * i, 100 * (i + 1)), 'Invalid write interval')
        for k in COUNTS:
            cumulative[k] += part[k]
        require(all(cumulative[k] <= total[k] for k in COUNTS) and part['inflight_peak'] <= total['inflight_peak']
                and cumulative['responses'] <= cumulative['finished'] <= cumulative['launched'],
                'Impossible client write sequence')
        before = part['inflight_end']
    if row['per_second']['total_seconds'] < 0.999999:
        require(all(cumulative[k] == total[k] for k in COUNTS), 'Missing subsecond payment outcomes')
