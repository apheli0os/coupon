import unittest

from cloud_capture_trace import verify_http_trace


def counts(sent=0, writes=0, responses=0, failures=0, peak=0, end=0, reused=0):
    return dict(launched=sent, finished=writes, responses=responses, failures=failures,
                fresh=writes-reused, reused=reused, inflight_peak=peak, inflight_end=end)


def sample():
    bins = [counts(3, 1, 1, peak=3, end=2), counts(0, 2, 1, peak=2, end=1, reused=1),
            counts(responses=1, peak=1)] + [counts() for _ in range(7)]
    for i, bucket in enumerate(bins):
        bucket.update(from_ms=100*i, to_ms=100*(i+1))
    trace = dict(bucket_ms=100, first_second=bins, cutoff=counts(3, 1, 1, peak=3, end=2),
                 total=counts(3, 3, 3, peak=3, reused=1))
    totals = dict(window_arrivals=3, window_calls=3, window_paid=1, window_failures=0, cutoff_inflight=2,
                  total_arrivals=3, total_calls=3, total_paid=3, total_failures=0, final_inflight=0)
    return dict(http_trace=trace, per_second=dict(totals=totals, total_seconds=0.27), launched=3, completed=3, peak=3)


class CaptureTraceTest(unittest.TestCase):
    def test_write_can_land_after_cutoff_before_final_response(self):
        verify_http_trace(sample())

    def test_no_finish_for_a_failed_socket(self):
        row = sample()
        data = row['http_trace']
        data['first_second'][1].update(finished=1, reused=0)
        data['first_second'][2].update(responses=0, failures=1)
        data['total'].update(finished=2, reused=0, responses=2, failures=1)
        row['completed'] = 2
        row['per_second']['totals'].update(total_paid=2, total_failures=1)
        verify_http_trace(row)

    def test_cutoff_and_timeline_must_match(self):
        row = sample()
        row['per_second']['totals']['window_paid'] = 3
        with self.assertRaises(RuntimeError):
            verify_http_trace(row)

    def test_rejects_impossible_or_unbounded_counters(self):
        for change in (dict(launched=True), dict(fresh=-1), dict(reused=2), dict(to_ms=101), dict(inflight_peak=4),
                       dict(inflight_end=1), dict(finished=0, fresh=0), dict(private_field=0)):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                row = sample()
                row['http_trace']['first_second'][0].update(change)
                verify_http_trace(row)

    def test_rejects_a_missing_tail_on_subsecond_stop(self):
        row = sample()
        for part in row['http_trace']['first_second'][2:]:
            part.update(counts(peak=1, end=1))
        with self.assertRaises(RuntimeError):
            verify_http_trace(row)
