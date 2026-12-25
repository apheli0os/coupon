const test = require('node:test');
const assert = require('node:assert/strict');
const { TIMELINE_SCHEMA, STEADY_STATE_POLICY, createTimeline, evaluateSteadyState } = require('./steady-state.cjs');

function makeReport(overrides = {}) {
  return {
    config: { seconds: 16 },
    planned: 16,
    launched: 16,
    late: 0,
    dropped: 0,
    paid: 16,
    sold_out: 0,
    failures: {},
    status: 'completed',
    audit_passed: true,
    template_closed: true,
    ...overrides,
  };
}

test('synthetic arrivals at 4000 per second with 900ms residence yield 3600 concurrent buyers only after reconciliation', () => {
  const timeline = createTimeline(16, () => 0);
  const planned = 64000;
  for (let tick = 0; tick < planned + 3600; tick++) {
    const at = tick / 4;
    if (tick === planned) timeline.markCutoff(at);
    if (tick >= 3600) timeline.recordOutcome('paid', at);
    if (tick < planned) timeline.recordArrival(at);
  }
  const raw = timeline.finish(16900);
  const report = makeReport({ planned, launched: planned, paid: planned });
  const steady = evaluateSteadyState(raw, report);
  assert.equal(steady.effective_inflight, 3600);
  assert.equal(steady.paid_tps, 4000);
  assert.equal(steady.claim_stable_capacity, false);
  assert.equal(evaluateSteadyState(raw, { ...report, audit_passed: false }).effective_inflight, null);
  assert.equal(evaluateSteadyState(raw, { ...report, paid: planned - 1 }).effective_inflight, null);
});

test('timeline strictly separates full window seconds, partial window and tail at 15.75s', () => {
  let clock = 1000;
  const tl = createTimeline(16, () => clock);

  for (let s = 0; s < 15; s++) {
    clock = 1000 + s * 1000 + 10;
    tl.recordArrival(clock);
    tl.recordHttp(clock);
    if (s < 14) {
      clock = 1000 + s * 1000 + 100;
      tl.recordOutcome('paid', clock);
    }
  }
  clock = 16000 + 200;
  tl.recordArrival(clock);
  tl.recordHttp(clock);
  clock = 16000 + 750;
  tl.markCutoff(clock);
  tl.markCutoff(clock + 5000);

  clock = 16000 + 900;
  tl.recordOutcome('paid', clock);
  clock = 17000 + 100;
  tl.recordOutcome('paid', clock);

  const raw = tl.finish(17100);
  assert.equal(raw.schema, TIMELINE_SCHEMA);
  assert.equal(raw.full_window_seconds, 15);
  assert.equal(raw.window_seconds, 15.75);
  assert.equal(raw.window_buckets.length, 15);
  assert.equal(raw.window_buckets.at(-1).from_s, 14);
  assert.equal(raw.window_buckets.at(-1).to_s, 15);
  assert.equal(raw.partial_window.second, 15);
  assert.equal(raw.partial_window.from_s, 15);
  assert.equal(raw.partial_window.to_s, 15.75);
  assert.equal(raw.partial_window.duration_s, 0.75);
  assert.equal(raw.partial_window.full, false);
  assert.equal(raw.partial_window.arrivals, 1);
  assert.equal(raw.tail_buckets[0].from_s, 15.75);
  assert.equal(raw.tail_buckets[0].paid, 1);
  assert.equal(raw.tail_buckets[1].paid, 1);
  assert.equal(raw.totals.window_arrivals, 16);
  assert.equal(raw.totals.window_paid, 14);
  assert.equal(raw.totals.tail_paid, 2);
  assert.equal(raw.totals.total_paid, 16);
  assert.equal(raw.totals.cutoff_inflight, 2);
  assert.equal(raw.totals.final_inflight, 0);
});

test('zero-business seconds preserve inflight_peak >= inflight_end and prev inflight', () => {
  let clock = 0;
  const tl = createTimeline(16, () => clock);
  tl.recordArrival(100);
  tl.recordArrival(200);
  tl.recordOutcome('paid', 5500);
  tl.recordOutcome('paid', 5600);
  tl.markCutoff(16000);
  const raw = tl.finish(16000);
  for (let s = 1; s < 5; s++) {
    const b = raw.window_buckets[s];
    assert.equal(b.arrivals, 0);
    assert.equal(b.paid, 0);
    assert.equal(b.inflight_end, 2);
    assert.equal(b.inflight_peak, 2);
  }
  assert.equal(raw.window_buckets[5].inflight_end, 0);
  assert.equal(raw.window_buckets[5].inflight_peak, 2);
});

test('steady-state slices planned interval even with event-loop overrun and marks eligible as candidate only', () => {
  let clock = 0;
  const tl = createTimeline(16, () => clock);
  for (let s = 0; s < 16; s++) {
    tl.recordArrival(s * 1000 + 50);
    tl.recordHttp(s * 1000 + 50);
    tl.recordOutcome('paid', s * 1000 + 200);
  }
  tl.recordArrival(16200);
  tl.recordHttp(16200);
  tl.recordOutcome('paid', 16300);
  tl.markCutoff(17200);
  const raw = tl.finish(17200);
  const ss = evaluateSteadyState(raw, makeReport({ planned: 17, launched: 17, paid: 17 }));
  assert.equal(ss.policy.id, STEADY_STATE_POLICY.id);
  assert.equal(ss.from_second, 5);
  assert.equal(ss.to_second, 15);
  assert.equal(ss.steady_seconds, 10);
  assert.equal(ss.eligible, true);
  assert.equal(ss.claim_stable_capacity, false);
  assert.equal(ss.claim_basis, 'observation_candidate_only');
  assert.deepEqual(ss.reasons, []);
});

test('steady-state includes zero-paid seconds and rejects short, backlog, unclosed and truncated runs', () => {
  let clock = 0;
  const shortTl = createTimeline(10, () => clock);
  shortTl.markCutoff(10000);
  const shortSs = evaluateSteadyState(shortTl.finish(10000), makeReport({ config: { seconds: 10 }, planned: 0, launched: 0, paid: 0 }));
  assert.equal(shortSs.eligible, false);
  assert.ok(shortSs.reasons.includes('stage_too_short'));
  assert.ok(shortSs.reasons.includes('insufficient_steady_seconds'));

  const backlogTl = createTimeline(16, () => clock);
  for (let s = 0; s < 16; s++) {
    backlogTl.recordArrival(s * 1000 + 10);
    backlogTl.recordArrival(s * 1000 + 20);
    backlogTl.recordHttp(s * 1000 + 10);
    if (s % 2 === 0) backlogTl.recordOutcome('paid', s * 1000 + 100);
  }
  backlogTl.markCutoff(16000);
  const backlogRaw = backlogTl.finish(16000);
  const backlogSs = evaluateSteadyState(backlogRaw, makeReport({ planned: 32, launched: 32, paid: 8, template_closed: false }));
  assert.equal(backlogSs.eligible, false);
  assert.equal(backlogSs.claim_stable_capacity, false);
  assert.equal(backlogSs.zero_paid_seconds, 5);
  assert.ok(backlogSs.reasons.includes('persistent_net_backlog'));
  assert.ok(backlogSs.reasons.includes('template_unclosed'));
  assert.equal(backlogSs.paid_per_second.length, 10);
});

test('steady-state flags window_truncated, incomplete_launch, resource_stopped, scarce_stock, failures_present and zero_steady_completions', () => {
  const tl = createTimeline(16, () => 0);
  tl.markCutoff(14500);
  const raw = tl.finish(14500);
  const ss = evaluateSteadyState(raw, makeReport({
    config: { seconds: 16, skustock: 10 },
    launched: 15,
    late: 1,
    memory_stopped: true,
    failures: { buy_timeout: 1 },
    status: 'needs_investigation',
    audit_passed: false,
  }));
  for (const code of ['window_truncated', 'incomplete_launch', 'resource_stopped', 'scarce_stock', 'failures_present', 'insufficient_steady_seconds']) {
    assert.ok(ss.reasons.includes(code), 'missing reason ' + code);
  }
  const zeroTl = createTimeline(16, () => 0);
  zeroTl.markCutoff(16000);
  const zeroSs = evaluateSteadyState(zeroTl.finish(16000), makeReport({ planned: 0, launched: 0, paid: 0 }));
  assert.ok(zeroSs.reasons.includes('zero_steady_completions'));
  assert.equal(zeroSs.eligible, false);
});

test('timeline preserves real post-cutoff completion when clock resolution matches cutoff', () => {
  const tl = createTimeline(18, () => 0);
  tl.recordArrival(17500);
  tl.recordHttp(17500);
  tl.markCutoff(18000);
  tl.recordOutcome('paid', 18000);
  const raw = tl.finish(18000);
  assert.equal(raw.window_seconds, 18);
  assert.equal(raw.total_seconds, 18);
  assert.equal(raw.partial_window.inflight_end, 1);
  assert.equal(raw.tail_buckets.length, 1);
  assert.equal(raw.tail_buckets[0].second, 18);
  assert.equal(raw.tail_buckets[0].duration_s, 0);
  assert.equal(raw.tail_buckets[0].paid, 1);
  assert.equal(raw.tail_buckets[0].inflight_end, 0);
  assert.equal(raw.tail_buckets[0].inflight_peak, 1);
  assert.equal(raw.totals.window_paid, 0);
  assert.equal(raw.totals.tail_paid, 1);
  assert.equal(raw.totals.cutoff_inflight, 1);
  assert.equal(raw.totals.final_inflight, 0);
});

test('timeline rounds window_seconds and total_seconds consistently at microsecond integer boundaries', () => {
  const tl = createTimeline(18, () => 0);
  tl.recordArrival(17999);
  tl.recordHttp(17999);
  tl.markCutoff(17999.9996);
  tl.recordOutcome('paid', 18000.0004);
  const raw = tl.finish(18000.0004);
  assert.equal(raw.window_seconds, 18);
  assert.equal(raw.total_seconds, 18);
  assert.equal(raw.full_window_seconds, 18);
  assert.equal(raw.partial_window.from_s, 18);
  assert.equal(raw.partial_window.to_s, 18);
  assert.equal(raw.tail_buckets.length, 1);
  assert.equal(raw.tail_buckets[0].from_s, 18);
  assert.equal(raw.tail_buckets[0].to_s, 18);
  assert.equal(raw.tail_buckets[0].paid, 1);
  assert.equal(raw.totals.cutoff_inflight, 1);
  assert.equal(raw.totals.final_inflight, 0);
});
