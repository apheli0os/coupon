function readHistogram(lines, name, stage) {
  const family = name + '_seconds';
  const buckets = new Map();
  let sum;
  for (const line of lines) {
    const bucket = line.startsWith(family + '_bucket{');
    const total = line.startsWith(family + '_sum{') || line.startsWith(family + '_sum ');
    if (!bucket && !total) continue;
    if (stage && !line.includes('stage="' + stage + '"')) continue;
    const value = Number(line.trim().split(/\s+/)[1]);
    if (!Number.isFinite(value) || value < 0) throw new Error('Invalid histogram sample: ' + name);
    if (total) {
      if (sum !== undefined) throw new Error('Duplicate histogram sum: ' + name);
      sum = value;
    } else {
      const label = line.match(/\ble="([^"]+)"/)?.[1];
      const upper = label === '+Inf' ? Infinity : Number(label);
      if (!(upper > 0) || !Number.isSafeInteger(value) || buckets.has(upper)) {
        throw new Error('Invalid or duplicate histogram bucket: ' + name);
      }
      buckets.set(upper, value);
    }
  }
  if (!buckets.has(Infinity) || sum === undefined) throw new Error('Missing histogram: ' + name + (stage ? '/' + stage : ''));
  return { name: stage ? name + '/' + stage : name, buckets, sum };
}

function histogramDelta(before, after) {
  const count = after.buckets.get(Infinity) - before.buckets.get(Infinity);
  const sum = after.sum - before.sum;
  if (before.buckets.size !== after.buckets.size || !Number.isSafeInteger(count) || count < 0 || sum < 0) {
    throw new Error('Histogram changed or reset during stage: ' + after.name
      + ', count=' + count + ', sum_delta_s=' + sum);
  }
  const result = { count, mean_ms: count ? +(1000 * sum / count).toFixed(3) : null,
    p99_ms: null, bucket_upper_ms: null };
  let lower = 0;
  let previous = 0;
  for (const [upper, end] of [...after.buckets].sort((a, b) => a[0] - b[0])) {
    const start = before.buckets.get(upper);
    const n = end - start;
    if (!Number.isSafeInteger(n) || n < previous || n > count) {
      throw new Error('Invalid histogram bucket delta during stage: ' + after.name
        + ', le=' + upper + ', before=' + start + ', after=' + end + ', delta=' + n
        + ', previous_delta=' + previous + ', count=' + count);
    }
    if (result.p99_ms == null && count > 0 && n >= count * 0.99 && Number.isFinite(upper)) {
      result.p99_ms = +(1000 * (lower + (upper - lower) * (count * 0.99 - previous) / (n - previous))).toFixed(3);
      result.bucket_upper_ms = 1000 * upper;
    }
    previous = n;
    lower = upper;
  }
  return result;
}

const activityWait = 'mall_seckill_admission_activity_wait';
const activityEnabled = 'mall_seckill_admission_activity_enabled';
const activityRejected = 'mall_seckill_admission_activity_rejected_total';
const activityMetrics = [activityEnabled, activityRejected, activityWait + '_seconds_bucket', activityWait + '_seconds_sum'];

function readActivityAdmission(lines, legacyBaseline = false) {
  if (legacyBaseline) {
    if (lines.some(line => line.startsWith('mall_seckill_admission_activity_'))) {
      throw new Error('Legacy baseline unexpectedly exports activity admission metrics');
    }
    return null;
  }
  const enabledSample = lines.find(line => line.startsWith(activityEnabled + '{') || line.startsWith(activityEnabled + ' '));
  const enabled = Number(enabledSample?.trim().split(/\s+/)[1]);
  if (![0, 1].includes(enabled)) throw new Error('Missing activity admission mode');
  const rejected = {};
  for (const reason of ['full', 'timeout', 'interrupted']) {
    const samples = lines.filter(line => line.startsWith(activityRejected + '{') && line.includes('reason="' + reason + '"'));
    const value = Number(samples[0]?.trim().split(/\s+/)[1]);
    if (samples.length !== 1 || !Number.isSafeInteger(value) || value < 0) throw new Error('Invalid activity rejection counter: ' + reason);
    rejected[reason] = value;
  }
  const waitLines = lines.filter(line => line.startsWith(activityWait + '_seconds_'));
  if (!waitLines.some(line => line.includes('outcome="'))) {
    return { enabled, rejected, wait: readHistogram(waitLines, activityWait), waitPopulation: 'acquired' };
  }
  const outcomes = ['acquired', 'timeout', 'interrupted'];
  if (waitLines.some(line => !outcomes.includes(line.match(/\boutcome="([^"]+)"/)?.[1]))) {
    throw new Error('Unexpected activity wait outcome');
  }
  const byOutcome = Object.fromEntries(outcomes.map(outcome =>
    [outcome, readHistogram(waitLines.filter(line => line.includes('outcome="' + outcome + '"')), activityWait)]));
  const wait = { name: activityWait, buckets: new Map(), sum: 0 };
  for (const hist of Object.values(byOutcome)) {
    if (hist.buckets.size !== byOutcome.acquired.buckets.size) throw new Error('Inconsistent activity wait buckets');
    for (const [upper, count] of hist.buckets) {
      if (!byOutcome.acquired.buckets.has(upper)) throw new Error('Inconsistent activity wait bounds');
      wait.buckets.set(upper, (wait.buckets.get(upper) ?? 0) + count);
    }
    wait.sum += hist.sum;
  }
  return { enabled, rejected, wait, byOutcome, waitPopulation: 'entered_queue' };
}

module.exports = { readHistogram, histogramDelta, readActivityAdmission, activityMetrics };
