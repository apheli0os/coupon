const { classifyPurchase, addCount } = require('./capacity-audit.cjs');

const bounds = [1000, 10000, 30000, 60000, Infinity];
const isCount = value => Number.isSafeInteger(value) && value >= 0;

function responseKind(response) {
  if (response.error) return 'transport_error';
  if (response.status === 200 && response.json?.code === 2004) return 'sold_out';
  return classifyPurchase({ http: response.status, ...response });
}

function observeIngress() {
  const bins = bounds.map((to, i) => ({ fromMs: bounds[i - 1] ?? 0, toMs: Number.isFinite(to) ? to : null,
    sent: 0, resultsByDispatch: {} }));
  const totals = {};
  const first = {};
  const windowAt = at => bins[bounds.findIndex(end => at < end)];
  return {
    sent(at) { windowAt(at).sent++; },
    receive(response, dispatchedMs, completedMs) {
      const kind = responseKind(response);
      addCount(totals, kind);
      addCount(windowAt(dispatchedMs).resultsByDispatch, kind);
      if (kind !== 'accepted' && !Object.hasOwn(first, kind)) {
        const trace = response.traceId;
        first[kind] = {
          dispatchedMs: +dispatchedMs.toFixed(2), completedMs: +completedMs.toFixed(2), status: response.status ?? null,
          code: Number.isSafeInteger(response.json?.code) ? response.json.code : null, retryAfterOne: response.retryAfter === '1',
          tokenLimitExhausted: response.rateLimitRemaining === '0', reusedSocket: response.reusedSocket === true,
          traceId: typeof trace === 'string' && /^[a-fA-F0-9]{16,64}$/.test(trace) ? trace : null
        };
      }
    },
    snapshot() { return { totals, first, windows: bins }; }
  };
}

function rejectionDelta(start, end) {
  return Object.fromEntries(['concurrency', 'backlog'].map(reason => {
    const before = start?.[reason];
    const after = end?.[reason];
    return [reason, isCount(before) && isCount(after) && after >= before ? after - before : null];
  }));
}

module.exports = { observeIngress, rejectionDelta };
