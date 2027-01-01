const fs = require('node:fs');
const { setTimeout: sleep } = require('node:timers/promises');
const { timed, capture } = require('./cloud-component.cjs');
const driver = require('./cloud-checkout.cjs');

function validate(first, rate, seconds, mode) {
  if (!['create', 'plain'].includes(mode) || !Number.isInteger(first) || first < 560000000 || first >= 590000000 ||
    ![1, 5, 10, 20, 40, 80, 160, 320, 640].includes(rate) || ![1, 20, 30, 60].includes(seconds) ||
    rate * seconds > 19200) throw new Error('invalid_orders');
}

async function recoverReceipt(activity, user, send = driver.request, pause = sleep) {
  const token = driver.credential(user);
  for (const wait of [100, 500, 1000, 2000]) {
    await pause(wait);
    const row = await send(token, '/api/seckill/' + activity + '/receipt?receiptVersion=2', 'GET',
      'plain-' + activity + '-' + user);
    if (row?.state === 'PENDING_CONFIRMATION') continue;
    if (!driver.id(row?.orderId) || row.state !== 'KAFKA_DURABLE_ACCEPTED' ||
        row.protocolVersion !== 'redis-kafka-durable-v1' || !Number.isInteger(row.partition) ||
        row.partition < 0 || row.partition >= 8 || !/^\d+$/.test(String(row.offset)) ||
        !/^[1-9]\d*:[1-9]\d*:[1-9]\d*$/.test(row.allocationToken)) break;
    return [user, row.orderId, row.partition, String(row.offset), row.allocationToken];
  }
  throw new Error('missing_admission');
}

function createOrderState() {
  return { calls: {}, receipts: [], times: {}, lostCaptures: [], awaited: 0 };
}

function orderOperation(activity, mode, state, deps = {}) {
  const makeCredential = deps.credential ?? driver.credential;
  const sendRequest = deps.request ?? driver.request;
  const buyOrder = deps.buy ?? driver.buy;
  const capturePayment = deps.capture ?? capture;
  const now = deps.now ?? (() => performance.now());
  return async (user, sent) => {
    const token = makeCredential(user);
    const send = async (label, ...args) => {
      if (label === 'result' && args[0].endsWith('&awaitCreation=true')) state.awaited++;
      state.calls[label] = (state.calls[label] || 0) + 1;
      sent();
      const start = now();
      const value = await sendRequest(token, ...args);
      (state.times[label] ??= []).push(now() - start);
      return value;
    };
    const start = now();
    const row = await buyOrder(send, activity, user, 'plain-' + activity + '-' + user, true);
    (state.times.visible ??= []).push(now() - start);
    state.receipts.push([user, row.orderId, row.partition, String(row.offset), row.allocationToken]);
    if (mode === 'create') return 'CREATED';
    state.calls.pay = (state.calls.pay || 0) + 1;
    sent();
    const before = now();
    try {
      const status = await capturePayment(user, row.orderId);
      (state.times.pay ??= []).push(now() - before);
      return status;
    } catch (error) {
      state.lostCaptures.push(user);
      throw error;
    }
  };
}

async function recoverTimeouts(result, activity, first, mode, state, recover = recoverReceipt) {
  if (result.failures.timeout > 0 && result.failures.timeout <= 512 &&
      Object.keys(result.failures).length === 1) {
    const seen = new Set(state.receipts.map(row => row[0]));
    const missing = Array.from({ length: result.launched }, (_, i) => first + i).filter(uid => !seen.has(uid));
    if (mode === 'plain') result.unconfirmed = { missing, lostCaptures: state.lostCaptures };
    result.recovered = 0;
    for (let start = 0; start < missing.length; start += 32) {
      const check = await Promise.allSettled(missing.slice(start, start + 32).map(uid => recover(activity, uid)));
      for (const record of check) {
        if (record.status === 'fulfilled') {
          state.receipts.push(record.value);
          result.recovered++;
        }
      }
    }
  }
}

async function orders(first, rate, seconds, mode) {
  validate(first, rate, seconds, mode);
  const { activity } = await driver.setup(first, rate * seconds, seconds, false, true);
  const state = createOrderState();
  const result = await timed(first, rate, seconds, orderOperation(activity, mode, state));
  await recoverTimeouts(result, activity, first, mode, state);
  result.durations = Object.fromEntries(Object.entries(state.times).map(([k, values]) => [k, driver.distribution(values)]));
  return { ...result, mode, activity, calls: state.calls, receipts: state.receipts, awaited_orders: state.awaited };
}

async function settle(receipts) {
  if (!Array.isArray(receipts) || receipts.length > 19200) throw new Error('invalid_count');
  for (let i = 0; i < receipts.length; i += 16) {
    await Promise.all(receipts.slice(i, i + 16).map(([buyer, order]) => {
      if (!Number.isInteger(buyer) || buyer < 560000000 || buyer >= 590100000 || !driver.id(order)) {
        throw new Error('invalid_id');
      }
      return capture(buyer, order);
    }));
    await sleep(100);
  }
  return receipts.length;
}

const lifecycleFirst = 589000000;

async function reserveLifecycle() {
  const { activity } = await driver.setup(lifecycleFirst, 3, 1, false, true);
  const receipts = [];
  for (const user of [lifecycleFirst, lifecycleFirst + 1, lifecycleFirst + 2]) {
    const token = driver.credential(user);
    const send = (_, ...args) => driver.request(token, ...args);
    const row = await driver.buy(send, activity, user, 'plain-' + activity + '-' + user, true);
    receipts.push([user, row.orderId, row.partition, String(row.offset), row.allocationToken]);
  }
  return { activity, receipts };
}

async function cancelLifecycle(user, order, send = driver.request) {
  if (![lifecycleFirst, lifecycleFirst + 1].includes(user) || !driver.id(order)) throw new Error('invalid_cancel');
  await send(driver.credential(user), '/api/orders/' + order + '/cancel', 'POST');
  return true;
}

if (require.main === module) {
  if (process.env.MODE !== 'component-orders' || process.env.CHECKOUT_ROUTE !== 'direct' ||
    driver.pathPort('/api/seckill/activities', process.env, 0) !== 23182) throw new Error('isolated_only');
  const [mode, first, rate, seconds] = process.argv.slice(2);
  const lifecycle = process.env.SUITE === 'component-cancel';
  const result = lifecycle && mode === 'reserve-lifecycle' ? reserveLifecycle() :
    lifecycle && mode === 'cancel' ? cancelLifecycle(Number(first), rate) :
    mode === 'settle' ? settle(JSON.parse(fs.readFileSync(0, 'utf8'))) :
    orders(Number(first), Number(rate), Number(seconds), mode);
  result.then(r => process.stdout.write(JSON.stringify(r))).finally(() => driver.close());
}

module.exports = { validate, settle, recoverReceipt, cancelLifecycle, createOrderState, orderOperation, recoverTimeouts };
