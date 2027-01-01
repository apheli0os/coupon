import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'
import { effectScope, ref } from 'vue'

let server
let useSeckillAttempt
let RequestFailure
let isConfirmedRejection
let isPendingEmptyOrderResult
let resolveOrderRetryPlan
let resolveNextOrderRetryMode
let api
let seckillApi

before(async () => {
  server = await createServer({
    root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, appType: 'custom',
    resolve: { alias: { '@': fileURLToPath(new URL('../src', import.meta.url)) } },
    optimizeDeps: { noDiscovery: true, include: [] },
    server: { middlewareMode: true, hmr: false, watch: null },
  })
  const recovery = await server.ssrLoadModule('/src/composables/useSeckillAttempt.ts')
  useSeckillAttempt = recovery.useSeckillAttempt
  isConfirmedRejection = recovery.isConfirmedRejection
  isPendingEmptyOrderResult = recovery.isPendingEmptyOrderResult
  resolveOrderRetryPlan = recovery.resolveOrderRetryPlan
  resolveNextOrderRetryMode = recovery.resolveNextOrderRetryMode
  api = await server.ssrLoadModule('/src/api/request.ts')
  seckillApi = await server.ssrLoadModule('/src/api/index.ts')
  RequestFailure = api.RequestFailure
})
after(async () => { await server?.close() })

const attemptKey = 'mall:seckill:attempt:7:11'
const initialScope = { userId: '7', activityId: '11', token: 'session' }
const originalId = '2127279010135285760'
const kafkaReceipt = { orderId: originalId, state: 'KAFKA_DURABLE_ACCEPTED', protocolVersion: 'redis-kafka-durable-v1',
  partition: 1, offset: 42, allocationToken: '1:2:1' }
const flush = async () => {
  for (let i = 0; i < 8; i++) await Promise.resolve()
}

function fixture(t, endpoints, pending, alignOrderRead, quickRecheck, awaitCreation) {
  const state = ref({ ...initialScope })
  const store = new Map(pending ? [[attemptKey, JSON.stringify(pending)]] : [])
  const lifetime = effectScope()
  const view = lifetime.run(() => useSeckillAttempt(() => state.value, endpoints, () => ({
    getItem: key => store.get(key) ?? null,
    setItem: (key, value) => store.set(key, value),
  }), endpoints ? () => true : undefined, alignOrderRead, quickRecheck, awaitCreation))
  t.after(() => lifetime.stop())
  return { view, state, store, lifetime }
}

test('a new durable order runs one bounded fast awaited recheck then falls back to backoff without another purchase', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  t.mock.method(Math, 'random', () => 0)
  let posts = 0
  const reads = []
  const { view, store } = fixture(t, {
    buy: async () => { posts++; return kafkaReceipt },
    receipt: async () => assert.fail('already accepted'),
    result: async (activity, id, signal, session, wait) => {
      reads.push([activity, id, session.userId, wait])
      return reads.length < 3 ? { message: 'pending' } : { orderId: originalId, orderStatus: 0 }
    },
  }, undefined, false, false, true)
  await view.buy()
  await flush()
  assert.deepEqual(reads, [['11', originalId, '7', true]])
  assert.equal(JSON.parse(store.get(attemptKey)).orderId, originalId)
  t.mock.timers.tick(99)
  await flush()
  assert.equal(reads.length, 1)
  t.mock.timers.tick(1)
  await flush()
  assert.deepEqual(reads[1], ['11', originalId, '7', true])
  t.mock.timers.tick(1999)
  await flush()
  assert.equal(reads.length, 2)
  t.mock.timers.tick(1)
  await flush()
  assert.deepEqual(reads[2], ['11', originalId, '7', false])
  assert.equal(view.result.value.orderId, originalId)
  assert.equal(posts, 1)
})

test('an ambiguous POST only reads the same key and polls the returned order ID', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  const calls = []
  let reads = 0
  const { view, store } = fixture(t, {
    buy: async (activity, key) => {
      calls.push(['post', activity, key])
      assert.equal(JSON.parse(store.get(attemptKey)).requestId, key)
      throw new RequestFailure('timeout')
    },
    receipt: async (activity, key) => {
      calls.push(['receipt', activity, key])
      reads++
      return reads === 1 ? null : originalId
    },
    result: async (activity, id) => {
      calls.push(['order', activity, id])
      return { orderId: id, orderStatus: 0 }
    },
  })

  await view.buy()
  await flush()
  assert.equal(calls.length, 2)
  assert.deepEqual(calls[1], ['receipt', '11', calls[0][2]])
  t.mock.timers.tick(1500)
  await flush()
  assert.deepEqual(calls[2], calls[1])
  assert.deepEqual(calls[3], ['order', '11', originalId])
  assert.equal(view.result.value.orderId, originalId)
  assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId: calls[0][2], orderId: originalId })
})

test('restores an original key after refresh, ignores stale account and activity responses and stops after disposal', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  let resolveOld
  const calls = []
  const { view, state, store, lifetime } = fixture(t, {
    buy: async () => assert.fail('automatic recovery sent POST'),
    receipt: async (activity, key, signal) => {
      calls.push({ activity, key, signal })
      if (key === 'old-key') return new Promise(resolve => { resolveOld = resolve })
      return null
    },
    result: async () => assert.fail('stale receipt triggered order polling'),
  }, { requestId: 'old-key' })
  await flush()
  assert.equal(calls[0].key, 'old-key')
  store.set('mall:seckill:attempt:8:12', JSON.stringify({ requestId: 'new-key' }))
  state.value = { userId: '8', activityId: '12', token: 'other-session' }
  await flush()
  assert.equal(calls[0].signal.aborted, true)
  assert.equal(calls[1].key, 'new-key')
  resolveOld(originalId)
  await flush()
  assert.equal(view.receipt.value, undefined)
  assert.equal(JSON.parse(store.get(attemptKey)).orderId, undefined)
  lifetime.stop()
  assert.equal(calls[1].signal.aborted, true)
  t.mock.timers.tick(65_000)
  await flush()
  assert.equal(calls.length, 2)
})

test('distinguishes explicit rejection from unknown outcomes without discarding an earlier unknown POST', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  for (const [status, code, retryAfter, rejected] of [
    [200, 2004, undefined, true], [429, 429, undefined, true], [429, undefined, undefined, false],
    [503, 503, '1', false], [503, 503, undefined, false], [500, 2004, undefined, false],
    [200, 500, undefined, false], [200, 2006, undefined, false],
  ]) {
    assert.equal(isConfirmedRejection(new RequestFailure('failure', status, code, retryAfter)), rejected)
  }
  const { view, store } = fixture(t, {
    buy: async () => { throw new RequestFailure('商品已抢光', 200, 2004) },
    receipt: async () => assert.fail('first confirmed rejection started recovery'),
    result: async () => assert.fail('rejected purchase started order polling'),
  })
  await view.buy()
  assert.equal(JSON.parse(store.get(attemptKey)).rejectionConfirmed, true)
  assert.equal(view.notice.value, '商品已抢光')

  let reads = 0
  const retry = fixture(t, {
    buy: async (_activity, key) => {
      assert.equal(key, 'earlier-unknown')
      throw new RequestFailure('当前请求过多', 429, 429)
    },
    receipt: async () => {
      reads++
      return null
    },
    result: async () => assert.fail('no order found'),
  }, { requestId: 'earlier-unknown' })
  await flush()
  await retry.view.buy()
  assert.equal(reads, 3)
  assert.deepEqual(JSON.parse(retry.store.get(attemptKey)), { requestId: 'earlier-unknown' })
})

test('starts a fresh key after it sees that the original order was cancelled', async t => {
  let newKey
  const { view } = fixture(t, {
    buy: async (_activity, key) => {
      newKey = key
      return '2127279010135285999'
    },
    receipt: async () => assert.fail('new buying action unexpectedly reused the old key'),
    result: async (_activity, id) => ({ orderId: id, orderStatus: id === originalId ? 2 : 0 }),
  }, { requestId: 'cancelled-key', orderId: originalId })
  await flush()
  assert.equal(view.canRebuy.value, true)
  assert.match(view.notice.value, /库存归还状态未知/)
  await view.buy()
  assert.match(newKey, /^[0-9a-f]{32}$/)
  assert.notEqual(newKey, 'cancelled-key')
})

test('checks cancelled orders until stock is restored and only rebuys on an explicit action', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  const newKeys = []
  const watchedOrders = []
  const nextOrderId = '2127279010135285999'
  let restored = false
  const { view, store } = fixture(t, {
    buy: async (_activity, key) => { newKeys.push(key); return nextOrderId },
    receipt: async () => assert.fail('cancelled receipt already has the original order ID'),
    result: async (_activity, id) => {
      watchedOrders.push(id)
      if (id === nextOrderId) return { orderId: id, orderStatus: 0 }
      return { orderId: id, orderStatus: 2, stockRestored: restored ? 1 : 0 }
    },
  }, { requestId: 'cancelled-key', orderId: originalId })
  await flush()
  assert.equal(view.canRebuy.value, false)
  assert.match(view.notice.value, /等待归还库存/)
  assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId: 'cancelled-key', orderId: originalId })
  await view.buy()
  assert.deepEqual(newKeys, [])
  restored = true
  t.mock.timers.tick(1500)
  await flush()
  assert.deepEqual(watchedOrders, [originalId, originalId, originalId])
  assert.equal(view.canRebuy.value, true)
  assert.deepEqual(newKeys, [])
  await view.buy()
  assert.equal(newKeys.length, 1)
  assert.notEqual(newKeys[0], 'cancelled-key')
})

test('caps automatic receipt requests and keeps the request available for explicit retry', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  let reads = 0
  const { view } = fixture(t, {
    buy: async () => assert.fail('automatic recovery sent POST'),
    receipt: async () => { reads++; return null },
    result: async () => assert.fail('no original order found'),
  }, { requestId: 'no-receipt' })
  await flush()
  for (let i = 0; i < 16; i++) {
    t.mock.timers.tick(5000)
    await flush()
  }
  assert.ok(reads > 5 && reads <= 14)
  assert.match(view.notice.value, /结果仍未确认/)
  assert.equal(view.attempt.value.requestId, 'no-receipt')
})

function useOfflineFetch(t, respond) {
  const saved = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  const defaults = api.default.defaults
  const original = { adapter: defaults.adapter, baseURL: defaults.baseURL, env: defaults.env }
  const shared = new Map([['mall_admin_token', 'session'], ['mall_admin_uid', '7']])
  Object.defineProperty(globalThis, 'localStorage', { configurable: true, value: { getItem: key => shared.get(key) ?? null } })
  defaults.adapter = 'fetch'
  defaults.baseURL = 'https://mall.invalid'
  defaults.env = { ...defaults.env, fetch: respond }
  t.after(() => {
    Object.assign(defaults, original)
    if (saved) Object.defineProperty(globalThis, 'localStorage', saved)
    else delete globalThis.localStorage
  })
  return (userId, token) => { shared.set('mall_admin_uid', userId); shared.set('mall_admin_token', token) }
}

const response = (status, body, headers = {}) => new Response(body == null ? null : JSON.stringify(body), {
  status, headers: { 'Content-Type': 'application/json', ...headers },
})
const turn = () => new Promise(resolve => setImmediate(resolve))

test('v2 provisional POST keeps the original receipt through exact release without calling it accepted', async t => {
  let released = false
  let requestId
  useOfflineFetch(t, async request => {
    const url = new URL(request.url)
    if (request.method === 'POST') {
      assert.equal(url.searchParams.get('receiptVersion'), '2')
      requestId = request.headers.get('Idempotency-Key')
      return response(202, { code: 0, data: { orderId: originalId, state: 'PROVISIONAL' } })
    }
    assert.equal(url.searchParams.get('orderId'), originalId)
    return response(200, { code: 0, data: released
      ? { receiptOrderId: originalId, releaseReason: 'RESERVATION_EXPIRED', message: '库存暂扣已超时释放' }
      : { message: '订单尚未生成' } })
  })
  const { view, store } = fixture(t)
  await view.buy()
  await turn()
  assert.equal(view.receiptState.value, 'PROVISIONAL')
  assert.equal(view.result.value, null)
  assert.match(view.notice.value, /库存暂扣/)
  assert.doesNotMatch(view.notice.value, /已持久受理/)
  assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId, orderId: originalId, state: 'PROVISIONAL' })
  released = true
  await view.query()
  assert.equal(view.result.value.releaseReason, 'RESERVATION_EXPIRED')
  assert.equal(view.canRebuy.value, true)
})

test('same-key receipt polling distinguishes a durable response from an older server string response', async t => {
  for (const state of ['DURABLY_ACCEPTED', undefined]) {
    await t.test(state ?? 'legacy', async t => {
      useOfflineFetch(t, async request => {
        assert.equal(request.method, 'GET')
        const url = new URL(request.url)
        if (url.pathname.endsWith('/receipt')) {
          assert.equal(url.searchParams.get('receiptVersion'), '2')
          assert.equal(request.headers.get('Idempotency-Key'), 'original-key')
          return response(200, { code: 0, data: state ? { orderId: originalId, state } : originalId })
        }
        assert.equal(url.searchParams.get('orderId'), originalId)
        return response(200, { code: 0, data: { message: '订单尚未生成' } })
      })
      const { view, store } = fixture(t, undefined, { requestId: 'original-key' })
      await turn()
      assert.equal(view.receipt.value, originalId)
      assert.equal(view.receiptState.value, state)
      assert.equal(/已持久受理/.test(view.notice.value), Boolean(state))
      assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId: 'original-key', orderId: originalId, ...(state ? { state } : {}) })
    })
  }
})

test('Axios fetch and the purchase view only stop recovery for confirmed purchase rejections', async t => {
  const backlog = { code: 503, message: '订单处理暂时繁忙' }, retry = { 'Retry-After': '1' }
  const marked = { code: 503, message: '队列暂满', admission: 'NOT_FORWARDED' }
  const cases = [
    [503, marked, retry, true],
    [503, marked, {}, false],
    [503, { ...marked, service: null }, retry, false],
    [503, { ...marked, data: { orderId: originalId } }, retry, false],
    [503, { ...backlog, admission: null }, retry, false],
    [503, { ...backlog, admission: 'FORWARDED' }, retry, false],
    [503, { ...marked, code: 429 }, retry, false],
    [429, { ...marked, code: 429 }, retry, false],
    [200, { ...marked, code: 2004 }, retry, false],
    [503, { code: 503, service: 'seckill', message: '服务暂时繁忙，请稍后重试' }, {}, false],
    [503, { ...backlog, service: 'seckill' }, retry, false],
    [503, { code: 503, message: '服务暂时繁忙，请稍后重试' }, retry, false],
    [503, backlog, {}, false],
    [500, { code: 2004, message: '商品已抢光' }, {}, false],
    [503, { code: 401, message: '服务暂不可用' }, {}, false],
    [503, { code: 500, message: '系统错误' }, { 'X-Mall-Business-Code': '500' }, false],
    [429, { code: 2004 }, {}, false],
    [200, { code: 2004, message: '商品已抢光' }, {}, true],
    [503, backlog, retry, true],
    [429, null, { 'X-RateLimit-Remaining': '0' }, true],
  ]
  for (const [status, body, headers, rejected] of cases) {
    await t.test(status + '/' + JSON.stringify(body) + '/' + JSON.stringify(headers), async t => {
      const calls = []
      useOfflineFetch(t, async request => {
        const url = new URL(request.url)
        calls.push([request.method, url.pathname, request.headers.get('Idempotency-Key'), url.searchParams.get('orderId')])
        if (url.pathname.endsWith('/buy')) return response(status, body, headers)
        if (url.pathname.endsWith('/receipt')) return response(200, { code: 0, data: originalId })
        return response(200, { code: 0, data: { orderId: originalId, orderStatus: 0 } })
      })
      const { view, store } = fixture(t)
      await view.buy()
      await turn()
      const key = calls[0][2]
      assert.match(key, /^[0-9a-f]{32}$/)
      const expected = [['POST', '/api/seckill/11/buy', key, null]]
      if (!rejected) expected.push(['GET', '/api/seckill/11/receipt', key, null], ['GET', '/api/seckill/result', null, originalId])
      assert.deepEqual(calls, expected)
      assert.deepEqual(JSON.parse(store.get(attemptKey)), rejected ? { requestId: key, rejectionConfirmed: true } : { requestId: key, orderId: originalId })
    })
  }
})

test('manual query after a confirmed rejection reads the activity result once', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  for (const code of [2004, 2005]) {
    const calls = []
    const { view } = fixture(t, {
      buy: async () => { throw new RequestFailure('本次请求未受理', 200, code) },
      receipt: async () => assert.fail('a confirmed rejection must not poll its key'),
      result: async (activityId, orderId) => { calls.push([activityId, orderId]); return null },
    })
    await view.buy()
    await view.query()
    t.mock.timers.tick(65_000)
    await flush()
    assert.deepEqual(calls, [['11', undefined]])
  }
})

test('a blocked lookup or submission preserves the earlier unknown key and stops with an accurate notice', async t => {
  for (const [status, code, phase] of [[403, 403, 'receipt'], [400, undefined, 'buy'], [200, 401, 'buy']]) {
    await t.test(`${status}/${code}/${phase}`, async t => {
      t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
      let reads = 0
      let buys = 0
      const failure = new RequestFailure('当前无法访问', status, code)
      const { view, store } = fixture(t, {
        receipt: async () => {
          if (++reads > 1 && phase === 'receipt') throw failure
          return null
        },
        buy: async () => { buys++; throw failure },
        result: async () => assert.fail('unknown attempt has no exact order'),
      }, { requestId: 'unknown-key' })
      await flush()
      await view.buy()
      t.mock.timers.tick(65_000)
      await flush()
      assert.equal(reads, 2)
      assert.equal(buys, phase === 'buy' ? 1 : 0)
      assert.equal(view.notice.value, '暂时无法查询本次回执，请重新登录或稍后重试。')
      assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId: 'unknown-key' })
    })
  }
})

test('a 200 proxy page or empty body cannot authorize a same-key POST retry', async t => {
  for (const body of ['<html>proxy failure</html>', '']) {
    await t.test(body || 'empty', async t => {
      let reads = 0
      useOfflineFetch(t, async request => {
        assert.equal(request.method, 'GET')
        const path = new URL(request.url).pathname
        if (path.endsWith('/receipt') && ++reads <= 2) return new Response(body)
        if (path.endsWith('/receipt')) return response(200, { code: 0, data: originalId })
        return response(200, { code: 0, data: { orderId: originalId, orderStatus: 0 } })
      })
      const { view, store } = fixture(t, undefined, { requestId: 'unknown-key' })
      await turn()
      await view.buy()
      await turn()
      assert.equal(reads, 3)
      assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId: 'unknown-key', orderId: originalId })
    })
  }
})

test('buy status matches typed receipts and malformed API envelopes are rejected', async t => {
  let reply
  useOfflineFetch(t, async () => reply())
  for (const [status, state] of [[200, 'PROVISIONAL'], [202, 'DURABLY_ACCEPTED']]) {
    reply = () => response(status, { code: 0, data: { orderId: originalId, state } })
    await assert.rejects(seckillApi.seckillBuy('11', 'original-key'), { name: 'RequestFailure', status })
  }
  reply = () => response(200, { code: 0, data: { orderId: originalId, state: 'DURABLY_ACCEPTED' } })
  assert.deepEqual(await seckillApi.seckillBuy('11', 'original-key'), { orderId: originalId, state: 'DURABLY_ACCEPTED' })
  reply = () => response(200, { code: 0 })
  assert.equal(await seckillApi.seckillReceipt('11', 'original-key'), null)
  reply = () => response(200, { code: '0' })
  await assert.rejects(seckillApi.seckillResult('11'), { name: 'RequestFailure', status: 200 })
  reply = () => response(200, { status: 'UP' })
  assert.deepEqual(await seckillApi.health(), { status: 'UP' })
})

test('a genuine gateway refusal on a manual retry cannot discard the earlier unknown purchase', async t => {
  const calls = [], key = 'earlier-unknown'
  let reads = 0
  useOfflineFetch(t, async request => {
    const path = new URL(request.url).pathname
    calls.push([request.method, path, request.headers.get('Idempotency-Key')])
    if (path.endsWith('/receipt')) return response(200, { code: 0, data: ++reads === 3 ? originalId : null })
    if (path.endsWith('/buy')) return response(503, { code: 503, message: '队列暂满', admission: 'NOT_FORWARDED' }, { 'Retry-After': '1' })
    return response(200, { code: 0, data: { orderId: originalId, orderStatus: 0 } })
  })
  const { view, store } = fixture(t, undefined, { requestId: key })
  await turn()
  await view.buy()
  await turn()
  const lookup = ['GET', '/api/seckill/11/receipt', key]
  assert.deepEqual(calls, [lookup, lookup, ['POST', '/api/seckill/11/buy', key], lookup, ['GET', '/api/seckill/result', null]])
  assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId: key, orderId: originalId })
})

test('restoring a rejection saved by the previous frontend only reads its original key', async t => {
  const calls = []
  useOfflineFetch(t, async request => {
    const path = new URL(request.url).pathname
    calls.push([request.method, path, request.headers.get('Idempotency-Key')])
    if (path.endsWith('/receipt')) return response(200, { code: 0, data: originalId })
    return response(200, { code: 0, data: { orderId: originalId, orderStatus: 0 } })
  })
  const { store } = fixture(t, undefined, { requestId: 'old-session-key', rejected: true })
  fixture(t, undefined, { requestId: 'verified-refusal', rejectionConfirmed: true })
  await turn()
  assert.deepEqual(calls, [['GET', '/api/seckill/11/receipt', 'old-session-key'], ['GET', '/api/seckill/result', null]])
  assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId: 'old-session-key', orderId: originalId })
})

test('a conflicting 5xx on receipt lookup does not terminate the read-only recovery window', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  const calls = []
  useOfflineFetch(t, async request => {
    const path = new URL(request.url).pathname
    calls.push([request.method, path, request.headers.get('Idempotency-Key')])
    if (calls.length === 1) return response(500, { code: 400, message: '暂时无法查询' })
    if (path.endsWith('/receipt')) return response(200, { code: 0, data: originalId })
    return response(200, { code: 0, data: { orderId: originalId, orderStatus: 0 } })
  })
  const { store } = fixture(t, undefined, { requestId: 'pending-key' })
  await turn()
  t.mock.timers.tick(1500)
  await turn()
  const lookup = ['GET', '/api/seckill/11/receipt', 'pending-key']
  assert.deepEqual(calls, [lookup, lookup, ['GET', '/api/seckill/result', null]])
  assert.deepEqual(JSON.parse(store.get(attemptKey)), { requestId: 'pending-key', orderId: originalId })
})

test('a stale tab never buys or looks up an original key with the other buyer token before a storage event', async t => {
  const sent = []
  const change = useOfflineFetch(t, async request => {
    sent.push([request.method, new URL(request.url).pathname, request.headers.get('Authorization')])
    return response(200, { code: 0, data: null })
  })
  const { view, store } = fixture(t)
  const restoring = fixture(t, undefined, { requestId: 'a-key' })
  change('8', 'token-b')
  await view.buy()
  await restoring.view.query()
  await turn()
  assert.deepEqual(sent, [])
  assert.equal(store.has(attemptKey), false)
  assert.deepEqual(JSON.parse(restoring.store.get(attemptKey)), { requestId: 'a-key' })
  assert.match(view.notice.value, /登录状态已变更/)
  await api.request({ url: '/ordinary-read', method: 'get' })
  assert.deepEqual(sent, [['GET', '/ordinary-read', 'Bearer token-b']])
})

test('a session switch between the click and Axios dispatch cannot send the POST or its recovery GET', async t => {
  const sent = []
  const change = useOfflineFetch(t, async request => {
    sent.push(request.method)
    return response(200, { code: 0, data: originalId })
  })
  const intercept = api.default.interceptors.request.use(config => { change('8', 'token-b'); return config })
  t.after(() => api.default.interceptors.request.eject(intercept))
  const { view, store } = fixture(t)
  await view.buy()
  await turn()
  assert.deepEqual(sent, [])
  assert.match(JSON.parse(store.get(attemptKey)).requestId, /^[0-9a-f]{32}$/)
  assert.equal(view.receipt.value, undefined)
  assert.match(view.notice.value, /登录状态已变更/)
})

test('delayed purchase, receipt and order replies cannot write back after another tab replaces the session', async t => {
  for (const phase of ['buy', 'receipt', 'result']) await t.test(phase, async t => {
    const calls = []
    let finish, first = true
    const change = useOfflineFetch(t, async request => {
      const path = new URL(request.url).pathname
      calls.push([request.method, path, request.headers.get('Authorization'), request.headers.get('Idempotency-Key')])
      const value = path.endsWith('/result') ? { orderId: originalId, orderStatus: 0 } : originalId
      if (first) { first = false; await new Promise(resolve => { finish = resolve }) }
      return response(200, { code: 0, data: value })
    })
    const pending = phase === 'buy' ? undefined : { requestId: 'original-key', ...(phase === 'result' && { orderId: originalId }) }
    const { view, store } = fixture(t, undefined, pending)
    const clicked = phase === 'buy' ? view.buy() : Promise.resolve()
    await turn()
    assert.equal(calls.length, 1)
    assert.equal(calls[0][2], 'Bearer session')
    const saved = store.get(attemptKey)
    change('8', 'token-b')
    finish()
    await clicked
    await turn()
    assert.equal(calls.length, 1)
    assert.equal(store.get(attemptKey), saved)
    assert.equal(view.result.value, null)
    assert.match(view.notice.value, /登录状态已变更/)
    change('7', 'session')
    await view.query()
    await turn()
    assert.equal(view.result.value.orderId, originalId)
    assert.ok(calls.slice(1).every(([method, , authorization]) => method === 'GET' && authorization === 'Bearer session'))
    if (phase !== 'result') assert.equal(calls[1][3], JSON.parse(saved).requestId)
  })
})

test('a storage change aborts the old request and same-tab token refresh resumes only its original receipt', async t => {
  const savedWindow = Object.getOwnPropertyDescriptor(globalThis, 'window')
  const events = new EventTarget()
  Object.defineProperty(globalThis, 'window', { configurable: true, value: events })
  t.after(() => {
    if (savedWindow) Object.defineProperty(globalThis, 'window', savedWindow)
    else delete globalThis.window
  })
  const requests = []
  let finish
  const change = useOfflineFetch(t, async request => {
    requests.push(request)
    if (requests.length === 1) await new Promise(resolve => { finish = resolve })
    return response(200, { code: 0, data: request.url.includes('/receipt') ? originalId : { orderId: originalId, orderStatus: 0 } })
  })
  const { view, state } = fixture(t, undefined, { requestId: 'original-key' })
  await turn()
  change('8', 'token-b')
  events.dispatchEvent(Object.assign(new Event('storage'), { key: 'mall_admin_token' }))
  assert.equal(requests[0].signal.aborted, true)
  finish()
  await turn()
  assert.equal(view.receipt.value, undefined)
  change('7', 'refreshed-a')
  state.value = { ...initialScope, token: 'refreshed-a' }
  await turn()
  assert.deepEqual(requests.map(req => [req.method, req.headers.get('Authorization'), req.headers.get('Idempotency-Key')]), [
    ['GET', 'Bearer session', 'original-key'], ['GET', 'Bearer refreshed-a', 'original-key'], ['GET', 'Bearer refreshed-a', null],
  ])
  assert.equal(view.result.value.orderId, originalId)
})

test('opt-in first reads align typed purchases without changing provisional status or delaying recovery', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  for (const status of ['PROVISIONAL', 'DURABLY_ACCEPTED', 'KAFKA_DURABLE_ACCEPTED']) {
    for (const aligned of [false, true]) {
      const seen = []
      const { view, lifetime } = fixture(t, {
        buy: async () => ({ orderId: originalId, state: status }),
        result: async (_, id) => { seen.push(id); return { orderId: id, orderStatus: 0 } },
      }, undefined, aligned)
      await view.buy()
      const delayed = aligned || status === 'KAFKA_DURABLE_ACCEPTED'
      assert.equal(view.receiptState.value, status)
      if (delayed) assert.match(view.notice.value, status === 'PROVISIONAL' ? /暂扣/ : /持久受理/)
      t.mock.timers.tick(199)
      assert.equal(seen.length, delayed ? 0 : 1)
      t.mock.timers.tick(150)
      await flush()
      assert.deepEqual(seen, [originalId])
      lifetime.stop()
    }
    const reads = []
    const { lifetime } = fixture(t, {
      receipt: async () => ({ orderId: originalId, state: status }),
      result: async (_, id) => { reads.push(id); return { orderId: id } },
    }, { requestId: 'recover' }, true)
    await flush()
    assert.deepEqual(reads, [originalId])
    lifetime.stop()
  }
})

test('a fresh Kafka acceptance is saved before its first staggered order lookup', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  const calls = []
  const { view, store } = fixture(t, {
    buy: async () => ({ orderId: originalId, state: 'KAFKA_DURABLE_ACCEPTED' }),
    result: async (activity, order) => {
      calls.push([activity, order])
      return calls.length === 1 ? null : { orderId: order, orderStatus: 0 }
    },
  })
  await view.buy()
  assert.equal(JSON.parse(store.get(attemptKey)).orderId, originalId)
  t.mock.timers.tick(199)
  assert.equal(calls.length, 0)
  t.mock.timers.tick(150)
  await flush()
  assert.deepEqual(calls, [['11', originalId]])
  assert.equal(view.result.value, null)
  t.mock.timers.tick(1500)
  await flush()
  assert.equal(view.result.value.orderId, originalId)
  assert.equal(calls.length, 2)
})

test('manual lookup, account switch and disposal supersede a scheduled Kafka order read', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  for (const action of ['manual', 'switch', 'dispose', 'timeout']) {
    let reads = 0
    const { view, state, lifetime } = fixture(t, {
      buy: async () => ({ orderId: originalId, state: 'KAFKA_DURABLE_ACCEPTED' }),
      result: async () => { reads++; return { orderId: originalId, orderStatus: 0 } },
    })
    await view.buy()
    if (action === 'manual') await view.query()
    if (action === 'switch') state.value = { ...initialScope, userId: '8' }
    if (action === 'dispose') lifetime.stop()
    if (action === 'timeout') t.mock.timers.setTime(Date.now() + 65_000)
    t.mock.timers.tick(350)
    await flush()
    assert.equal(reads, action === 'manual' ? 1 : 0, action)
  }
})

test('Kafka receipt proof is checked on both purchase and recovery without rounding large offsets', async t => {
  let payload
  useOfflineFetch(t, async () => response(200, { code: 0, data: payload }))
  for (const change of [{ protocolVersion: undefined }, { protocolVersion: 'v2' }, { orderId: ' ' },
    { partition: -1 }, { partition: 1.25 }, { partition: 2147483648 }, { offset: -1 }, { offset: '00' },
    { offset: Number.MAX_SAFE_INTEGER + 1 }, { offset: '9223372036854775808' }, { offset: undefined },
    { allocationToken: undefined }, { allocationToken: '1:0:2' }, { allocationToken: '1:2:2147483648' },
    { allocationToken: '9223372036854775808:1:1' }]) {
    payload = { ...kafkaReceipt, ...change }
    await assert.rejects(seckillApi.seckillBuy('11', 'original-key'), { name: 'RequestFailure' })
    await assert.rejects(seckillApi.seckillReceipt('11', 'original-key'), { name: 'RequestFailure' })
  }
  for (const offset of [0, '0', Number.MAX_SAFE_INTEGER, '9223372036854775807']) {
    payload = { ...kafkaReceipt, partition: 0, offset }
    assert.deepEqual(await seckillApi.seckillBuy('11', 'original-key'), payload)
    assert.deepEqual(await seckillApi.seckillReceipt('11', 'original-key'), payload)
  }
})

test('conflicting lookup identities cannot change the receipt or open a second purchase', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  for (const conflict of [
    { orderId: 'other', receiptOrderId: originalId, releaseReason: 'RESERVATION_EXPIRED' },
    { orderId: originalId, receiptOrderId: 'other', orderStatus: 2, stockRestored: 1 },
    { orderId: originalId, receiptOrderId: originalId, releaseReason: 'DISPATCH_UNCONFIRMED' },
    { receiptOrderId: originalId, releaseReason: 'unexpected' },
  ]) {
    let requests = 0
    const { view, lifetime } = fixture(t, {
      result: async (_, id) => {
        assert.equal(id, originalId)
        return ++requests === 1 ? conflict : { orderId: originalId, orderStatus: 0 }
      },
    }, { requestId: 'key', orderId: originalId, state: 'KAFKA_DURABLE_ACCEPTED' })
    await flush()
    assert.equal(view.result.value, null)
    assert.equal(view.canRebuy.value, false)
    t.mock.timers.tick(1500)
    await flush()
    assert.equal(view.result.value.orderId, originalId)
    lifetime.stop()
  }
})

test('an incomplete Kafka success recovers by the same key before any order lookup', async t => {
  const calls = []
  useOfflineFetch(t, async request => {
    const path = new URL(request.url).pathname
    calls.push([request.method, path, request.headers.get('Idempotency-Key')])
    if (request.method === 'POST') return response(200, { code: 0, data: { ...kafkaReceipt, offset: undefined } })
    if (path.endsWith('/receipt')) return response(200, { code: 0, data: kafkaReceipt })
    return response(200, { code: 0, data: { orderId: originalId, orderStatus: 0 } })
  })
  const { view } = fixture(t)
  await view.buy()
  await turn()
  const key = calls[0][2]
  assert.ok(key)
  assert.deepEqual(calls, [['POST', '/api/seckill/11/buy', key], ['GET', '/api/seckill/11/receipt', key],
    ['GET', '/api/seckill/result', null]])
  assert.equal(view.result.value.orderId, originalId)
})

test('a pending order cannot be replaced or released by a different receipt on recovery or a manual retry', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  const pending = { requestId: 'pending-key', orderId: originalId, state: 'PENDING_CONFIRMATION' }
  let reply = { ...kafkaReceipt, orderId: 'other' }
  let requests = 0
  let orders = 0
  const { view, store } = fixture(t, {
    receipt: async (activity, key) => {
      assert.equal(key, pending.requestId)
      return reply
    },
    buy: async () => { requests++; return { ...kafkaReceipt, orderId: 'other' } },
    result: async () => { orders++; return { orderId: originalId } },
  }, pending)
  await flush()
  for (const data of [{ ...reply, state: 'RELEASED' }, { orderId: originalId, state: 'PROVISIONAL' }, null]) {
    reply = data
    await view.buy()
    await flush()
    assert.deepEqual(JSON.parse(store.get(attemptKey)), pending)
    assert.equal(view.canRebuy.value, false)
    assert.equal(view.receipt.value, undefined)
  }
  assert.equal(requests, 0)
  assert.equal(orders, 0)
  reply = pending
  await view.buy()
  await flush()
  assert.equal(requests, 1)
  assert.equal(orders, 0)
  assert.deepEqual(JSON.parse(store.get(attemptKey)), pending)
  reply = kafkaReceipt
  await view.query()
  await flush()
  assert.equal(orders, 1)
  assert.equal(view.result.value.orderId, originalId)
})

test('kafka durable PENDING_CONFIRMATION polls same-key receipt and only accepts on KAFKA_DURABLE_ACCEPTED', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  const calls = []
  let receiptPolls = 0
  useOfflineFetch(t, async request => {
    const url = new URL(request.url)
    calls.push([request.method, url.pathname, request.headers.get('Idempotency-Key')])
    if (url.pathname.endsWith('/buy')) {
      return response(202, { code: 0, data: { orderId: originalId, state: 'PENDING_CONFIRMATION', protocolVersion: 'redis-kafka-durable-v1' } })
    }
    if (url.pathname.endsWith('/receipt')) {
      receiptPolls++
      if (receiptPolls === 1) {
        return response(200, { code: 0, data: { orderId: originalId, state: 'PENDING_CONFIRMATION', protocolVersion: 'redis-kafka-durable-v1' } })
      }
      return response(200, { code: 0, data: kafkaReceipt })
    }
    return response(200, { code: 0, data: { orderId: originalId, orderStatus: 0 } })
  })
  const { view } = fixture(t)
  await view.buy()
  await turn()
  assert.equal(view.receipt.value, undefined)
  assert.equal(view.receiptState.value, 'PENDING_CONFIRMATION')
  assert.match(view.notice.value, /排队确认中/)
  t.mock.timers.tick(2000)
  await turn()
  assert.equal(view.receipt.value, originalId)
  assert.equal(view.receiptState.value, 'KAFKA_DURABLE_ACCEPTED')
  assert.equal(view.result.value.orderId, originalId)
  const key = calls[0][2]
  assert.equal(calls[1][1], '/api/seckill/11/receipt')
  assert.equal(calls[1][2], key)
  assert.equal(calls[2][1], '/api/seckill/11/receipt')
  assert.equal(calls[2][2], key)
})

test('kafka durable RELEASED receipt preserves original orderId and enables rebuy with a fresh key', async t => {
  const keys = []
  useOfflineFetch(t, async request => {
    const url = new URL(request.url)
    if (url.pathname.endsWith('/receipt')) {
      return response(200, { code: 0, data: { ...kafkaReceipt, state: 'RELEASED', partition: 0, offset: 5 } })
    }
    if (url.pathname.endsWith('/buy')) {
      keys.push(request.headers.get('Idempotency-Key'))
      return response(200, { code: 0, data: { ...kafkaReceipt, orderId: 'ORD-REB-2', partition: 0, offset: 6 } })
    }
    return response(200, { code: 0, data: { orderId: 'ORD-REB-2', orderStatus: 0 } })
  })
  const { view } = fixture(t, undefined, { requestId: 'released-key-1' })
  await turn()
  assert.equal(view.receipt.value, originalId)
  assert.equal(view.receiptState.value, 'RELEASED')
  assert.equal(view.canRebuy.value, true)
  await view.buy()
  await turn()
  assert.equal(keys.length, 1)
  assert.notEqual(keys[0], 'released-key-1')
  assert.equal(view.receipt.value, 'ORD-REB-2')
  assert.equal(view.receiptState.value, 'KAFKA_DURABLE_ACCEPTED')
})

test('quick recheck pure helpers bound jitter, shift only retries 1 and 2, and reject non-empty responses', () => {
  assert.equal(isPendingEmptyOrderResult(null), true)
  assert.equal(isPendingEmptyOrderResult(undefined), true)
  assert.equal(isPendingEmptyOrderResult({}), true)
  assert.equal(isPendingEmptyOrderResult({ message: '订单尚未生成' }), true)
  assert.equal(isPendingEmptyOrderResult({ productName: 'Phone', seckillPrice: 99, message: 'pending' }), true)
  assert.equal(isPendingEmptyOrderResult({ productName: 'Phone', seckillPrice: '99.00', message: 'pending' }), true)
  assert.equal(isPendingEmptyOrderResult(Object.assign(Object.create(null), { message: 'pending' })), true)
  assert.equal(isPendingEmptyOrderResult({ orderId: null, receiptOrderId: null, releaseReason: null,
    orderStatus: null, stockRestored: null, statusDesc: null, totalAmount: null, message: 'pending' }), true)
  assert.equal(isPendingEmptyOrderResult([]), false)
  assert.equal(isPendingEmptyOrderResult([null]), false)
  assert.equal(isPendingEmptyOrderResult(new Date()), false)
  assert.equal(isPendingEmptyOrderResult({ code: 500, message: 'err' }), false)
  assert.equal(isPendingEmptyOrderResult({ error: 'boom' }), false)
  assert.equal(isPendingEmptyOrderResult({ status: 503 }), false)
  assert.equal(isPendingEmptyOrderResult({ data: null }), false)
  assert.equal(isPendingEmptyOrderResult({ orderId: originalId, message: '订单已生成' }), false)
  assert.equal(isPendingEmptyOrderResult({ receiptOrderId: originalId, message: 'x' }), false)
  assert.equal(isPendingEmptyOrderResult({ releaseReason: 'RESERVATION_EXPIRED', message: 'x' }), false)
  assert.equal(isPendingEmptyOrderResult({ orderStatus: 2, message: 'x' }), false)
  assert.equal(isPendingEmptyOrderResult({ stockRestored: 0, message: 'x' }), false)
  assert.equal(isPendingEmptyOrderResult({ statusDesc: '待支付', message: 'x' }), false)
  assert.equal(isPendingEmptyOrderResult({ totalAmount: 99, message: 'x' }), false)
  assert.equal(isPendingEmptyOrderResult({ message: 500 }), false)
  assert.equal(isPendingEmptyOrderResult({ productName: 123 }), false)
  assert.equal(isPendingEmptyOrderResult({ seckillPrice: Number.NaN }), false)
  assert.equal(isPendingEmptyOrderResult({ seckillPrice: {} }), false)
  assert.equal(isPendingEmptyOrderResult('unexpected'), false)

  assert.deepEqual(resolveOrderRetryPlan(1, 'standard', 0), { delayMs: 1000, nextMode: 'standard' })
  assert.deepEqual(resolveOrderRetryPlan(1, 'standard', 0.999999), { delayMs: 1499, nextMode: 'standard' })
  assert.deepEqual(resolveOrderRetryPlan(1, 'quick-first', 0), { delayMs: 400, nextMode: 'quick-second' })
  assert.deepEqual(resolveOrderRetryPlan(1, 'quick-first', 0.999999), { delayMs: 899, nextMode: 'quick-second' })
  assert.deepEqual(resolveOrderRetryPlan(1, 'quick-first', 1), { delayMs: 899, nextMode: 'quick-second' })
  assert.deepEqual(resolveOrderRetryPlan(1, 'quick-first', -1), { delayMs: 400, nextMode: 'quick-second' })
  assert.deepEqual(resolveOrderRetryPlan(1, 'quick-first', Number.NaN), { delayMs: 400, nextMode: 'quick-second' })
  assert.deepEqual(resolveOrderRetryPlan(2, 'quick-second', 0), { delayMs: 2600, nextMode: 'standard' })
  assert.deepEqual(resolveOrderRetryPlan(2, 'quick-second', 0.999999), { delayMs: 3099, nextMode: 'standard' })
  assert.deepEqual(resolveOrderRetryPlan(2, 'standard', 0), { delayMs: 2000, nextMode: 'standard' })
  assert.deepEqual(resolveOrderRetryPlan(3, 'standard', 0), { delayMs: 4000, nextMode: 'standard' })
  assert.deepEqual(resolveOrderRetryPlan(3, 'standard', 0.999999), { delayMs: 4499, nextMode: 'standard' })
  assert.deepEqual(resolveOrderRetryPlan(4, 'standard', 0), { delayMs: 5000, nextMode: 'standard' })
  assert.deepEqual(resolveOrderRetryPlan(4, 'standard', 0.999999), { delayMs: 5499, nextMode: 'standard' })

  assert.equal(resolveNextOrderRetryMode(1, 'quick-first', true), 'quick-first')
  assert.equal(resolveNextOrderRetryMode(1, 'quick-first', false), 'standard')
  assert.equal(resolveNextOrderRetryMode(1, 'await-fast', true), 'await-fast')
  assert.equal(resolveNextOrderRetryMode(1, 'await-fast', false), 'standard')
  assert.equal(resolveNextOrderRetryMode(2, 'await-fast', true), 'standard')
  assert.equal(resolveNextOrderRetryMode(2, 'quick-second', true), 'quick-second')
  assert.equal(resolveNextOrderRetryMode(2, 'quick-second', false), 'quick-second')
  assert.equal(resolveNextOrderRetryMode(3, 'standard', true), 'standard')

  assert.deepEqual(resolveOrderRetryPlan(1, 'await-fast', 0), { delayMs: 100, nextMode: 'standard', awaitCreation: true })
  assert.deepEqual(resolveOrderRetryPlan(1, 'await-fast', 0.999999), { delayMs: 249, nextMode: 'standard', awaitCreation: true })
  assert.deepEqual(resolveOrderRetryPlan(1, 'await-fast', 1), { delayMs: 249, nextMode: 'standard', awaitCreation: true })
  assert.deepEqual(resolveOrderRetryPlan(1, 'await-fast', -1), { delayMs: 100, nextMode: 'standard', awaitCreation: true })
  assert.deepEqual(resolveOrderRetryPlan(1, 'await-fast', Number.NaN), { delayMs: 100, nextMode: 'standard', awaitCreation: true })
  assert.deepEqual(resolveOrderRetryPlan(2, 'await-fast', 0), { delayMs: 2000, nextMode: 'standard' })
})

test('quick recheck shifts only fresh Kafka empty-pending retries 1 and 2 on mocked clock and keeps limits', async t => {
  for (const [rand, initial, r1, r2, r3, r4] of [
    [0, 200, 400, 2600, 4000, 5000],
    [0.999999, 349, 899, 3099, 4499, 5499],
  ]) {
    await t.test(`rand=${rand}`, async t => {
      t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
      t.mock.method(Math, 'random', () => rand)
      let buys = 0
      let reads = 0
      const { view, lifetime } = fixture(t, {
        buy: async () => { buys++; return kafkaReceipt },
        result: async (_activity, id) => {
          assert.equal(id, originalId)
          reads++
          return reads === 1 ? { message: '订单尚未生成' } : null
        },
      }, undefined, false, true)
      await view.buy()
      await flush()
      assert.equal(buys, 1)
      t.mock.timers.tick(initial - 1)
      await flush()
      assert.equal(reads, 0)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(reads, 1)
      t.mock.timers.tick(r1 - 1)
      await flush()
      assert.equal(reads, 1)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(reads, 2)
      t.mock.timers.tick(r2 - 1)
      await flush()
      assert.equal(reads, 2)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(reads, 3)
      t.mock.timers.tick(r3 - 1)
      await flush()
      assert.equal(reads, 3)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(reads, 4)
      t.mock.timers.tick(r4 - 1)
      await flush()
      assert.equal(reads, 4)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(reads, 5)
      for (let i = 0; i < 15; i++) {
        t.mock.timers.tick(5500)
        await flush()
      }
      assert.equal(buys, 1)
      assert.ok(reads > 5 && reads <= 14)
      lifetime.stop()
    })
  }
})

test('quick recheck defaults off and keeps standard backoff cadence', async t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  t.mock.method(Math, 'random', () => 0)
  let reads = 0
  const { view } = fixture(t, {
    buy: async () => kafkaReceipt,
    result: async () => { reads++; return { message: '订单尚未生成' } },
  })
  await view.buy()
  t.mock.timers.tick(200)
  await flush()
  assert.equal(reads, 1)
  t.mock.timers.tick(999)
  await flush()
  assert.equal(reads, 1)
  t.mock.timers.tick(1)
  await flush()
  assert.equal(reads, 2)
  t.mock.timers.tick(1999)
  await flush()
  assert.equal(reads, 2)
  t.mock.timers.tick(1)
  await flush()
  assert.equal(reads, 3)
})

test('quick recheck does not accelerate round 1 errors, rate limits, cancellations, releases, or contradictions', async t => {
  const cases = [
    ['error', async () => { throw new RequestFailure('boom', 500, 500) }, true, false],
    ['rate-limit', async () => { throw new RequestFailure('too many', 429, 429) }, true, false],
    ['auth-stop', async () => { throw new RequestFailure('forbidden', 403, 403) }, false, false],
    ['awaiting-stock', async () => ({ orderId: originalId, orderStatus: 2, stockRestored: 0 }), true, false],
    ['expired', async () => ({ receiptOrderId: originalId, releaseReason: 'RESERVATION_EXPIRED', message: '已释放' }), false, false],
    ['wrong-order', async () => ({ orderId: 'other', orderStatus: 0 }), true, false],
    ['contradiction', async () => ({ orderId: originalId, receiptOrderId: originalId, releaseReason: 'DISPATCH_UNCONFIRMED' }), true, false],
    ['unexpected-release', async () => ({ receiptOrderId: originalId, releaseReason: 'unexpected' }), true, false],
    ['partial-receipt', async () => ({ receiptOrderId: originalId, message: 'pending' }), true, false],
    ['partial-status', async () => ({ orderStatus: 0, message: 'pending' }), true, false],
    ['partial-status-desc', async () => ({ statusDesc: '待支付', message: 'pending' }), true, false],
    ['partial-total-amount', async () => ({ totalAmount: 99, message: 'pending' }), true, false],
    ['array-payload', async () => [], true, false],
    ['error-envelope', async () => ({ code: 500, message: 'boom' }), true, false],
    ['error-field', async () => ({ error: 'upstream_timeout' }), true, false],
    ['non-object', async () => 'unexpected', true, false],
    ['round2-rate-limit', async count => {
      if (count === 1) return { message: '订单尚未生成' }
      throw new RequestFailure('too many', 429, 429)
    }, true, true],
    ['round2-awaiting-stock', async count => count === 1
      ? { message: '订单尚未生成' }
      : { orderId: originalId, orderStatus: 2, stockRestored: 0 }, true, true],
    ['round2-contradiction', async count => count === 1
      ? { message: '订单尚未生成' }
      : { orderId: 'other', orderStatus: 0 }, true, true],
  ]
  for (const [name, respond, expectsRetry, quickFirst] of cases) {
    await t.test(name, async t => {
      t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
      t.mock.method(Math, 'random', () => 0)
      let buys = 0
      let reads = 0
      const { view, lifetime } = fixture(t, {
        buy: async () => { buys++; return kafkaReceipt },
        result: async () => respond(++reads),
      }, undefined, false, true)
      await view.buy()
      t.mock.timers.tick(200)
      await flush()
      assert.equal(reads, 1)
      if (!expectsRetry) {
        t.mock.timers.tick(10_000)
        await flush()
        assert.equal(reads, 1)
        assert.equal(buys, 1)
        lifetime.stop()
        return
      }
      const firstDelay = quickFirst ? 400 : 1000
      t.mock.timers.tick(firstDelay - 1)
      await flush()
      assert.equal(reads, 1)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(reads, 2)
      const secondDelay = quickFirst ? 2600 : 2000
      t.mock.timers.tick(secondDelay - 1)
      await flush()
      assert.equal(reads, 2)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(reads, 3)
      assert.equal(buys, 1)
      lifetime.stop()
    })
  }
})

test('quick recheck never applies to non-Kafka states, recovery, manual query, refresh, or switched sessions', async t => {
  for (const state of ['PROVISIONAL', 'DURABLY_ACCEPTED']) {
    await t.test(`fresh-${state}`, async t => {
      t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
      t.mock.method(Math, 'random', () => 0)
      let reads = 0
      const { view, lifetime } = fixture(t, {
        buy: async () => ({ orderId: originalId, state }),
        result: async () => { reads++; return { message: 'pending' } },
      }, undefined, true, true)
      await view.buy()
      t.mock.timers.tick(200)
      await flush()
      assert.equal(reads, 1)
      t.mock.timers.tick(999)
      await flush()
      assert.equal(reads, 1)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(reads, 2)
      lifetime.stop()
    })
  }

  await t.test('recovery-receipt', async t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
    t.mock.method(Math, 'random', () => 0)
    let reads = 0
    const { lifetime } = fixture(t, {
      receipt: async () => kafkaReceipt,
      result: async () => { reads++; return { message: 'pending' } },
    }, { requestId: 'old-key' }, false, true)
    await flush()
    assert.equal(reads, 1)
    t.mock.timers.tick(999)
    await flush()
    assert.equal(reads, 1)
    t.mock.timers.tick(1)
    await flush()
    assert.equal(reads, 2)
    lifetime.stop()
  })

  await t.test('existing-key-buy-prior-receipt', async t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
    t.mock.method(Math, 'random', () => 0)
    let reads = 0
    let buys = 0
    const { view, lifetime } = fixture(t, {
      receipt: async () => kafkaReceipt,
      buy: async () => { buys++; return kafkaReceipt },
      result: async () => { reads++; return { message: 'pending' } },
    }, { requestId: 'prior-key', rejectionConfirmed: true }, false, true)
    await flush()
    await view.buy()
    await flush()
    assert.equal(buys, 0)
    assert.equal(reads, 1)
    t.mock.timers.tick(999)
    await flush()
    assert.equal(reads, 1)
    t.mock.timers.tick(1)
    await flush()
    assert.equal(reads, 2)
    lifetime.stop()
  })

  await t.test('pending-confirmation-to-kafka-recovery', async t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
    t.mock.method(Math, 'random', () => 0)
    let receiptPolls = 0
    let reads = 0
    const { view, lifetime } = fixture(t, {
      buy: async () => ({ orderId: originalId, state: 'PENDING_CONFIRMATION', protocolVersion: 'redis-kafka-durable-v1' }),
      receipt: async () => (++receiptPolls === 1
        ? { orderId: originalId, state: 'PENDING_CONFIRMATION', protocolVersion: 'redis-kafka-durable-v1' }
        : kafkaReceipt),
      result: async () => { reads++; return { message: 'pending' } },
    }, undefined, false, true)
    await view.buy()
    await flush()
    t.mock.timers.tick(1000)
    await flush()
    assert.equal(reads, 1)
    t.mock.timers.tick(999)
    await flush()
    assert.equal(reads, 1)
    t.mock.timers.tick(1)
    await flush()
    assert.equal(reads, 2)
    lifetime.stop()
  })

  await t.test('refresh-restore', async t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
    t.mock.method(Math, 'random', () => 0)
    let reads = 0
    const { lifetime } = fixture(t, {
      result: async () => { reads++; return { message: 'pending' } },
    }, { requestId: 'saved-key', orderId: originalId, state: 'KAFKA_DURABLE_ACCEPTED' }, false, true)
    await flush()
    assert.equal(reads, 1)
    t.mock.timers.tick(999)
    await flush()
    assert.equal(reads, 1)
    t.mock.timers.tick(1)
    await flush()
    assert.equal(reads, 2)
    lifetime.stop()
  })

  for (const action of ['manual', 'switch', 'dispose', 'deadline']) {
    await t.test(`supersede-${action}`, async t => {
      t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
      t.mock.method(Math, 'random', () => 0)
      let reads = 0
      let buys = 0
      const { view, state, lifetime } = fixture(t, {
        buy: async () => { buys++; return kafkaReceipt },
        result: async () => { reads++; return { message: '订单尚未生成' } },
      }, undefined, false, true)
      await view.buy()
      t.mock.timers.tick(200)
      await flush()
      assert.equal(reads, 1)
      if (action === 'manual') {
        await view.query()
        await flush()
        assert.equal(reads, 2)
        t.mock.timers.tick(999)
        await flush()
        assert.equal(reads, 2)
        t.mock.timers.tick(1)
        await flush()
        assert.equal(reads, 3)
      } else if (action === 'switch') {
        state.value = { ...initialScope, userId: '8', token: 'other' }
        t.mock.timers.tick(5000)
        await flush()
        assert.equal(reads, 1)
      } else if (action === 'dispose') {
        lifetime.stop()
        t.mock.timers.tick(5000)
        await flush()
        assert.equal(reads, 1)
      } else {
        t.mock.timers.setTime(Date.now() + 65_000)
        t.mock.timers.tick(400)
        await flush()
        assert.equal(reads, 1)
        assert.match(view.notice.value, /订单尚未生成/)
      }
      assert.equal(buys, 1)
      lifetime.stop()
    })
  }
})

test('quick recheck works on real wall clock and does not speed up failures', async t => {
  t.mock.method(Math, 'random', () => 0)
  const times = []
  let buys = 0
  const start = Date.now()
  const { view, lifetime } = fixture(t, {
    buy: async () => { buys++; return kafkaReceipt },
    result: async () => {
      times.push(Date.now() - start)
      return times.length === 1 ? { message: '订单尚未生成' } : { orderId: originalId, orderStatus: 0 }
    },
  }, undefined, false, true)
  await view.buy()
  await new Promise(resolve => setTimeout(resolve, 900))
  await flush()
  assert.equal(buys, 1)
  assert.equal(times.length, 2)
  assert.ok(times[0] >= 180, `first read too early: ${times[0]}`)
  assert.ok(times[1] - times[0] >= 370 && times[1] - times[0] < 900, `quick retry elapsed unexpected: ${times[1] - times[0]}`)
  assert.equal(view.result.value.orderId, originalId)
  lifetime.stop()

  const failureTimes = []
  let failureBuys = 0
  const failureStart = Date.now()
  const failing = fixture(t, {
    buy: async () => { failureBuys++; return kafkaReceipt },
    result: async () => {
      failureTimes.push(Date.now() - failureStart)
      if (failureTimes.length === 1) throw new RequestFailure('rate limit', 429, 429)
      return { orderId: originalId, orderStatus: 0 }
    },
  }, undefined, false, true)
  await failing.view.buy()
  await new Promise(resolve => setTimeout(resolve, 900))
  await flush()
  assert.equal(failureBuys, 1)
  assert.equal(failureTimes.length, 1)
  await new Promise(resolve => setTimeout(resolve, 500))
  await flush()
  assert.equal(failureTimes.length, 2)
  assert.ok(failureTimes[1] - failureTimes[0] >= 950, `failure retry accelerated: ${failureTimes[1] - failureTimes[0]}`)
  assert.equal(failing.view.result.value.orderId, originalId)
  failing.lifetime.stop()
})

test('awaited fast recheck bounds jitter, keeps the 14-read cap, and preserves subsequent backoff', async t => {
  for (const [rand, r1, r2, r3, r4] of [
    [0, 100, 2000, 4000, 5000],
    [0.999999, 249, 2499, 4499, 5499],
  ]) {
    await t.test(`rand=${rand}`, async t => {
      t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
      t.mock.method(Math, 'random', () => rand)
      let buys = 0
      const waits = []
      const { view, lifetime } = fixture(t, {
        buy: async () => { buys++; return kafkaReceipt },
        result: async (_activity, id, _signal, session, wait) => {
          assert.equal(id, originalId)
          assert.equal(session.userId, '7')
          waits.push(wait)
          return waits.length === 1 ? { message: '订单尚未生成' } : null
        },
      }, undefined, false, true, true)
      await view.buy()
      await flush()
      assert.equal(buys, 1)
      assert.deepEqual(waits, [true])
      t.mock.timers.tick(r1 - 1)
      await flush()
      assert.equal(waits.length, 1)
      t.mock.timers.tick(1)
      await flush()
      assert.deepEqual(waits, [true, true])
      t.mock.timers.tick(r2 - 1)
      await flush()
      assert.equal(waits.length, 2)
      t.mock.timers.tick(1)
      await flush()
      assert.deepEqual(waits, [true, true, false])
      t.mock.timers.tick(r3 - 1)
      await flush()
      assert.equal(waits.length, 3)
      t.mock.timers.tick(1)
      await flush()
      assert.deepEqual(waits, [true, true, false, false])
      t.mock.timers.tick(r4 - 1)
      await flush()
      assert.equal(waits.length, 4)
      t.mock.timers.tick(1)
      await flush()
      assert.equal(waits.length, 5)
      for (let i = 0; i < 15; i++) {
        t.mock.timers.tick(5500)
        await flush()
      }
      assert.equal(buys, 1)
      assert.ok(waits.length > 5 && waits.length <= 14)
      assert.equal(waits.filter(Boolean).length, 2)
      lifetime.stop()
    })
  }
})

test('awaited fast recheck never fires on errors, non-empty results, cancellations, releases, recovery, or session changes', async t => {
  const cases = [
    ['error', async () => { throw new RequestFailure('boom', 500, 500) }, true],
    ['rate-limit', async () => { throw new RequestFailure('too many', 429, 429) }, true],
    ['auth-stop', async () => { throw new RequestFailure('forbidden', 403, 403) }, false],
    ['awaiting-stock', async () => ({ orderId: originalId, orderStatus: 2, stockRestored: 0 }), true],
    ['expired', async () => ({ receiptOrderId: originalId, releaseReason: 'RESERVATION_EXPIRED', message: '已释放' }), false],
    ['wrong-order', async () => ({ orderId: 'other', orderStatus: 0 }), true],
    ['partial-status', async () => ({ orderStatus: 0, message: 'pending' }), true],
    ['error-envelope', async () => ({ code: 500, message: 'boom' }), true],
  ]
  for (const [name, respond, expectsRetry] of cases) {
    await t.test(name, async t => {
      t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
      t.mock.method(Math, 'random', () => 0)
      let buys = 0
      const waits = []
      const { view, lifetime } = fixture(t, {
        buy: async () => { buys++; return kafkaReceipt },
        result: async (_activity, _id, _signal, _session, wait) => {
          waits.push(wait)
          return respond()
        },
      }, undefined, false, false, true)
      await view.buy()
      await flush()
      assert.deepEqual(waits, [true])
      if (!expectsRetry) {
        t.mock.timers.tick(10_000)
        await flush()
        assert.deepEqual(waits, [true])
        assert.equal(buys, 1)
        lifetime.stop()
        return
      }
      t.mock.timers.tick(999)
      await flush()
      assert.equal(waits.length, 1)
      t.mock.timers.tick(1)
      await flush()
      assert.deepEqual(waits, [true, false])
      assert.equal(buys, 1)
      lifetime.stop()
    })
  }

  for (const action of ['manual', 'switch', 'dispose', 'deadline']) {
    await t.test(`supersede-${action}`, async t => {
      t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
      t.mock.method(Math, 'random', () => 0)
      let buys = 0
      const waits = []
      const { view, state, lifetime } = fixture(t, {
        buy: async () => { buys++; return kafkaReceipt },
        result: async (_activity, _id, _signal, _session, wait) => {
          waits.push(wait)
          return { message: '订单尚未生成' }
        },
      }, undefined, false, false, true)
      await view.buy()
      await flush()
      assert.deepEqual(waits, [true])
      if (action === 'manual') {
        await view.query()
        await flush()
        assert.deepEqual(waits, [true, false])
        t.mock.timers.tick(999)
        await flush()
        assert.equal(waits.length, 2)
      } else if (action === 'switch') {
        state.value = { ...initialScope, userId: '8', token: 'other' }
        t.mock.timers.tick(5000)
        await flush()
        assert.deepEqual(waits, [true])
      } else if (action === 'dispose') {
        lifetime.stop()
        t.mock.timers.tick(5000)
        await flush()
        assert.deepEqual(waits, [true])
      } else {
        t.mock.timers.setTime(Date.now() + 65_000)
        t.mock.timers.tick(100)
        await flush()
        assert.deepEqual(waits, [true])
        assert.match(view.notice.value, /订单尚未生成/)
      }
      assert.equal(buys, 1)
      lifetime.stop()
    })
  }

  await t.test('recovered-pending-confirmation-never-reuses-await', async t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
    t.mock.method(Math, 'random', () => 0)
    let receiptPolls = 0
    const waits = []
    const { view, lifetime } = fixture(t, {
      buy: async () => ({ orderId: originalId, state: 'PENDING_CONFIRMATION', protocolVersion: 'redis-kafka-durable-v1' }),
      receipt: async () => (++receiptPolls === 1
        ? { orderId: originalId, state: 'PENDING_CONFIRMATION', protocolVersion: 'redis-kafka-durable-v1' }
        : kafkaReceipt),
      result: async (_activity, _id, _signal, _session, wait) => {
        waits.push(wait)
        return { message: 'pending' }
      },
    }, undefined, false, false, true)
    await view.buy()
    await flush()
    t.mock.timers.tick(1000)
    await flush()
    assert.deepEqual(waits, [false])
    t.mock.timers.tick(999)
    await flush()
    assert.equal(waits.length, 1)
    t.mock.timers.tick(1)
    await flush()
    assert.deepEqual(waits, [false, false])
    lifetime.stop()
  })
})
