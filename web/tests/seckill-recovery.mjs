import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'
import { effectScope, ref } from 'vue'

let server
let useSeckillAttempt
let RequestFailure
let isConfirmedRejection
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
  api = await server.ssrLoadModule('/src/api/request.ts')
  seckillApi = await server.ssrLoadModule('/src/api/index.ts')
  RequestFailure = api.RequestFailure
})
after(async () => { await server?.close() })

const attemptKey = 'mall:seckill:attempt:7:11'
const initialScope = { userId: '7', activityId: '11', token: 'session' }
const originalId = '2127279010135285760'
const flush = async () => {
  for (let i = 0; i < 8; i++) await Promise.resolve()
}

function fixture(t, endpoints, pending) {
  const state = ref({ ...initialScope })
  const store = new Map(pending ? [[attemptKey, JSON.stringify(pending)]] : [])
  const lifetime = effectScope()
  const view = lifetime.run(() => useSeckillAttempt(() => state.value, endpoints, () => ({
    getItem: key => store.get(key) ?? null,
    setItem: (key, value) => store.set(key, value),
  }), endpoints ? () => true : undefined))
  t.after(() => lifetime.stop())
  return { view, state, store, lifetime }
}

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
  const cases = [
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
    if (path.endsWith('/buy')) return response(503, { code: 503, message: '订单处理暂时繁忙' }, { 'Retry-After': '1' })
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
