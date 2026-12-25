import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'
import { effectScope, reactive, ref } from 'vue'

let server, http, useOrderDetail, useOrderSession, orderRetryDelay, RequestFailure, api
before(async () => {
  server = await createServer({
    root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, appType: 'custom',
    resolve: { alias: { '@': fileURLToPath(new URL('../src', import.meta.url)) } },
    plugins: [{ name: 'order-detail-test', enforce: 'pre',
      resolveId(id) { if (id === 'element-plus') return '\0element-plus' },
      load(id) {
        if (id === '\0element-plus') return 'export const ElMessage = { error: globalThis.toast, warning: globalThis.toast, success: globalThis.toast }'
      } }],
    ssr: { noExternal: ['element-plus'] }, optimizeDeps: { noDiscovery: true, include: [] },
    server: { middlewareMode: true, hmr: false, watch: null },
  })
  globalThis.toast = message => globalThis.messages.push(message)
  ;({ default: http, RequestFailure } = await server.ssrLoadModule('/src/api/request.ts'))
  api = await server.ssrLoadModule('/src/api/index.ts')
  ;({ useOrderSession } = await server.ssrLoadModule('/src/composables/useOrderSession.ts'))
  ;({ useOrderDetail, orderRetryDelay } = await server.ssrLoadModule('/src/composables/useOrderDetail.ts'))
})
after(async () => {
  delete globalThis.toast
  await server?.close()
})

const settle = () => new Promise(resolve => setImmediate(resolve))
const success = id => ({ status: 200, data: { code: 0, data: { orderId: id } } })
const fallback = { status: 503, data: { code: 503, service: 'order', message: 'unavailable' } }

function fixture(t, reply) {
  const calls = [], messages = [], orderId = ref(''), scope = effectScope()
  const auth = reactive({ userId: 'A', token: 'A-token' })
  const store = new Map([['mall_admin_uid', 'A'], ['mall_admin_token', 'A-token']])
  const globals = { messages, window: new EventTarget(), localStorage: { getItem: key => store.get(key) ?? null } }
  const previous = Object.getOwnPropertyDescriptors(globalThis)
  for (const [key, value] of Object.entries(globals)) Object.defineProperty(globalThis, key, { configurable: true, value })
  const adapter = http.defaults.adapter
  http.defaults.adapter = async config => {
    calls.push(config)
    const result = await reply(calls.length, config)
    if (result.status !== 200) throw Object.assign(new Error('failed'), { config, response: result })
    return { config, ...result }
  }
  const refreshes = []
  const page = scope.run(() => useOrderSession(auth))
  const view = scope.run(() => useOrderDetail(auth, orderId, async () => { refreshes.push(auth.userId) }))
  t.after(() => {
    scope.stop()
    http.defaults.adapter = adapter
    for (const key of Object.keys(globals)) {
      if (previous[key]) Object.defineProperty(globalThis, key, previous[key])
      else delete globalThis[key]
    }
  })
  return { ...page, ...view, calls, messages, auth, store, orderId, scope, refreshes }
}

test('order list, payment and cancellation cannot borrow another tab’s login before a storage event', async t => {
  const view = fixture(t, () => success('42'))
  const pending = api.payOrder('42', view.session)
  view.store.set('mall_admin_token', 'B-token')
  view.store.set('mall_admin_uid', 'B')
  await assert.rejects(pending, /登录状态已变更/)
  await assert.rejects(api.cancelOrder('42', view.session), /登录状态已变更/)
  await assert.rejects(api.listOrders({}, false, view.session), /登录状态已变更/)
  await assert.rejects(api.listOrders({}, true, view.session), /登录状态已变更/)
  assert.equal(view.session.current(), false)
  assert.equal(view.expired.value, true)
  assert.equal(view.calls.length, 0)
  assert.deepEqual(view.messages, [])
})

test('an account change after dispatch discards late list results and write acknowledgements', async t => {
  let release
  const waiting = new Promise(resolve => { release = resolve })
  const view = fixture(t, () => waiting)
  const list = api.listOrders({}, false, view.session)
  const action = api.cancelOrder('42', view.session)
  await settle()
  assert.equal(view.calls.length, 2)
  for (const call of view.calls) {
    assert.equal(call.headers.get('Authorization'), 'Bearer A-token')
    assert.equal(call.signal, view.session.config.signal)
  }
  view.store.set('mall_admin_token', 'new-A-token')
  release(success('42'))
  await Promise.all([assert.rejects(list, /登录状态已变更/), assert.rejects(action, /登录状态已变更/)])
  assert.equal(view.session.current(), false)
  assert.equal(view.calls.length, 2)
  assert.deepEqual(view.messages, [])
})

for (const trigger of ['storage', 'clear', 'login', 'dispose']) {
  test('order page expires permanently on ' + trigger, async t => {
    const view = fixture(t, () => success('42'))
    window.dispatchEvent(Object.assign(new Event('storage'), { key: 'unrelated' }))
    assert.equal(view.session.current(), true)
    if (trigger === 'login') view.auth.token = 'renewed'
    else if (trigger === 'dispose') view.scope.stop()
    else window.dispatchEvent(Object.assign(new Event('storage'), { key: trigger === 'clear' ? null : 'mall_admin_uid' }))
    assert.equal(view.session.config.signal.aborted, true)
    assert.equal(view.session.current(), false)
    await assert.rejects(api.payOrder('42', view.session))
    assert.equal(view.calls.length, 0)
    assert.deepEqual(view.messages, [])
  })
}

const pendingOrder = (orderId, couponId) => ({ status: 200, data: { code: 0, data: { orderId, userId: 'A', status: 0, couponId, payAmount: couponId ? 80 : 100 } } })
const offer = (userCouponId, payAmount = 80) => ({ status: 200, data: { code: 0, data: { availableCoupons: [{ userCouponId, payAmount, available: true }], unavailableCoupons: [] } } })

test('invalid quote cannot send a coupon lock request', async t => {
  const view = fixture(t, n => n === 1 ? pendingOrder('42') : offer('7', null))
  await view.openOrder('42')
  await view.openQuote()
  const item = view.quote.value?.availableCoupons[0]
  if (item) await view.bind(item)
  assert.equal(view.calls.filter(call => call.url.endsWith('/apply-coupon')).length, 0)
  assert.equal(view.messages.length, 1)
  assert.match(view.messages[0], /试算/)
})

for (const action of ['switch', 'refresh', 'account', 'close', 'dismiss']) {
  test(action + ' invalidates an in-flight quote before a late response can populate checkout', async t => {
    let release
    const waiting = new Promise(resolve => { release = resolve })
    const view = fixture(t, n => n === 2 ? waiting : pendingOrder(n === 3 && action === 'switch' ? '43' : '42'))
    await view.openOrder('42')
    const pending = view.openQuote()
    await settle()
    assert.equal(view.quoting.value, true)
    assert.deepEqual(JSON.parse(view.calls[1].data), { orderId: '42' })
    assert.equal(view.calls[1].purchaseSession.userId, 'A')
    if (action === 'switch') await view.openOrder('43')
    else if (action === 'refresh') await view.openOrder('42')
    else if (action === 'account') view.auth.userId = 'B'
    else if (action === 'close') view.cancelDetail()
    else view.quoteVisible.value = false
    assert.equal(view.calls[1].signal.aborted, true)
    release(offer('7'))
    await pending
    assert.equal(view.quote.value, null)
    assert.equal(view.quoting.value, false)
    assert.equal(view.quoteVisible.value, false)
    assert.deepEqual(view.messages, [])
  })
}

for (const code of [500, 9003]) {
  test('uncertain bind reloads the order without resubmitting or prompting a retry for code ' + code, async t => {
    const failure = { status: 200, data: { code, message: '请稍后重试' } }
    const replies = [pendingOrder('42'), offer('7'), failure, pendingOrder('42', '7')]
    const view = fixture(t, n => replies[n - 1])
    await view.openOrder('42')
    await view.openQuote()
    await view.bind(view.quote.value.availableCoupons[0])
    assert.equal(view.calls.length, 4)
    assert.equal(view.calls.filter(call => call.url.endsWith('/apply-coupon')).length, 1)
    assert.equal(view.calls[3].url, view.calls[0].url)
    assert.equal(view.order.value.couponId, '7')
    assert.equal(view.quoteVisible.value, false)
    assert.equal(view.messages.length, 1)
    assert.match(view.messages[0], /核实/)
  })
}

test('a stale item cannot bind to another order and a late bind cannot dismiss a newer checkout', async t => {
  let release, finish
  const oldBind = new Promise(resolve => { release = resolve })
  const newBind = new Promise(resolve => { finish = resolve })
  const replies = [pendingOrder('42'), offer('7'), oldBind, pendingOrder('43'), offer('7'), newBind]
  const view = fixture(t, n => replies[n - 1])
  await view.openOrder('42')
  await view.openQuote()
  const staleItem = view.quote.value.availableCoupons[0]
  const pending = view.bind(staleItem)
  await settle()
  await view.openOrder('43')
  await view.openQuote()
  await view.bind(staleItem)
  assert.equal(view.calls.length, 5)
  assert.equal(view.calls[2].url, '/api/orders/42/apply-coupon')
  assert.equal(view.calls[2].signal.aborted, true)
  const item = view.quote.value.availableCoupons[0]
  const binding = view.bind(item)
  await view.bind(item)
  await settle()
  release(pendingOrder('42', '7'))
  await pending
  assert.equal(view.quoteVisible.value, true)
  assert.equal(view.bindingId.value, '7')
  assert.equal(view.order.value.orderId, '43')
  assert.deepEqual(view.refreshes, [])
  assert.deepEqual(view.messages, [])
  assert.equal(view.calls.length, 6)
  assert.equal(view.calls[5].url, '/api/orders/43/apply-coupon')
  assert.equal(view.calls[5].purchaseSession.userId, 'A')
  finish(pendingOrder('43', '7'))
  await binding
  assert.equal(view.quoteVisible.value, false)
  assert.equal(view.order.value.couponId, '7')
  assert.deepEqual(view.refreshes, ['A'])
})

test('a storage change before the event arrives blocks binding the previous account’s coupon', async t => {
  const view = fixture(t, n => n === 1 ? pendingOrder('42') : offer('7'))
  await view.openOrder('42')
  await view.openQuote()
  view.store.set('mall_admin_token', 'B-token')
  await view.bind(view.quote.value.availableCoupons[0])
  assert.equal(view.calls.length, 2)
  assert.equal(view.quoteVisible.value, false)
})

test('only the read after a write recovers, with the original account and no intermediate toast', async t => {
  const view = fixture(t, n => n === 2 ? fallback : success('42'))
  await api.payOrder('42', view.session)
  await view.openOrder('42')
  assert.deepEqual(view.calls.map(c => [c.method, c.url]), [
    ['post', '/api/orders/42/pay'], ['get', '/api/orders/42'], ['get', '/api/orders/42'],
  ])
  for (const call of view.calls.slice(1)) {
    assert.equal(call.headers.get('Authorization'), 'Bearer A-token')
    assert.equal(call.purchaseSession.userId, 'A')
    assert.equal(call.signal, view.calls[1].signal)
  }
  assert.equal(view.order.value.orderId, '42')
  assert.deepEqual(view.messages, [])
})

test('a second fallback stops and reports once, manual query remains available', async t => {
  const view = fixture(t, n => n <= 2 ? fallback : success('42'))
  await view.openOrder('42')
  assert.equal(view.calls.length, 2)
  assert.deepEqual(view.messages, ['unavailable'])
  assert.equal(view.loading.value, false)
  await view.openOrder('42')
  assert.equal(view.order.value.orderId, '42')
})

test('other services, statuses, business errors, timeouts and excessive Retry-After never retry', async t => {
  const replies = [{ status: 503, data: { code: 503 } }, { status: 503, data: { code: 503, service: 'coupon' } },
    { status: 503, data: { code: 500, service: 'order' } }, { ...fallback, status: 502 }, { ...fallback, status: 200 },
    { ...fallback, headers: { 'retry-after': '4' } }, { ...fallback, headers: { 'retry-after': 'invalid' } },
    { status: 429 }, { status: 504 }, success('41')]
  const view = fixture(t, (n, config) => {
    if (n > replies.length) throw Object.assign(new Error('timeout'), { config, code: 'ECONNABORTED' })
    return replies[n - 1]
  })
  for (let n = 1; n <= replies.length + 1; n++) {
    await view.openOrder('42')
    assert.equal(view.calls.length, n)
    assert.equal(view.messages.length, n)
    assert.equal(view.order.value, null)
  }
})

test('bounded Retry-After honors seconds and HTTP dates', () => {
  const delay = header => orderRetryDelay(new RequestFailure('busy', 503, 503, header, true, undefined, true))
  assert.equal(delay(undefined), 1100)
  assert.equal(delay('0'), 1100)
  assert.equal(delay('2'), 2000)
  assert.equal(delay('3'), 3000)
  assert.equal(delay('4'), null)
  assert.equal(delay(new Date(Date.now() + 10000).toUTCString()), null)
  assert.equal(delay(new Date(0).toUTCString()), 1100)
})

for (const action of ['account', 'storage', 'close', 'edit', 'dispose']) {
  test(action + ' cancels the pending recovery without a second GET or toast', async t => {
    const view = fixture(t, () => fallback)
    const pending = view.openOrder('42')
    await settle()
    assert.equal(view.loading.value, true)
    if (action === 'account') {
      view.auth.token = 'B-token'
      view.auth.userId = 'B'
    } else if (action === 'storage') {
      view.store.set('mall_admin_token', 'B-token')
      view.store.set('mall_admin_uid', 'B')
      window.dispatchEvent(Object.assign(new Event('storage'), { key: 'mall_admin_uid' }))
    } else if (action === 'close') view.cancelDetail()
    else if (action === 'edit') view.orderId.value = '43'
    else view.scope.stop()
    await pending
    assert.equal(view.calls.length, 1)
    assert.equal(view.calls[0].signal.aborted, true)
    assert.equal(view.loading.value, false)
    assert.deepEqual(view.messages, [])
  })
}

for (const changeAccount of [false, true]) {
  test('late network response cannot overwrite ' + (changeAccount ? 'another account' : 'another order'), async t => {
    let release
    const waiting = new Promise(resolve => { release = resolve })
    const view = fixture(t, n => n === 1 ? waiting : success('43'))
    const old = view.openOrder('42')
    await settle()
    if (changeAccount) {
      view.auth.userId = 'B'
      view.auth.token = 'B-token'
      view.store.set('mall_admin_uid', 'B')
      view.store.set('mall_admin_token', 'B-token')
      assert.equal(view.calls[0].signal.aborted, true)
    }
    await view.openOrder('43')
    release(success('42'))
    await old
    assert.equal(view.calls[0].signal.aborted, true)
    assert.equal(view.order.value.orderId, '43')
    assert.equal(view.calls[1].headers.get('Authorization'), changeAccount ? 'Bearer B-token' : 'Bearer A-token')
    assert.deepEqual(view.messages, [])
  })
}

const capturedOrder = (id, status = 3) => ({ status: 200, data: { code: 0, data: { orderId: id, userId: 'A', status } } })

test('a fresh capture refreshes before the usual pending interval without increasing the poll budget', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  t.mock.method(Math, 'random', () => 0)
  const view = fixture(t, () => capturedOrder('42', 3))
  await view.openOrder('42', 'captured')
  for (const [i, delay] of [100, 1400, 1500, 3000].entries()) {
    t.mock.timers.tick(delay - 1)
    await settle()
    assert.equal(view.calls.length, i + 1)
    t.mock.timers.tick(1)
    await settle()
    assert.equal(view.calls.length, i + 2)
  }
  t.mock.timers.tick(10000)
  await settle()
  assert.equal(view.calls.length, 5)
  assert.equal(view.order.value.status, 3)
  assert.deepEqual(view.calls[0].params, { awaitPosting: true, includePayment: true })
  assert.ok(view.calls.slice(1).every(call => !call.params?.awaitPosting))
  assert.ok(view.calls.every(call => call.method === 'get'))
})

test('a valid capture cannot regress to unpaid during replica lag or apply a different buyer response', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  t.mock.method(Math, 'random', () => 0)
  const view = fixture(t, n => n <= 3 ? pendingOrder('42') : capturedOrder('42', 1))
  await view.openOrder('42')
  await view.openOrder('42', 'captured')
  assert.equal(view.order.value.status, 3)
  t.mock.timers.tick(100)
  await settle()
  assert.equal(view.order.value.status, 3)
  t.mock.timers.tick(1400)
  await settle()
  assert.equal(view.order.value.status, 1)
  assert.deepEqual(view.refreshes, ['A'])
  assert.equal(view.calls.length, 4)
})

test('capture poll stops on crossed order ownership and cancellation', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const view = fixture(t, n => {
    const reply = capturedOrder('42', n === 2 ? 1 : 3)
    if (n === 2) reply.data.data.userId = 'B'
    return reply
  })
  await view.openOrder('42', 'captured')
  t.mock.timers.tick(200)
  await settle()
  assert.equal(view.order.value.userId, 'A')
  assert.equal(view.order.value.status, 3)
  assert.equal(view.calls.length, 2)
  t.mock.timers.tick(3000)
  await settle()
  assert.equal(view.calls.length, 2)
  await view.openOrder('42', 'captured')
  view.cancelDetail()
  t.mock.timers.tick(3000)
  await settle()
  assert.equal(view.calls.length, 3)
  assert.deepEqual(view.refreshes, [])
})

test('capture read through gateway fallback stays on normal pacing', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const view = fixture(t, n => n === 1 ? fallback : capturedOrder('42', n === 2 ? 3 : 1))
  const open = view.openOrder('42', 'captured')
  await settle()
  t.mock.timers.tick(3000)
  await open
  assert.equal(view.calls.length, 2)
  assert.deepEqual(view.calls[0].params, { awaitPosting: true, includePayment: true })
  assert.equal(view.calls[1].params?.awaitPosting, undefined)
  t.mock.timers.tick(1499)
  await settle()
  assert.equal(view.calls.length, 2)
  t.mock.timers.tick(1)
  await settle()
  assert.equal(view.calls.length, 3)
  assert.equal(view.order.value.status, 1)
})

test('status 3 order polls with a finite budget and stops without error when still pending', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const view = fixture(t, () => capturedOrder('42', 3))
  await view.openOrder('42')
  assert.equal(view.order.value.status, 3)
  assert.equal(view.loading.value, false)
  for (let i = 0; i < 6; i++) {
    t.mock.timers.tick(1500)
    await settle()
  }
  assert.equal(view.calls.length, 5)
  assert.equal(view.order.value.status, 3)
  assert.deepEqual(view.refreshes, [])
  assert.deepEqual(view.messages, [])
})

test('status 3 order stops polling and refreshes list when transitioning to status 1', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const view = fixture(t, n => capturedOrder('42', n >= 3 ? 1 : 3))
  await view.openOrder('42')
  assert.equal(view.order.value.status, 3)
  t.mock.timers.tick(1500)
  await settle()
  assert.equal(view.order.value.status, 3)
  t.mock.timers.tick(1500)
  await settle()
  assert.equal(view.order.value.status, 1)
  t.mock.timers.tick(3000)
  await settle()
  assert.equal(view.calls.length, 3)
  assert.deepEqual(view.refreshes, ['A'])
  assert.deepEqual(view.messages, [])
})

test('status 3 polling stops cleanly on error without clearing order or showing toast', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const view = fixture(t, n => n === 1 ? capturedOrder('42', 3) : fallback)
  await view.openOrder('42')
  t.mock.timers.tick(1500)
  await settle()
  t.mock.timers.tick(3000)
  await settle()
  assert.equal(view.calls.length, 2)
  assert.equal(view.order.value.status, 3)
  assert.deepEqual(view.messages, [])
})

for (const action of ['account', 'close', 'dispose']) {
  test(action + ' cancels status 3 polling and discards late responses', async t => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    let release
    const waiting = new Promise(resolve => { release = resolve })
    const view = fixture(t, n => n === 1 ? capturedOrder('42', 3) : waiting)
    await view.openOrder('42')
    t.mock.timers.tick(1500)
    await settle()
    assert.equal(view.calls.length, 2)
    if (action === 'account') {
      view.auth.userId = 'B'
      view.auth.token = 'B-token'
      view.store.set('mall_admin_uid', 'B')
      view.store.set('mall_admin_token', 'B-token')
    } else if (action === 'close') {
      view.cancelDetail()
    } else {
      view.scope.stop()
    }
    assert.equal(view.calls[1].signal.aborted, true)
    release(capturedOrder('42', 1))
    await settle()
    assert.equal(view.order.value, null)
    assert.deepEqual(view.refreshes, [])
    assert.deepEqual(view.messages, [])
  })
}
