import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { after, before, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'
import { createRenderer, effectScope, onScopeDispose, reactive, ref } from 'vue'
import { compileScript, parse } from 'vue/compiler-sfc'

let server, api, request, couponIntent, payConfirm, useOrderSession, useOrderGreenChannel, useOrderPayConfirm
let runParallelSeckill, formatCouponTemplateRule

const buyer = '1001'
const templateId = '9100000000000000001'
const otherTemplateId = '9100000000000000002'
const claimId = '9100000000000000011'
const userCouponId = '9100000000000000022'
const otherCouponId = '9100000000000000033'
let originalKey
const pendingReceipt = { claimId, userCouponId, state: 'PENDING' }
const deliveredReceipt = { claimId, userCouponId, state: 'DELIVERED' }
const views = new Map([
  ['/orders-view.setup.ts', 'OrdersView'],
  ['/payment-status.setup.ts', 'LocalPaymentStatus'],
  ['/wallet-view.setup.ts', 'MyCouponsView'],
])

before(async () => {
  server = await createServer({
    root: fileURLToPath(new URL('..', import.meta.url)),
    configFile: false,
    appType: 'custom',
    resolve: { alias: { '@': fileURLToPath(new URL('../src', import.meta.url)) } },
    plugins: [{
      name: 'green-channel-test',
      enforce: 'pre',
      resolveId(id) {
        if (id === 'element-plus' || id === 'vue-router' || id.endsWith('.vue')) return '\0' + id
        if (views.has(id)) return id
      },
      load(id) {
        if (id === '\0element-plus') return `
          export const ElMessage = { error() {}, warning() {}, success() {} }
          export const ElButton = {}, ElCol = {}, ElDescriptions = {}, ElDescriptionsItem = {}, ElDialog = {},
            ElInput = {}, ElOption = {}, ElRadioButton = {}, ElRadioGroup = {}, ElRow = {}, ElSelect = {},
            ElTable = {}, ElTableColumn = {}, ElTag = {}, ElAlert = {}, ElForm = {}, ElFormItem = {}, ElPagination = {}
        `
        if (id === '\0vue-router') return 'export const useRoute = () => window.route'
        if (id.endsWith('/stores/auth.ts')) return 'export const useAuthStore = () => window.auth'
        if (id.endsWith('.vue')) return 'export default {}'
        if (views.has(id)) {
          const filename = fileURLToPath(new URL('../src/views/' + views.get(id) + '.vue', import.meta.url))
          const { descriptor } = parse(readFileSync(filename, 'utf8'), { filename })
          return compileScript(descriptor, { id: 'orders-test' }).content
        }
      },
    }],
    ssr: { noExternal: ['element-plus', 'vue-router'] },
    optimizeDeps: { noDiscovery: true, include: [] },
    server: { middlewareMode: true, hmr: false, watch: null },
  })
  api = await server.ssrLoadModule('/src/api/index.ts')
  request = await server.ssrLoadModule('/src/api/request.ts')
  couponIntent = await server.ssrLoadModule('/src/composables/couponIntent.ts')
  originalKey = couponIntent.newIntent().key
  assert.match(originalKey, /^[a-f0-9]{32}$/)
  payConfirm = await server.ssrLoadModule('/src/composables/payConfirm.ts')
  ;({ useOrderSession } = await server.ssrLoadModule('/src/composables/useOrderSession.ts'))
  ;({ useOrderGreenChannel } = await server.ssrLoadModule('/src/composables/useOrderGreenChannel.ts'))
  ;({ useOrderPayConfirm } = await server.ssrLoadModule('/src/composables/useOrderPayConfirm.ts'))
  ;({ runParallelSeckill, formatCouponTemplateRule } = await server.ssrLoadModule('/src/composables/useParallelSeckill.ts'))
})

after(async () => { await server?.close() })

function jsonResponse(data, code = 0, status = 200) {
  return new Response(JSON.stringify({ code, data }), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function deferred() {
  let resolve, reject
  const promise = new Promise((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

async function settle() {
  for (let i = 0; i < 6; i++) await new Promise(resolve => setImmediate(resolve))
}

function setupHarness(t, respond, initialUser = buyer) {
  const saved = new Map([
    ['mall_admin_uid', initialUser],
    ['mall_admin_token', 'token-' + initialUser],
  ])
  const calls = []
  const locks = new Map()
  const storage = {
    get length() { return saved.size },
    key: i => [...saved.keys()][i] ?? null,
    getItem: key => saved.get(key) ?? null,
    setItem: (key, value) => { saved.set(key, value) },
    removeItem: key => { saved.delete(key) },
  }
  const browser = new EventTarget()
  const sessionStore = new Map()
  browser.sessionStorage = {
    getItem: key => sessionStore.get(key) ?? null,
    setItem: (key, value) => { sessionStore.set(key, value) },
    removeItem: key => { sessionStore.delete(key) },
  }
  browser.navigator = {
    locks: {
      request(name, { signal }, action) {
        const next = (locks.get(name) ?? Promise.resolve()).then(() => {
          if (signal.aborted) throw new DOMException('Aborted', 'AbortError')
          return action()
        })
        locks.set(name, next.catch(() => {}))
        return next
      },
    },
  }
  const globals = { window: browser, localStorage: storage }
  const previous = Object.fromEntries(Object.keys(globals).map(k => [k, Object.getOwnPropertyDescriptor(globalThis, k)]))
  for (const [k, v] of Object.entries(globals)) Object.defineProperty(globalThis, k, { configurable: true, value: v })
  const defaults = request.default.defaults
  const prevDefaults = { adapter: defaults.adapter, baseURL: defaults.baseURL, env: defaults.env }
  defaults.adapter = 'fetch'
  defaults.baseURL = 'https://mall.invalid'
  defaults.env = {
    ...defaults.env,
    fetch: async req => {
      const url = new URL(req.url)
      const bodyText = req.body ? await req.text() : ''
      const call = {
        method: req.method,
        path: url.pathname,
        params: Object.fromEntries(url.searchParams),
        key: req.headers.get('Idempotency-Key'),
        auth: req.headers.get('Authorization'),
        bodyText,
        signal: req.signal,
      }
      calls.push(call)
      return respond(call, calls.length)
    },
  }
  const auth = reactive({ userId: initialUser, token: 'token-' + initialUser })
  const scope = effectScope()
  t.after(async () => {
    scope.stop()
    await settle()
    Object.assign(defaults, prevDefaults)
    for (const [k, desc] of Object.entries(previous)) {
      if (desc) Object.defineProperty(globalThis, k, desc)
      else delete globalThis[k]
    }
  })
  function switchUser(uid) {
    saved.set('mall_admin_uid', uid)
    saved.set('mall_admin_token', 'token-' + uid)
    auth.userId = uid
    auth.token = 'token-' + uid
  }
  function saveClaim(uid, tpl, entry) {
    saved.set(`mall:coupon:v2:claim:${uid}:${tpl}`, JSON.stringify(entry))
  }
  function readClaim(uid, tpl) {
    const raw = saved.get(`mall:coupon:v2:claim:${uid}:${tpl}`)
    return raw ? JSON.parse(raw) : null
  }
  return { saved, calls, storage, browser, auth, scope, switchUser, saveClaim, readClaim, sessionStore }
}

test('selected quote consumes the exact price context once without exposing it to storage or other sessions', async t => {
  const orderId = 'ORD-Q'
  const h = setupHarness(t, call => call.path === '/api/seckill/result'
    ? jsonResponse({ orderId, orderStatus: 0, quoteContext: 'sample-price' })
    : jsonResponse({ availableCoupons: [], unavailableCoupons: [] }))
  const session = { ...h.auth }
  const observed = await api.seckillResult('11', orderId, undefined, session)
  assert.equal('quoteContext' in observed, false)
  await api.quoteCoupons({ orderId: 'other', userCouponId }, undefined, session)
  await api.quoteCoupons({ orderId }, undefined, session)
  await api.quoteCoupons({ orderId, userCouponId }, undefined, session)
  await api.quoteCoupons({ orderId, userCouponId }, undefined, session)
  assert.deepEqual(h.calls.slice(1).map(call => JSON.parse(call.bodyText).quoteContext),
    [undefined, undefined, 'sample-price', undefined])
  await api.seckillResult('11', orderId, undefined, session)
  h.switchUser('1002')
  await api.quoteCoupons({ orderId, userCouponId }, undefined, { ...h.auth })
  assert.equal(JSON.parse(h.calls.at(-1).bodyText).quoteContext, undefined)
  assert.ok([...h.saved.values()].every(value => !value.includes('sample-price')))
})

test('expired order context falls back to a normal quote without a second order request', async t => {
  const orderId = 'ORD-EXPIRE'
  const h = setupHarness(t, call => call.path === '/api/seckill/result'
    ? jsonResponse({ orderId, orderStatus: 0, quoteContext: 'short-price' })
    : jsonResponse({ availableCoupons: [], unavailableCoupons: [] }))
  const session = { ...h.auth }
  let now = Date.now()
  t.mock.method(Date, 'now', () => now)
  await api.seckillResult('11', orderId, undefined, session)
  now += 3000
  await api.quoteCoupons({ orderId, userCouponId }, undefined, session)
  assert.equal(h.calls.length, 2)
  assert.equal(JSON.parse(h.calls.at(-1).bodyText).quoteContext, undefined)
})

const makeOrder = (overrides = {}) => ({
  orderId: 'ORD-2026-AB12',
  userId: buyer,
  activityId: '11',
  productName: '测试商品',
  seckillPrice: 100,
  quantity: 1,
  totalAmount: 100,
  payAmount: 100,
  status: 0,
  createTime: '2026-12-20T00:00:00',
  ...overrides,
})

const checkoutId = 'ORD-2026-AB12'
const checkoutPath = '/api/orders/' + checkoutId
const receiptData = (state, patch = {}) => ({
  orderId: checkoutId, userId: buyer, payAmount: '100.00', couponId: 'NONE', state, ...patch,
})

function checkoutHarness(t, readReceipt, options = {}) {
  const h = setupHarness(t, call => {
    if (call.path === checkoutPath + '/pay-confirmed') {
      if (options.pay) return options.pay(call)
      throw new TypeError('payment timeout')
    }
    if (call.path === checkoutPath + '/payment-receipt') return readReceipt(call)
    if (call.path === checkoutPath + '/payment') return options.posting?.() ?? jsonResponse(null)
    if (call.path === checkoutPath + '/refund') return options.refund?.() ?? jsonResponse(null)
    if (call.path === '/api/coupon/my/page') return jsonResponse({ total: 0, current: 1, size: 20, records: [] })
    if (call.path === '/api/orders') return jsonResponse({ records: [], nextCursor: null })
    if (call.path === checkoutPath) return options.detail?.() ?? jsonResponse(makeOrder())
    if (call.path === '/api/orders/OTHER') return jsonResponse(makeOrder({ orderId: 'OTHER' }))
    return jsonResponse(null, 500)
  })
  const writes = () => h.calls.filter(call => call.method !== 'GET')
  const reads = () => h.calls.filter(call => call.path.endsWith('/payment-receipt'))
  return { ...h, writes, reads }
}

async function mountView(h, module, props = {}, emit = () => {}) {
  const { default: view } = await server.ssrLoadModule(module)
  window.auth = h.auth
  if (module === '/orders-view.setup.ts') window.route = reactive({ query: { orderId: checkoutId } })
  let page
  const app = createRenderer({
    createComment: () => ({}), insert() {}, remove() {}, parentNode: () => null, nextSibling: () => null,
  }).createApp({
    setup() {
      page = view.setup(props, { expose() {}, emit })
      return () => null
    },
  })
  app.mount({})
  let mounted = true
  const unmount = () => {
    if (mounted) app.unmount()
    mounted = false
  }
  h.scope.run(() => onScopeDispose(unmount))
  await settle()
  return { ...page, unmount }
}

const mountOrders = h => mountView(h, '/orders-view.setup.ts')

test('order page records the confirmed inputs before dispatch and recovers debit, posting and refund despite stale detail', async t => {
  let state = 'CAPTURED'
  let storedAtDispatch
  const h = checkoutHarness(t, () => jsonResponse(receiptData(state)), {
    pay() {
      storedAtDispatch = JSON.parse([...h.sessionStore.values()][0])
      throw new TypeError('lost response')
    },
  })
  const page = await mountOrders(h)
  assert.equal(page.requestPayConfirm(), true)
  await Promise.all([page.confirmPay(), page.confirmPay()])
  await settle()
  assert.deepEqual(storedAtDispatch, {
    userId: buyer, orderId: checkoutId, expectedCouponId: 'NONE', expectedPayAmount: '100.00',
    submittedAt: storedAtDispatch.submittedAt,
  })
  assert.ok(Number.isSafeInteger(storedAtDispatch.submittedAt))
  assert.deepEqual(h.calls.map(call => call.path), [
    '/api/orders', checkoutPath, checkoutPath + '/pay-confirmed', checkoutPath,
    checkoutPath + '/payment-receipt', '/api/orders',
  ])
  const read = h.reads()[0]
  assert.equal(read.method, 'GET')
  assert.equal(read.bodyText, '')
  assert.deepEqual(read.params, {})
  assert.equal(read.auth, 'Bearer token-' + buyer)
  assert.equal(read.key, null)
  assert.equal(page.order.value.status, 0)
  assert.equal(page.paymentState.value, 'CAPTURED')
  assert.match(page.paymentHint.value, /已扣款，商户确认中/)
  assert.equal(page.orderLabel(page.order.value), '已扣款待入账')
  const wallet = await mountView(h, '/wallet-view.setup.ts')
  wallet.openUse({ id: userCouponId, userId: buyer, status: 0 })
  wallet.orderId.value = checkoutId
  assert.equal(wallet.paymentBlocked.value, true)
  await wallet.submitUse()
  assert.equal(h.writes().length, 1)
  wallet.unmount()
  for (const [answer, expected] of [
    ['UNCONFIRMED', 'CAPTURED'], ['PAID', 'PAID'], ['REFUND_PENDING', 'REFUND_PENDING'],
    ['PAID', 'REFUND_PENDING'], ['REFUNDED', 'REFUNDED'], ['CAPTURED', 'REFUNDED'],
  ]) {
    state = answer
    await page.queryPaymentReceipt()
    await page.openOrder(checkoutId)
    assert.equal(page.paymentState.value, expected)
    assert.equal(page.paymentBlocked.value, true)
    assert.equal(page.ownPendingOrder.value, false)
    assert.equal(page.requestPayConfirm(), false)
    assert.equal(page.requestPaymentRetry(), false)
    await page.confirmPay()
    await page.act('cancel')
    await page.openQuote()
    page.startExpedite(templateId)
    page.startRefreshReceipt(templateId)
    page.skipAndPay()
    assert.equal(page.confirmVisible.value, false)
    assert.equal(page.quoteVisible.value, false)
    assert.equal(h.writes().length, 1)
  }
})

test('unknown checkout has a finite read budget and only an explicit unchanged confirmation may send again', async t => {
  for (const final of ['UNCONFIRMED', 'CAPTURED', 'REVIEW', 'failed']) {
    await t.test(final, async sub => {
      const expected = { expectedPayAmount: '68.50', expectedCouponId: userCouponId }
      const receipt = state => jsonResponse(receiptData(state, { couponId: userCouponId, payAmount: '68.50' }))
      const h = checkoutHarness(sub, () => {
        if (h.reads().length === 1) return jsonResponse(null)
        if (h.reads().length === 2) throw new TypeError('read timeout')
        if (h.reads().length <= 4) return receipt('UNCONFIRMED')
        if (final === 'failed') return jsonResponse(null, 503, 503)
        return receipt(final)
      }, {
        detail: () => jsonResponse(makeOrder({ couponId: userCouponId, payAmount: 68.5 })),
        pay() {
          if (h.writes().length === 1) return jsonResponse({})
          return jsonResponse({ orderId: checkoutId, paymentStatus: 'CAPTURED', merchantStatus: 'PAID' })
        },
      })
      const page = await mountOrders(h)
      sub.mock.timers.enable({ apis: ['setTimeout'] })
      assert.equal(page.requestPayConfirm(), true)
      await page.confirmPay()
      await settle()
      assert.equal(h.reads().length, 1)
      assert.equal(page.paymentState.value, 'UNKNOWN')
      assert.equal(page.requestPaymentRetry(), false)
      assert.equal(page.requestPayConfirm(), false)
      for (const [delay, count] of [[1499, 1], [1, 2], [2999, 2], [1, 3], [60000, 3]]) {
        sub.mock.timers.tick(delay)
        await settle()
        assert.equal(h.reads().length, count)
        assert.equal(h.writes().length, 1)
      }
      assert.equal(h.calls.filter(call => call.path === '/api/orders').length, 1)
      assert.equal(page.canRetryPayment.value, true)
      assert.equal(page.requestPayConfirm(), false)
      await page.queryPaymentReceipt()
      assert.equal(h.reads().length, 4)
      assert.equal(page.requestPaymentRetry(), true)
      assert.equal(page.paySnapshot.value.retry, true)
      assert.equal(h.writes().length, 1)
      await Promise.all([page.confirmPay(), page.confirmPay()])
      await settle()
      assert.equal(h.reads().length, 5)
      assert.equal(h.writes().length, final === 'UNCONFIRMED' ? 2 : 1)
      for (const call of h.writes()) {
        assert.equal(call.path, checkoutPath + '/pay-confirmed')
        assert.deepEqual(JSON.parse(call.bodyText), expected)
      }
      assert.equal(page.confirmVisible.value, false)
      assert.equal(page.requestPayConfirm(), false)
      assert.equal(page.canRetryPayment.value, false)
    })
  }
})

test('the payment receipt must match the buyer, order, canonical amount, coupon, HTTP status and known state', async t => {
  for (const [label, answer, expected] of [
    ['buyer', () => jsonResponse(receiptData('UNCONFIRMED', { userId: '2002' })), 'MISMATCH'],
    ['order', () => jsonResponse(receiptData('PAID', { orderId: 'OTHER' })), 'MISMATCH'],
    ['amount', () => jsonResponse(receiptData('CAPTURED', { payAmount: '101.00' })), 'MISMATCH'],
    ['decimal', () => jsonResponse(receiptData('UNCONFIRMED', { payAmount: '100.0' })), 'MISMATCH'],
    ['number', () => jsonResponse(receiptData('UNCONFIRMED', { payAmount: 100 })), 'MISMATCH'],
    ['coupon', () => jsonResponse(receiptData('UNCONFIRMED', { couponId: userCouponId })), 'MISMATCH'],
    ['missing', () => jsonResponse(receiptData('UNCONFIRMED', { couponId: null })), 'MISMATCH'],
    ['state', () => jsonResponse(receiptData('DECLINED')), 'MISMATCH'],
    ['authorization', () => jsonResponse(null, 403, 403), 'DENIED'],
    ['unauthorized envelope', () => jsonResponse(null, 401), 'DENIED'],
    ['review', () => jsonResponse(receiptData('REVIEW')), 'REVIEW'],
    ['closed', () => jsonResponse(receiptData('CLOSED')), 'CLOSED'],
    ['HTTP 202', () => jsonResponse(receiptData('UNCONFIRMED'), 0, 202), 'UNKNOWN'],
    ['empty', () => jsonResponse(null), 'UNKNOWN'],
  ]) {
    await t.test(label, async sub => {
      const h = checkoutHarness(sub, answer)
      const page = await mountOrders(h)
      sub.mock.timers.enable({ apis: ['setTimeout'] })
      page.requestPayConfirm()
      await page.confirmPay()
      await settle()
      for (const delay of [1500, 3000, 60000]) {
        sub.mock.timers.tick(delay)
        await settle()
      }
      assert.equal(h.reads().length, expected === 'UNKNOWN' ? 3 : 1)
      assert.equal(page.paymentState.value, expected)
      assert.equal(page.paymentChecking.value, false)
      assert.equal(page.requestPayConfirm(), false)
      assert.equal(page.requestPaymentRetry(), false)
      await page.act('cancel')
      await page.confirmPay()
      assert.equal(h.writes().length, 1)
    })
  }
})

test('a late receipt cannot act on a different order, buyer, expired session or disposed order page', async t => {
  for (const trigger of ['order', 'account', 'expire', 'dispose']) {
    await t.test(trigger, async sub => {
      const gate = deferred()
      const h = checkoutHarness(sub, () => gate.promise)
      const page = await mountOrders(h)
      page.requestPayConfirm()
      await page.confirmPay()
      await settle()
      const active = h.reads()[0]
      assert.equal(active.signal.aborted, false)
      if (trigger === 'order') window.route.query.orderId = 'OTHER'
      if (trigger === 'account') h.switchUser('2002')
      if (trigger === 'expire') window.dispatchEvent(Object.assign(new Event('storage'), { key: 'mall_admin_token' }))
      if (trigger === 'dispose') page.unmount()
      await settle()
      assert.equal(active.signal.aborted, true)
      gate.resolve(jsonResponse(receiptData('PAID')))
      await settle()
      assert.equal(h.calls.filter(call => call.path === '/api/orders').length, 1)
      assert.equal(h.writes().length, 1)
      assert.notEqual(page.paymentState.value, 'PAID')
      if (trigger === 'order') {
        assert.equal(page.order.value.orderId, 'OTHER')
        assert.equal(page.requestPayConfirm(), true)
        window.route.query.orderId = checkoutId
        await settle()
        assert.equal(page.confirmVisible.value, false)
        assert.equal(page.requestPayConfirm(), false)
        assert.equal(h.reads().length, 2)
        assert.equal(h.writes().length, 1)
      } else {
        assert.equal(page.requestPayConfirm(), false)
      }
    })
  }
})

test('reload, damaged session storage and storage failures never turn the previous confirmation into authorization', async t => {
  for (const mode of ['reload', 'bad JSON', 'wrong owner', 'drift', 'memory', 'another buyer']) {
    await t.test(mode, async sub => {
      let detail = makeOrder()
      const h = checkoutHarness(sub, () => jsonResponse(receiptData('CAPTURED')), {
        detail: () => jsonResponse(detail),
      })
      if (mode === 'memory') {
        Object.defineProperty(h.browser, 'sessionStorage', { get() { throw new Error('storage disabled') } })
      }
      const first = await mountOrders(h)
      first.requestPayConfirm()
      await first.confirmPay()
      await settle()
      first.unmount()
      if (mode !== 'memory') {
        const [[key, value]] = h.sessionStore
        if (mode === 'bad JSON') h.sessionStore.set(key, '{')
        if (mode === 'wrong owner') h.sessionStore.set(key, JSON.stringify({ ...JSON.parse(value), userId: '2002' }))
        if (mode === 'drift') detail = makeOrder({ couponId: userCouponId, payAmount: 68.5 })
        if (mode === 'another buyer') {
          h.switchUser('2002')
          detail = makeOrder({ userId: '2002' })
        }
        const reload = new EventTarget()
        reload.sessionStorage = h.browser.sessionStorage
        Object.defineProperty(globalThis, 'window', { configurable: true, value: reload })
      }
      const reopened = await mountOrders(h)
      assert.equal(h.writes().length, 1)
      assert.equal(reopened.requestPayConfirm(), mode === 'another buyer')
      assert.equal(reopened.requestPaymentRetry(), false)
      assert.equal(reopened.paymentBlocked.value, mode !== 'another buyer')
      assert.equal(h.reads().length, mode === 'reload' ? 2 : 1)
      if (mode === 'reload' || mode === 'memory') assert.equal(reopened.paymentState.value, 'CAPTURED')
      else if (mode !== 'another buyer') assert.equal(reopened.paymentState.value, 'MISMATCH')
    })
  }
})

test('when order detail is unavailable the original receipt stays queryable but cannot authorize payment', async t => {
  let available = true
  let state = 'UNCONFIRMED'
  const h = checkoutHarness(t, () => jsonResponse(receiptData(state)), {
    detail: () => available ? jsonResponse(makeOrder()) : jsonResponse(null, 503, 503),
    pay() {
      available = false
      throw new TypeError('timeout')
    },
  })
  const page = await mountOrders(h)
  page.requestPayConfirm()
  await page.confirmPay()
  await settle()
  assert.equal(page.order.value.orderId, checkoutId)
  assert.equal(page.requestPayConfirm(), false)
  page.unmount()
  const reload = new EventTarget()
  reload.sessionStorage = h.browser.sessionStorage
  Object.defineProperty(globalThis, 'window', { configurable: true, value: reload })
  const reopened = await mountOrders(h)
  assert.equal(reopened.order.value, null)
  assert.equal(reopened.showRecovery.value, true)
  assert.equal(reopened.missingPaymentOrderId.value, checkoutId)
  assert.equal(h.reads().length, 2)
  assert.equal(reopened.requestPayConfirm(), false)
  assert.equal(reopened.requestPaymentRetry(), false)
  reopened.cancelDetail()
  assert.equal(reopened.showRecovery.value, false)
  state = 'PAID'
  await reopened.openOrder(checkoutId)
  await settle()
  assert.equal(reopened.paymentState.value, 'PAID')
  assert.equal(h.reads().length, 3)
  await reopened.queryPaymentReceipt()
  assert.equal(h.reads().length, 4)
  assert.equal(h.writes().length, 1)
})

test('a confirmed payment adds no recovery read and trusted posting retires storage without reopening stale checkout', async t => {
  for (const merchantStatus of ['PENDING', 'PAID', 'legacy', 'omitted']) {
    await t.test(merchantStatus, async sub => {
      const posting = {
        orderId: checkoutId, state: 'PAID', reason: 'SETTLED', capturedAmount: 100,
        refundedAmount: 0, paidAt: '2026-12-20T00:00:00', refundedAt: null,
      }
      let detail = makeOrder()
      const h = checkoutHarness(sub, () => jsonResponse(null), {
        detail: () => jsonResponse(detail),
        pay() {
          detail = makeOrder({ status: 1, payment: posting })
          if (merchantStatus === 'omitted') return jsonResponse(undefined)
          return jsonResponse(merchantStatus === 'legacy' ? null : {
            orderId: checkoutId, paymentStatus: 'CAPTURED', merchantStatus,
          })
        },
      })
      const page = await mountOrders(h)
      page.requestPayConfirm()
      await page.confirmPay()
      await settle()
      assert.equal(h.calls.length, 5)
      assert.equal(page.paymentState.value, 'PAID')
      assert.equal(page.showRecovery.value, false)
      assert.equal(h.sessionStore.size, 0)
      detail = makeOrder()
      await page.openOrder(checkoutId)
      assert.equal(page.orderLabel(page.order.value), '已支付')
      assert.equal(page.requestPayConfirm(), false)
      await page.openQuote()
      await page.act('cancel')
      assert.equal(h.reads().length, 0)
      assert.equal(h.writes().length, 1)
    })
  }
})

test('an incomplete gateway envelope is never an old-server payment success', async t => {
  for (const body of [{ code: 0, service: 'order' }, { message: 'ok' }]) {
    const h = checkoutHarness(t, () => jsonResponse(receiptData('REVIEW')), {
      pay: () => new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } }),
    })
    const page = await mountOrders(h)
    assert.equal(page.requestPayConfirm(), true)
    await page.confirmPay()
    await settle()
    assert.equal(page.paymentState.value, 'REVIEW')
    assert.equal(h.writes().length, 1)
    page.unmount()
    h.scope.stop()
  }
})

test('a closed order can leave review through a verified refund without enabling payment', async t => {
  let state = 'REVIEW'
  let status = 0
  const h = checkoutHarness(t, () => jsonResponse(receiptData(state)), {
    detail: () => jsonResponse(makeOrder({ status })),
    pay() {
      status = 2
      throw new TypeError('lost response')
    },
  })
  const page = await mountOrders(h)
  page.requestPayConfirm()
  await page.confirmPay()
  await settle()
  assert.equal(page.paymentState.value, 'REVIEW')
  state = 'UNCONFIRMED'
  await page.queryPaymentReceipt()
  assert.equal(page.paymentState.value, 'REVIEW')
  assert.equal(page.requestPaymentRetry(), false)
  state = 'REFUND_PENDING'
  await page.openOrder(checkoutId)
  await settle()
  assert.equal(page.paymentState.value, state)
  state = 'REFUNDED'
  await page.queryPaymentReceipt()
  assert.equal(page.paymentState.value, state)
  assert.equal(h.sessionStore.size, 0)
  assert.equal(page.requestPaymentRetry(), false)
  assert.equal(page.requestPayConfirm(), false)
  assert.equal(h.writes().length, 1)
})

test('the merchant panel advances a verified debit to paid, pending refund and refunded without re-enabling payment', async t => {
  const posting = {
    orderId: checkoutId, state: 'PAID', reason: 'SETTLED', capturedAmount: 100,
    paidAt: '2026-12-20T00:00:00', refundedAmount: 0, refundedAt: null,
  }
  let orderStatus = 0
  let merchant = { ...posting, capturedAmount: 1 }
  const h = checkoutHarness(t, () => jsonResponse(receiptData('REFUNDED')), {
    detail: () => jsonResponse(makeOrder({ status: orderStatus })),
    pay() {
      orderStatus = 1
      return jsonResponse({ orderId: checkoutId, paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' })
    },
    posting: () => jsonResponse(merchant),
    refund: () => jsonResponse({ ...posting, state: 'REFUND_PENDING', reason: 'REQUESTED' }),
  })
  const page = await mountOrders(h)
  page.requestPayConfirm()
  await page.confirmPay()
  const panel = await mountView(h, '/payment-status.setup.ts', {
    order: page.order.value, session: page.session,
  }, (event, data) => {
    assert.equal(event, 'observed')
    page.observePosting(data)
  })
  assert.equal(page.paymentState.value, 'CAPTURED')
  assert.equal(page.showRecovery.value, true)
  assert.equal(panel.payment.value, null)
  assert.equal(panel.error.value, true)
  panel.confirming.value = true
  await panel.refund()
  assert.equal(h.writes().length, 1)
  merchant = posting
  await panel.load()
  assert.equal(page.paymentState.value, 'PAID')
  assert.equal(h.sessionStore.size, 0)
  assert.equal(h.reads().length, 0)
  panel.confirming.value = true
  await panel.refund()
  assert.equal(page.paymentState.value, 'REFUND_PENDING')
  assert.equal(page.showRecovery.value, true)
  assert.equal(h.sessionStore.size, 1)
  await page.queryPaymentReceipt()
  assert.equal(page.paymentState.value, 'REFUNDED')
  assert.equal(h.sessionStore.size, 0)
  orderStatus = 0
  await page.openOrder(checkoutId)
  assert.equal(page.orderLabel(page.order.value), '已退款')
  assert.equal(page.requestPayConfirm(), false)
  assert.equal(page.requestPaymentRetry(), false)
  assert.deepEqual(h.writes().map(call => call.path), [checkoutPath + '/pay-confirmed', checkoutPath + '/refund'])
})

test('validOrderId supports alphanumeric hyphen historical IDs and rejects traversal or blanks', () => {
  for (const id of ['42', '2127279010135285760', 'ORD-2026-AB12', 'legacy_order.1']) {
    assert.equal(api.validOrderId(id), true, id)
  }
  for (const bad of ['', ' ', '.', '..', 'a/b', 'a\\b', 'a b', 'a?b', 'a'.repeat(65)]) {
    assert.equal(api.validOrderId(bad), false, bad)
  }
})

test('expediteClaimReceipt and payOrderConfirmed enforce exact HTTP contracts without leaking body or mutating legacy APIs', async t => {
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return jsonResponse(deliveredReceipt)
    if (call.path.endsWith('/pay-confirmed')) return jsonResponse(null)
    return jsonResponse(null)
  })
  const session = { userId: buyer, token: 'token-' + buyer }
  const receipt = await api.expediteClaimReceipt(templateId, 'ORD-2026-AB12', originalKey, new AbortController().signal, session)
  assert.deepEqual(receipt, deliveredReceipt)
  const expediteCall = h.calls[0]
  assert.equal(expediteCall.method, 'POST')
  assert.equal(expediteCall.path, `/api/coupon/claim/${templateId}/expedite`)
  assert.deepEqual(expediteCall.params, { orderId: 'ORD-2026-AB12', preferReceipt: 'true' })
  assert.equal(expediteCall.key, originalKey)
  assert.equal(expediteCall.auth, 'Bearer token-' + buyer)
  assert.equal(expediteCall.bodyText, '')

  await assert.rejects(
    api.expediteClaimReceipt(templateId, '../bad', originalKey, new AbortController().signal, session),
    /订单号无效/,
  )

  const orderPage = h.scope.run(() => useOrderSession(h.auth))
  await api.payOrderConfirmed('ORD-2026-AB12', { expectedPayAmount: '12.30', expectedCouponId: 'NONE' }, orderPage.session)
  const payCall = h.calls[1]
  assert.equal(payCall.method, 'POST')
  assert.equal(payCall.path, '/api/orders/ORD-2026-AB12/pay-confirmed')
  assert.deepEqual(payCall.params, { receiptVersion: '2' })
  assert.deepEqual(JSON.parse(payCall.bodyText), { expectedPayAmount: '12.30', expectedCouponId: 'NONE' })

  await assert.rejects(
    api.payOrderConfirmed('ORD-2026-AB12', { expectedPayAmount: '12.3', expectedCouponId: 'NONE' }, orderPage.session),
    /支付金额格式无效/,
  )
  await assert.rejects(
    api.payOrderConfirmed('ORD-2026-AB12', { expectedPayAmount: '12.30', expectedCouponId: '0' }, orderPage.session),
    /优惠券标识格式无效/,
  )
  assert.equal(h.calls.length, 2)
  assert.equal(typeof api.payOrder, 'function')
  assert.equal(typeof api.getClaimReceipt, 'function')
})

test('runParallelSeckill never claims without a template and does not wait for a slow coupon promise', async () => {
  let claims = 0
  let buys = 0
  const noCoupon = await runParallelSeckill({
    selectedTemplateId: '',
    seckill: { buy: async () => { buys++; return 'order-1' } },
    coupon: {
      phase: ref('NEW'),
      intent: ref(undefined),
      busy: ref(false),
      blocked: ref(false),
      submit: async () => { claims++ },
      query: async () => { claims++ },
    },
  })
  assert.equal(noCoupon.couponAction, 'NONE')
  assert.equal(buys, 1)
  assert.equal(claims, 0)

  const slowCoupon = deferred()
  let couponFinished = false
  const parallel = await runParallelSeckill({
    selectedTemplateId: templateId,
    seckill: { buy: async () => { buys++; return 'order-2' } },
    coupon: {
      phase: ref('NEW'),
      intent: ref(undefined),
      busy: ref(false),
      blocked: ref(false),
      submit: () => slowCoupon.promise.then(() => { couponFinished = true }),
      query: async () => {},
    },
  })
  assert.equal(parallel.couponAction, 'SUBMIT')
  assert.equal(parallel.seckillSettled.status, 'fulfilled')
  assert.equal(couponFinished, false)
  slowCoupon.resolve()
  const couponResult = await parallel.couponTask
  assert.equal(couponResult.status, 'fulfilled')
  assert.equal(couponFinished, true)
})

test('runParallelSeckill isolates failures and skips duplicate claims for delivered, blocked or pending intents', async () => {
  const orderEvents = []
  const failedCoupon = await runParallelSeckill({
    selectedTemplateId: templateId,
    seckill: { buy: async () => { orderEvents.push('buy-ok'); return 'ord' } },
    coupon: {
      phase: ref('NEW'),
      intent: ref(undefined),
      busy: ref(false),
      blocked: ref(false),
      submit: () => { throw new Error('coupon down') },
      query: async () => {},
    },
  })
  assert.equal(failedCoupon.seckillSettled.status, 'fulfilled')
  assert.equal((await failedCoupon.couponTask).status, 'rejected')
  assert.deepEqual(orderEvents, ['buy-ok'])

  let couponKept = false
  const failedBuy = await runParallelSeckill({
    selectedTemplateId: templateId,
    seckill: { buy: async () => { throw new Error('sold out') } },
    coupon: {
      phase: ref('NEW'),
      intent: ref(undefined),
      busy: ref(false),
      blocked: ref(false),
      submit: async () => { couponKept = true },
      query: async () => {},
    },
  })
  assert.equal(failedBuy.seckillSettled.status, 'rejected')
  assert.equal((await failedBuy.couponTask).status, 'fulfilled')
  assert.equal(couponKept, true)

  let queried = 0
  let submitted = 0
  const pendingRes = await runParallelSeckill({
    selectedTemplateId: templateId,
    seckill: { buy: async () => 'ord' },
    coupon: {
      phase: ref('PENDING'),
      intent: ref({ key: originalKey, round: 1, receipt: pendingReceipt }),
      busy: ref(false),
      blocked: ref(false),
      submit: async () => { submitted++ },
      query: async () => { queried++ },
    },
  })
  assert.equal(pendingRes.couponAction, 'QUERY')
  assert.equal(queried, 1)
  assert.equal(submitted, 0)

  for (const [phase, blocked, busy, expected] of [
    ['DELIVERED', false, false, 'SKIPPED_DELIVERED'],
    ['CONFLICT', false, false, 'SKIPPED_BLOCKED'],
    ['NEW', true, false, 'SKIPPED_BLOCKED'],
    ['NEW', false, true, 'SKIPPED_BUSY'],
  ]) {
    const res = await runParallelSeckill({
      selectedTemplateId: templateId,
      seckill: { buy: async () => 'ord' },
      coupon: {
        phase: ref(phase),
        intent: ref(undefined),
        busy: ref(busy),
        blocked: ref(blocked),
        submit: async () => { submitted++ },
        query: async () => { queried++ },
      },
    })
    assert.equal(res.couponAction, expected)
  }
  assert.equal(submitted, 0)
  assert.equal(formatCouponTemplateRule({ type: 1, discountValue: 20, threshold: 100 }), '满100减20')
  assert.equal(formatCouponTemplateRule({ type: 2, discountValue: 0.85, maxDiscountAmount: 30, threshold: 50 }), '8.5折，封顶¥30，满50可用')
})

test('confirmation amount accepts exact DECIMAL(12,2) values and rejects fraction or width overflow', () => {
  assert.equal(payConfirm.formatPayAmount(150000000.02), '150000000.02')
  assert.equal(payConfirm.formatPayAmount('9999999999.99'), '9999999999.99')
  assert.equal(payConfirm.formatPayAmount(0), '0.00')
  for (const invalid of [1e-9, 1.000000001, 12.345, 10000000000, '10000000000.00', '04.50', '1e2', Infinity, NaN]) {
    assert.equal(payConfirm.formatPayAmount(invalid), null, String(invalid))
  }
})

test('the first checkout view only reuses a settled ledger for this exact buyer, amount and order', () => {
  const order = makeOrder({ status: 1, couponId: userCouponId, payAmount: 68.5 })
  const payment = { orderId: order.orderId, state: 'PAID', reason: 'SETTLED', capturedAmount: 68.5,
    paidAt: '2026-12-20T00:01:00', refundedAmount: 0 }
  const inspect = (entry = payment, patch = {}, user = buyer) =>
    payConfirm.verifiedCheckoutPosting({ ...order, ...patch, payment: entry }, user)
  assert.equal(inspect(), payment)
  assert.equal(inspect(payment, {}, 'someone-else'), null)
  for (const edit of [{ state: 'REFUNDED' }, { orderId: 'foreign' }, { reason: 'ORDER_CLOSED' },
    { capturedAmount: '68.50' }, { capturedAmount: 68.55 }, { paidAt: '' }, { paidAt: 123 },
    { refundedAt: 'now' }, { refundedAmount: 0.01 }]) {
    assert.equal(inspect({ ...payment, ...edit }), null)
  }
  for (const edit of [{ status: 0 }, { status: 3 }, { status: 2 }, { payAmount: null }, { couponId: 'invalid' }]) {
    assert.equal(inspect(payment, edit), null)
  }
  assert.equal(inspect(null), null)
})

test('payConfirm handles legacy null payAmount only without coupon and rejects bound coupon missing amount', () => {
  assert.deepEqual(
    payConfirm.buildPayConfirmedPayload({ payAmount: null, totalAmount: 88.5, couponId: undefined }),
    { expectedPayAmount: '88.50', expectedCouponId: 'NONE' },
  )
  assert.deepEqual(
    payConfirm.buildPayConfirmedPayload({ payAmount: undefined, totalAmount: '12.3', couponId: '' }),
    { expectedPayAmount: '12.30', expectedCouponId: 'NONE' },
  )
  assert.equal(
    payConfirm.buildPayConfirmedPayload({ payAmount: null, totalAmount: 88.5, couponId: userCouponId }),
    null,
  )
  assert.equal(
    payConfirm.buildPayConfirmedPayload({ payAmount: undefined, totalAmount: 88.5, couponId: userCouponId }),
    null,
  )
  assert.deepEqual(
    payConfirm.buildPayConfirmedPayload({ payAmount: '68.50', totalAmount: 88.5, couponId: userCouponId }),
    { expectedPayAmount: '68.50', expectedCouponId: userCouponId },
  )
  assert.equal(
    payConfirm.buildPayConfirmedPayload({ payAmount: 12.345, totalAmount: 12.345, couponId: undefined }),
    null,
  )
})

test('useOrderPayConfirm keeps dialog snapshot equal to request, refuses drift, and never retries timeout', async t => {
  let mode = 'timeout'
  const h = setupHarness(t, call => {
    if (call.method === 'GET') return jsonResponse(null)
    assert.equal(call.path, mode === 'timeout' ? '/api/orders/ORD-2026-AB12/pay-confirmed' : '/api/orders/ORD-2/pay-confirmed')
    if (mode === 'timeout') throw new TypeError('network timeout')
    if (mode === 'mismatch') return jsonResponse(null, 409, 409)
    return jsonResponse(null)
  })
  const order = ref(makeOrder({ payAmount: null, totalAmount: 88.5, couponId: undefined }))
  const loading = ref(false)
  const refreshes = []
  const listRefreshes = []
  const notices = []
  let cancelledWait = 0
  const page = h.scope.run(() => useOrderSession(h.auth))
  const pay = h.scope.run(() => useOrderPayConfirm(page.session, order, loading, {
    refreshOrder: async id => { refreshes.push(id) },
    refreshList: async () => { listRefreshes.push('list') },
    onBeforeConfirm: () => { cancelledWait++ },
    onNotify: (kind, text) => { notices.push([kind, text]) },
  }))

  assert.equal(pay.requestPayConfirm(), true)
  assert.equal(cancelledWait, 1)
  assert.equal(pay.confirmVisible.value, true)
  assert.equal(pay.snapshot.value.expectedPayAmount, '88.50')
  assert.equal(pay.snapshot.value.expectedCouponId, 'NONE')
  await Promise.all([pay.confirmPay(), pay.confirmPay()])
  await settle()
  const posts = () => h.calls.filter(call => call.method === 'POST')
  assert.equal(posts().length, 1)
  assert.equal(pay.requestPayConfirm(), false)
  assert.deepEqual(JSON.parse(h.calls[0].bodyText), { expectedPayAmount: '88.50', expectedCouponId: 'NONE' })
  assert.equal(pay.confirmVisible.value, false)
  assert.deepEqual(refreshes, ['ORD-2026-AB12'])
  assert.deepEqual(listRefreshes, [])
  assert.match(notices.at(-1)[1], /未确认/)

  mode = 'mismatch'
  order.value = makeOrder({ orderId: 'ORD-2', payAmount: 68.5, totalAmount: 88.5, couponId: userCouponId })
  assert.equal(pay.requestPayConfirm(), true)
  assert.equal(pay.snapshot.value.expectedPayAmount, '68.50')
  assert.equal(pay.snapshot.value.expectedCouponId, userCouponId)
  await pay.confirmPay()
  assert.equal(posts().length, 2)
  assert.deepEqual(JSON.parse(posts()[1].bodyText), { expectedPayAmount: '68.50', expectedCouponId: userCouponId })
  assert.equal(pay.confirmVisible.value, false)
  assert.deepEqual(refreshes, ['ORD-2026-AB12', 'ORD-2'])
  assert.match(notices.at(-1)[1], /已变更/)

  order.value = makeOrder({ orderId: 'ORD-3', payAmount: null, totalAmount: 88.5, couponId: userCouponId })
  assert.equal(pay.requestPayConfirm(), false)
  assert.equal(pay.confirmVisible.value, false)
  assert.equal(posts().length, 2)
  assert.deepEqual(refreshes, ['ORD-2026-AB12', 'ORD-2', 'ORD-3'])

  mode = 'ok'
  order.value = makeOrder({ orderId: 'ORD-3', payAmount: 68.5, totalAmount: 88.5, couponId: userCouponId })
  assert.equal(pay.requestPayConfirm(), true)
  order.value = makeOrder({ orderId: 'ORD-3', payAmount: 88.5, totalAmount: 88.5, couponId: undefined })
  assert.equal(pay.confirmVisible.value, false)
  await pay.confirmPay()
  assert.equal(posts().length, 2)
})

test('acceptedPendingClaims only lists current buyer accepted PENDING entries and hides keys from UI', async t => {
  const h = setupHarness(t, () => jsonResponse(null))
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  h.saveClaim(buyer, otherTemplateId, { key: 'unknown-key', round: 1 })
  h.saveClaim(buyer, '9100000000000000003', { key: 'done-key', round: 1, receipt: deliveredReceipt })
  h.saveClaim(buyer, '9100000000000000004', { key: 'conflict-key', round: 1, receipt: pendingReceipt, conflict: true })
  h.saveClaim(buyer, '9100000000000000005', { key: 'refused-key', round: 1, refused: 1004 })
  h.saveClaim('2002', '9100000000000000006', { key: 'other-user-key', round: 1, receipt: pendingReceipt })

  const list = couponIntent.acceptedPendingClaims(buyer)
  assert.equal(list.length, 1)
  assert.equal(list[0].templateId, templateId)

  const order = ref(makeOrder())
  const loading = ref(false)
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, order, loading, async () => {}))
  await settle()
  assert.equal(green.pendingItems.value.length, 1)
  assert.equal(green.pendingItems.value[0].templateId, templateId)
  assert.equal('key' in green.pendingItems.value[0], false)
  assert.equal(h.calls.length, 0)
})

test('green channel expedites on explicit click, re-quotes without auto-binding, and binds only on user confirm', async t => {
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return jsonResponse(deliveredReceipt)
    if (call.path === '/api/coupon/quote') {
      return jsonResponse({
        availableCoupons: [{
          userCouponId,
          templateId,
          couponName: '满100减20',
          type: 1,
          discountValue: 20,
          threshold: 100,
          target: 0,
          expireTime: '2026-12-31T00:00:00',
          discountAmount: 20,
          payAmount: 80,
          available: true,
        }],
        unavailableCoupons: [],
      })
    }
    if (call.path === '/api/orders/ORD-2026-AB12/apply-coupon') {
      return jsonResponse(makeOrder({ couponId: userCouponId, discountAmount: 20, payAmount: 80 }))
    }
    return jsonResponse(null)
  })
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const order = ref(makeOrder())
  const loading = ref(false)
  const listRefreshes = []
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, order, loading, async () => { listRefreshes.push(1) }))
  await settle()
  assert.equal(h.calls.length, 0)

  await Promise.all([green.expedite(templateId), green.expedite(templateId)])
  assert.equal(h.calls.filter(c => c.path.endsWith('/expedite')).length, 1)
  assert.equal(h.calls[0].key, originalKey)
  assert.equal(h.calls[0].bodyText, '')
  assert.deepEqual(h.calls[0].params, { orderId: 'ORD-2026-AB12', preferReceipt: 'true' })
  const quote = h.calls.find(c => c.path === '/api/coupon/quote')
  assert.deepEqual(JSON.parse(quote.bodyText), { orderId: 'ORD-2026-AB12', userCouponId })
  assert.equal(h.calls.filter(c => c.path.endsWith('/apply-coupon')).length, 0)
  assert.equal(order.value.couponId, undefined)
  assert.equal(green.status.value, 'ready')
  assert.equal(green.readyQuote.value.payAmount, 80)
  assert.equal(h.readClaim(buyer, templateId).receipt.state, 'DELIVERED')

  await green.confirmBind()
  assert.equal(h.calls.filter(c => c.path.endsWith('/apply-coupon')).length, 1)
  assert.equal(order.value.couponId, userCouponId)
  assert.equal(order.value.payAmount, 80)
  assert.equal(listRefreshes.length, 1)
})

test('green channel polls receipt read-only with finite budget after pending expedite and allows skip', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return jsonResponse(pendingReceipt)
    if (call.path.endsWith('/receipt')) return jsonResponse(pendingReceipt)
    return jsonResponse(null)
  })
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const order = ref(makeOrder())
  const loading = ref(false)
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, order, loading, async () => {}))
  await green.expedite(templateId)
  for (let i = 0; i < 8; i++) {
    t.mock.timers.tick(10000)
    await settle()
  }
  assert.equal(h.calls.filter(c => c.path.endsWith('/expedite')).length, 1)
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 4)
  assert.equal(green.status.value, 'waiting')

  await green.refreshReceipt(templateId)
  assert.equal(h.calls.filter(c => c.path.endsWith('/expedite')).length, 1)
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 5)

  green.skipCoupon()
  assert.equal(green.skipped.value, true)
  assert.equal(green.status.value, 'skipped')
})

test('late expedite delivery after skip, order switch or account switch never binds or reopens checkout', async t => {
  for (const interrupt of ['skip', 'order', 'account']) {
    const gate = deferred()
    const h = setupHarness(t, async call => {
      if (call.path.endsWith('/expedite')) {
        await gate.promise
        return jsonResponse(deliveredReceipt)
      }
      return jsonResponse({ availableCoupons: [], unavailableCoupons: [] })
    })
    h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
    const order = ref(makeOrder())
    const loading = ref(false)
    const green = h.scope.run(() => useOrderGreenChannel(h.auth, order, loading, async () => {}))
    const pending = green.expedite(templateId)
    await settle()
    if (interrupt === 'skip') green.skipCoupon()
    else if (interrupt === 'order') order.value = makeOrder({ orderId: 'ORD-2026-NEW9' })
    else h.switchUser('2002')
    gate.resolve()
    await pending
    assert.equal(green.readyQuote.value, null, interrupt)
    assert.equal(h.calls.filter(c => c.path === '/api/coupon/quote').length, 0, interrupt)
    assert.equal(h.calls.filter(c => c.path.endsWith('/apply-coupon')).length, 0, interrupt)
    h.scope.stop()
  }
})

test('green channel handles conflict without overwriting receipt and reports unavailable delivered coupon', async t => {
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return jsonResponse({ claimId, userCouponId: otherCouponId, state: 'DELIVERED' })
    return jsonResponse(null)
  })
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const order = ref(makeOrder())
  const loading = ref(false)
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, order, loading, async () => {}))
  await green.expedite(templateId)
  assert.equal(green.status.value, 'conflict')
  assert.equal(h.readClaim(buyer, templateId).conflict, true)
  assert.equal(h.readClaim(buyer, templateId).receipt.userCouponId, userCouponId)

  const h2 = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return jsonResponse(deliveredReceipt)
    if (call.path === '/api/coupon/quote') {
      return jsonResponse({
        availableCoupons: [],
        unavailableCoupons: [{
          userCouponId,
          templateId,
          couponName: '指定商品券',
          type: 1,
          discountValue: 20,
          threshold: 100,
          target: 1,
          expireTime: '2026-12-31T00:00:00',
          available: false,
          unavailableReason: '商品不匹配',
        }],
      })
    }
    return jsonResponse(null)
  })
  h2.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const order2 = ref(makeOrder())
  const green2 = h2.scope.run(() => useOrderGreenChannel(h2.auth, order2, ref(false), async () => {}))
  await green2.expedite(templateId)
  assert.equal(green2.status.value, 'unavailable')
  assert.match(green2.unavailableReason.value, /商品不匹配/)
  await green2.confirmBind()
  assert.equal(h2.calls.filter(c => c.path.endsWith('/apply-coupon')).length, 0)
})

test('expedite 409 or business refusal never marks localStorage conflict and keeps refreshReceipt usable', async t => {
  let step = 0
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) {
      step++
      return new Response(JSON.stringify({ code: 409, message: '当前订单暂不满足此券使用条件' }), {
        status: 409,
        headers: { 'Content-Type': 'application/json' },
      })
    }
    if (call.path.endsWith('/receipt')) return jsonResponse(deliveredReceipt)
    if (call.path === '/api/coupon/quote') {
      return jsonResponse({
        availableCoupons: [{
          userCouponId,
          templateId,
          couponName: '满100减20',
          type: 1,
          discountValue: 20,
          threshold: 100,
          target: 0,
          expireTime: '2026-12-31T00:00:00',
          discountAmount: 20,
          payAmount: 80,
          available: true,
        }],
        unavailableCoupons: [],
      })
    }
    return jsonResponse(null)
  })
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const order = ref(makeOrder())
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, order, ref(false), async () => {}))
  await green.expedite(templateId)
  assert.equal(step, 1)
  assert.equal(green.status.value, 'unavailable')
  assert.notEqual(green.status.value, 'conflict')
  assert.equal(h.readClaim(buyer, templateId).conflict, undefined)
  assert.match(green.notice.value, /暂不满足/)

  await green.refreshReceipt(templateId)
  assert.equal(green.status.value, 'ready')
  assert.equal(h.calls.filter(c => c.path.endsWith('/expedite')).length, 1)
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 1)
})

test('an incomplete quote after expedited delivery never permits binding', async t => {
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return jsonResponse(deliveredReceipt)
    return jsonResponse({ availableCoupons: [{ userCouponId, available: true }], unavailableCoupons: [] })
  })
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, ref(makeOrder()), ref(false), async () => {}))
  await green.expedite(templateId)
  await green.confirmBind()
  assert.equal(h.calls.filter(call => call.path.endsWith('/apply-coupon')).length, 0)
  assert.equal(green.status.value, 'unavailable')
  assert.equal(green.readyQuote.value, null)
})

test('confirmBind verifies couponId, userId, orderId, and payAmount and blocks payment until refreshed on mismatch or timeout', async t => {
  const quoteItem = {
    userCouponId,
    templateId,
    couponName: '满100减20',
    type: 1,
    discountValue: 20,
    threshold: 100,
    target: 0,
    expireTime: '2026-12-31T00:00:00',
    discountAmount: 20,
    payAmount: 80,
    available: true,
  }
  for (const scenario of ['wrong-coupon', 'wrong-amount', 'timeout', 'system-error', 'duplicate', 'accepted']) {
    const refreshes = []
    const notices = []
    const h = setupHarness(t, call => {
      if (call.path.endsWith('/expedite')) return jsonResponse(deliveredReceipt)
      if (call.path === '/api/coupon/quote') return jsonResponse({ availableCoupons: [quoteItem], unavailableCoupons: [] })
      if (call.path.endsWith('/apply-coupon')) {
        if (scenario === 'timeout') throw new TypeError('network timeout')
        if (scenario === 'system-error') return jsonResponse(null, 500)
        if (scenario === 'accepted') return jsonResponse(makeOrder({ couponId: userCouponId, payAmount: 80 }), 0, 202)
        if (scenario === 'duplicate') return jsonResponse(null, 9003)
        if (scenario === 'wrong-coupon') return jsonResponse(makeOrder({ couponId: otherCouponId, payAmount: 80 }))
        return jsonResponse(makeOrder({ couponId: userCouponId, payAmount: 99 }))
      }
      return jsonResponse(null)
    })
    h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
    const order = ref(makeOrder())
    const loading = ref(false)
    const green = h.scope.run(() => useOrderGreenChannel(
      h.auth,
      order,
      loading,
      async () => {},
      (kind, text) => { notices.push([kind, text]) },
      async id => { refreshes.push(id) },
    ))
    await green.expedite(templateId)
    assert.equal(green.status.value, 'ready', scenario)
    await green.confirmBind()
    assert.equal(order.value.couponId, undefined, scenario)
    assert.equal(green.bindUncertain.value, true, scenario)
    assert.deepEqual(refreshes, ['ORD-2026-AB12'], scenario)
    assert.match(notices.at(-1)[1], /核实/, scenario)

    loading.value = true
    order.value = makeOrder({ payAmount: 100 })
    loading.value = false
    assert.equal(green.bindUncertain.value, false, scenario)
    h.scope.stop()
  }
})

test('unconfirmed payment in a successful HTTP envelope reads the same order without a retry prompt', async t => {
  let code = 500
  const h = setupHarness(t, () => new Response(JSON.stringify({ code, data: null, message: '系统繁忙，请稍后重试' }), {
    status: code === 0 ? 202 : 200, headers: { 'Content-Type': 'application/json' },
  }))
  const order = ref(makeOrder({ payAmount: 80, couponId: userCouponId }))
  const page = h.scope.run(() => useOrderSession(h.auth))
  const refreshes = []
  const notices = []
  const pay = h.scope.run(() => useOrderPayConfirm(page.session, order, ref(false), {
    refreshOrder: async id => { refreshes.push(id) },
    refreshList: async () => {},
    onNotify: (kind, text) => { notices.push([kind, text]) },
  }))
  for (code of [500, 503, 9001, 9002, 9003, 0]) {
    order.value = makeOrder({ orderId: 'ORD-' + code, payAmount: 80, couponId: userCouponId })
    const before = h.calls.filter(call => call.method === 'POST').length
    assert.equal(pay.requestPayConfirm(), true)
    await pay.confirmPay()
    await settle()
    assert.equal(h.calls.filter(call => call.method === 'POST').length, before + 1)
    assert.equal(refreshes.length, before + 1)
    assert.equal(refreshes.at(-1), order.value.orderId)
    assert.equal(pay.requestPayConfirm(), false)
    assert.equal(notices.at(-1)[0], 'warning')
    assert.match(notices.at(-1)[1], /请勿重复支付/)
    assert.doesNotMatch(notices.at(-1)[1], /重试/)
  }
})

test('payConfirm distinguishes business rejection from mismatch and timeout without calling business error price change', async t => {
  assert.equal(payConfirm.isVerifiedBoundOrder(makeOrder({ couponId: userCouponId, payAmount: '80.00' }), {
    orderId: 'ORD-2026-AB12',
    userId: buyer,
    userCouponId,
    payAmount: 80,
  }), true)
  assert.equal(payConfirm.isVerifiedBoundOrder(makeOrder({ couponId: otherCouponId, payAmount: '80.00' }), {
    orderId: 'ORD-2026-AB12',
    userId: buyer,
    userCouponId,
    payAmount: 80,
  }), false)
  assert.equal(payConfirm.isVerifiedBoundOrder(makeOrder({ couponId: userCouponId, payAmount: '85.00' }), {
    orderId: 'ORD-2026-AB12',
    userId: buyer,
    userCouponId,
    payAmount: 80,
  }), false)

  const h = setupHarness(t, () => new Response(JSON.stringify({ code: 3009, message: '账户余额不足' }), {
    status: 200,
    headers: { 'Content-Type': 'application/json' },
  }))
  const order = ref(makeOrder({ payAmount: 50, totalAmount: 50, couponId: undefined }))
  const notices = []
  const refreshes = []
  const page = h.scope.run(() => useOrderSession(h.auth))
  const pay = h.scope.run(() => useOrderPayConfirm(page.session, order, ref(false), {
    refreshOrder: async id => { refreshes.push(id) },
    refreshList: async () => {},
    onNotify: (kind, text) => { notices.push([kind, text]) },
  }))
  assert.equal(pay.requestPayConfirm(), true)
  await pay.confirmPay()
  assert.equal(notices.at(-1)[0], 'error')
  assert.equal(notices.at(-1)[1], '账户余额不足')
  assert.doesNotMatch(notices.at(-1)[1], /金额.*变更/)
  assert.deepEqual(refreshes, ['ORD-2026-AB12'])
})

test('SeckillView loads templates lazily with search/pagination and OrdersView uses buyer-friendly payment copy', () => {
  const seckillSrc = readFileSync(fileURLToPath(new URL('../src/views/SeckillView.vue', import.meta.url)), 'utf8')
  const ordersSrc = readFileSync(fileURLToPath(new URL('../src/views/OrdersView.vue', import.meta.url)), 'utf8')
  assert.match(seckillSrc, /@visible-change="onTemplateDropdownVisible"/)
  assert.match(seckillSrc, /:remote-method="searchCouponTemplates"/)
  assert.match(seckillSrc, /loadMoreCouponTemplates/)
  assert.doesNotMatch(seckillSrc, /onMounted\(\(\) => \{\s*void load\(\)\s*void loadCouponTemplates\(\)/)
  assert.match(seckillSrc, /callSeq !== buyCallSeq/)
  assert.doesNotMatch(ordersSrc, /加锁/)
  assert.match(ordersSrc, /提交时会再次核对上述实付金额和优惠券/)
  assert.match(ordersSrc, /bindUncertain/)
  assert.match(ordersSrc, /openQuoteSafe/)
  assert.match(ordersSrc, /startExpedite/)
  assert.match(ordersSrc, /startRefreshReceipt/)
  assert.match(ordersSrc, /order\.status !== 0 && order\.status !== 3/)
  assert.match(ordersSrc, /已扣款，商户确认中，请勿重复支付。/)
  assert.match(ordersSrc, /order\.value\?\.status !== 0/)
})

test('payOrderConfirmed supports receiptVersion 2 PENDING, PAID, legacy empty data, and rejects malformed or mismatched receipts', async t => {
  const cases = [
    { body: { orderId: 'ORD-2026-AB12', paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' }, kind: 'warning', pattern: /已扣款，商户确认中/ },
    { body: { orderId: 'ORD-2026-AB12', paymentStatus: 'CAPTURED', merchantStatus: 'PAID' }, kind: 'success', pattern: /^支付成功$/ },
    { body: null, kind: 'success', pattern: /^支付成功$/ },
    { body: { orderId: 'OTHER-ORDER', paymentStatus: 'CAPTURED', merchantStatus: 'PAID' }, kind: 'warning', pattern: /未确认/ },
    { body: { orderId: 'ORD-2026-AB12', paymentStatus: 'FAILED', merchantStatus: 'PENDING' }, kind: 'warning', pattern: /未确认/ },
  ]
  let idx = 0
  const h = setupHarness(t, call => {
    if (call.method === 'GET') return jsonResponse(null)
    const body = cases[idx].body
    return jsonResponse(body?.orderId === 'ORD-2026-AB12' ? { ...body, orderId: order.value.orderId } : body)
  })
  const order = ref(makeOrder({ payAmount: 50, totalAmount: 50, couponId: undefined }))
  const page = h.scope.run(() => useOrderSession(h.auth))
  const refreshes = []
  const listRefreshes = []
  const notices = []
  const pay = h.scope.run(() => useOrderPayConfirm(page.session, order, ref(false), {
    refreshOrder: async id => { refreshes.push(id) },
    refreshList: async () => { listRefreshes.push(1) },
    onNotify: (kind, text) => { notices.push([kind, text]) },
  }))
  for (idx = 0; idx < cases.length; idx++) {
    order.value = makeOrder({ orderId: 'ORD-' + idx, payAmount: 50, totalAmount: 50 })
    const before = h.calls.length
    assert.equal(pay.requestPayConfirm(), true)
    await pay.confirmPay()
    await settle()
    const accepted = idx < 3
    assert.equal(h.calls.length, before + (accepted ? 1 : 2))
    assert.equal(h.calls.slice(before).filter(call => call.method === 'POST').length, 1)
    assert.deepEqual(h.calls[before].params, { receiptVersion: '2' })
    assert.equal(pay.requestPayConfirm(), false)
    assert.equal(pay.confirmVisible.value, false)
    assert.equal(notices.at(-1)[0], cases[idx].kind)
    assert.match(notices.at(-1)[1], cases[idx].pattern)
    if (cases[idx].kind !== 'success') assert.doesNotMatch(notices.at(-1)[1], /支付成功/)
    assert.equal(refreshes.length, idx + 1)
    assert.equal(listRefreshes.length, Math.min(idx + 1, 3))
  }
})

test('an acknowledged debit remains confirmed when list or detail refresh fails', async t => {
  const h = setupHarness(t, () => jsonResponse({ orderId: 'ORD-2026-AB12', paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' }))
  const order = ref(makeOrder({ payAmount: 50, totalAmount: 50, couponId: undefined }))
  const page = h.scope.run(() => useOrderSession(h.auth))
  const updates = []
  const notices = []
  const pay = h.scope.run(() => useOrderPayConfirm(page.session, order, ref(false), {
    refreshOrder: async (id, reason) => { updates.push([id, reason]); throw new Error('unavailable') },
    refreshList: async () => { throw new Error('unavailable') },
    onNotify: (kind, text) => notices.push([kind, text]),
  }))
  assert.equal(pay.requestPayConfirm(), true)
  await pay.confirmPay()
  assert.equal(h.calls.length, 1)
  assert.deepEqual(updates, [['ORD-2026-AB12', 'captured']])
  assert.match(notices[0][1], /已扣款/)
  assert.ok(notices.every(([kind, text]) => kind !== 'error' && !text.includes('支付结果未确认')))
  assert.equal(order.value.status, 3)
  assert.equal(pay.requestPayConfirm(), false)
  assert.equal(pay.paying.value, false)
})

test('late PENDING payment receipt after account switch or dispose is ignored without toast or refresh', async t => {
  for (const trigger of ['account', 'dispose']) {
    const gate = deferred()
    const h = setupHarness(t, async () => {
      await gate.promise
      return jsonResponse({ orderId: 'ORD-2026-AB12', paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' })
    })
    const order = ref(makeOrder({ payAmount: 50, totalAmount: 50, couponId: undefined }))
    const page = h.scope.run(() => useOrderSession(h.auth))
    const refreshes = []
    const listRefreshes = []
    const notices = []
    const pay = h.scope.run(() => useOrderPayConfirm(page.session, order, ref(false), {
      refreshOrder: async id => { refreshes.push(id) },
      refreshList: async () => { listRefreshes.push(1) },
      onNotify: (kind, text) => { notices.push([kind, text]) },
    }))
    assert.equal(pay.requestPayConfirm(), true)
    const inflight = pay.confirmPay()
    await settle()
    if (trigger === 'account') h.switchUser('2002')
    else h.scope.stop()
    gate.resolve()
    await inflight
    assert.deepEqual(notices, [], trigger)
    assert.deepEqual(refreshes, [], trigger)
    assert.deepEqual(listRefreshes, [], trigger)
    h.scope.stop()
  }
})

const throttledResponse = () => new Response(JSON.stringify({ code: 429, data: null, message: '加速通道繁忙' }), {
  status: 200,
  headers: { 'Content-Type': 'application/json' },
})

const availableQuote = () => ({
  availableCoupons: [{
    userCouponId,
    templateId,
    couponName: '满100减20',
    type: 1,
    discountValue: 20,
    threshold: 100,
    target: 0,
    expireTime: '2026-12-31T00:00:00',
    discountAmount: 20,
    payAmount: 80,
    available: true,
  }],
  unavailableCoupons: [],
})

function assertNoMutationCalls(calls, label) {
  assert.equal(calls.filter(c => c.path.endsWith('/expedite')).length, 1, label)
  assert.equal(calls.filter(c => c.path.endsWith('/apply-coupon')).length, 0, label)
  assert.equal(calls.filter(c => c.path.endsWith('/pay-confirmed')).length, 0, label)
}

test('expedite HTTP 200 code 429 falls back to read-only polling with original key until delivered', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  let receiptCalls = 0
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return throttledResponse()
    if (call.path.endsWith('/receipt')) {
      receiptCalls++
      return jsonResponse(receiptCalls === 1 ? pendingReceipt : deliveredReceipt)
    }
    if (call.path === '/api/coupon/quote') return jsonResponse(availableQuote())
    return jsonResponse(null)
  })
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const order = ref(makeOrder())
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, order, ref(false), async () => {}))
  await green.expedite(templateId)
  assert.equal(green.status.value, 'polling')
  assert.equal(h.calls.filter(c => c.path.endsWith('/expedite'))[0].key, originalKey)
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 0)
  assertNoMutationCalls(h.calls, 'initial')

  t.mock.timers.tick(800)
  await settle()
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 1)
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt'))[0].key, originalKey)
  assert.equal(green.status.value, 'polling')

  t.mock.timers.tick(1600)
  await settle()
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 2)
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt'))[1].key, originalKey)
  assert.equal(h.calls.filter(c => c.path === '/api/coupon/quote').length, 1)
  assertNoMutationCalls(h.calls, 'delivered')
  assert.equal(order.value.couponId, undefined)
  assert.equal(green.status.value, 'ready')
  assert.equal(green.readyQuote.value.payAmount, 80)
  assert.equal(h.readClaim(buyer, templateId).receipt.state, 'DELIVERED')
})

test('expedite HTTP 200 code 429 stops polling after bounded pending budget', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return throttledResponse()
    if (call.path.endsWith('/receipt')) return jsonResponse(pendingReceipt)
    return jsonResponse(null)
  })
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, ref(makeOrder()), ref(false), async () => {}))
  await green.expedite(templateId)
  assert.equal(green.status.value, 'polling')

  const delays = [800, 1600, 3200, 6000]
  for (let i = 0; i < delays.length; i++) {
    t.mock.timers.tick(delays[i])
    await settle()
    assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, i + 1)
    assert.equal(h.calls.filter(c => c.path.endsWith('/receipt'))[i].key, originalKey)
  }
  for (let i = 0; i < 4; i++) {
    t.mock.timers.tick(10000)
    await settle()
  }
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 4)
  assertNoMutationCalls(h.calls, 'exhausted')
  assert.equal(green.status.value, 'waiting')
})

test('unknown expedite preserves the pending identity and an undelivered expiry stops polling', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const expired = { ...pendingReceipt, state: 'EXPIRED_UNDELIVERED' }
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) return jsonResponse({ state: 'UNKNOWN' })
    if (call.path.endsWith('/receipt')) return jsonResponse(expired)
    throw new Error('Unexpected mutation')
  })
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, ref(makeOrder()), ref(false), async () => {}))
  await green.expedite(templateId)
  assert.equal(green.status.value, 'polling')
  assert.deepEqual(h.readClaim(buyer, templateId).receipt, pendingReceipt)
  t.mock.timers.tick(800)
  await settle()
  assert.equal(green.status.value, 'unavailable')
  assert.deepEqual(h.readClaim(buyer, templateId).receipt, expired)
  assert.match(green.notice.value, /到账前已过期/)
  t.mock.timers.tick(16000)
  await settle()
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 1)
  assert.ok(h.calls.every(call => call.key === originalKey))
  assertNoMutationCalls(h.calls, 'expired')
})

test('expedite HTTP 200 code 429 polling cancels on account switch, order switch, skip, and scope dispose', async t => {
  for (const trigger of ['account', 'order', 'skip', 'dispose']) {
    await t.test(trigger, async sub => {
      sub.mock.timers.enable({ apis: ['setTimeout'] })
      const h = setupHarness(sub, call => {
        if (call.path.endsWith('/expedite')) return throttledResponse()
        if (call.path.endsWith('/receipt')) return jsonResponse(deliveredReceipt)
        return jsonResponse({ availableCoupons: [], unavailableCoupons: [] })
      })
      h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
      const order = ref(makeOrder())
      const green = h.scope.run(() => useOrderGreenChannel(h.auth, order, ref(false), async () => {}))
      await green.expedite(templateId)
      assert.equal(green.status.value, 'polling', trigger)
      if (trigger === 'account') h.switchUser('2002')
      else if (trigger === 'order') order.value = makeOrder({ orderId: 'ORD-2026-NEW9' })
      else if (trigger === 'skip') green.skipCoupon()
      else h.scope.stop()
      for (let i = 0; i < 4; i++) {
        sub.mock.timers.tick(10000)
        await settle()
      }
      assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 0, trigger)
      assert.equal(h.calls.filter(c => c.path === '/api/coupon/quote').length, 0, trigger)
      assertNoMutationCalls(h.calls, trigger)
    })
  }
})

test('expedite non-429 business errors keep existing handling without auto-polling', async t => {
  const cases = [
    { status: 200, code: 400, message: '参数错误', expectedStatus: 'unavailable' },
    { status: 200, code: 409, message: '暂不满足使用条件', expectedStatus: 'unavailable' },
    { status: 200, code: 1004, message: '优惠券已抢光', expectedStatus: 'unavailable' },
    { status: 200, code: 500, message: '系统异常', expectedStatus: 'unavailable' },
    { status: 200, code: 401, message: '未登录', expectedStatus: 'error' },
    { status: 200, code: 403, message: '无权限', expectedStatus: 'error' },
    { status: 404, code: 404, message: '不支持', expectedStatus: 'waiting' },
  ]
  for (const item of cases) {
    const label = `${item.status}/${item.code}`
    await t.test(label, async sub => {
      sub.mock.timers.enable({ apis: ['setTimeout'] })
      const h = setupHarness(sub, call => {
        if (call.path.endsWith('/expedite')) {
          return new Response(JSON.stringify({ code: item.code, data: null, message: item.message }), {
            status: item.status,
            headers: { 'Content-Type': 'application/json' },
          })
        }
        if (call.path.endsWith('/receipt')) return jsonResponse(deliveredReceipt)
        return jsonResponse(null)
      })
      h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
      const green = h.scope.run(() => useOrderGreenChannel(h.auth, ref(makeOrder()), ref(false), async () => {}))
      await green.expedite(templateId)
      assert.equal(green.status.value, item.expectedStatus, label)
      sub.mock.timers.tick(10000)
      await settle()
      assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 0, label)
      assertNoMutationCalls(h.calls, label)
    })
  }
})

test('expedite HTTP 401 clears token and cancels without polling or duplicate side effects', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const h = setupHarness(t, call => {
    if (call.path.endsWith('/expedite')) {
      return new Response(JSON.stringify({ code: 401, data: null, message: '未登录' }), {
        status: 401,
        headers: { 'Content-Type': 'application/json' },
      })
    }
    if (call.path.endsWith('/receipt')) return jsonResponse(deliveredReceipt)
    return jsonResponse(null)
  })
  h.browser.location = { hash: '' }
  h.saveClaim(buyer, templateId, { key: originalKey, round: 1, receipt: pendingReceipt })
  const green = h.scope.run(() => useOrderGreenChannel(h.auth, ref(makeOrder()), ref(false), async () => {}))
  await green.expedite(templateId)
  assert.equal(h.storage.getItem('mall_admin_token'), null)
  assert.equal(green.status.value, 'idle')
  assert.equal(green.readyQuote.value, null)
  t.mock.timers.tick(10000)
  await settle()
  assert.equal(h.calls.filter(c => c.path.endsWith('/receipt')).length, 0)
  assertNoMutationCalls(h.calls, 'http-401')
  assert.equal(h.browser.location.hash, '#/login')
})
