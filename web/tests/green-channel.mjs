import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { after, before, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'
import { effectScope, reactive, ref } from 'vue'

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

before(async () => {
  server = await createServer({
    root: fileURLToPath(new URL('..', import.meta.url)),
    configFile: false,
    appType: 'custom',
    resolve: { alias: { '@': fileURLToPath(new URL('../src', import.meta.url)) } },
    plugins: [{
      name: 'green-channel-test',
      enforce: 'pre',
      resolveId(id) { if (id === 'element-plus') return '\0element-plus' },
      load(id) {
        if (id === '\0element-plus') return 'export const ElMessage = { error() {}, warning() {}, success() {} }'
      },
    }],
    ssr: { noExternal: ['element-plus'] },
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
  return { saved, calls, storage, browser, auth, scope, switchUser, saveClaim, readClaim }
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
    assert.equal(call.path, '/api/orders/ORD-2026-AB12/pay-confirmed')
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
  assert.equal(h.calls.length, 1)
  assert.deepEqual(JSON.parse(h.calls[0].bodyText), { expectedPayAmount: '88.50', expectedCouponId: 'NONE' })
  assert.equal(pay.confirmVisible.value, false)
  assert.deepEqual(refreshes, ['ORD-2026-AB12'])
  assert.deepEqual(listRefreshes, ['list'])
  assert.match(notices.at(-1)[1], /未确认/)

  mode = 'mismatch'
  order.value = makeOrder({ payAmount: 68.5, totalAmount: 88.5, couponId: userCouponId })
  assert.equal(pay.requestPayConfirm(), true)
  assert.equal(pay.snapshot.value.expectedPayAmount, '68.50')
  assert.equal(pay.snapshot.value.expectedCouponId, userCouponId)
  await pay.confirmPay()
  assert.equal(h.calls.length, 2)
  assert.deepEqual(JSON.parse(h.calls[1].bodyText), { expectedPayAmount: '68.50', expectedCouponId: userCouponId })
  assert.equal(pay.confirmVisible.value, false)
  assert.deepEqual(refreshes, ['ORD-2026-AB12', 'ORD-2026-AB12'])
  assert.match(notices.at(-1)[1], /已变更/)

  order.value = makeOrder({ payAmount: null, totalAmount: 88.5, couponId: userCouponId })
  assert.equal(pay.requestPayConfirm(), false)
  assert.equal(pay.confirmVisible.value, false)
  assert.equal(h.calls.length, 2)
  assert.deepEqual(refreshes, ['ORD-2026-AB12', 'ORD-2026-AB12', 'ORD-2026-AB12'])

  mode = 'ok'
  order.value = makeOrder({ payAmount: 68.5, totalAmount: 88.5, couponId: userCouponId })
  assert.equal(pay.requestPayConfirm(), true)
  order.value = makeOrder({ payAmount: 88.5, totalAmount: 88.5, couponId: undefined })
  assert.equal(pay.confirmVisible.value, false)
  await pay.confirmPay()
  assert.equal(h.calls.length, 2)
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
    const before = h.calls.length
    assert.equal(pay.requestPayConfirm(), true)
    await pay.confirmPay()
    assert.equal(h.calls.length, before + 1)
    assert.equal(refreshes.length, before + 1)
    assert.equal(refreshes.at(-1), 'ORD-2026-AB12')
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
  const h = setupHarness(t, () => jsonResponse(cases[idx].body))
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
    const before = h.calls.length
    assert.equal(pay.requestPayConfirm(), true)
    await pay.confirmPay()
    assert.equal(h.calls.length, before + 1)
    assert.deepEqual(h.calls[before].params, { receiptVersion: '2' })
    assert.equal(pay.confirmVisible.value, false)
    assert.equal(notices.at(-1)[0], cases[idx].kind)
    assert.match(notices.at(-1)[1], cases[idx].pattern)
    if (cases[idx].kind !== 'success') assert.doesNotMatch(notices.at(-1)[1], /支付成功/)
    assert.equal(refreshes.length, before + 1)
    assert.equal(listRefreshes.length, before + 1)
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
