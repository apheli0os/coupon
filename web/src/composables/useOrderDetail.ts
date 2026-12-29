import { onScopeDispose, ref, watch, type Ref } from 'vue'
import { ElMessage } from 'element-plus'
import { applyOrderCoupon, getOrder, quoteCoupons } from '@/api'
import { isPurchaseSessionStorageKey, matchesPurchaseSession, RequestFailure, type PurchaseSession } from '@/api/request'
import type { CouponQuoteItem, CouponQuoteResponse, SeckillOrder } from '@/types'
import { classifyCheckoutFailure, isBindableQuote, isVerifiedBoundOrder } from './payConfirm'
import { findPaymentAttempt } from './paymentAttempt'

export function orderRetryDelay(error: unknown): number | null {
  if (!(error instanceof RequestFailure) || !error.orderFallback || error.status !== 503 || error.code !== 503) return null
  const header = error.retryAfter
  if (header == null) return 1100
  if (typeof header !== 'string') return null
  const value = header.trim()
  let delay: number
  if (/^\d+$/.test(value)) delay = Number(value) * 1000
  else {
    const date = new Date(value)
    if (!Number.isFinite(date.getTime()) || date.toUTCString() !== value) return null
    delay = date.getTime() - Date.now()
  }
  return delay <= 3000 ? Math.max(1100, delay) : null
}

function backoff(ms: number, signal: AbortSignal) {
  return new Promise<void>(resolve => {
    const finish = () => {
      clearTimeout(timer)
      signal.removeEventListener('abort', finish)
      resolve()
    }
    const timer = setTimeout(finish, ms)
    signal.addEventListener('abort', finish, { once: true })
  })
}

function pendingPollDelays(fresh: boolean): number[] {
  if (!fresh) return [1500, 1500, 1500, 1500]
  const first = 100 + Math.floor(Math.random() * 100)
  return [first, 1500 - first, 1500, 3000]
}

export function useOrderDetail(auth: PurchaseSession, orderId: Ref<string>, refreshList: () => Promise<void>) {
  const order = ref<SeckillOrder | null>(null)
  const missingPaymentOrderId = ref('')
  const loading = ref(false)
  let active: AbortController | undefined
  let disposed = false

  function cancelDetail() {
    active?.abort()
    active = undefined
    missingPaymentOrderId.value = ''
    order.value = null
    loading.value = false
  }

  function storageChanged(event: StorageEvent) {
    if (isPurchaseSessionStorageKey(event.key)) cancelDetail()
  }

  watch([() => auth.token, () => auth.userId, orderId], cancelDetail, { flush: 'sync' })
  window.addEventListener('storage', storageChanged)
  onScopeDispose(() => {
    disposed = true
    window.removeEventListener('storage', storageChanged)
    cancelDetail()
  })

  async function pollPendingOrder(
    id: string, buyer: string, session: PurchaseSession, controller: AbortController, fresh: boolean,
  ) {
    const current = () => active === controller && matchesPurchaseSession(session) && !controller.signal.aborted
    try {
      for (const delay of pendingPollDelays(fresh)) {
        await backoff(delay, controller.signal)
        if (!current()) return
        let next: SeckillOrder
        try {
          next = await getOrder(id, controller.signal, session)
        } catch {
          return
        }
        if (!current() || next?.orderId !== id || next.userId !== buyer) return
        if (next.status === 0) continue
        if (![1, 2, 3].includes(next.status)) return
        order.value = next
        if (next.status !== 3) {
          void refreshList()
          return
        }
      }
    } finally {
      if (active === controller) active = undefined
    }
  }

  async function openOrder(id: string, receipt?: 'captured') {
    if (disposed) return
    orderId.value = id
    active?.abort()
    const session = { userId: auth.userId, token: auth.token }
    const controller = new AbortController()
    active = controller
    const current = () => active === controller && matchesPurchaseSession(session)
    const previous = order.value
    const attempt = findPaymentAttempt(session.userId, id)
    const protectedOrder = attempt && previous?.orderId === id && previous.userId === session.userId ? previous : null
    const captured = previous?.orderId === id && previous.userId === session.userId
      && (previous.status === 3 || (receipt === 'captured' && previous.status === 0))
      ? { ...previous, status: 3 }
      : null
    let polling = false
    loading.value = true
    missingPaymentOrderId.value = ''
    try {
      if (!current() || !id || id === '.' || id === '..') {
        order.value = null
        ElMessage.warning(!current() ? '登录状态已变更，请刷新页面' : '请输入有效订单号')
        return
      }
      const started = performance.now()
      let recovered = false
      const read = () => getOrder(id, controller.signal, session, receipt === 'captured' && !recovered)
      const detail = await read().catch(async error => {
        recovered = true
        const delay = orderRetryDelay(error)
        if (delay === null || !/^\d+$/.test(id) || !current()) throw error
        await backoff(delay, controller.signal)
        if (!current()) throw error
        return read()
      })
      if (!current()) return
      if (detail?.orderId !== id || ((attempt || captured) && session.userId !== detail.userId)) {
        if (attempt) attempt.blocked = 'MISMATCH'
        throw new Error('订单信息不匹配')
      }
      const visible = captured && detail.status === 0 ? captured : detail
      order.value = visible
      if (visible.status === 3 && current() && (!attempt || attempt.proof === 'CAPTURED')) {
        polling = true
        const fresh = receipt === 'captured' && visible.userId === session.userId && !recovered && performance.now() - started < 250
        void pollPendingOrder(id, visible.userId, session, controller, fresh)
      }
    } catch (error) {
      if (!current()) return
      const denied = classifyCheckoutFailure(error) === 'auth'
      if (denied && attempt) attempt.blocked = 'DENIED'
      order.value = denied ? null : captured ?? protectedOrder
      if (attempt && !order.value && !denied) missingPaymentOrderId.value = id
      if (!(error instanceof RequestFailure && error.status === 401)) {
        ElMessage.error(error instanceof RequestFailure ? error.message : '订单查询失败，请重新查询')
      }
    } finally {
      if (active === controller) {
        if (!matchesPurchaseSession(session)) {
          order.value = null
          active = undefined
        } else if (!polling) {
          active = undefined
        }
        loading.value = false
      }
    }
  }

  return { order, loading, missingPaymentOrderId, openOrder, cancelDetail, ...useOrderQuote(auth, order, loading, refreshList, openOrder) }
}

type Checkout = { id: string; session: PurchaseSession; controller: AbortController }

function useOrderQuote(
  auth: PurchaseSession,
  order: Ref<SeckillOrder | null>,
  loading: Ref<boolean>,
  refreshList: () => Promise<void>,
  refreshOrder: (id: string) => Promise<void>,
) {
  const quoteVisible = ref(false)
  const quoting = ref(false)
  const quote = ref<CouponQuoteResponse | null>(null)
  const bindingId = ref('')
  let active: Checkout | undefined

  function closeQuote() {
    const previous = active
    active = undefined
    previous?.controller.abort()
    quote.value = null
    quoting.value = false
    bindingId.value = ''
    quoteVisible.value = false
  }

  watch([order, loading], closeQuote, { flush: 'sync' })
  watch(quoteVisible, visible => { if (!visible && active) closeQuote() }, { flush: 'sync' })
  onScopeDispose(closeQuote)

  function current(checkout: Checkout) {
    if (active !== checkout) return false
    if (order.value?.orderId === checkout.id && order.value.userId === checkout.session.userId
      && matchesPurchaseSession(checkout.session) && !findPaymentAttempt(checkout.session.userId, checkout.id)) return true
    closeQuote()
    return false
  }

  async function openQuote() {
    const detail = order.value
    if (loading.value || !detail || detail.status !== 0 || detail.couponId || detail.userId !== auth.userId
      || findPaymentAttempt(auth.userId, detail.orderId)) return
    closeQuote()
    const session = { userId: auth.userId, token: auth.token }
    if (!matchesPurchaseSession(session)) return
    const checkout = { id: detail.orderId, session, controller: new AbortController() }
    active = checkout
    quoteVisible.value = true
    quoting.value = true
    try {
      const result = await quoteCoupons({ orderId: checkout.id }, checkout.controller.signal, session)
      if (current(checkout)) quote.value = result
    } catch {
      if (current(checkout)) closeQuote()
    } finally {
      if (active === checkout) quoting.value = false
    }
  }

  async function bind(item: CouponQuoteItem) {
    const checkout = active
    if (!checkout || !current(checkout) || bindingId.value || !quote.value?.availableCoupons.includes(item)) return
    if (!isBindableQuote(item)) {
      closeQuote()
      ElMessage.warning('试算结果不完整，请重新选择优惠券。')
      return
    }
    bindingId.value = item.userCouponId
    let updated: SeckillOrder
    try {
      updated = await applyOrderCoupon(checkout.id, item.userCouponId, checkout.controller.signal, checkout.session)
    } catch (error) {
      if (!current(checkout)) return
      const kind = classifyCheckoutFailure(error)
      if (kind === 'auth') {
        closeQuote()
        ElMessage.warning('无权锁券，请核对登录状态。')
        return
      }
      if (kind === 'business') {
        bindingId.value = ''
        ElMessage.error(error instanceof RequestFailure ? error.message : '绑定未成功，请重新选择优惠券。')
        return
      }
      closeQuote()
      ElMessage.warning(kind === 'mismatch'
        ? '订单或优惠券信息有变化，正在刷新原订单核实。'
        : '锁券结果未确认，正在刷新原订单核实，请核对后再支付。')
      await Promise.all([refreshList(), refreshOrder(checkout.id)])
      return
    }
    if (!current(checkout)) return
    if (!isVerifiedBoundOrder(updated, {
      orderId: checkout.id,
      userId: checkout.session.userId,
      userCouponId: item.userCouponId,
      payAmount: item.payAmount,
    })) {
      closeQuote()
      ElMessage.error('订单或优惠券信息不一致，正在刷新原订单核实')
      await Promise.all([refreshList(), refreshOrder(checkout.id)])
      return
    }
    closeQuote()
    order.value = updated
    ElMessage.success('优惠券已锁定到订单，请按实付金额支付')
    await refreshList()
  }

  return { quoteVisible, quote, quoting, bindingId, openQuote, closeQuote, bind }
}
