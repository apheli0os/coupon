import { computed, onScopeDispose, ref, shallowRef, watch, type Ref } from 'vue'
import { getPaymentReceipt, PaymentReceiptMismatch } from '@/api'
import type { MerchantPayment, PaymentObservation, SeckillOrder } from '@/types'
import { buildPayConfirmedPayload, classifyCheckoutFailure, formatPayAmount, verifiedCheckoutPosting } from './payConfirm'
import { findPaymentAttempt, retainPendingRefund, retirePaymentAttempt, type PaymentAttempt } from './paymentAttempt'
import type { OrderSession } from './useOrderSession'

const hints = {
  UNKNOWN: '支付结果未确认，请查询原单回执，勿重复支付。',
  UNCONFIRMED: '暂未查到扣款，原请求仍可能成功。请先核对支付流水。',
  CAPTURED: '已扣款，商户确认中，请勿重复支付。',
  PAID: '已支付，商户已入账。',
  REFUND_PENDING: '已扣款，退款处理中。',
  REFUNDED: '款项已退回。',
  CLOSED: '订单已关闭。',
  REVIEW: '支付记录需要人工核对，请联系客服，勿重复支付。',
  DENIED: '无权核对本次支付，请重新登录后查询原订单。',
  MISMATCH: '支付记录与订单信息不一致，请核对原订单，勿重复支付。',
}

function matchesSnapshot(order: SeckillOrder, attempt: PaymentAttempt) {
  const saved = attempt.snapshot
  const expected = buildPayConfirmedPayload(order)
  return !!saved && !!expected && order.userId === saved.userId && order.orderId === saved.orderId
    && expected.expectedPayAmount === saved.expectedPayAmount && expected.expectedCouponId === saved.expectedCouponId
}

function observe(attempt: PaymentAttempt, state: PaymentObservation['state']) {
  const known = attempt.proof
  if (state === 'UNCONFIRMED') return known ?? attempt.blocked ?? (attempt.leftPending ? 'REVIEW' : state)
  if (known === 'REVIEW' || known === 'REFUNDED') return known
  if (state === 'REVIEW' || state === 'REFUNDED') return attempt.proof = state
  if (known === 'REFUND_PENDING' || (known === 'PAID' && state === 'CAPTURED')) return known
  if (known && known !== state && (known === 'CLOSED' || state === 'CLOSED')) return attempt.proof = 'REVIEW'
  return attempt.proof = state
}

export function useOrderPaymentRecovery(
  session: OrderSession,
  order: Ref<SeckillOrder | null>,
  loading: Ref<boolean>,
  paying: Ref<boolean>,
  refreshList: () => Promise<void>,
  missingPaymentOrderId: Ref<string> = ref(''),
) {
  const buyer = session.config.purchaseSession.userId
  const attempt = shallowRef<PaymentAttempt>()
  const paymentState = ref<keyof typeof hints>('UNKNOWN')
  const paymentBlocked = computed(() => !!attempt.value)
  const paymentChecking = ref(false)
  const paymentHint = computed(() => paymentChecking.value && !attempt.value?.proof
    ? '正在核对原单支付回执，请勿重复支付。' : hints[paymentState.value])
  const canRetryPayment = computed(() => paymentState.value === 'UNCONFIRMED'
    && !paymentChecking.value && !paying.value && !loading.value && order.value?.status === 0
    && !!attempt.value && !attempt.value.blocked && !attempt.value.proof && !attempt.value.leftPending
    && matchesSnapshot(order.value, attempt.value))
  let active: AbortController | undefined
  let timer: ReturnType<typeof setTimeout> | undefined
  let disposed = false

  function stop() {
    clearTimeout(timer)
    active?.abort()
    active = undefined
    paymentChecking.value = false
  }

  function reconcile(entry: PaymentAttempt) {
    if (entry.proof === 'REFUND_PENDING') retainPendingRefund(entry)
    const target = order.value
    if (!target || !matchesSnapshot(target, entry)) return
    if (entry.proof === 'CAPTURED' && verifiedCheckoutPosting(target, buyer)) {
      paymentState.value = observe(entry, 'PAID')
    }
    if ((entry.proof === 'PAID' && target.status === 1)
        || (entry.proof === 'CLOSED' && target.status === 2)
        || (entry.proof === 'REFUNDED' && (target.status === 1 || target.status === 2))) {
      retirePaymentAttempt(entry)
    }
  }

  function observePosting(posting: MerchantPayment) {
    const target = order.value
    const entry = attempt.value
    if (disposed || loading.value || paying.value || !session.current()
        || target?.status !== 1 || !entry?.proof || !entry.snapshot || !matchesSnapshot(target, entry)
        || posting.orderId !== target.orderId || typeof posting.capturedAmount !== 'number'
        || formatPayAmount(posting.capturedAmount) !== entry.snapshot.expectedPayAmount
        || typeof posting.paidAt !== 'string' || !posting.paidAt.trim()) return
    if (posting.state === 'PAID') {
      if (!verifiedCheckoutPosting({ ...target, payment: posting }, buyer)) return
    } else if (posting.state === 'REFUND_PENDING') {
      if (posting.refundedAmount !== 0 || posting.refundedAt != null) return
    } else if (posting.state === 'REFUNDED') {
      if (posting.refundedAmount !== posting.capturedAmount || typeof posting.refundedAt !== 'string' || !posting.refundedAt.trim()) return
    } else return
    paymentState.value = observe(entry, posting.state)
    reconcile(entry)
  }

  async function check(delays: number[]) {
    const target = order.value
    const id = target?.orderId || missingPaymentOrderId.value
    const entry = attempt.value
    if (disposed || !id || !entry || loading.value || paying.value || active || !session.current()) return
    const expected = entry.snapshot ?? buildPayConfirmedPayload(target)
    if (!expected) return
    const controller = new AbortController()
    active = controller
    paymentChecking.value = true
    const current = () => active === controller && session.current() && order.value === target
      && findPaymentAttempt(buyer, id) === entry && !controller.signal.aborted
    try {
      const receipt = await getPaymentReceipt(id, expected, controller.signal, session.config.purchaseSession)
      if (!current()) return
      const previous = entry.proof
      paymentState.value = observe(entry, receipt.state)
      reconcile(entry)
      if (entry.proof && entry.proof !== previous) void refreshList().catch(() => {})
      if (receipt.state !== 'UNCONFIRMED' || entry.blocked || entry.proof) return
      if (delays.length === 0) return true
    } catch (error) {
      if (!current()) return
      if (error instanceof PaymentReceiptMismatch || classifyCheckoutFailure(error) === 'auth') {
        entry.blocked = error instanceof PaymentReceiptMismatch ? 'MISMATCH' : 'DENIED'
        paymentState.value = entry.blocked
        return
      }
      paymentState.value = entry.proof ?? entry.blocked ?? 'UNKNOWN'
    } finally {
      if (active === controller) {
        active = undefined
        paymentChecking.value = false
      }
    }
    if (delays.length && !disposed && session.current()) {
      paymentChecking.value = true
      timer = setTimeout(() => { void check(delays.slice(1)) }, delays[0])
    }
  }

  function queryPaymentReceipt() {
    if (!paymentChecking.value) return check([])
  }

  function resume() {
    stop()
    const target = order.value
    const id = target?.orderId || missingPaymentOrderId.value
    const entry = id && (!target || target.userId === buyer) ? findPaymentAttempt(buyer, id) : undefined
    attempt.value = entry
    paymentState.value = entry?.proof ?? entry?.blocked ?? 'UNKNOWN'
    if (!entry || loading.value || paying.value || !session.current()) return
    if (!entry.snapshot || (target && !matchesSnapshot(target, entry))) {
      entry.blocked = 'MISMATCH'
      paymentState.value = entry.blocked
      return
    }
    if (target && target.status !== 0) entry.leftPending = true
    reconcile(entry)
    if (!entry.proof && entry.blocked !== 'DENIED') void check([1500, 3000])
  }

  watch([order, loading, paying, missingPaymentOrderId], resume, { flush: 'sync', immediate: true })
  session.config.signal.addEventListener('abort', stop)
  onScopeDispose(() => {
    disposed = true
    session.config.signal.removeEventListener('abort', stop)
    stop()
  })

  return { paymentBlocked, paymentChecking, paymentState, paymentHint, canRetryPayment, queryPaymentReceipt, observePosting }
}
