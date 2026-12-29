import { PurchaseSessionChanged, RequestFailure } from '@/api/request'
import type { CheckoutPosting, MerchantPayment, CouponQuoteItem, PayConfirmedRequest, SeckillOrder } from '@/types'

const amountPattern = /^(0|[1-9]\d{0,9})(?:\.(\d{1,2}))?$/
const positiveIdPattern = /^[1-9]\d{0,18}$/

export function validCouponId(id: unknown): id is string {
  return typeof id === 'string' && positiveIdPattern.test(id)
    && (id.length < 19 || id <= '9223372036854775807')
}

export function formatPayAmount(value: unknown): string | null {
  if (typeof value !== 'string' && typeof value !== 'number') return null
  const match = amountPattern.exec(String(value).trim())
  if (!match) return null
  return `${match[1]}.${(match[2] ?? '').padEnd(2, '0')}`
}

export function isBindableQuote(item: CouponQuoteItem | null | undefined): boolean {
  return item?.available === true && validCouponId(item.userCouponId) && formatPayAmount(item.payAmount) !== null
}

export function buildPayConfirmedPayload(
  order: Pick<SeckillOrder, 'payAmount' | 'totalAmount' | 'couponId'> | null | undefined,
): PayConfirmedRequest | null {
  if (!order) return null
  const hasCoupon = order.couponId != null && order.couponId !== ''
  if (!hasCoupon) {
    const rawAmount = order.payAmount == null ? order.totalAmount : order.payAmount
    const expectedPayAmount = formatPayAmount(rawAmount)
    if (!expectedPayAmount) return null
    return { expectedPayAmount, expectedCouponId: 'NONE' }
  }
  if (!validCouponId(order.couponId)) {
    return null
  }
  const expectedPayAmount = formatPayAmount(order.payAmount)
  if (!expectedPayAmount) return null
  return { expectedPayAmount, expectedCouponId: order.couponId }
}

export function verifiedCheckoutPosting(order: SeckillOrder, buyer: string): CheckoutPosting | null {
  const entry = order.payment
  if (!buyer || order.userId !== buyer || order.status !== 1 || !order.orderId
      || !entry || entry.orderId !== order.orderId || entry.state !== 'PAID' || entry.reason !== 'SETTLED'
      || typeof entry.paidAt !== 'string' || !entry.paidAt.trim()
      || entry.refundedAt != null || entry.refundedAmount !== 0 || typeof entry.capturedAmount !== 'number') {
    return null
  }
  const expected = buildPayConfirmedPayload(order)
  return expected && formatPayAmount(entry.capturedAmount) === expected.expectedPayAmount ? entry : null
}

export function validMerchantPayment(
  order: SeckillOrder, buyer: string, entry: MerchantPayment | null | undefined,
): entry is MerchantPayment {
  if (!entry || !buyer || order.userId !== buyer || !order.orderId || order.orderId !== entry.orderId) return false
  if (entry.state === 'PAID') return !!verifiedCheckoutPosting({ ...order, payment: entry }, buyer)
  const expected = buildPayConfirmedPayload(order)
  if (!expected || typeof entry.capturedAmount !== 'number'
      || formatPayAmount(entry.capturedAmount) !== expected.expectedPayAmount) return false
  const paid = order.status === 1 && typeof entry.paidAt === 'string' && !!entry.paidAt.trim()
  const closed = order.status === 2 && entry.paidAt == null
  const requested = (paid && entry.reason === 'REQUESTED') || (closed && entry.reason === 'ORDER_CLOSED')
  if (entry.state === 'REFUND_PENDING') return requested && entry.refundedAmount === 0 && entry.refundedAt == null
  return entry.state === 'REFUNDED' && (requested || ((paid || closed) && entry.reason === 'CHANNEL_REVERSED'))
    && entry.refundedAmount === entry.capturedAmount && typeof entry.refundedAt === 'string' && !!entry.refundedAt.trim()
}

export function isVerifiedBoundOrder(
  updated: SeckillOrder | null | undefined,
  expected: { orderId: string; userId: string; userCouponId: string; payAmount?: number | string | null },
): updated is SeckillOrder {
  if (!updated) return false
  if (updated.orderId !== expected.orderId) return false
  if (updated.userId !== expected.userId) return false
  if (!validCouponId(updated.couponId) || updated.couponId !== expected.userCouponId) return false
  if (updated.status !== 0) return false
  const actual = formatPayAmount(updated.payAmount)
  return actual !== null && (!('payAmount' in expected) || actual === formatPayAmount(expected.payAmount))
}

type CheckoutFailure = 'mismatch' | 'business' | 'auth' | 'unknown'

const mismatchTextPattern = /金额|价格|实付|优惠券|券号|不一致|变更|变动/

export function classifyCheckoutFailure(error: unknown): CheckoutFailure {
  if (error instanceof PurchaseSessionChanged) return 'auth'
  if (!(error instanceof RequestFailure)) return 'unknown'
  if (error.status === 401 || error.status === 403) return 'auth'
  if (error.hasFallbackService) return 'unknown'
  if (error.status === 409) return 'mismatch'
  if (error.status !== 200 && error.status !== 400) return 'unknown'
  const code = error.code ?? (error.status === 400 ? 400 : 0)
  if (code === 401 || code === 403) return 'auth'
  if (code === 409 || code === 3005) return 'mismatch'
  const business = code === 400 || (code >= 1000 && code < 2000) || (code >= 3000 && code < 4000)
  if (!Number.isInteger(code) || !business) return 'unknown'
  return mismatchTextPattern.test(error.message) ? 'mismatch' : 'business'
}
