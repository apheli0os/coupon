import type { PayConfirmedRequest, PaymentObservation } from '@/types'
import { formatPayAmount, validCouponId } from './payConfirm'

type Snapshot = PayConfirmedRequest & { userId: string; orderId: string; submittedAt: number }
export type PaymentAttempt = {
  snapshot: Snapshot | null
  proof?: Exclude<PaymentObservation['state'], 'UNCONFIRMED'>
  blocked?: 'MISMATCH' | 'DENIED'
  leftPending?: boolean
}

const tabs = new WeakMap<Window, { entries: Map<string, PaymentAttempt>; settled: Set<string> }>()
const recentSettlements = 64

function attempts() {
  let cache = tabs.get(window)
  if (!cache) {
    cache = { entries: new Map(), settled: new Set() }
    tabs.set(window, cache)
  }
  return cache
}

function address(userId: string, orderId: string) {
  return `mall:payment:v1:${encodeURIComponent(userId)}:${encodeURIComponent(orderId)}`
}

function decode(raw: string, userId: string, orderId: string): Snapshot | null {
  try {
    const saved = JSON.parse(raw)
    if (saved?.userId !== userId || saved.orderId !== orderId
        || !Number.isSafeInteger(saved.submittedAt) || saved.submittedAt <= 0) return null
    const { expectedPayAmount, expectedCouponId, submittedAt } = saved
    if (typeof expectedPayAmount !== 'string' || formatPayAmount(expectedPayAmount) !== expectedPayAmount
        || (expectedCouponId !== 'NONE' && !validCouponId(expectedCouponId))) return null
    return { userId, orderId, expectedPayAmount, expectedCouponId, submittedAt }
  } catch { return null }
}

export function findPaymentAttempt(userId: string, orderId: string) {
  const key = address(userId, orderId)
  const { entries } = attempts()
  const live = entries.get(key)
  if (live) return live
  try {
    const raw = window.sessionStorage.getItem(key)
    if (raw === null) return
    const restored: PaymentAttempt = { snapshot: decode(raw, userId, orderId) }
    entries.set(key, restored)
    return restored
  } catch { return }
}

export function recordPaymentAttempt(userId: string, orderId: string, expected: PayConfirmedRequest) {
  const key = address(userId, orderId)
  const snapshot = {
    userId, orderId, submittedAt: Date.now(),
    expectedPayAmount: expected.expectedPayAmount, expectedCouponId: expected.expectedCouponId,
  }
  const attempt: PaymentAttempt = { snapshot }
  attempts().entries.set(key, attempt)
  try { window.sessionStorage.setItem(key, JSON.stringify(snapshot)) } catch { }
  return attempt
}

export function retainPendingRefund(attempt: PaymentAttempt) {
  if (!attempt.snapshot) return
  const key = address(attempt.snapshot.userId, attempt.snapshot.orderId)
  const { entries, settled } = attempts()
  if (entries.get(key) !== attempt || !settled.delete(key)) return
  try { window.sessionStorage.setItem(key, JSON.stringify(attempt.snapshot)) } catch { }
}

export function retirePaymentAttempt(attempt: PaymentAttempt) {
  if (!attempt.snapshot || attempt.blocked) return
  const key = address(attempt.snapshot.userId, attempt.snapshot.orderId)
  const { entries, settled } = attempts()
  if (entries.get(key) !== attempt || settled.has(key)) return
  try { window.sessionStorage.removeItem(key) } catch { }
  settled.add(key)
  if (settled.size > recentSettlements) {
    const oldest = settled.values().next().value
    if (oldest) {
      entries.delete(oldest)
      settled.delete(oldest)
    }
  }
}
