import { isClaimReceipt, isStockReceipt } from '@/api'
import { RequestFailure } from '@/api/request'
import type { CouponClaimReceipt, StockIncreaseReceipt } from '@/types'

export type CouponKind = 'claim' | 'increase'
export type CouponReceipt = CouponClaimReceipt | StockIncreaseReceipt
export type CouponIntent = {
  key: string
  round: number
  delta?: number
  receipt?: CouponReceipt
  refused?: number
  conflict?: boolean
}

const refusals: Record<number, string> = {
  400: '请核对提交的参数',
  1001: '券模板不存在',
  1002: '活动尚未开始',
  1003: '活动已结束',
  1004: '优惠券已抢光',
  1005: '已达到领取上限',
}

export function couponPhase(intent?: CouponIntent) {
  if (!intent) return 'NEW'
  if (intent.conflict) return 'CONFLICT'
  if (intent.refused) return 'REFUSED'
  return intent.receipt?.state ?? 'UNKNOWN'
}

export function describesSameIntent(left?: CouponIntent, right?: CouponIntent) {
  return left?.key === right?.key && left?.round === right?.round && left?.delta === right?.delta
    && couponPhase(left) === couponPhase(right)
}

export function unresolved(intent?: CouponIntent) {
  const phase = couponPhase(intent)
  return phase === 'UNKNOWN' || phase === 'PENDING'
}

export function describeIntent(intent?: CouponIntent) {
  if (!intent) return ''
  if (intent.conflict) return '操作标识与原请求或回执冲突。请核对操作记录，暂不重复提交。'
  if (intent.refused) return '本次未受理，' + refusals[intent.refused]
  const receipt = intent.receipt
  if (receipt?.state === 'DELIVERED') return '优惠券已到账'
  if (receipt?.state === 'EXPIRED_UNDELIVERED') return '优惠券在到账前已过期，请保留本次领取标识以便核对。'
  if (receipt?.state === 'APPLIED') return `已增发 ${intent.delta} 张，操作后总量 ${receipt.total} 张`
  if (intent.delta != null) {
    return receipt ? `增发 ${intent.delta} 张处理中，可按原数量重试。` : `增发 ${intent.delta} 张结果未确认，请重试原操作。`
  }
  return receipt ? '领取已受理，等待到账。' : '领取结果未确认，请查询本次领取。'
}

export function failureCode(error: unknown) {
  if (!(error instanceof RequestFailure)) return
  if (error.status === 200) return error.code
  if (error.status === 401 || error.status === 403 || error.status === 404 || error.status === 429) return error.status
  if ((error.status === 400 || error.status === 409) && error.code === error.status) return error.status
}

export function refusal(code?: number) {
  return code != null && Object.prototype.hasOwnProperty.call(refusals, code)
}

export function validDelta(delta: unknown): delta is number {
  return typeof delta === 'number' && Number.isInteger(delta) && delta > 0 && delta <= 2147483647
}

export function newIntent(delta?: number): CouponIntent {
  const key = Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, '0')).join('')
  return { key, round: 1, delta }
}

export function readIntent(name: string, kind: CouponKind): CouponIntent | undefined {
  const raw = localStorage.getItem(name)
  if (raw == null) return
  const value = JSON.parse(raw)
  const isClaim = kind === 'claim'
  if (value == null || typeof value.key !== 'string' || !/^[A-Za-z0-9._-]{1,64}$/.test(value.key)
      || !Number.isSafeInteger(value.round) || value.round < 1
      || (isClaim ? value.delta !== undefined : !validDelta(value.delta))
      || (value.conflict !== undefined && value.conflict !== true)
      || (value.refused !== undefined && (typeof value.refused !== 'number' || !refusal(value.refused) || value.receipt))
      || (value.receipt !== undefined && !(isClaim ? isClaimReceipt(value.receipt) : isStockReceipt(value.receipt)))) {
    throw new Error('无法核对原请求')
  }
  return value
}

export type AcceptedPendingClaim = {
  templateId: string
  key: string
  claimId: string
  userCouponId: string
  state: 'PENDING'
}

export function claimStorageAddress(userId: string, templateId: string) {
  return `mall:coupon:v2:claim:${encodeURIComponent(userId)}:${encodeURIComponent(templateId)}`
}

export function pendingClaims(userId: string): string[] {
  if (!userId) return []
  const prefix = `mall:coupon:v2:claim:${encodeURIComponent(userId)}:`
  const ids = new Set<string>()
  for (let i = 0; i < localStorage.length; i++) {
    const address = localStorage.key(i)
    if (!address?.startsWith(prefix)) continue
    const template = address.slice(prefix.length)
    if (!/^[1-9][0-9]{0,18}$/.test(template)) continue
    const entry = readIntent(address, 'claim')
    if (entry && (unresolved(entry) || entry.conflict || entry.receipt?.state === 'EXPIRED_UNDELIVERED')) ids.add(template)
  }
  return [...ids].sort()
}

export function acceptedPendingClaims(userId: string): AcceptedPendingClaim[] {
  if (!userId) return []
  const prefix = `mall:coupon:v2:claim:${encodeURIComponent(userId)}:`
  const result: AcceptedPendingClaim[] = []
  for (let i = 0; i < localStorage.length; i++) {
    const address = localStorage.key(i)
    if (!address?.startsWith(prefix)) continue
    const templateId = address.slice(prefix.length)
    if (!/^[1-9][0-9]{0,18}$/.test(templateId)) continue
    const entry = readIntent(address, 'claim')
    if (!entry || entry.conflict || entry.refused || !entry.receipt) continue
    if (!('claimId' in entry.receipt) || entry.receipt.state !== 'PENDING') continue
    result.push({
      templateId,
      key: entry.key,
      claimId: entry.receipt.claimId,
      userCouponId: entry.receipt.userCouponId,
      state: 'PENDING',
    })
  }
  return result.sort((a, b) => a.templateId.localeCompare(b.templateId))
}

export function withReceipt(intent: CouponIntent, receipt: CouponReceipt): CouponIntent {
  if (!unresolved(intent)) return intent
  const previous = intent.receipt
  if ('claimId' in receipt) {
    const { claimId, userCouponId, state } = receipt
    if (previous && (!('claimId' in previous) || previous.claimId !== claimId || previous.userCouponId !== userCouponId)) {
      return { ...intent, conflict: true }
    }
    return { ...intent, receipt: { claimId, userCouponId, state } }
  }
  const { operationId, total, state } = receipt
  if (previous && (!('operationId' in previous) || previous.operationId !== operationId)) return { ...intent, conflict: true }
  return { ...intent, receipt: { operationId, total, state } }
}

export function serializedUpdate(name: string, signal: AbortSignal, action: () => void): Promise<void> {
  if (window.navigator?.locks) return window.navigator.locks.request(name, { signal }, action)
  return new Promise<void>((resolve, reject) => {
    if (signal.aborted) throw new DOMException('Aborted', 'AbortError')
    const open = indexedDB.open('mall-coupon-coordination', 1)
    let closed = false
    const cancel = () => {
      if (closed) return
      closed = true
      clearTimeout(deadline)
      signal.removeEventListener('abort', cancel)
      reject(new DOMException('Coupon coordination unavailable', 'AbortError'))
    }
    const deadline = setTimeout(cancel, 5000)
    signal.addEventListener('abort', cancel, { once: true })
    open.onblocked = cancel
    open.onupgradeneeded = () => {
      if (closed) open.transaction?.abort()
      else open.result.createObjectStore('operations')
    }
    open.onerror = cancel
    open.onsuccess = () => {
      const db = open.result
      try {
        if (closed) return
        const tx = db.transaction('operations', 'readwrite')
        tx.oncomplete = () => {
          if (closed) return
          closed = true
          clearTimeout(deadline)
          signal.removeEventListener('abort', cancel)
          resolve()
        }
        tx.onabort = cancel
        tx.objectStore('operations').get(name).onsuccess = () => {
          try {
            if (closed || signal.aborted) return
            action()
          } catch {
            tx.abort()
            cancel()
          }
        }
      } catch {
        cancel()
      } finally {
        db.close()
      }
    }
  })
}
