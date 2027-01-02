import { request, requestEnvelope, RequestFailure, getToken, matchesPurchaseSession, type PurchaseSession } from './request'
import type { OrderSession } from '@/composables/useOrderSession'
import type {
  R, CouponTemplate, CouponTemplateCreate, CouponTemplatePageQuery, PageResult,
  UserCoupon, CouponQuoteResponse, UserCouponPageQuery, CouponClaimReceipt, StockIncreaseReceipt,
  SeckillActivity, SeckillActivityCreate, SeckillReceipt, SeckillResult, SeckillOrder, OrderListPage, OrderListQuery,
  PayConfirmedRequest, PaymentReceipt, PaymentObservation,
} from '@/types'

export async function demoLogin(userId: string | number, role = 'USER', secret = ''): Promise<string> {
  if (role === 'MERCHANT') {
    return request<string>({ url: '/api/auth/merchant-token', method: 'post', data: { userId, secret } })
  }
  const res = await request<string>({
    url: `/api/auth/token?userId=${encodeURIComponent(String(userId))}&role=${encodeURIComponent(role)}`,
    method: 'get',
    headers: role === 'ADMIN' ? { 'X-Demo-Admin-Key': secret } : {},
  })
  return res
}

export function health(port = 8080): Promise<unknown> {
  return request({ url: `http://localhost:${port}/actuator/health`, method: 'get', rawResponse: true })
}

export const listTemplates = () => request<CouponTemplate[]>({ url: '/api/coupon/templates', method: 'get' })
export const getTemplate = (id: string, signal?: AbortSignal, purchaseSession?: PurchaseSession) =>
  request<CouponTemplate>({ url: `/api/coupon/templates/${id}`, method: 'get', signal, purchaseSession })
export const pageTemplates = (params: CouponTemplatePageQuery, signal?: AbortSignal, purchaseSession?: PurchaseSession) =>
  request<PageResult<CouponTemplate>>({ url: '/api/coupon/templates/page', method: 'get', params, signal, purchaseSession })
export const createTemplate = (data: CouponTemplateCreate) => request<string>({ url: '/api/coupon/templates', method: 'post', data })
export const publishTemplate = (id: string) => request<void>({ url: `/api/coupon/templates/${id}/publish`, method: 'post' })
export const bindMerchantAccount = (user: string, merchant: string) => request<string>({
  url: `/api/coupon/templates/merchant-accounts/${encodeURIComponent(user)}/${encodeURIComponent(merchant)}/credentials`, method: 'post',
})
export const terminateTemplate = (id: string) => request<void>({ url: `/api/coupon/templates/${id}/terminate`, method: 'post' })

function validId(id: unknown): id is string {
  return typeof id === 'string' && id.trim().length > 0
}

export function isClaimReceipt(data: unknown): data is CouponClaimReceipt {
  return data != null && typeof data === 'object' && 'claimId' in data && validId(data.claimId)
    && 'userCouponId' in data && validId(data.userCouponId)
    && 'state' in data && (data.state === 'PENDING' || data.state === 'DELIVERED' || data.state === 'EXPIRED_UNDELIVERED')
}

export function isStockReceipt(data: unknown): data is StockIncreaseReceipt {
  return data != null && typeof data === 'object' && 'operationId' in data && validId(data.operationId)
    && 'total' in data && typeof data.total === 'number' && Number.isSafeInteger(data.total) && data.total >= 0
    && 'state' in data && (data.state === 'PENDING' || data.state === 'APPLIED')
}

function couponOperation(key: string, signal: AbortSignal, purchaseSession: PurchaseSession) {
  if (typeof key !== 'string' || !/^[A-Za-z0-9._-]{1,64}$/.test(key)) throw new Error('操作标识无效')
  return {
    params: { receiptVersion: 2 }, headers: { 'Idempotency-Key': key },
    signal, purchaseSession, suppressErrorToast: true, timeout: 5000,
  }
}

export async function claimCoupon(
  templateId: string, key: string, signal: AbortSignal, session: PurchaseSession, awaitDelivery = false,
) {
  const operation = couponOperation(key, signal, session)
  const response = await requestEnvelope<unknown>({
    url: `/api/coupon/claim/${encodeURIComponent(templateId)}/requests`, method: 'post', ...operation,
    params: awaitDelivery ? { ...operation.params, awaitDelivery: true } : operation.params,
  })
  if (response.status === 200 && isClaimReceipt(response.data.data)) return response.data.data
  if (response.status === 200 && unknownClaim(response.data.data)) return null
  const rejected = response.data.data
  if (response.status === 200 && rejected != null && typeof rejected === 'object'
    && 'state' in rejected && rejected.state === 'REJECTED'
    && 'refusalCode' in rejected && typeof rejected.refusalCode === 'number'
    && [1003, 1004, 1005].includes(rejected.refusalCode)) {
    throw new TerminalClaimRefusal(rejected.refusalCode)
  }
  throw new RequestFailure('领取回执格式或状态无效', response.status)
}

export class TerminalClaimRefusal extends RequestFailure {
  constructor(code: number) { super('本次申请未获配', 200, code) }
}

function unknownClaim(data: unknown): boolean {
  return data != null && typeof data === 'object' && 'state' in data && data.state === 'UNKNOWN'
}

export async function getClaimReceipt(templateId: string, key: string, signal: AbortSignal, session: PurchaseSession) {
  const response = await requestEnvelope<unknown>({
    url: `/api/coupon/claim/${encodeURIComponent(templateId)}/receipt`, method: 'get', ...couponOperation(key, signal, session),
  })
  if (response.status === 200) {
    if (response.data.data == null || unknownClaim(response.data.data)) return null
    if (isClaimReceipt(response.data.data)) return response.data.data
  }
  throw new RequestFailure('领取状态查询结果无效', response.status)
}

export function validOrderId(id: unknown): id is string {
  return typeof id === 'string' && id.length > 0 && id.length <= 64
    && id !== '.' && id !== '..' && /^[A-Za-z0-9._-]+$/.test(id)
}

export async function expediteClaimReceipt(
  templateId: string, orderId: string, key: string, signal: AbortSignal, session: PurchaseSession,
) {
  if (typeof key !== 'string' || !/^[A-Za-z0-9._-]{1,64}$/.test(key)) throw new Error('操作标识无效')
  if (!validOrderId(orderId)) throw new Error('订单号无效')
  const response = await requestEnvelope<unknown>({
    url: `/api/coupon/claim/${encodeURIComponent(templateId)}/expedite`,
    method: 'post',
    params: { orderId, preferReceipt: true },
    headers: { 'Idempotency-Key': key },
    signal,
    purchaseSession: session,
    suppressErrorToast: true,
    timeout: 5000,
  })
  if (response.status === 200 && isClaimReceipt(response.data.data)) return response.data.data
  if (response.status === 200 && unknownClaim(response.data.data)) return null
  throw new RequestFailure('加速回执格式或状态无效', response.status)
}

export async function increaseTemplateStock(id: string, delta: number, key: string, signal: AbortSignal, session: PurchaseSession) {
  const response = await requestEnvelope<unknown>({
    url: `/api/coupon/templates/${encodeURIComponent(id)}/stock-operations`, method: 'post', data: { delta },
    ...couponOperation(key, signal, session),
  })
  if (response.status === 200 && isStockReceipt(response.data.data)) return response.data.data
  throw new RequestFailure('增发回执格式或状态无效', response.status)
}

export const pageMyCoupons = (params: UserCouponPageQuery, signal: AbortSignal, purchaseSession: PurchaseSession) =>
  request<PageResult<UserCoupon>>({ url: '/api/coupon/my/page', method: 'get', params, signal, purchaseSession })
export const listMyCoupons = (status?: number) => request<UserCoupon[]>({
  url: '/api/coupon/my', method: 'get', params: status === undefined ? {} : { status },
})
type RecentPrice = { orderId: string; userId: string; token: string; context: string; deadline: number }
let recentPrice: RecentPrice | undefined
let forgetPrice: ReturnType<typeof setTimeout> | undefined

function clearPrice() {
  if (forgetPrice !== undefined) clearTimeout(forgetPrice)
  forgetPrice = undefined
  recentPrice = undefined
}

function rememberPrice(result: SeckillResult & { quoteContext?: unknown }, orderId?: string,
  session?: PurchaseSession): SeckillResult {
  if (!result || typeof result !== 'object') return result
  if (orderId && orderId === recentPrice?.orderId) clearPrice()
  const { quoteContext, ...view } = result
  if (session && orderId && view.orderId === orderId && view.orderStatus === 0 && !view.releaseReason
    && typeof quoteContext === 'string' && quoteContext.length > 0 && quoteContext.length <= 2048
    && matchesPurchaseSession(session)) {
    clearPrice()
    recentPrice = { orderId, userId: session.userId, token: session.token, context: quoteContext, deadline: Date.now() + 3000 }
    forgetPrice = setTimeout(clearPrice, 3000)
  }
  return view
}

function quotePayload(data: { orderId?: string; userCouponId?: string }, session?: PurchaseSession) {
  const saved = recentPrice
  if (!saved || !session || !data.userCouponId || saved.orderId !== data.orderId) return data
  clearPrice()
  if (saved.deadline <= Date.now() || saved.userId !== session.userId || saved.token !== session.token
    || !matchesPurchaseSession(session)) return data
  return { ...data, quoteContext: saved.context }
}

export const quoteCoupons = (data: { orderId?: string; orderAmount?: number; productCode?: string; userCouponId?: string },
  signal?: AbortSignal, purchaseSession?: PurchaseSession) =>
  request<CouponQuoteResponse>({ url: '/api/coupon/quote', method: 'post', data: quotePayload(data, purchaseSession), signal, purchaseSession })
export const useCoupon = (data: { userCouponId: string; orderId: string; orderAmount?: number }) =>
  request<void>({ url: '/api/coupon/use', method: 'post', data })

export const listActivities = () => request<SeckillActivity[]>({ url: '/api/seckill/activities', method: 'get' })
export const getActivityCounts = () => request<{ total: string; running: string }>({ url: '/api/seckill/activities/counts', method: 'get' })
export const getActivityPage = (activeOnly: boolean, beforeId?: string) =>
  request<{ records: SeckillActivity[]; nextCursor: string | null }>({
    url: '/api/seckill/activities/page', method: 'get', params: { activeOnly, beforeId },
  })
export const getActivity = (id: string) => request<SeckillActivity>({ url: `/api/seckill/activities/${id}`, method: 'get' })
export const createActivity = (data: SeckillActivityCreate) => request<string>({ url: '/api/seckill/activities', method: 'post', data })
export const publishActivity = (id: string) => request<void>({ url: `/api/seckill/activities/${id}/publish`, method: 'post' })
function validKafkaOffset(value: unknown) {
  if (typeof value === 'number') return Number.isSafeInteger(value) && value >= 0
  return typeof value === 'string' && /^(0|[1-9]\d{0,18})$/.test(value) && BigInt(value) <= 9223372036854775807n
}

function validAllocation(value: unknown) {
  if (typeof value !== 'string') return false
  const parts = /^([1-9]\d{0,18}):([1-9]\d{0,9}):([1-9]\d{0,9})$/.exec(value)
  return !!parts && BigInt(parts[1]) <= 9223372036854775807n
    && Number(parts[2]) <= 2147483647 && Number(parts[3]) <= 2147483647
}

function isSeckillReceipt(data: unknown): data is SeckillReceipt {
  if (data == null || typeof data !== 'object' || !('orderId' in data) || !validId(data.orderId)
    || data.orderId.length > 64 || !('state' in data)) return false
  if (data.state === 'PROVISIONAL' || data.state === 'DURABLY_ACCEPTED') return true
  if (!('protocolVersion' in data) || data.protocolVersion !== 'redis-kafka-durable-v1') return false
  if (data.state === 'PENDING_CONFIRMATION' || data.state === 'RELEASED') return true
  return data.state === 'KAFKA_DURABLE_ACCEPTED'
    && 'partition' in data && typeof data.partition === 'number'
    && Number.isInteger(data.partition) && data.partition >= 0 && data.partition <= 2147483647
    && 'offset' in data && validKafkaOffset(data.offset)
    && 'allocationToken' in data && validAllocation(data.allocationToken)
}

export async function seckillBuy(activityId: string, requestId?: string, signal?: AbortSignal, purchaseSession?: PurchaseSession) {
  const response = await requestEnvelope<unknown>({
    url: `/api/seckill/${activityId}/buy`, method: 'post', params: { receiptVersion: 2 }, headers: { 'Idempotency-Key': requestId },
    signal, purchaseSession, suppressErrorToast: true,
  })
  const receipt = response.data.data
  if (response.status === 200 && validId(receipt)) return receipt
  if (isSeckillReceipt(receipt)) {
    const pendingStatus = receipt.state === 'PROVISIONAL' || receipt.state === 'PENDING_CONFIRMATION' ? 202 : 200
    if (response.status === pendingStatus) return receipt
  }
  throw new RequestFailure('抢购回执格式或状态无效', response.status)
}
export const seckillResult = (
  activityId: string, orderId?: string, signal?: AbortSignal, purchaseSession?: PurchaseSession, awaitCreation = false,
) => request<SeckillResult>({
  url: '/api/seckill/result', method: 'get',
  params: awaitCreation && orderId ? {
    activityId, orderId, awaitCreation: true,
    ...(import.meta.env.VITE_SECKILL_COMMITTED_RESULT === 'true' ? { resultVersion: 2 } : {}),
  } : { activityId, orderId },
  signal, purchaseSession, suppressErrorToast: true, timeout: 5000,
}).then(result => rememberPrice(result, orderId, purchaseSession))
export async function seckillReceipt(activityId: string, requestId: string, signal?: AbortSignal, purchaseSession?: PurchaseSession) {
  const response = await requestEnvelope<unknown>({
    url: `/api/seckill/${activityId}/receipt`, method: 'get', params: { receiptVersion: 2 }, headers: { 'Idempotency-Key': requestId },
    signal, purchaseSession, suppressErrorToast: true, timeout: 5000,
  })
  const receipt = response.data.data
  if (response.status === 200) {
    if (receipt == null) return null
    if (validId(receipt) || isSeckillReceipt(receipt)) return receipt
  }
  throw new RequestFailure('查询回执格式或状态无效', response.status)
}

export const listOrders = (params: OrderListQuery, allOrders: boolean, session: OrderSession) => request<OrderListPage>({
  ...session.config, url: allOrders ? '/api/orders/admin' : '/api/orders', method: 'get', params,
})
export const getOrder = (orderId: string, signal: AbortSignal, purchaseSession: PurchaseSession, awaitPosting = false) => request<SeckillOrder>({
  params: awaitPosting ? { awaitPosting: true, includePayment: true } : undefined,
  url: `/api/orders/${encodeURIComponent(orderId)}`, method: 'get', signal, purchaseSession, suppressErrorToast: true,
})
async function checkoutWrite<T>(config: Parameters<typeof requestEnvelope>[0]): Promise<T> {
  const response = await requestEnvelope<T>({ ...config, method: 'post', suppressErrorToast: true })
  if (response.status !== 200 || response.data.code !== 0 || 'service' in response.data) {
    throw new RequestFailure('请核实原订单状态', response.status, response.data.code)
  }
  return response.data.data
}

export const applyOrderCoupon = (orderId: string, userCouponId: string, signal?: AbortSignal, purchaseSession?: PurchaseSession) =>
  checkoutWrite<SeckillOrder>({
    url: `/api/orders/${encodeURIComponent(orderId)}/apply-coupon`, data: { userCouponId }, signal, purchaseSession,
  })
export const payOrder = (orderId: string, session: OrderSession) =>
  request<void>({ ...session.config, url: `/api/orders/${encodeURIComponent(orderId)}/pay`, method: 'post' })
export function isPaymentReceipt(data: unknown): data is PaymentReceipt {
  return data != null && typeof data === 'object'
    && 'orderId' in data && validOrderId(data.orderId)
    && 'paymentStatus' in data && data.paymentStatus === 'CAPTURED'
    && 'merchantStatus' in data && (data.merchantStatus === 'PENDING' || data.merchantStatus === 'PAID')
}

export const payOrderConfirmed = async (
  orderId: string,
  payload: PayConfirmedRequest,
  session: OrderSession,
): Promise<PaymentReceipt | null> => {
  if (!validOrderId(orderId)) throw new Error('订单号无效')
  if (typeof payload.expectedPayAmount !== 'string' || !/^\d+\.\d{2}$/.test(payload.expectedPayAmount)) {
    throw new Error('支付金额格式无效')
  }
  if (payload.expectedCouponId !== 'NONE' && !/^[1-9]\d{0,18}$/.test(payload.expectedCouponId)) {
    throw new Error('优惠券标识格式无效')
  }
  const data = await checkoutWrite<unknown>({
    ...session.config,
    url: `/api/orders/${encodeURIComponent(orderId)}/pay-confirmed`,
    params: { receiptVersion: 2 },
    data: { expectedPayAmount: payload.expectedPayAmount, expectedCouponId: payload.expectedCouponId },
  })
  if (data == null) return null
  if (isPaymentReceipt(data)) {
    if (data.orderId === orderId) return data
    throw new PaymentReceiptMismatch('支付回执与原订单不一致')
  }
  throw new RequestFailure('支付回执格式或状态无效', 200)
}

export class PaymentReceiptMismatch extends Error {}

export async function getPaymentReceipt(
  orderId: string, expected: PayConfirmedRequest, signal: AbortSignal, purchaseSession: PurchaseSession,
) {
  if (!validOrderId(orderId)) throw new Error('订单号无效')
  const response = await requestEnvelope<PaymentObservation>({
    url: `/api/orders/${encodeURIComponent(orderId)}/payment-receipt`, method: 'get',
    signal, purchaseSession, suppressErrorToast: true, timeout: 5000,
  })
  const receipt = response.data.data
  if (response.status !== 200 || !receipt || 'service' in response.data) {
    throw new RequestFailure('暂未查到支付回执', response.status)
  }
  if (receipt.orderId !== orderId || receipt.userId !== purchaseSession.userId
      || typeof receipt.payAmount !== 'string' || !/^(0|[1-9]\d{0,9})\.\d{2}$/.test(receipt.payAmount)
      || receipt.payAmount !== expected.expectedPayAmount || receipt.couponId !== expected.expectedCouponId
      || !['UNCONFIRMED', 'CAPTURED', 'PAID', 'REFUND_PENDING', 'REFUNDED', 'CLOSED', 'REVIEW'].includes(receipt.state)) {
    throw new PaymentReceiptMismatch('支付回执与本次确认信息不一致')
  }
  return receipt
}
export const cancelOrder = (orderId: string, session: OrderSession) =>
  request<void>({ ...session.config, url: `/api/orders/${encodeURIComponent(orderId)}/cancel`, method: 'post' })

export { getToken }
export type { R }
