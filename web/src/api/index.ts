import { request, requestEnvelope, RequestFailure, getToken, type PurchaseSession } from './request'
import type {
  R, CouponTemplate, CouponTemplateCreate, CouponTemplatePageQuery, PageResult,
  UserCoupon, CouponQuoteResponse,
  SeckillActivity, SeckillActivityCreate, SeckillReceipt, SeckillResult, SeckillOrder, OrderListPage, OrderListQuery,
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
export const pageTemplates = (params: CouponTemplatePageQuery) => request<PageResult<CouponTemplate>>({ url: '/api/coupon/templates/page', method: 'get', params })
export const createTemplate = (data: CouponTemplateCreate) => request<string>({ url: '/api/coupon/templates', method: 'post', data })
export const publishTemplate = (id: string) => request<void>({ url: `/api/coupon/templates/${id}/publish`, method: 'post' })
export const bindMerchantAccount = (user: string, merchant: string) => request<string>({
  url: `/api/coupon/templates/merchant-accounts/${encodeURIComponent(user)}/${encodeURIComponent(merchant)}/credentials`, method: 'post',
})
export const increaseTemplateStock = (id: string, delta: number) => request<void>({ url: `/api/coupon/templates/${id}/increase-stock`, method: 'post', data: { delta } })
export const terminateTemplate = (id: string) => request<void>({ url: `/api/coupon/templates/${id}/terminate`, method: 'post' })

export const claimCoupon = (templateId: string, signal?: AbortSignal, purchaseSession?: PurchaseSession) =>
  request<void>({ url: `/api/coupon/claim/${templateId}`, method: 'post', signal, purchaseSession })
export const listMyCoupons = (status?: number) => request<UserCoupon[]>({
  url: '/api/coupon/my', method: 'get', params: status === undefined ? {} : { status },
})
export const quoteCoupons = (data: { orderId?: string; orderAmount?: number; productCode?: string }) => request<CouponQuoteResponse>({ url: '/api/coupon/quote', method: 'post', data })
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
function isSeckillReceipt(data: unknown): data is SeckillReceipt {
  return data != null && typeof data === 'object' && 'orderId' in data && 'state' in data
    && typeof data.orderId === 'string' && !!data.orderId
    && (data.state === 'PROVISIONAL' || data.state === 'DURABLY_ACCEPTED')
}

export async function seckillBuy(activityId: string, requestId?: string, signal?: AbortSignal, purchaseSession?: PurchaseSession) {
  const response = await requestEnvelope<unknown>({
    url: `/api/seckill/${activityId}/buy`, method: 'post', params: { receiptVersion: 2 }, headers: { 'Idempotency-Key': requestId },
    signal, purchaseSession, suppressErrorToast: true,
  })
  const receipt = response.data.data
  if (response.status === 200 && typeof receipt === 'string' && receipt) return receipt
  if (isSeckillReceipt(receipt) && response.status === (receipt.state === 'PROVISIONAL' ? 202 : 200)) return receipt
  throw new RequestFailure('抢购回执格式或状态无效', response.status)
}
export const seckillResult = (activityId: string, orderId?: string, signal?: AbortSignal, purchaseSession?: PurchaseSession) => request<SeckillResult>({
  url: '/api/seckill/result', method: 'get', params: { activityId, orderId },
  signal, purchaseSession, suppressErrorToast: true, timeout: 5000,
})
export async function seckillReceipt(activityId: string, requestId: string, signal?: AbortSignal, purchaseSession?: PurchaseSession) {
  const response = await requestEnvelope<unknown>({
    url: `/api/seckill/${activityId}/receipt`, method: 'get', params: { receiptVersion: 2 }, headers: { 'Idempotency-Key': requestId },
    signal, purchaseSession, suppressErrorToast: true, timeout: 5000,
  })
  const receipt = response.data.data
  if (response.status === 200) {
    if (receipt == null) return null
    if ((typeof receipt === 'string' && receipt) || isSeckillReceipt(receipt)) return receipt
  }
  throw new RequestFailure('查询回执格式或状态无效', response.status)
}

export const listOrders = (params: OrderListQuery, allOrders: boolean) => request<OrderListPage>({
  url: allOrders ? '/api/orders/admin' : '/api/orders', method: 'get', params,
})
export const getOrder = (orderId: string) => request<SeckillOrder>({ url: `/api/orders/${encodeURIComponent(orderId)}`, method: 'get' })
export const applyOrderCoupon = (orderId: string, userCouponId: string) => request<SeckillOrder>({ url: `/api/orders/${encodeURIComponent(orderId)}/apply-coupon`, method: 'post', data: { userCouponId } })
export const payOrder = (orderId: string) => request<void>({ url: `/api/orders/${encodeURIComponent(orderId)}/pay`, method: 'post' })
export const cancelOrder = (orderId: string) => request<void>({ url: `/api/orders/${encodeURIComponent(orderId)}/cancel`, method: 'post' })

export { getToken }
export type { R }
