export interface R<T> {
  code: number
  message: string
  data: T
  timestamp?: string
}

export interface PageResult<T> {
  current: string | number
  size: string | number
  total: string | number
  pages: string | number
  records: T[]
}

export interface CouponTemplate {
  merchantId?: string | null
  id: string
  name: string
  type: number
  discountValue: number
  maxDiscountAmount?: number
  threshold: number
  total: number
  received: number
  perUserLimit: number
  validDays: number
  status: number
  target?: number
  productCode?: string
  startTime: string
  endTime: string
  createTime?: string
}

export interface CouponTemplateCreate {
  name: string
  type: number
  discountValue: number
  maxDiscountAmount?: number
  threshold?: number
  total: number
  perUserLimit: number
  validDays: number
  target?: number
  productCode?: string
  startTime: string
  endTime: string
}

export interface CouponTemplatePageQuery {
  pageNum?: number
  pageSize?: number
  name?: string
  type?: number
  status?: number
  target?: number
  productCode?: string
}

export interface CouponClaimReceipt {
  claimId: string
  userCouponId: string
  state: 'PENDING' | 'DELIVERED' | 'EXPIRED_UNDELIVERED'
}

export interface StockIncreaseReceipt {
  operationId: string
  total: number
  state: 'PENDING' | 'APPLIED'
}

export interface UserCouponPageQuery {
  pageNum: number
  pageSize: number
  status?: number
}

export interface UserCoupon {
  merchantId?: string | null
  id: string
  templateId: string
  userId: string
  couponName?: string
  type?: number
  discountValue?: number
  maxDiscountAmount?: number
  threshold?: number
  target?: number
  productCode?: string
  status: number
  createTime: string
  expireTime?: string
  useTime?: string
  orderId?: string
}

export interface CouponQuoteItem {
  merchantId?: string | null
  userCouponId: string
  templateId: string
  couponName: string
  type: number
  discountValue: number
  maxDiscountAmount?: number | null
  threshold: number
  target: number
  productCode?: string | null
  expireTime: string
  discountAmount?: number | null
  payAmount?: number | null
  available: boolean
  unavailableReason?: string | null
}

export interface CouponQuoteResponse {
  availableCoupons: CouponQuoteItem[]
  unavailableCoupons: CouponQuoteItem[]
}

export interface SeckillActivity {
  id: string
  name: string
  productCode: string
  productName: string
  seckillPrice: number
  originalPrice: number
  totalStock: number
  soldCount: number
  status: number
  startTime: string
  endTime: string
  createTime?: string
}

export interface SeckillActivityCreate {
  name: string
  productCode: string
  productName: string
  seckillPrice: number
  originalPrice: number
  totalStock: number
  startTime: string
  endTime: string
}

export type SeckillReceiptState = 'PROVISIONAL' | 'DURABLY_ACCEPTED' | 'KAFKA_DURABLE_ACCEPTED' | 'PENDING_CONFIRMATION' | 'RELEASED'

export interface SeckillReceipt {
  orderId: string
  state: SeckillReceiptState
  protocolVersion?: string
  partition?: number
  offset?: number | string
  allocationToken?: string
}

export interface SeckillResult {
  receiptOrderId?: string
  releaseReason?: 'RESERVATION_EXPIRED' | 'DISPATCH_UNCONFIRMED'
  orderId?: string
  orderStatus?: number
  stockRestored?: 0 | 1 | null
  statusDesc?: string
  productName?: string
  seckillPrice?: number
  totalAmount?: number
  message: string
}

export interface SeckillOrder {
  orderId: string
  userId: string
  activityId: string
  productName: string
  productCode?: string
  seckillPrice: number
  quantity?: number
  totalAmount: number
  couponId?: string
  discountAmount?: number
  payAmount?: number
  stockBucket?: number
  status: number
  stockRestored?: number
  createTime: string
  payTime?: string
  payment?: CheckoutPosting
}

export type OrderListItem = Pick<SeckillOrder, 'orderId' | 'userId' | 'productName' | 'status' | 'createTime'> & {
  payAmount: number
}

export interface OrderListPage {
  records: OrderListItem[]
  nextCursor: string | null
}

export interface OrderListQuery {
  status?: number
  cursor?: string
}

export interface PayConfirmedRequest {
  expectedPayAmount: string
  expectedCouponId: string
}

export interface CheckoutPosting {
  orderId: string
  state: 'PAID'
  reason: 'SETTLED'
  capturedAmount: number
  paidAt: string
  refundedAmount: number
  refundedAt?: null
}

export type MerchantPayment = CheckoutPosting | {
  orderId: string
  state: 'REFUND_PENDING' | 'REFUNDED'
  reason: 'REQUESTED' | 'ORDER_CLOSED' | 'CHANNEL_REVERSED'
  capturedAmount: number
  paidAt?: string | null
  refundedAmount: number
  refundedAt?: string | null
}

export interface PaymentReceipt {
  orderId: string
  paymentStatus: 'CAPTURED'
  merchantStatus: 'PENDING' | 'PAID'
}

export interface PaymentObservation {
  orderId: string
  userId: string
  couponId: string
  payAmount: string
  state: 'UNCONFIRMED' | 'CAPTURED' | 'PAID' | 'REFUND_PENDING' | 'REFUNDED' | 'CLOSED' | 'REVIEW'
}

export const COUPON_STATUS: Record<number, string> = { 0: '草稿', 1: '进行中', 2: '已结束' }
export const COUPON_TARGET: Record<number, string> = { 0: '全场通用', 1: '指定商品' }
export const USER_COUPON_STATUS: Record<number, string> = { 0: '未使用', 1: '已使用', 2: '已过期', 3: '锁定中' }
export const ACTIVITY_STATUS: Record<number, string> = { 0: '未发布', 1: '进行中', 2: '已结束' }
export const ORDER_STATUS: Record<number, string> = { 0: '待支付', 1: '已支付', 2: '已取消', 3: '已扣款待入账' }
