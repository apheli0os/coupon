import type { CouponIntent } from './couponIntent'

export interface CouponClaimPort {
  phase: { value: string }
  intent: { value: CouponIntent | undefined }
  busy: { value: boolean }
  blocked: { value: boolean }
  submit: (expected: CouponIntent | undefined) => Promise<unknown>
  query: () => Promise<unknown>
}

export interface SeckillPort {
  buy: () => Promise<unknown>
}

export type ParallelCouponAction =
  | 'NONE'
  | 'SUBMIT'
  | 'QUERY'
  | 'SKIPPED_DELIVERED'
  | 'SKIPPED_BLOCKED'
  | 'SKIPPED_BUSY'

export interface ParallelSeckillResult {
  couponAction: ParallelCouponAction
  seckillSettled: PromiseSettledResult<unknown>
  couponTask?: Promise<PromiseSettledResult<unknown>>
}

function invokeSafely(action: () => Promise<unknown>): Promise<unknown> {
  try {
    return Promise.resolve(action())
  } catch (error) {
    return Promise.reject(error)
  }
}

export async function runParallelSeckill(options: {
  selectedTemplateId: string
  seckill: SeckillPort
  coupon: CouponClaimPort
}): Promise<ParallelSeckillResult> {
  const { selectedTemplateId, seckill, coupon } = options
  const seckillPromise = invokeSafely(() => seckill.buy())
  if (!selectedTemplateId) {
    const [seckillSettled] = await Promise.allSettled([seckillPromise])
    return { couponAction: 'NONE', seckillSettled }
  }
  let couponAction: ParallelCouponAction
  let couponTask: Promise<PromiseSettledResult<unknown>> | undefined
  if (coupon.blocked.value || coupon.phase.value === 'CONFLICT' || coupon.phase.value === 'EXPIRED_UNDELIVERED') {
    couponAction = 'SKIPPED_BLOCKED'
  } else if (coupon.busy.value) {
    couponAction = 'SKIPPED_BUSY'
  } else if (coupon.phase.value === 'DELIVERED') {
    couponAction = 'SKIPPED_DELIVERED'
  } else if (coupon.phase.value === 'PENDING') {
    couponAction = 'QUERY'
    couponTask = invokeSafely(() => coupon.query()).then(
      value => ({ status: 'fulfilled' as const, value }),
      reason => ({ status: 'rejected' as const, reason }),
    )
  } else {
    couponAction = 'SUBMIT'
    const expected = coupon.intent.value
    couponTask = invokeSafely(() => coupon.submit(expected)).then(
      value => ({ status: 'fulfilled' as const, value }),
      reason => ({ status: 'rejected' as const, reason }),
    )
  }
  const [seckillSettled] = await Promise.allSettled([seckillPromise])
  return { couponAction, seckillSettled, couponTask }
}

export function formatCouponTemplateRule(template: {
  type: number
  discountValue: number
  maxDiscountAmount?: number
  threshold: number
}): string {
  if (template.type === 2) {
    const fold = Number((Number(template.discountValue) * 10).toFixed(1))
    const cap = template.maxDiscountAmount ? `，封顶¥${template.maxDiscountAmount}` : ''
    return `${fold}折${cap}${template.threshold ? `，满${template.threshold}可用` : ''}`
  }
  return `满${template.threshold ?? 0}减${template.discountValue ?? 0}`
}
