import { onScopeDispose, ref, shallowRef, watch, type Ref } from 'vue'
import { payOrderConfirmed } from '@/api'
import { RequestFailure } from '@/api/request'
import type { SeckillOrder } from '@/types'
import { buildPayConfirmedPayload, classifyCheckoutFailure } from './payConfirm'
import type { OrderSession } from './useOrderSession'

export type PayConfirmSnapshot = {
  orderId: string
  expectedPayAmount: string
  expectedCouponId: string
  productName: string
}

export function useOrderPayConfirm(
  session: OrderSession,
  order: Ref<SeckillOrder | null>,
  loading: Ref<boolean>,
  actions: {
    refreshOrder: (orderId: string, receipt?: 'captured') => Promise<void>
    refreshList: () => Promise<void>
    onBeforeConfirm?: () => void
    onNotify?: (kind: 'success' | 'warning' | 'error', text: string) => void
  },
) {
  const confirmVisible = ref(false)
  const paying = ref(false)
  const snapshot = shallowRef<PayConfirmSnapshot | null>(null)
  let disposed = false

  function notify(kind: 'success' | 'warning' | 'error', text: string) {
    actions.onNotify?.(kind, text)
  }

  function clearDialog() {
    confirmVisible.value = false
    snapshot.value = null
  }

  function isOwnPending(target: SeckillOrder | null): target is SeckillOrder {
    return !!target
      && target.status === 0
      && target.userId === session.config.purchaseSession.userId
  }

  function requestPayConfirm() {
    if (disposed || loading.value || paying.value || !session.current()) return false
    const detail = order.value
    if (!isOwnPending(detail)) return false
    const payload = buildPayConfirmedPayload(detail)
    if (!payload) {
      clearDialog()
      notify('error', '订单实付金额或优惠券状态异常，已停止支付，请刷新订单后重新确认。')
      void actions.refreshOrder(detail.orderId)
      return false
    }
    actions.onBeforeConfirm?.()
    snapshot.value = {
      orderId: detail.orderId,
      expectedPayAmount: payload.expectedPayAmount,
      expectedCouponId: payload.expectedCouponId,
      productName: detail.productName,
    }
    confirmVisible.value = true
    return true
  }

  function closePayConfirm() {
    if (paying.value) return
    clearDialog()
  }

  async function refreshPayment(id: string, outcome: 'captured' | 'settled' | 'unknown') {
    const refreshList = async () => actions.refreshList()
    const refreshOrder = async () => {
      if (!disposed && session.current() && order.value?.orderId === id) {
        await actions.refreshOrder(id, outcome === 'captured' ? 'captured' : undefined)
      }
    }
    const results = await Promise.allSettled([refreshList(), refreshOrder()])
    if (disposed || !session.current() || outcome === 'unknown' || results.every(result => result.status === 'fulfilled')) return
    if (order.value?.orderId === id && isOwnPending(order.value)) {
      order.value = { ...order.value, status: outcome === 'captured' ? 3 : 1 }
    }
    notify('warning', '支付回执已确认，订单刷新未完成。请稍后查询原订单，请勿重复支付。')
  }

  async function confirmPay() {
    const snap = snapshot.value
    if (disposed || !snap || paying.value || loading.value || !session.current()) return
    const detail = order.value
    const livePayload = isOwnPending(detail) && detail.orderId === snap.orderId
      ? buildPayConfirmedPayload(detail)
      : null
    if (!livePayload
      || livePayload.expectedPayAmount !== snap.expectedPayAmount
      || livePayload.expectedCouponId !== snap.expectedCouponId) {
      clearDialog()
      notify('warning', '订单金额或优惠券状态已变更，请重新核对后再确认支付。')
      if (detail?.orderId === snap.orderId) void actions.refreshOrder(snap.orderId)
      return
    }
    paying.value = true
    try {
      const receipt = await payOrderConfirmed(
        snap.orderId,
        { expectedPayAmount: snap.expectedPayAmount, expectedCouponId: snap.expectedCouponId },
        session,
      )
      if (disposed || !session.current()) return
      clearDialog()
      if (receipt?.merchantStatus === 'PENDING') {
        notify('warning', '已扣款，商户确认中，请勿重复支付。')
      } else {
        notify('success', '支付成功')
      }
      await refreshPayment(snap.orderId, receipt?.merchantStatus === 'PENDING' ? 'captured' : 'settled')
    } catch (error) {
      if (disposed || !session.current()) return
      const kind = classifyCheckoutFailure(error)
      clearDialog()
      if (kind === 'auth') {
        notify('warning', '登录状态已变更或无权限支付，请重新登录后核对原订单。')
        return
      }
      if (kind === 'mismatch') {
        notify('warning', '订单金额或优惠券状态已变更，请核对刷新后的订单并重新确认支付。')
      } else if (kind === 'business') {
        const message = error instanceof RequestFailure && error.message
          ? error.message
          : '支付未成功，请核对订单状态后重试。'
        notify('error', message)
      } else {
        notify('warning', '支付结果未确认，正在刷新原订单核对状态，请勿重复支付。')
      }
      await refreshPayment(snap.orderId, 'unknown')
    } finally {
      if (!disposed) paying.value = false
    }
  }

  watch([order, loading], ([nextOrder, isLoading]) => {
    const snap = snapshot.value
    if (!snap || paying.value) return
    if (isLoading || !isOwnPending(nextOrder) || nextOrder.orderId !== snap.orderId) {
      clearDialog()
      return
    }
    const livePayload = buildPayConfirmedPayload(nextOrder)
    if (!livePayload
      || livePayload.expectedPayAmount !== snap.expectedPayAmount
      || livePayload.expectedCouponId !== snap.expectedCouponId) {
      clearDialog()
    }
  }, { flush: 'sync' })

  onScopeDispose(() => {
    disposed = true
    clearDialog()
  })

  return {
    confirmVisible,
    paying,
    snapshot,
    requestPayConfirm,
    closePayConfirm,
    confirmPay,
  }
}
