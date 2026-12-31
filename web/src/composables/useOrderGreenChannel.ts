import { onScopeDispose, ref, shallowRef, watch, type Ref } from 'vue'
import { applyOrderCoupon, expediteClaimReceipt, getClaimReceipt, quoteCoupons, validOrderId } from '@/api'
import {
  isPurchaseSessionStorageKey, matchesPurchaseSession, PurchaseSessionChanged, RequestFailure, type PurchaseSession,
} from '@/api/request'
import type { CouponClaimReceipt, CouponQuoteItem, SeckillOrder } from '@/types'
import {
  acceptedPendingClaims, claimStorageAddress, failureCode, readIntent, serializedUpdate, unresolved, withReceipt,
} from './couponIntent'
import { classifyCheckoutFailure, isBindableQuote, isVerifiedBoundOrder } from './payConfirm'
import { findPaymentAttempt } from './paymentAttempt'

export type PendingClaimSummary = {
  templateId: string
  claimId: string
  userCouponId: string
  state: 'PENDING'
}

export type GreenChannelStatus =
  | 'idle'
  | 'expediting'
  | 'polling'
  | 'requoting'
  | 'ready'
  | 'unavailable'
  | 'waiting'
  | 'conflict'
  | 'error'
  | 'skipped'

type Run = {
  orderId: string
  templateId: string
  key: string
  claimId: string
  userCouponId: string
  session: PurchaseSession
  controller: AbortController
  timer?: ReturnType<typeof setTimeout>
  polls: number
  generation: number
}

const pollDelays = [800, 1600, 3200, 6000]

export function useOrderGreenChannel(
  auth: PurchaseSession,
  order: Ref<SeckillOrder | null>,
  loading: Ref<boolean>,
  refreshList: () => Promise<void>,
  onNotify?: (kind: 'success' | 'warning' | 'error', text: string) => void,
  refreshOrder?: (orderId: string) => Promise<void>,
) {
  const pendingItems = shallowRef<PendingClaimSummary[]>([])
  const storageError = ref('')
  const activeTemplateId = ref('')
  const status = ref<GreenChannelStatus>('idle')
  const notice = ref('')
  const busy = ref(false)
  const binding = ref(false)
  const bindUncertain = ref(false)
  const deliveredCouponId = ref('')
  const readyQuote = shallowRef<CouponQuoteItem | null>(null)
  const unavailableReason = ref('')
  const skipped = ref(false)

  let activeRun: Run | undefined
  let generation = 0
  let disposed = false
  let lastOrderId = ''
  let lastUserId = ''
  let verifyOrderRef: SeckillOrder | null = null

  function emit(kind: 'success' | 'warning' | 'error', text: string) {
    onNotify?.(kind, text)
  }

  function clearRun(preserveNotice = false, preserveSkipped = false) {
    const previous = activeRun
    activeRun = undefined
    if (previous) {
      clearTimeout(previous.timer)
      previous.timer = undefined
      previous.controller.abort()
    }
    busy.value = false
    binding.value = false
    if (!preserveSkipped) skipped.value = false
    if (!preserveNotice) {
      activeTemplateId.value = ''
      deliveredCouponId.value = ''
      readyQuote.value = null
      unavailableReason.value = ''
      notice.value = ''
      status.value = skipped.value ? 'skipped' : 'idle'
    }
  }

  function canUseOnOrder(targetOrder: SeckillOrder | null, session: PurchaseSession) {
    return !!targetOrder
      && targetOrder.status === 0
      && !targetOrder.couponId
      && targetOrder.userId === session.userId
      && validOrderId(targetOrder.orderId)
      && matchesPurchaseSession(session)
      && !findPaymentAttempt(session.userId, targetOrder.orderId)
  }

  function isCurrent(run: Run) {
    if (disposed || activeRun !== run || run.generation !== generation || run.controller.signal.aborted) return false
    if (skipped.value) return false
    if (!canUseOnOrder(order.value, run.session) || order.value?.orderId !== run.orderId) {
      clearRun()
      return false
    }
    return true
  }

  function reloadPending() {
    if (disposed) return
    const session = { userId: auth.userId, token: auth.token }
    if (!matchesPurchaseSession(session) || typeof localStorage === 'undefined') {
      pendingItems.value = []
      storageError.value = ''
      return
    }
    try {
      pendingItems.value = acceptedPendingClaims(session.userId).map(({ templateId, claimId, userCouponId, state }) => ({
        templateId, claimId, userCouponId, state,
      }))
      storageError.value = ''
    } catch {
      pendingItems.value = []
      storageError.value = '本地领券记录暂时无法读取，请前往「我的优惠券」核对未完成领取。'
    }
  }

  async function persistReceipt(run: Run, receipt: CouponClaimReceipt) {
    const address = claimStorageAddress(run.session.userId, run.templateId)
    let conflict = false
    let acceptedDelivered = false
    let expiredUndelivered = false
    await serializedUpdate(address, run.controller.signal, () => {
      if (disposed || !matchesPurchaseSession(run.session)) return
      const saved = readIntent(address, 'claim')
      if (!saved || saved.key !== run.key) return
      if (!unresolved(saved)) {
        if (saved.conflict) conflict = true
        else if (saved.receipt && 'claimId' in saved.receipt && saved.receipt.state === 'DELIVERED') {
          if (saved.receipt.claimId !== receipt.claimId || saved.receipt.userCouponId !== receipt.userCouponId) {
            conflict = true
          } else {
            acceptedDelivered = true
          }
        } else if (saved.receipt?.state === 'EXPIRED_UNDELIVERED') {
          expiredUndelivered = true
        }
        return
      }
      const next = withReceipt(saved, receipt)
      if (next !== saved) localStorage.setItem(address, JSON.stringify(next))
      if (next.conflict) conflict = true
      else if (next.receipt?.state === 'DELIVERED') acceptedDelivered = true
      else if (next.receipt?.state === 'EXPIRED_UNDELIVERED') expiredUndelivered = true
    })
    reloadPending()
    return { conflict, delivered: acceptedDelivered, expired: expiredUndelivered }
  }

  function showExpiredClaim() {
    status.value = 'unavailable'
    notice.value = '优惠券在到账前已过期。请保留本次领取记录，也可不使用券继续付款。'
  }

  function startRun(templateId: string): Run | null {
    const session = { userId: auth.userId, token: auth.token }
    const targetOrder = order.value
    if (disposed || loading.value || !canUseOnOrder(targetOrder, session) || !targetOrder) return null
    let entry
    try {
      entry = readIntent(claimStorageAddress(session.userId, templateId), 'claim')
    } catch {
      storageError.value = '本地领券记录暂时无法读取，请核对后重试。'
      return null
    }
    if (!entry || entry.conflict || entry.refused || !entry.receipt || !('claimId' in entry.receipt)) {
      reloadPending()
      return null
    }
    const run: Run = {
      orderId: targetOrder.orderId,
      templateId,
      key: entry.key,
      claimId: entry.receipt.claimId,
      userCouponId: entry.receipt.userCouponId,
      session,
      controller: new AbortController(),
      polls: 0,
      generation: ++generation,
    }
    activeRun = run
    activeTemplateId.value = templateId
    deliveredCouponId.value = ''
    readyQuote.value = null
    unavailableReason.value = ''
    return run
  }

  async function requoteDelivered(run: Run, couponId: string) {
    if (!isCurrent(run)) return
    deliveredCouponId.value = couponId
    status.value = 'requoting'
    notice.value = '优惠券已到账，正在重新试算当前订单金额…'
    busy.value = true
    try {
      const quote = await quoteCoupons({ orderId: run.orderId, userCouponId: couponId }, run.controller.signal, run.session)
      if (!isCurrent(run)) return
      const available = quote?.availableCoupons?.find(item => item.userCouponId === couponId)
      if (available && isBindableQuote(available)) {
        readyQuote.value = available
        unavailableReason.value = ''
        status.value = 'ready'
        notice.value = '优惠券已到账并完成试算，请确认后绑定并锁价。'
        return
      }
      const unavailable = quote?.unavailableCoupons?.find(item => item.userCouponId === couponId)
      readyQuote.value = null
      unavailableReason.value = unavailable?.unavailableReason || '当前订单试算未匹配到此券，请手动选择优惠券或不使用继续付款。'
      status.value = 'unavailable'
      notice.value = '优惠券已到账，但当前订单暂不可用：' + unavailableReason.value
    } catch {
      if (!isCurrent(run)) return
      status.value = 'unavailable'
      unavailableReason.value = '试算失败，请刷新或点击「选择优惠券」手动确认。'
      notice.value = unavailableReason.value
    } finally {
      if (activeRun === run) busy.value = false
    }
  }

  function schedulePoll(run: Run) {
    if (!isCurrent(run) || run.timer != null) return
    if (run.polls >= pollDelays.length) {
      status.value = 'waiting'
      notice.value = '优惠券仍在处理中，可稍后点击「刷新回执」，或选择暂不使用券继续付款。'
      return
    }
    const delay = pollDelays[run.polls++]
    status.value = 'polling'
    notice.value = '正在等待优惠券到账，请稍候…'
    run.timer = setTimeout(() => {
      run.timer = undefined
      void pollReceipt(run, true)
    }, delay)
  }

  async function pollReceipt(run: Run, automatic: boolean) {
    if (!isCurrent(run) || (busy.value && !automatic)) return
    clearTimeout(run.timer)
    run.timer = undefined
    busy.value = true
    if (!automatic) {
      status.value = 'polling'
      notice.value = '正在只读查询原领券回执…'
    }
    try {
      const receipt = await getClaimReceipt(run.templateId, run.key, run.controller.signal, run.session)
      if (!isCurrent(run)) return
      if (!receipt) {
        if (automatic) schedulePoll(run)
        else {
          status.value = 'waiting'
          notice.value = '暂未查到最新回执，可稍后刷新或暂不使用券继续付款。'
        }
        return
      }
      const saved = await persistReceipt(run, receipt)
      if (!isCurrent(run)) return
      if (saved.conflict) {
        status.value = 'conflict'
        notice.value = '领券回执与原记录不一致，已停止自动处理，请核对「我的优惠券」。'
        return
      }
      if (saved.delivered) {
        busy.value = false
        await requoteDelivered(run, receipt.userCouponId)
        return
      }
      if (saved.expired) {
        showExpiredClaim()
        return
      }
      if (automatic) schedulePoll(run)
      else {
        status.value = 'waiting'
        notice.value = '优惠券仍处于待到账状态，可稍后刷新或暂不使用券继续付款。'
      }
    } catch (error) {
      if (!isCurrent(run)) return
      const code = failureCode(error)
      if (error instanceof PurchaseSessionChanged || code === 401 || code === 403) {
        status.value = 'error'
        notice.value = '登录状态已变更或无权限核对回执，请重新登录后再试。'
        return
      }
      if (code === 409 || code === 400) {
        status.value = 'unavailable'
        notice.value = error instanceof RequestFailure && error.message
          ? error.message
          : '暂时无法核对回执，可稍后点击「刷新回执」重试或暂不使用券继续付款。'
        return
      }
      if (automatic) schedulePoll(run)
      else {
        status.value = 'waiting'
        notice.value = '暂未获取到回执，可稍后刷新或暂不使用券继续付款。'
      }
    } finally {
      if (activeRun === run) busy.value = false
    }
  }

  async function refreshReceipt(templateId: string) {
    if (disposed || busy.value || binding.value) return
    clearRun(false, false)
    const run = startRun(templateId)
    if (!run) return
    let entry
    try {
      entry = readIntent(claimStorageAddress(run.session.userId, templateId), 'claim')
    } catch {
      clearRun()
      return
    }
    if (entry?.receipt && 'claimId' in entry.receipt && entry.receipt.state === 'DELIVERED') {
      reloadPending()
      await requoteDelivered(run, entry.receipt.userCouponId)
      return
    }
    await pollReceipt(run, false)
  }

  async function expedite(templateId: string) {
    if (disposed || busy.value || binding.value) return
    clearRun(false, false)
    const run = startRun(templateId)
    if (!run) return
    let entry
    try {
      entry = readIntent(claimStorageAddress(run.session.userId, templateId), 'claim')
    } catch {
      clearRun()
      return
    }
    if (!entry?.receipt || !('claimId' in entry.receipt)) {
      clearRun()
      reloadPending()
      return
    }
    if (entry.receipt.state === 'DELIVERED') {
      reloadPending()
      await requoteDelivered(run, entry.receipt.userCouponId)
      return
    }
    busy.value = true
    status.value = 'expediting'
    notice.value = '正在请求优先加速已受理优惠券…'
    try {
      const receipt = await expediteClaimReceipt(run.templateId, run.orderId, run.key, run.controller.signal, run.session)
      if (!isCurrent(run)) return
      if (!receipt) {
        busy.value = false
        schedulePoll(run)
        return
      }
      const saved = await persistReceipt(run, receipt)
      if (!isCurrent(run)) return
      if (saved.conflict) {
        status.value = 'conflict'
        notice.value = '领券回执与原记录不一致，已停止加速，请核对记录。'
        return
      }
      if (saved.delivered) {
        busy.value = false
        await requoteDelivered(run, receipt.userCouponId)
        return
      }
      if (saved.expired) {
        showExpiredClaim()
        return
      }
      busy.value = false
      schedulePoll(run)
    } catch (error) {
      if (!isCurrent(run)) return
      const code = failureCode(error)
      if (error instanceof PurchaseSessionChanged || code === 401 || code === 403) {
        status.value = 'error'
        notice.value = '登录状态已变更或无权限加速，请重新登录后再试。'
        return
      }
      if (error instanceof RequestFailure && error.status === 200 && error.code === 429) {
        busy.value = false
        schedulePoll(run)
        return
      }
      if (code === 409 || code === 400 || (error instanceof RequestFailure && error.status === 200 && error.code != null && error.code !== 0)) {
        status.value = 'unavailable'
        notice.value = error instanceof RequestFailure && error.message
          ? error.message
          : '当前订单暂不可使用该券或加速通道，可刷新回执核对或暂不使用券继续付款。'
        return
      }
      if (code === 404) {
        status.value = 'waiting'
        notice.value = '当前服务暂不支持加速，可点击「刷新回执」等待到账或不使用券继续付款。'
        return
      }
      busy.value = false
      schedulePoll(run)
    } finally {
      if (activeRun === run) busy.value = false
    }
  }

  async function confirmBind() {
    const run = activeRun
    const item = readyQuote.value
    if (!run || !item || binding.value || status.value !== 'ready' || !isCurrent(run)) return
    if (!isBindableQuote(item)) {
      readyQuote.value = null
      status.value = 'unavailable'
      notice.value = '试算结果不完整，请重新选择优惠券。'
      return
    }
    binding.value = true
    let updated: SeckillOrder
    try {
      updated = await applyOrderCoupon(run.orderId, item.userCouponId, run.controller.signal, run.session)
    } catch (error) {
      if (!isCurrent(run)) return
      const kind = classifyCheckoutFailure(error)
      if (kind === 'auth') {
        clearRun()
        status.value = 'error'
        notice.value = '登录状态已变更或无权限锁券，请重新登录后核对订单。'
        emit('warning', notice.value)
        return
      }
      if (kind === 'business') {
        const message = error instanceof RequestFailure && error.message ? error.message : '优惠券绑定未成功，请刷新回执或重新选择。'
        clearRun(true, true)
        readyQuote.value = null
        status.value = 'unavailable'
        notice.value = message
        emit('error', message)
        return
      }
      verifyOrderRef = order.value
      bindUncertain.value = true
      clearRun(true, true)
      readyQuote.value = null
      status.value = 'waiting'
      notice.value = kind === 'mismatch'
        ? '订单或优惠券信息有变化，正在刷新原订单核实。'
        : '锁券结果未确认，正在刷新原订单核实，请核对后再支付。'
      emit('warning', notice.value)
      await Promise.all([refreshList(), refreshOrder?.(run.orderId)])
      return
    }
    if (!isCurrent(run)) return
    if (!isVerifiedBoundOrder(updated, {
      orderId: run.orderId,
      userId: run.session.userId,
      userCouponId: item.userCouponId,
      payAmount: item.payAmount,
    })) {
      verifyOrderRef = order.value
      bindUncertain.value = true
      clearRun(true, true)
      readyQuote.value = null
      status.value = 'error'
      notice.value = '锁券返回信息与预期不一致，正在刷新原订单核实，暂勿直接支付。'
      emit('error', notice.value)
      await Promise.all([refreshList(), refreshOrder?.(run.orderId)])
      return
    }
    bindUncertain.value = false
    verifyOrderRef = null
    clearRun()
    order.value = updated
    emit('success', '优惠券已确认绑定并锁价，请核对实付金额后支付')
    await refreshList()
  }

  function skipCoupon() {
    generation++
    clearRun(true, true)
    activeTemplateId.value = ''
    deliveredCouponId.value = ''
    readyQuote.value = null
    unavailableReason.value = ''
    skipped.value = true
    status.value = 'skipped'
    notice.value = '已选择暂不使用优惠券，可按当前订单金额确认支付。'
  }

  function cancel() {
    generation++
    clearRun()
  }

  function storageChanged(event: StorageEvent) {
    if (isPurchaseSessionStorageKey(event.key)) {
      generation++
      clearRun()
      pendingItems.value = []
      return
    }
    if (!event.key || event.key.startsWith(`mall:coupon:v2:claim:${encodeURIComponent(auth.userId)}:`)) {
      reloadPending()
    }
  }

  watch([() => auth.userId, () => auth.token], () => {
    generation++
    const changedUser = lastUserId !== auth.userId
    lastUserId = auth.userId
    bindUncertain.value = false
    verifyOrderRef = null
    clearRun(false, !changedUser)
    reloadPending()
  }, { immediate: true, flush: 'sync' })

  watch([order, loading], ([nextOrder, isLoading]) => {
    const nextOrderId = nextOrder?.orderId ?? ''
    const switchedOrder = nextOrderId !== lastOrderId
    lastOrderId = nextOrderId
    const resolvedVerification = bindUncertain.value && !isLoading && !!nextOrder && nextOrder !== verifyOrderRef
    if (switchedOrder || resolvedVerification || nextOrder?.status !== 0 || !!nextOrder?.couponId) {
      bindUncertain.value = false
      verifyOrderRef = null
    }
    if (isLoading || switchedOrder || !nextOrder || nextOrder.status !== 0 || !!nextOrder.couponId) {
      generation++
      clearRun(bindUncertain.value && !switchedOrder, !switchedOrder && !nextOrder?.couponId && nextOrder?.status === 0)
    } else if (activeRun && activeRun.orderId === nextOrderId) {
      generation++
      clearRun(false, true)
    }
    reloadPending()
  }, { flush: 'sync' })

  if (typeof window !== 'undefined') window.addEventListener('storage', storageChanged)
  onScopeDispose(() => {
    disposed = true
    generation++
    clearRun()
    if (typeof window !== 'undefined') window.removeEventListener('storage', storageChanged)
  })

  return {
    pendingItems,
    storageError,
    activeTemplateId,
    status,
    notice,
    busy,
    binding,
    bindUncertain,
    deliveredCouponId,
    readyQuote,
    unavailableReason,
    skipped,
    reloadPending,
    refreshReceipt,
    expedite,
    confirmBind,
    skipCoupon,
    cancel,
  }
}
