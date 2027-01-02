import { computed, onScopeDispose, ref, watch } from 'vue'
import { seckillBuy, seckillReceipt, seckillResult } from '@/api'
import { RequestFailure, PurchaseSessionChanged, matchesPurchaseSession, isPurchaseSessionStorageKey } from '@/api/request'
import type { SeckillReceipt, SeckillReceiptState, SeckillResult } from '@/types'

type Scope = { userId: string; activityId: string; token: string }
type Receipt = { orderId: string; state?: SeckillReceiptState }
type Attempt = { requestId: string; orderId?: string; state?: SeckillReceiptState; rejectionConfirmed?: true }
type Run = { scope: Scope; controller: AbortController; deadline: number }
type Operations = { buy: typeof seckillBuy; receipt: typeof seckillReceipt; result: typeof seckillResult }
const liveOperations = { buy: seckillBuy, receipt: seckillReceipt, result: seckillResult }
export type OrderRetryMode = 'standard' | 'quick-first' | 'quick-second' | 'await-fast'
export type OrderRetryPlan = { delayMs: number; nextMode: OrderRetryMode; awaitCreation?: true }
const maxAutoQueries = 14
const readWindowMs = 65_000
const quickRecheckShiftMs = 600
const fastAwaitRecheckBaseMs = 100
const fastAwaitRecheckJitterMs = 150
const receiptUnavailable = '暂时无法查询本次回执，请重新登录或稍后重试。'

const nonEmptyOrderResultKeys = new Set([
  'orderId',
  'receiptOrderId',
  'releaseReason',
  'orderStatus',
  'stockRestored',
  'statusDesc',
  'totalAmount',
])
const optionalEmptyOrderResultKeys = new Set([
  'productName',
  'seckillPrice',
  'message',
])

export function isPendingEmptyOrderResult(found: unknown): boolean {
  if (found == null) return true
  if (typeof found !== 'object' || Array.isArray(found)) return false
  const proto = Object.getPrototypeOf(found)
  if (proto !== Object.prototype && proto !== null) return false
  for (const [key, value] of Object.entries(found)) {
    if (nonEmptyOrderResultKeys.has(key)) {
      if (value != null) return false
      continue
    }
    if (!optionalEmptyOrderResultKeys.has(key)) return false
    if (value == null) continue
    if (key === 'seckillPrice') {
      if (typeof value === 'number' && Number.isFinite(value)) continue
      if (typeof value === 'string') continue
      return false
    }
    if (typeof value !== 'string') return false
  }
  return true
}

export function resolveOrderRetryPlan(
  round: number,
  mode: OrderRetryMode,
  randomValue = Math.random(),
): OrderRetryPlan {
  const safeRandom = Number.isFinite(randomValue) ? Math.min(Math.max(randomValue, 0), 0.9999999999999999) : 0
  if (round === 1 && mode === 'await-fast') {
    return {
      delayMs: fastAwaitRecheckBaseMs + Math.floor(safeRandom * fastAwaitRecheckJitterMs),
      nextMode: 'standard',
      awaitCreation: true,
    }
  }
  const jitter = Math.floor(safeRandom * 500)
  const baseDelay = Math.min(1000 * 2 ** (round - 1), 5000) + jitter
  if (round === 1 && mode === 'quick-first') {
    return { delayMs: baseDelay - quickRecheckShiftMs, nextMode: 'quick-second' }
  }
  if (round === 2 && mode === 'quick-second') {
    return { delayMs: baseDelay + quickRecheckShiftMs, nextMode: 'standard' }
  }
  return { delayMs: baseDelay, nextMode: 'standard' }
}

export function resolveNextOrderRetryMode(
  round: number,
  mode: OrderRetryMode,
  succeededEmptyPending: boolean,
): OrderRetryMode {
  if (round === 1 && (mode === 'quick-first' || mode === 'await-fast')) {
    return succeededEmptyPending ? mode : 'standard'
  }
  if (round === 2 && mode === 'quick-second') {
    return 'quick-second'
  }
  return 'standard'
}

export function isConfirmedRejection(error: unknown) {
  if (!(error instanceof RequestFailure)) return false
  if (error.hasFallbackService || ((error.status === 503 || error.admission !== undefined) && error.hasResponseData)) return false
  if (error.admission !== undefined) {
    return error.admission === 'NOT_FORWARDED' && error.status === 503 && error.code === 503 && error.retryAfter === '1'
  }
  if (stopReading(error)) return true
  if (error.status === 200) return [429, 2001, 2002, 2003, 2004, 2005].includes(error.code ?? 0)
  if (error.status === 429) return error.code === 429 || (error.code == null && error.rateLimitRemaining === '0')
  return error.status === 503 && error.code === 503 && error.retryAfter === '1'
    && error.message === '订单处理暂时繁忙'
}

function stopReading(error: unknown) {
  if (!(error instanceof RequestFailure)) return false
  if (error.status === 200) return [400, 401, 403].includes(error.code ?? 0)
  return [400, 401, 403].includes(error.status ?? 0) && (error.code == null || error.code === error.status)
}

function awaitingStock(order: SeckillResult | null) {
  return order?.orderStatus === 2 && order.stockRestored === 0
}

function unknownStock(order: SeckillResult | null) {
  return order?.orderStatus === 2 && order.stockRestored == null
}

function knownReceiptState(value: unknown): SeckillReceiptState | undefined {
  if (value === 'PROVISIONAL' || value === 'DURABLY_ACCEPTED'
    || value === 'KAFKA_DURABLE_ACCEPTED' || value === 'PENDING_CONFIRMATION'
    || value === 'RELEASED') return value
  return undefined
}

function isReleasedReceipt(state?: SeckillReceiptState) {
  return state === 'RELEASED'
}

function isPendingConfirmation(state?: SeckillReceiptState) {
  return state === 'PENDING_CONFIRMATION'
}

function isDurableAccepted(state?: SeckillReceiptState) {
  return state === 'DURABLY_ACCEPTED' || state === 'KAFKA_DURABLE_ACCEPTED'
}

function readReceipt(value: SeckillReceipt | string | null): Receipt | undefined {
  const orderId = typeof value === 'string' ? value : value?.orderId
  if (typeof orderId !== 'string' || !orderId) return undefined
  return { orderId, state: typeof value === 'string' ? undefined : knownReceiptState(value?.state) }
}

function matchesPending(saved: Attempt | undefined, requestId: string, found: Receipt) {
  if (saved?.requestId !== requestId || !isPendingConfirmation(saved.state)) return true
  return saved.orderId === found.orderId && (found.state === 'KAFKA_DURABLE_ACCEPTED'
    || isPendingConfirmation(found.state) || isReleasedReceipt(found.state))
}

export function useSeckillAttempt(
  getScope: () => Scope,
  operations: Operations = liveOperations,
  getStorage: () => Pick<Storage, 'getItem' | 'setItem'> = () => window.sessionStorage,
  sessionMatches: typeof matchesPurchaseSession = matchesPurchaseSession,
  alignOrderRead = import.meta.env.VITE_SECKILL_ALIGN_ORDER_READ === 'true',
  quickRecheck = import.meta.env.VITE_SECKILL_QUICK_RECHECK === 'true',
  awaitCreation = import.meta.env.VITE_SECKILL_AWAIT_CREATION === 'true',
) {
  const attempts = ref(new Map<string, Attempt>())
  const scope = computed(getScope)
  const suffix = computed(() => scope.value.userId + ':' + scope.value.activityId)
  const attemptKey = computed(() => 'mall:seckill:attempt:' + suffix.value)
  const attempt = computed<Attempt | undefined>(() => {
    const current = attempts.value.get(attemptKey.value)
    if (current) return current
    try {
      const stored = JSON.parse(getStorage().getItem(attemptKey.value) ?? 'null')
      if (typeof stored?.requestId === 'string' && (stored.orderId === undefined || typeof stored.orderId === 'string')) {
        return { requestId: stored.requestId, orderId: stored.orderId, state: knownReceiptState(stored.state),
          rejectionConfirmed: stored.rejectionConfirmed === true ? true : undefined }
      }
    } catch { }
    return undefined
  })
  const receipt = computed(() => {
    if (attempt.value) return isPendingConfirmation(attempt.value.state) ? undefined : attempt.value.orderId
    try { return getStorage().getItem('mall:seckill:receipt:' + suffix.value) ?? undefined }
    catch { return undefined }
  })
  const receiptState = computed(() => attempt.value?.state)
  const result = ref<SeckillResult | null>(null)
  const notice = ref('')
  const buying = ref(false)
  const checking = ref(false)
  const canRebuy = computed(() => !awaitingStock(result.value) && (isReleasedReceipt(receiptState.value)
    || !!result.value?.releaseReason || unknownStock(result.value)
    || (result.value?.orderStatus === 2 && result.value.stockRestored === 1)))
  const enabled = computed(() => !!(scope.value.token && scope.value.activityId))
  let timer: ReturnType<typeof setTimeout> | undefined
  let active: Run | undefined

  function stop() {
    clearTimeout(timer)
    active?.controller.abort()
    active = undefined
    buying.value = false
    checking.value = false
  }

  function start() {
    stop()
    active = { scope: scope.value, controller: new AbortController(), deadline: Date.now() + readWindowMs }
    return active
  }

  function invalidateSession() {
    stop()
    result.value = null
    notice.value = new PurchaseSessionChanged().message
    return false
  }

  function current(run: Run, failure?: unknown) {
    if (active !== run || run.controller.signal.aborted) return false
    if (failure instanceof PurchaseSessionChanged || !sessionMatches(run.scope)) return invalidateSession()
    return true
  }

  function saveAttempt(value: Attempt) {
    attempts.value.set(attemptKey.value, value)
    try { getStorage().setItem(attemptKey.value, JSON.stringify(value)) }
    catch { }
  }

  function retry(
    run: Run,
    round: number,
    next: (nextMode: OrderRetryMode, awaitNext: boolean) => void,
    waiting: string,
    stopped: string,
    mode: OrderRetryMode = 'standard',
  ) {
    const plan = resolveOrderRetryPlan(round, mode)
    if (round > 0 && round < maxAutoQueries && Date.now() + plan.delayMs < run.deadline) {
      notice.value = waiting
      timer = setTimeout(() => {
        if (!current(run)) return
        if (Date.now() >= run.deadline) notice.value = stopped
        else next(plan.nextMode, plan.awaitCreation === true)
      }, plan.delayMs)
    } else {
      notice.value = stopped
    }
  }

  async function pollOrder(run: Run, expected?: string, round = 1, retryMode: OrderRetryMode = 'standard', waitForCommit = false) {
    checking.value = true
    let emptyPending = false
    try {
      const found = await operations.result(run.scope.activityId, expected, run.controller.signal, run.scope, waitForCommit)
      if (!current(run)) return
      if (found && ((expected && ((found.orderId != null && found.orderId !== expected)
        || (found.receiptOrderId != null && found.receiptOrderId !== expected)))
        || (found.orderId != null && found.releaseReason != null))) {
        throw new RequestFailure('查单结果与原回执不一致')
      }
      if (found?.orderId && (!expected || found.orderId === expected)) {
        result.value = found
        if (!awaitingStock(found)) {
          notice.value = unknownStock(found) ? '订单已取消，库存归还状态未知。可手动尝试重新抢购。' : ''
          return
        }
        expected = found.orderId
      } else if (expected && found?.receiptOrderId === expected
        && (found.releaseReason === 'RESERVATION_EXPIRED' || found.releaseReason === 'DISPATCH_UNCONFIRMED')) {
        result.value = found
        notice.value = found.message
        return
      } else if (!awaitingStock(result.value)) {
        result.value = null
        emptyPending = isPendingEmptyOrderResult(found)
      }
    } catch (failure) {
      if (!current(run, failure)) return
      if (stopReading(failure)) {
        notice.value = '暂时无法查询订单状态，请重新登录或稍后重试。'
        return
      }
    } finally {
      if (current(run)) checking.value = false
    }
    if (awaitingStock(result.value)) {
      const nextRound = Math.max(1, round)
      const awaitingMode: OrderRetryMode = nextRound === 2 && retryMode === 'quick-second' ? 'quick-second' : 'standard'
      retry(run, nextRound, nextMode => void pollOrder(run, expected, nextRound + 1, nextMode), '订单已取消，等待归还库存…',
        '订单已取消，库存尚未确认归还，可以稍后重新查询。', awaitingMode)
    } else {
      const state = receiptState.value
      const waiting = isDurableAccepted(state) ? '请求已持久受理，等待订单生成…'
        : state === 'PROVISIONAL' ? '库存暂扣处理中，正在查询订单…' : '正在确认订单状态…'
      const stopped = isDurableAccepted(state) ? '请求已持久受理，订单尚未生成。可以稍后重新查询。'
        : expected ? '暂未查到本次订单，可以稍后重新查询。' : '暂未查到此活动的订单。'
      const effectiveMode = resolveNextOrderRetryMode(round, retryMode, emptyPending)
      retry(run, round, (nextMode, awaitNext) => void pollOrder(run, expected, round + 1, nextMode, awaitNext), waiting, stopped, effectiveMode)
    }
  }

  function followOrder(run: Run, requestId: string, found: Receipt, freshPurchase = false) {
    saveAttempt({ requestId, ...found })
    if (isPendingConfirmation(found.state)) {
      notice.value = '排队确认中，正在核对持久受理状态…'
      run.deadline = Date.now() + readWindowMs
      void pollReceipt(run, requestId, 1)
      return
    }
    if (isReleasedReceipt(found.state)) {
      notice.value = '原订单已取消释放，可重新抢购。'
      return
    }
    notice.value = '正在查询本次订单。'
    run.deadline = Date.now() + readWindowMs
    if (freshPurchase && (found.state === 'KAFKA_DURABLE_ACCEPTED'
      || (alignOrderRead && (found.state === 'PROVISIONAL' || found.state === 'DURABLY_ACCEPTED')))) {
      const retryMode: OrderRetryMode = found.state === 'KAFKA_DURABLE_ACCEPTED'
        ? (awaitCreation ? 'await-fast' : quickRecheck ? 'quick-first' : 'standard')
        : 'standard'
      notice.value = found.state === 'PROVISIONAL' ? '库存暂扣处理中，正在查询订单…' : '请求已持久受理，等待订单生成…'
      if (awaitCreation && found.state === 'KAFKA_DURABLE_ACCEPTED') {
        void pollOrder(run, found.orderId, 1, retryMode, true)
        return
      }
      timer = setTimeout(() => {
        if (!current(run)) return
        if (Date.now() >= run.deadline) notice.value = '订单尚未确认，可以稍后重新查询。'
        else void pollOrder(run, found.orderId, 1, retryMode)
      }, 200 + Math.floor(Math.random() * 150))
      return
    }
    void pollOrder(run, found.orderId)
  }

  async function pollReceipt(run: Run, requestId: string, round = 1) {
    checking.value = true
    let found: Receipt | undefined
    try {
      found = readReceipt(await operations.receipt(run.scope.activityId, requestId, run.controller.signal, run.scope))
    } catch (failure) {
      if (!current(run, failure)) return
      if (stopReading(failure)) {
        notice.value = receiptUnavailable
        return
      }
    } finally {
      if (current(run)) checking.value = false
    }
    if (!current(run)) return
    if (found && !matchesPending(attempt.value, requestId, found)) found = undefined
    if (found && !isPendingConfirmation(found.state)) {
      followOrder(run, requestId, found)
      return
    }
    if (found && isPendingConfirmation(found.state)) {
      saveAttempt({ requestId, ...found })
      retry(run, round, () => void pollReceipt(run, requestId, round + 1), '排队确认中，正在核对持久受理状态…',
        '请求仍在等待持久受理确认，暂未生成订单。可重新查询或用原请求重试。')
      return
    }
    retry(run, round, () => void pollReceipt(run, requestId, round + 1), '正在查询本次抢购回执…',
      '暂未查到回执，结果仍未确认。可重新查询或用原请求重试。')
  }

  function query() {
    if (!enabled.value || buying.value) return
    if (!sessionMatches(scope.value)) { invalidateSession(); return }
    const run = start()
    if (attempt.value && !receipt.value && !attempt.value.rejectionConfirmed) return pollReceipt(run, attempt.value.requestId)
    const expected = receipt.value ?? (awaitingStock(result.value) ? result.value?.orderId : undefined)
    return pollOrder(run, expected, expected ? 1 : 0)
  }

  async function buy() {
    if (!enabled.value || buying.value) return
    if (!sessionMatches(scope.value)) { invalidateSession(); return }
    if (awaitingStock(result.value) || (receipt.value && !canRebuy.value)) {
      await query()
      return
    }
    const legacyOrder = unknownStock(result.value) ? result.value : null
    const legacyAttempt = legacyOrder ? attempt.value : undefined
    const existing = canRebuy.value ? undefined : attempt.value
    const requestId = existing?.requestId
      ?? Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, '0')).join('')
    const run = start()
    saveAttempt(existing && isPendingConfirmation(existing.state) ? existing : { requestId })
    result.value = null
    notice.value = ''
    buying.value = true
    let submitted = false
    try {
      const signal = run.controller.signal
      const original = existing ? await operations.receipt(run.scope.activityId, requestId, signal, run.scope) : null
      if (!current(run)) return
      const priorReceipt = readReceipt(original)
      if (priorReceipt && !matchesPending(existing, requestId, priorReceipt)) throw new Error('原请求回执不一致')
      if (priorReceipt && !isPendingConfirmation(priorReceipt.state)) {
        followOrder(run, requestId, priorReceipt)
        return
      }
      if (original !== null && !priorReceipt) throw new Error('无法确认原请求回执')
      if (priorReceipt) saveAttempt({ requestId, ...priorReceipt })
      if (!priorReceipt && isPendingConfirmation(existing?.state)) {
        void pollReceipt(run, requestId)
        return
      }
      submitted = true
      const found = readReceipt(await operations.buy(run.scope.activityId, requestId, signal, run.scope))
      if (!current(run)) return
      if (!found) throw new Error('未收到有效回执')
      if (!matchesPending(attempt.value, requestId, found)) throw new Error('原请求回执不一致')
      followOrder(run, requestId, found, !existing)
    } catch (failure) {
      if (!current(run, failure)) return
      if (!isPendingConfirmation(attempt.value?.state) && ((!submitted && existing?.rejectionConfirmed)
        || (submitted && isConfirmedRejection(failure) && (!existing || existing.rejectionConfirmed)))) {
        if (legacyOrder && legacyAttempt) {
          saveAttempt(legacyAttempt)
          result.value = legacyOrder
        } else {
          saveAttempt({ requestId, rejectionConfirmed: true })
        }
        notice.value = failure instanceof Error ? failure.message : '本次请求未受理，可使用原请求重试。'
        return
      }
      if (stopReading(failure)) {
        notice.value = receiptUnavailable
        return
      }
      notice.value = '暂未收到回执，正在查询原请求…'
      run.deadline = Date.now() + readWindowMs
      void pollReceipt(run, requestId)
    } finally {
      if (current(run)) buying.value = false
    }
  }

  watch(scope, () => {
    stop()
    result.value = null
    notice.value = ''
    if (!enabled.value) return
    const expected = receipt.value
    const pending = attempt.value
    if (!expected && (!pending || pending.rejectionConfirmed)) return
    const run = start()
    queueMicrotask(() => {
      if (!current(run)) return
      if (expected) void pollOrder(run, expected)
      else if (pending) void pollReceipt(run, pending.requestId)
    })
  }, { immediate: true, flush: 'sync' })
  function storageChanged(event: StorageEvent) {
    if (isPurchaseSessionStorageKey(event.key) && !sessionMatches(scope.value)) invalidateSession()
  }
  const storageEvents = typeof window === 'undefined' ? undefined : window
  storageEvents?.addEventListener('storage', storageChanged)
  onScopeDispose(() => {
    storageEvents?.removeEventListener('storage', storageChanged)
    stop()
  })

  return { attempt, receipt, receiptState, result, notice, buying, checking, canRebuy, query, buy }
}
