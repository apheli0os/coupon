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
const maxAutoQueries = 14
const readWindowMs = 65_000
const receiptUnavailable = '暂时无法查询本次回执，请重新登录或稍后重试。'

export function isConfirmedRejection(error: unknown) {
  if (!(error instanceof RequestFailure)) return false
  if (stopReading(error)) return true
  if (error.status === 200) return [429, 2001, 2002, 2003, 2004, 2005].includes(error.code ?? 0)
  if (error.status === 429) return error.code === 429 || (error.code == null && error.rateLimitRemaining === '0')
  return error.status === 503 && error.code === 503 && error.retryAfter === '1'
    && !error.hasFallbackService && error.message === '订单处理暂时繁忙'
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
  if (value === 'PROVISIONAL' || value === 'DURABLY_ACCEPTED') return value
  return undefined
}

function readReceipt(value: SeckillReceipt | string | null): Receipt | undefined {
  const orderId = typeof value === 'string' ? value : value?.orderId
  if (typeof orderId !== 'string' || !orderId) return undefined
  return { orderId, state: typeof value === 'string' ? undefined : knownReceiptState(value?.state) }
}

export function useSeckillAttempt(
  getScope: () => Scope,
  operations: Operations = liveOperations,
  getStorage: () => Pick<Storage, 'getItem' | 'setItem'> = () => window.sessionStorage,
  sessionMatches: typeof matchesPurchaseSession = matchesPurchaseSession,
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
    if (attempt.value) return attempt.value.orderId
    try { return getStorage().getItem('mall:seckill:receipt:' + suffix.value) ?? undefined }
    catch { return undefined }
  })
  const receiptState = computed(() => receipt.value ? attempt.value?.state : undefined)
  const result = ref<SeckillResult | null>(null)
  const notice = ref('')
  const buying = ref(false)
  const checking = ref(false)
  const canRebuy = computed(() => !awaitingStock(result.value) && (!!result.value?.releaseReason
    || unknownStock(result.value) || (result.value?.orderStatus === 2 && result.value.stockRestored === 1)))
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

  function retry(run: Run, round: number, next: () => void, waiting: string, stopped: string) {
    const delay = Math.min(1000 * 2 ** (round - 1), 5000) + Math.floor(Math.random() * 500)
    if (round > 0 && round < maxAutoQueries && Date.now() + delay < run.deadline) {
      notice.value = waiting
      timer = setTimeout(() => {
        if (!current(run)) return
        if (Date.now() >= run.deadline) notice.value = stopped
        else next()
      }, delay)
    } else {
      notice.value = stopped
    }
  }

  async function pollOrder(run: Run, expected?: string, round = 1) {
    checking.value = true
    try {
      const found = await operations.result(run.scope.activityId, expected, run.controller.signal, run.scope)
      if (!current(run)) return
      if (found?.orderId && (!expected || found.orderId === expected)) {
        result.value = found
        if (!awaitingStock(found)) {
          notice.value = unknownStock(found) ? '订单已取消，库存归还状态未知。可手动尝试重新抢购。' : ''
          return
        }
        expected = found.orderId
      } else if (expected && found?.receiptOrderId === expected && found.releaseReason) {
        result.value = found
        notice.value = found.message
        return
      } else if (!awaitingStock(result.value)) {
        result.value = null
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
      retry(run, nextRound, () => void pollOrder(run, expected, nextRound + 1), '订单已取消，等待归还库存…',
        '订单已取消，库存尚未确认归还，可以稍后重新查询。')
    } else {
      const state = receiptState.value
      const waiting = state === 'DURABLY_ACCEPTED' ? '请求已持久受理，等待订单生成…'
        : state === 'PROVISIONAL' ? '库存暂扣处理中，正在查询订单…' : '正在确认订单状态…'
      const stopped = state === 'DURABLY_ACCEPTED' ? '请求已持久受理，订单尚未生成。可以稍后重新查询。'
        : expected ? '暂未查到本次订单，可以稍后重新查询。' : '暂未查到此活动的订单。'
      retry(run, round, () => void pollOrder(run, expected, round + 1), waiting, stopped)
    }
  }

  function followOrder(run: Run, requestId: string, found: Receipt) {
    saveAttempt({ requestId, ...found })
    notice.value = '正在查询本次订单。'
    run.deadline = Date.now() + readWindowMs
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
    if (found) {
      followOrder(run, requestId, found)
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
    saveAttempt({ requestId })
    result.value = null
    notice.value = ''
    buying.value = true
    let submitted = false
    try {
      const signal = run.controller.signal
      const original = existing ? await operations.receipt(run.scope.activityId, requestId, signal, run.scope) : null
      if (!current(run)) return
      const priorReceipt = readReceipt(original)
      if (priorReceipt) {
        followOrder(run, requestId, priorReceipt)
        return
      }
      if (original !== null) throw new Error('无法确认原请求回执')
      submitted = true
      const found = readReceipt(await operations.buy(run.scope.activityId, requestId, signal, run.scope))
      if (!current(run)) return
      if (!found) throw new Error('未收到有效回执')
      followOrder(run, requestId, found)
    } catch (failure) {
      if (!current(run, failure)) return
      if ((!submitted && existing?.rejectionConfirmed)
        || (submitted && isConfirmedRejection(failure) && (!existing || existing.rejectionConfirmed))) {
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
