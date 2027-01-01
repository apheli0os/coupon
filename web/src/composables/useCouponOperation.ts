import { computed, onScopeDispose, ref, shallowRef, watch } from 'vue'
import { claimCoupon, getClaimReceipt, increaseTemplateStock, TerminalClaimRefusal } from '@/api'
import {
  isPurchaseSessionStorageKey, matchesPurchaseSession, PurchaseSessionChanged, type PurchaseSession,
} from '@/api/request'
import {
  couponPhase, describeIntent, describesSameIntent, failureCode, newIntent, readIntent, refusal,
  serializedUpdate, unresolved, validDelta, withReceipt, type CouponIntent, type CouponKind, type CouponReceipt,
} from './couponIntent'

interface Scope extends PurchaseSession {
  templateId: string
}

interface View {
  session: PurchaseSession
  templateId: string
  address: string
  controller: AbortController
  timer?: ReturnType<typeof setTimeout>
  queued?: () => Promise<void>
  polls: number
  earlyReceiptKey?: string
  recheckKey?: string
}

const waits = [800, 1600, 3200, 6000, 9000]
const backgroundReads = new Set<() => Promise<void>>()

export function couponPollDelay(attempt: number, randomValue = Math.random(), early = false, recheck = false): number {
  const index = Math.max(0, Math.min(waits.length - 1, Math.floor(attempt)))
  const base = waits[index]
  const clamped = Number.isFinite(randomValue) ? Math.min(0.999999, Math.max(0, randomValue)) : 0
  const maxJitter = Math.min(250, Math.floor(base * 0.1))
  const shift = early && index < 2 ? (index === 0 ? -400 : 400) : 0
  const move = early && recheck ? (index === 1 ? -1200 : index === 2 ? 1200 : 0) : 0
  return base + shift + move + Math.floor(maxJitter * clamped)
}
let reading = 0
const storageProblem = '无法安全读取或保存本次操作，请检查浏览器存储并核对原记录后刷新。'
const sessionProblem = '登录状态已变更，请刷新页面后继续。'

function drainReads() {
  while (reading < 4 && backgroundReads.size > 0) {
    const next = backgroundReads.values().next().value
    if (!next) return
    backgroundReads.delete(next)
    reading++
    void next().finally(() => { reading--; drainReads() })
  }
}

function cancelRead(view: View) {
  clearTimeout(view.timer)
  view.timer = undefined
  if (view.queued) backgroundReads.delete(view.queued)
  view.queued = undefined
}

export function useCouponOperation(
  kind: CouponKind, scope: () => Scope, settled: (receipt: CouponReceipt) => void,
  earlyRead = import.meta.env.VITE_COUPON_EARLY_RECEIPT === 'true',
  awaitDelivery = import.meta.env.VITE_COUPON_AWAIT_DELIVERY === 'true',
  quickRecheck = import.meta.env.VITE_COUPON_QUICK_RECHECK === 'true',
) {
  const intent = shallowRef<CouponIntent>()
  const phase = computed(() => couponPhase(intent.value))
  const busy = ref(false)
  const blocked = ref(false)
  const note = ref('')
  const notice = computed(() => note.value || describeIntent(intent.value))
  let active: View | undefined

  function stop(message = '') {
    const old = active
    active = undefined
    if (old) {
      cancelRead(old)
      old.controller.abort()
    }
    intent.value = undefined
    busy.value = false
    blocked.value = !!message
    note.value = message
  }

  function current(view: View) {
    if (active !== view || view.controller.signal.aborted) return false
    const live = scope()
    if (live.templateId === view.templateId && live.userId === view.session.userId
        && live.token === view.session.token && matchesPurchaseSession(view.session)) return true
    stop(sessionProblem)
    return false
  }

  function display(next?: CouponIntent) {
    const previous = intent.value
    if (previous?.key !== next?.key && active) {
      active.polls = 0
      active.earlyReceiptKey = undefined
      active.recheckKey = undefined
    }
    intent.value = next
    if (!describesSameIntent(previous, next)) note.value = ''
    if (!unresolved(next) && active) cancelRead(active)
    if (previous && next && previous.key === next.key && unresolved(previous) && !next.conflict
        && (next.receipt?.state === 'DELIVERED' || next.receipt?.state === 'APPLIED')) settled(next.receipt)
  }

  function restore(view: View) {
    try {
      const stored = readIntent(view.address, kind)
      if (!stored && unresolved(intent.value)) throw new Error()
      display(stored)
      return true
    } catch {
      stop(storageProblem)
      return false
    }
  }

  async function edit(view: View, update: (saved?: CouponIntent) => CouponIntent | undefined) {
    try {
      await serializedUpdate(view.address, view.controller.signal, () => {
        if (!current(view)) return
        const saved = readIntent(view.address, kind)
        if (!saved && unresolved(intent.value)) throw new Error()
        const next = update(saved)
        if (next && next !== saved) localStorage.setItem(view.address, JSON.stringify(next))
        display(next)
      })
    } catch {
      if (current(view)) stop(storageProblem)
    }
  }

  async function prepare(view: View, expected: CouponIntent | undefined, delta?: number) {
    let target: CouponIntent | undefined
    await edit(view, saved => {
      if (!describesSameIntent(saved, expected) || saved?.conflict) return saved
      if (saved && unresolved(saved)) {
        if (saved.delta !== delta) {
          note.value = `上次增发 ${saved.delta} 张尚未确认，请使用原数量。`
          return saved
        }
        target = { ...saved, round: saved.round + 1 }
      } else {
        target = newIntent(delta)
      }
      return target
    })
    return target
  }

  function enqueueRead(view: View) {
    if (!current(view) || busy.value || view.queued || !unresolved(intent.value)) return
    view.queued = async () => {
      view.queued = undefined
      if (current(view) && unresolved(intent.value)) await run('query', intent.value, undefined, true)
    }
    backgroundReads.add(view.queued)
    drainReads()
  }

  function schedule(view: View) {
    if (kind !== 'claim' || !current(view) || !unresolved(intent.value) || busy.value || view.timer != null || view.queued) return
    if (view.polls >= waits.length) {
      note.value = intent.value?.receipt ? '领取仍在处理中，可稍后查询到账状态。' : '尚未查到回执，可查询或重试本次领取。'
      return
    }
    const early = !!view.earlyReceiptKey && view.earlyReceiptKey === intent.value?.key
    const recheck = early && view.recheckKey === intent.value?.key
    const delay = couponPollDelay(view.polls++, Math.random(), early, recheck)
    view.timer = setTimeout(() => {
      view.timer = undefined
      enqueueRead(view)
    }, delay)
  }

  async function submitOrRead(view: View, target: CouponIntent, query: boolean) {
    const { templateId, session, controller } = view
    if (kind === 'increase') {
      if (!validDelta(target.delta)) throw new Error('增发数量无效')
      return increaseTemplateStock(templateId, target.delta, target.key, controller.signal, session)
    }
    if (query || target.round > 1) {
      const receipt = await getClaimReceipt(templateId, target.key, controller.signal, session)
      if (query || receipt || !current(view)) return receipt
      if (!restore(view) || !describesSameIntent(target, intent.value)) return null
    }
    return claimCoupon(templateId, target.key, controller.signal, session,
      earlyRead && awaitDelivery && target.round === 1)
  }

  async function run(command: 'query' | 'submit', expected?: CouponIntent, delta?: number, automatic = false) {
    const view = active
    if (!view || busy.value || !current(view)) return
    if (intent.value?.receipt?.state === 'EXPIRED_UNDELIVERED') return
    if (kind === 'increase' && (command === 'query' || !validDelta(delta))) {
      note.value = '增发数量必须是有效的正整数。'
      return
    }
    const query = command === 'query' || (kind === 'claim' && expected?.receipt?.state === 'PENDING')
    if (query && !unresolved(expected)) return
    cancelRead(view)
    if (!automatic) {
      view.polls = 0
      view.earlyReceiptKey = undefined
      view.recheckKey = undefined
    }
    busy.value = true
    note.value = ''
    let poll = true
    let target: CouponIntent | undefined
    try {
      if (query) {
        if (!restore(view) || !describesSameIntent(expected, intent.value)) return
        target = intent.value
      } else {
        target = await prepare(view, expected, delta)
      }
      if (!target || !current(view)) return
      const key = target.key
      const receipt = await submitOrRead(view, target, query)
      if (receipt && current(view)) {
        await edit(view, saved => saved?.key === key ? withReceipt(saved, receipt) : saved)
        if (earlyRead && kind === 'claim' && !query && target.round === 1 && receipt.state === 'PENDING'
            && current(view) && intent.value?.key === key && intent.value.round === 1 && phase.value === 'PENDING') {
          view.earlyReceiptKey = key
        }
        if (quickRecheck && awaitDelivery && automatic && query && kind === 'claim' && view.polls === 1
            && current(view) && view.earlyReceiptKey === key && target.round === 1
            && receipt.state === 'PENDING' && target.receipt?.state === 'PENDING'
            && 'claimId' in receipt && 'claimId' in target.receipt
            && receipt.claimId === target.receipt.claimId && receipt.userCouponId === target.receipt.userCouponId
            && intent.value?.receipt && 'claimId' in intent.value.receipt
            && receipt.claimId === intent.value.receipt.claimId && receipt.userCouponId === intent.value.receipt.userCouponId
            && describesSameIntent(target, intent.value)) {
          view.recheckKey = key
        }
      }
    } catch (error) {
      if (!current(view) || !target) return
      if (!restore(view) || intent.value?.key !== target.key || !unresolved(intent.value)) return
      const code = failureCode(error)
      if (error instanceof PurchaseSessionChanged || code === 401 || code === 403) {
        poll = false
        note.value = '暂时无法核对结果，请重新登录原账号后继续。'
        return
      }
      if (code === 404) {
        poll = false
        note.value = '当前服务暂不支持此操作。原请求已保留，请稍后重试。'
        return
      }
      if (code === 429) {
        note.value = kind === 'claim' ? '领券请求较多，已保留本次领取。请稍后查询结果。' : '增发请求较多，请稍后重试原操作。'
        return
      }
      const key = target.key
      await edit(view, saved => {
        if (!saved || saved.key !== key || !unresolved(saved)) return saved
        if (code === 409) return { ...saved, conflict: true }
        if (!query && !saved.receipt && refusal(code)
          && (saved.round === 1 || error instanceof TerminalClaimRefusal)) return { ...saved, refused: code }
        return saved
      })
    } finally {
      if (current(view)) {
        busy.value = false
        if (poll) schedule(view)
      }
    }
  }

  function storageChanged(event: StorageEvent) {
    const view = active
    if (!view || (!isPurchaseSessionStorageKey(event.key) && event.key !== view.address)) return
    if (current(view) && restore(view)) schedule(view)
  }

  if (typeof window !== 'undefined') window.addEventListener('storage', storageChanged)
  onScopeDispose(() => {
    stop()
    if (typeof window !== 'undefined') window.removeEventListener('storage', storageChanged)
  })
  watch(scope, ({ templateId, userId, token }) => {
    stop()
    if (!templateId || typeof window === 'undefined') return
    const session = { userId, token }
    if (!matchesPurchaseSession(session)) return stop(sessionProblem)
    const address = `mall:coupon:v2:${kind}:${encodeURIComponent(userId)}:${encodeURIComponent(templateId)}`
    const view = active = { address, templateId, session, controller: new AbortController(), polls: 0 }
    if (restore(view) && kind === 'claim') enqueueRead(view)
  }, { immediate: true, flush: 'sync' })

  return {
    intent, phase, busy, blocked, notice,
    submit: (expected: CouponIntent | undefined, delta?: number) => run('submit', expected, delta),
    query: () => run('query', intent.value),
  }
}
