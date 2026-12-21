import { onScopeDispose, ref, watch } from 'vue'
import { isPurchaseSessionStorageKey, matchesPurchaseSession, type PurchaseSession } from '@/api/request'

export type OrderSession = {
  config: { purchaseSession: PurchaseSession; signal: AbortSignal }
  current: () => boolean
}

export function useOrderSession(auth: PurchaseSession) {
  const purchaseSession = { userId: auth.userId, token: auth.token }
  const controller = new AbortController()
  const expired = ref(false)

  function invalidate() {
    expired.value = true
    controller.abort()
  }

  function current() {
    if (!expired.value && !matchesPurchaseSession(purchaseSession)) invalidate()
    return !expired.value
  }

  function onStorage(event: StorageEvent) {
    if (isPurchaseSessionStorageKey(event.key)) invalidate()
  }

  watch([() => auth.userId, () => auth.token], invalidate, { flush: 'sync' })
  window.addEventListener('storage', onStorage)
  onScopeDispose(() => {
    window.removeEventListener('storage', onStorage)
    invalidate()
  })
  current()
  const session: OrderSession = { config: { purchaseSession, signal: controller.signal }, current }
  return { session, expired }
}
