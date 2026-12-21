import { onScopeDispose, ref, shallowRef, watch } from 'vue'
import { pageMyCoupons } from '@/api'
import { isPurchaseSessionStorageKey, matchesPurchaseSession, type PurchaseSession } from '@/api/request'
import type { UserCoupon } from '@/types'

export function useCouponWallet(owner: () => PurchaseSession, onSessionChange: () => void) {
  const pageNum = ref(1)
  const pageSize = ref(20)
  const status = ref<number>()
  const total = ref(0)
  const coupons = shallowRef<UserCoupon[]>([])
  const loading = ref(false)
  const error = ref('')
  let active: AbortController | undefined
  let disposed = false

  function clear() {
    active?.abort()
    active = undefined
    coupons.value = []
    total.value = 0
    pageNum.value = 1
    loading.value = false
    error.value = ''
    onSessionChange()
  }

  async function load(adjust = true): Promise<void> {
    if (disposed) return
    const session = owner()
    if (!matchesPurchaseSession(session)) {
      clear()
      error.value = '登录状态已变更，请刷新页面。'
      return
    }
    active?.abort()
    const controller = active = new AbortController()
    const query = { pageNum: pageNum.value, pageSize: pageSize.value, status: status.value }
    error.value = ''
    loading.value = true
    try {
      const page = await pageMyCoupons(query, controller.signal, session)
      if (controller.signal.aborted || !matchesPurchaseSession(session)) return
      const count = Number(page.total)
      if (!Number.isSafeInteger(count) || count < 0 || Number(page.current) !== query.pageNum
          || Number(page.size) !== query.pageSize || !Array.isArray(page.records) || page.records.length > query.pageSize
          || page.records.some(row => typeof row.id !== 'string' || row.userId !== session.userId)) {
        throw new Error('券包分页结果无效')
      }
      total.value = count
      const last = Math.max(1, Math.ceil(count / query.pageSize))
      if (adjust && query.pageNum > last) {
        pageNum.value = last
        await load(false)
        return
      }
      coupons.value = page.records
    } catch {
      if (controller.signal.aborted) return
      coupons.value = []
      error.value = matchesPurchaseSession(session) ? '优惠券加载失败，请重试。' : '登录状态已变更，请刷新页面。'
    } finally {
      if (active === controller) loading.value = false
    }
  }

  function changePage(page: number) {
    pageNum.value = page
    coupons.value = []
    return load()
  }

  function changeSize(size: number) {
    pageSize.value = size
    return changePage(1)
  }

  function filter(value?: number | string | null) {
    status.value = typeof value === 'number' ? value : undefined
    total.value = 0
    return changePage(1)
  }

  function storageChanged(event: StorageEvent) {
    if (!isPurchaseSessionStorageKey(event.key) || matchesPurchaseSession(owner())) return
    clear()
    error.value = '登录状态已变更，请刷新页面。'
  }

  if (typeof window !== 'undefined') window.addEventListener('storage', storageChanged)
  watch(owner, () => {
    clear()
    status.value = undefined
    void load()
  })
  onScopeDispose(() => {
    disposed = true
    active?.abort()
    if (typeof window !== 'undefined') window.removeEventListener('storage', storageChanged)
  })
  return { pageNum, pageSize, status, total, coupons, loading, error, load, changePage, changeSize, filter }
}
