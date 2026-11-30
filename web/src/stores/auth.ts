import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import { demoLogin } from '@/api'
import { getToken, setToken, clearToken } from '@/api/request'

function normalizeRole(value: string | null): 'USER' | 'ADMIN' | 'MERCHANT' {
  return value === 'ADMIN' || value === 'MERCHANT' ? value : 'USER'
}

export const useAuthStore = defineStore('auth', () => {
  const token = ref<string>(getToken())
  const userId = ref<string>((localStorage.getItem('mall_admin_uid') || '1001').trim() || '1001')
  const role = ref(normalizeRole(localStorage.getItem('mall_admin_role')))

  const isLogged = computed(() => !!token.value)
  const isAdmin = computed(() => role.value === 'ADMIN')
  const canManageTemplates = computed(() => isAdmin.value || role.value === 'MERCHANT')

  async function login(uid: string | number, r: string = 'USER', credential = '') {
    const normalizedUid = String(uid).trim()
    const normalizedRole = normalizeRole(r)
    const t = await demoLogin(normalizedUid, normalizedRole, credential)
    token.value = t
    userId.value = normalizedUid
    role.value = normalizedRole
    setToken(t)
    localStorage.setItem('mall_admin_uid', normalizedUid)
    localStorage.setItem('mall_admin_role', normalizedRole)
  }

  function logout() {
    token.value = ''
    clearToken()
  }

  return { token, userId, role, isLogged, isAdmin, canManageTemplates, login, logout }
})
