import axios from 'axios'

const orderApi = axios.create({
  baseURL: import.meta.env.VITE_ORDER_API_URL || 'http://localhost:8000',
  timeout: 8000,
})

const analyticsApi = axios.create({
  baseURL: import.meta.env.VITE_ANALYTICS_API_URL || 'http://localhost:8001',
  timeout: 8000,
})

export const api = {
  health: () => orderApi.get('/health'),
  getOrders: (params) => orderApi.get('/orders', { params }),
  getOrder: (orderId) => orderApi.get(`/orders/${orderId}`),
  createOrder: (payload) => orderApi.post('/orders', payload),
  getInventory: (params) => orderApi.get('/inventory', { params }),
  getPayments: (params) => orderApi.get('/payments', { params }),
  getAnalytics: () => analyticsApi.get('/analytics'),
}
