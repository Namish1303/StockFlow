import { useEffect, useMemo, useState } from 'react'
import { NavLink, Navigate, Route, Routes, useLocation } from 'react-router-dom'
import {
  Boxes, ChevronLeft, ChevronRight, CircleDollarSign, LayoutDashboard,
  Menu, RefreshCw, ReceiptText, Search, Warehouse, X,
} from 'lucide-react'
import {
  Bar, BarChart, CartesianGrid, Cell, Legend, Pie, PieChart,
  ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { api } from './services/api'

const COLORS = ['#582221', '#279769', '#D49A45']
const animatedCharts = new Set()
const chartAnimationProps = (id) => ({
  isAnimationActive: !animatedCharts.has(id),
  onAnimationEnd: () => animatedCharts.add(id),
})
const formatRupees = (value) => `₹${Number(value || 0).toLocaleString('en-IN', {
  minimumFractionDigits: 2,
  maximumFractionDigits: 2,
})}`
const nav = [
  { to: '/overview', label: 'Overview', icon: LayoutDashboard },
  { to: '/orders', label: 'Orders', icon: ReceiptText },
  { to: '/inventory', label: 'Inventory', icon: Warehouse },
  { to: '/payments', label: 'Payments', icon: CircleDollarSign },
  { to: '/analytics', label: 'Analytics', icon: Boxes },
]

function useLoad(loader, deps = []) {
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [tick, setTick] = useState(0)

  useEffect(() => {
    let alive = true
    if (data === null) setLoading(true)
    setError('')
    loader().then((result) => {
      if (alive) setData(result)
    }).catch((err) => {
      if (alive) setError(err?.response?.data?.detail || err.message || 'Unable to reach the backend.')
    }).finally(() => {
      if (alive) setLoading(false)
    })
    return () => { alive = false }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, tick])

  return { data, loading, error, refresh: () => setTick((value) => value + 1) }
}

function StatusBadge({ value }) {
  const status = String(value || '').toUpperCase()
  const tone = /CANCEL|REJECT|FAIL|DECLIN/.test(status)
    ? 'danger'
    : /CONFIRM|APPROV|SUCCESS|COMPLETE/.test(status)
      ? 'success'
      : /PENDING|PROCESS|RESERV|SUGGEST|PROGRESS/.test(status)
        ? 'progress'
        : 'neutral'
  return <span className={`status status-${tone}`}>{status.replaceAll('_', ' ')}</span>
}

function Metric({ label, value, detail, onClick }) {
  return (
    <button className="metric" type="button" onClick={onClick}>
      <span>{label}</span>
      <strong>{value}</strong>
      {detail && <small>{detail}</small>}
    </button>
  )
}

function State({ loading, error, empty, children }) {
  if (loading) return <div className="state">Loading live data...</div>
  if (error) return <div className="state state-error"><strong>Backend unavailable</strong><span>{error}</span></div>
  if (empty) return <div className="state">No records found.</div>
  return children
}

function IntroOverlay() {
  const stages = ['ORDER', 'STOCK', 'PAYMENT', 'CONFIRMED']

  return (
    <div className="intro-overlay" aria-hidden="true">
      <div className="intro-content">
        <span className="intro-kicker">STOCKFLOW · ORDER FLOW</span>
        <svg className="intro-logo" viewBox="0 0 512 512" role="presentation">
          <defs>
            <linearGradient id="intro-flow-gradient" gradientUnits="userSpaceOnUse" x1="256" y1="330" x2="330" y2="240">
              <stop offset="0" stopColor="#1F3D2F" />
              <stop offset="1" stopColor="#E0A458" />
            </linearGradient>
          </defs>
          <g fill="none" strokeLinecap="round" strokeLinejoin="round" strokeWidth="34">
            <path className="intro-draw intro-top-face" pathLength="1" d="M352 146 L256 98 L108 172 L226 231" stroke="#1F3D2F" />
            <path className="intro-draw intro-main-flow" pathLength="1" d="M108 222 L108 328 L256 402 L256 306 Q256 282 278 271 L426 197" stroke="url(#intro-flow-gradient)" />
            <path className="intro-draw intro-arrow-tip" pathLength="1" d="M368 190 L426 197 L400 252" stroke="#E0A458" />
            <path className="intro-draw intro-box-edge" pathLength="1" d="M300 380 L404 328 L404 304" stroke="#1F3D2F" />
          </g>
        </svg>
        <div className="intro-flow">
          <span className="intro-flow-rail" />
          {stages.map((stage, index) => (
            <div
              className="intro-flow-stage"
              key={stage}
              style={{ '--stage-delay': `${0.45 + index * 0.62}s` }}
            >
              <span className="intro-flow-node" />
              <span>{stage}</span>
            </div>
          ))}
        </div>
        <p className="intro-tagline">From order to confirmation, in one flow.</p>
      </div>
    </div>
  )
}

function App() {
  const location = useLocation()
  const [introActive, setIntroActive] = useState(
    () => !window.matchMedia('(prefers-reduced-motion: reduce)').matches,
  )
  const [menuOpen, setMenuOpen] = useState(false)
  const [connected, setConnected] = useState(null)
  const [refreshing, setRefreshing] = useState(false)
  const active = nav.find((item) => location.pathname.startsWith(item.to)) || nav[0]

  async function refreshConnection() {
    setRefreshing(true)
    try {
      await api.health()
      setConnected(true)
    } catch {
      setConnected(false)
    } finally {
      setRefreshing(false)
    }
  }

  useEffect(() => {
    refreshConnection()
    const timer = window.setInterval(refreshConnection, 15000)
    return () => window.clearInterval(timer)
  }, [])

  useEffect(() => {
    if (!introActive) return undefined
    const timer = window.setTimeout(() => setIntroActive(false), 4000)
    return () => window.clearTimeout(timer)
  }, [introActive])

  return (
    <>
      <div className={`app-shell ${introActive ? 'intro-underlay' : ''}`}>
        <aside className={`sidebar ${menuOpen ? 'sidebar-open' : ''}`}>
        <div className="brand">
          <span className="brand-mark"><img src="/logo.svg" alt="" /></span>
          <span className="brand-copy">
            <span className="brand-name">Stock<span>Flow</span></span>
            <span className="brand-caption">RETAIL OPERATIONS</span>
          </span>
        </div>
        <nav>
          {nav.map(({ to, label, icon: Icon }) => (
            <NavLink key={to} to={to} onClick={() => setMenuOpen(false)}>
              <Icon size={18} /> <span>{label}</span>
            </NavLink>
          ))}
        </nav>
        <div className="sidebar-foot">Local operations <span>v1.0</span></div>
        </aside>
        {menuOpen && <button className="overlay" aria-label="Close menu" onClick={() => setMenuOpen(false)} />}
        <main>
          <header className="topbar">
            <button className="menu-button" type="button" aria-label="Open menu" onClick={() => setMenuOpen(true)}><Menu size={20} /></button>
            <div>
              <h1>{active.label}</h1>
              <p>{active.label === 'Overview' ? 'Live retail operations summary' : `Manage ${active.label.toLowerCase()} records`}</p>
            </div>
            <div className="header-actions">
              <span className={`connection ${connected ? 'online' : connected === false ? 'offline' : ''}`}>
                <i /> {connected ? 'API connected' : connected === false ? 'API offline' : 'Checking'}
              </span>
              <button className="icon-button" type="button" onClick={refreshConnection} aria-label="Refresh"><RefreshCw size={17} className={refreshing ? 'spinning' : ''} /></button>
            </div>
          </header>
          <section className="content">
            <Routes>
              <Route path="/" element={<Navigate to="/overview" replace />} />
              <Route path="/overview" element={<Overview />} />
              <Route path="/orders" element={<Orders />} />
              <Route path="/inventory" element={<Inventory />} />
              <Route path="/payments" element={<Payments />} />
              <Route path="/analytics" element={<Analytics />} />
            </Routes>
          </section>
        </main>
      </div>
      {introActive && <IntroOverlay />}
    </>
  )
}

function Overview() {
  const [slide, setSlide] = useState(0)
  const analytics = useLoad(async () => (await api.getAnalytics()).data)
  const orders = useLoad(async () => (await api.getOrders({ limit: 100 })).data)
  const inventory = useLoad(async () => (await api.getInventory()).data)
  const payments = useLoad(async () => (await api.getPayments()).data)
  const loading = analytics.loading || orders.loading || inventory.loading || payments.loading
  const error = analytics.error || orders.error || inventory.error || payments.error

  useEffect(() => {
    const timer = window.setInterval(() => {
      analytics.refresh(); orders.refresh(); inventory.refresh(); payments.refresh()
    }, 15000)
    return () => window.clearInterval(timer)
  }, [])

  const statusData = useMemo(() => {
    const counts = {}
    ;(orders.data || []).forEach((order) => { counts[order.status] = (counts[order.status] || 0) + 1 })
    return Object.entries(counts).map(([name, value]) => ({ name: name.replaceAll('_', ' '), value }))
  }, [orders.data])

  const stockData = (inventory.data || []).map((item) => ({
    name: item.product_id,
    stock: item.available_quantity,
  }))

  const paymentData = useMemo(() => {
    const counts = { SUCCESS: 0, FAILED: 0, PENDING: 0 }
    ;(payments.data || []).forEach((payment) => { counts[payment.status] = (counts[payment.status] || 0) + 1 })
    return Object.entries(counts).map(([name, value]) => ({ name, value }))
  }, [payments.data])

  return (
    <State loading={loading} error={error} empty={false}>
      <div className="carousel-heading">
        <div><span className="eyebrow">Dashboard view</span><h2>{['Business overview', 'Inventory overview', 'Payment overview'][slide]}</h2></div>
        <div className="carousel-controls">
          <span>{slide + 1} of 3</span>
          <button type="button" disabled={slide === 0} onClick={() => setSlide((value) => value - 1)}><ChevronLeft size={17} /></button>
          <button type="button" disabled={slide === 2} onClick={() => setSlide((value) => value + 1)}><ChevronRight size={17} /></button>
        </div>
      </div>

      {slide === 0 && (
        <div className="dashboard-slide">
          <div className="metric-grid">
            <Metric label="Total orders" value={analytics.data?.total_orders ?? '—'} />
            <Metric label="Confirmed" value={analytics.data?.confirmed_orders ?? '—'} />
            <Metric label="Rejected" value={analytics.data?.rejected_orders ?? '—'} />
            <Metric label="Cancelled" value={analytics.data?.cancelled_orders ?? '—'} />
            <Metric label="Sales total" value={`₹${analytics.data?.sales_total ?? '0.00'}`} />
          </div>
          <div className="dashboard-grid">
            <section className="panel order-activity">
              <div className="panel-heading"><h3>Recent order activity</h3><span>Latest 6</span></div>
              <div className="activity-list">
                {(orders.data || []).slice(0, 6).map((order) => (
                  <div className="activity-row" key={order.order_id}>
                    <div><strong>{order.order_id}</strong><span>{order.product_id} · Qty {order.quantity}</span></div>
                    <StatusBadge value={order.status} />
                  </div>
                ))}
                {(!orders.data || orders.data.length === 0) && <div className="mini-empty">No orders recorded</div>}
              </div>
            </section>
            <section className="panel chart-panel">
              <div className="panel-heading"><h3>Order status</h3></div>
              {statusData.length ? <ChartPie data={statusData} animationId="overview-order-status" /> : <div className="mini-empty">No status data</div>}
            </section>
          </div>
        </div>
      )}

      {slide === 1 && (
        <div className="dashboard-slide">
          <div className="metric-grid metric-grid-three">
            <Metric label="Products" value={(inventory.data || []).length} />
            <Metric label="Available units" value={(inventory.data || []).reduce((sum, item) => sum + item.available_quantity, 0)} />
            <Metric label="Low stock" value={(inventory.data || []).filter((item) => item.available_quantity > 0 && item.available_quantity <= 2).length} detail="1–2 units" />
          </div>
          <section className="panel chart-panel wide">
            <div className="panel-heading"><h3>Available stock by product</h3></div>
            {stockData.length ? (
              <ResponsiveContainer width="100%" height={280}>
                <BarChart data={stockData}>
                  <CartesianGrid stroke="#263B36" strokeOpacity={0.08} vertical={false} />
                  <XAxis dataKey="name" tick={{ fill: '#263B36', fontSize: 12 }} />
                  <YAxis allowDecimals={false} tick={{ fill: '#263B36', fontSize: 12 }} />
                  <Tooltip />
                  <Bar dataKey="stock" fill="#789589" radius={[3, 3, 0, 0]} name="Available units" {...chartAnimationProps('overview-stock')} />
                </BarChart>
              </ResponsiveContainer>
            ) : <div className="mini-empty">Inventory has not been seeded</div>}
          </section>
        </div>
      )}

      {slide === 2 && (
        <div className="dashboard-slide">
          <div className="metric-grid metric-grid-three">
            <Metric label="Successful" value={paymentData.find((item) => item.name === 'SUCCESS')?.value ?? 0} />
            <Metric label="Failed" value={paymentData.find((item) => item.name === 'FAILED')?.value ?? 0} />
            <Metric label="Pending" value={paymentData.find((item) => item.name === 'PENDING')?.value ?? 0} />
          </div>
          <section className="panel chart-panel wide">
            <div className="panel-heading"><h3>Simulated payment outcomes</h3><span>Derived from order states</span></div>
            {payments.data?.length ? <ChartPie data={paymentData} animationId="overview-payment-outcomes" /> : <div className="mini-empty">No payment records</div>}
          </section>
        </div>
      )}
      <div className="carousel-dots">
        {[0, 1, 2].map((index) => <button key={index} className={slide === index ? 'active' : ''} aria-label={`View ${index + 1}`} onClick={() => setSlide(index)} />)}
      </div>
    </State>
  )
}

function ChartPie({ data, animationId }) {
  return (
    <ResponsiveContainer width="100%" height={260}>
      <PieChart>
        <Pie data={data} dataKey="value" nameKey="name" innerRadius={55} outerRadius={88} paddingAngle={2} {...chartAnimationProps(animationId)}>
          {data.map((_, index) => <Cell key={index} fill={COLORS[index % COLORS.length]} />)}
        </Pie>
        <Tooltip />
        <Legend iconSize={8} wrapperStyle={{ fontSize: 10, lineHeight: '14px' }} />
      </PieChart>
    </ResponsiveContainer>
  )
}

function Orders() {
  const [search, setSearch] = useState('')
  const [status, setStatus] = useState('')
  const [selected, setSelected] = useState(null)
  const [creating, setCreating] = useState(false)
  const [form, setForm] = useState({ product_id: '', quantity: 1, payment_should_succeed: true })
  const [saving, setSaving] = useState(false)
  const [formError, setFormError] = useState('')
  const state = useLoad(async () => (await api.getOrders({ search: search || undefined, status_filter: status || undefined, limit: 100 })).data, [search, status])
  const catalog = useLoad(async () => (await api.getInventory()).data)
  const pricedProducts = catalog.data?.filter((item) => Number(item.unit_price) > 0) || []
  const selectedProduct = pricedProducts.find((item) => item.product_id === form.product_id)

  async function submitOrder(event) {
    event.preventDefault()
    setSaving(true); setFormError('')
    try {
      await api.createOrder({
        product_id: form.product_id,
        quantity: Number(form.quantity),
        payment_should_succeed: form.payment_should_succeed,
      })
      setCreating(false)
      setForm({ product_id: '', quantity: 1, payment_should_succeed: true })
      state.refresh()
    } catch (err) {
      setFormError(err?.response?.data?.detail || err.message)
    } finally {
      setSaving(false)
    }
  }

  return (
    <>
      <div className="toolbar">
        <div className="search-box"><Search size={16} /><input value={search} onChange={(event) => setSearch(event.target.value)} placeholder="Search order or product" /></div>
        <select value={status} onChange={(event) => setStatus(event.target.value)}><option value="">All statuses</option>{['PENDING','STOCK_RESERVED','PAYMENT_PENDING','CONFIRMED','REJECTED','CANCELLED'].map((value) => <option key={value}>{value}</option>)}</select>
        <button className="primary" type="button" onClick={() => setCreating(true)}>Create order</button>
      </div>
      <section className="table-panel">
        <div className="table-title"><h2>Orders</h2><span>{state.data?.length ?? 0} records</span></div>
        <State loading={state.loading} error={state.error} empty={state.data?.length === 0}>
          <div className="table-wrap"><table>
            <thead><tr><th>Order ID</th><th>Product</th><th>Quantity</th><th>Amount</th><th>Created</th><th>Status</th><th /></tr></thead>
            <tbody>{state.data?.map((order) => (
              <tr key={order.order_id} onClick={() => setSelected(order)}>
                <td><strong>{order.order_id}</strong></td><td>{order.product_id}</td><td>{order.quantity}</td><td>{formatRupees(Number(order.unit_price) * order.quantity)}</td><td>{new Date(order.created_at).toLocaleString()}</td><td><StatusBadge value={order.status} /></td><td><ChevronRight size={16} /></td>
              </tr>
            ))}</tbody>
          </table></div>
        </State>
      </section>
      {selected && <Drawer title="Order details" onClose={() => setSelected(null)}>
        <Detail label="Order ID" value={selected.order_id} /><Detail label="Product" value={selected.product_id} /><Detail label="Quantity" value={selected.quantity} /><Detail label="Unit price" value={formatRupees(selected.unit_price)} /><Detail label="Order total" value={formatRupees(Number(selected.unit_price) * selected.quantity)} /><Detail label="Status" value={<StatusBadge value={selected.status} />} /><Detail label="Payment simulation" value={selected.payment_should_succeed ? 'Success configured' : 'Failure configured'} /><Detail label="Created" value={new Date(selected.created_at).toLocaleString()} />
      </Drawer>}
      {creating && <Drawer title="Create order" onClose={() => setCreating(false)}>
        <form className="form" onSubmit={submitOrder}>
          <label>Product
            <select required value={form.product_id} onChange={(event) => setForm({ ...form, product_id: event.target.value })}>
              <option value="">Select a product</option>
              {pricedProducts.map((item) => <option key={item.product_id} value={item.product_id}>{item.name} · {formatRupees(item.unit_price)}</option>)}
            </select>
          </label>
          {catalog.loading && <div className="form-note">Loading product catalog...</div>}
          {catalog.error && <div className="form-error">Product catalog unavailable: {catalog.error}</div>}
          {!catalog.loading && catalog.data && pricedProducts.length === 0 && <div className="form-note">No products have a catalog price yet.</div>}
          <label>Quantity<input required type="number" min="1" value={form.quantity} onChange={(event) => setForm({ ...form, quantity: event.target.value })} /></label>
          {selectedProduct && <div className="price-preview"><span>Unit price <strong>{formatRupees(selectedProduct.unit_price)}</strong></span><span>Order total <strong>{formatRupees(Number(selectedProduct.unit_price) * Number(form.quantity || 0))}</strong></span></div>}
          <label className="check"><input type="checkbox" checked={form.payment_should_succeed} onChange={(event) => setForm({ ...form, payment_should_succeed: event.target.checked })} /> Simulate successful payment</label>
          {formError && <div className="form-error">{formError}</div>}
          <button className="primary" disabled={saving || catalog.loading || pricedProducts.length === 0} type="submit">{saving ? 'Creating...' : 'Create order'}</button>
        </form>
      </Drawer>}
    </>
  )
}

function Detail({ label, value }) {
  return <div className="detail-row"><span>{label}</span><strong>{value}</strong></div>
}

function Drawer({ title, onClose, children }) {
  return <><button className="drawer-backdrop" aria-label="Close" onClick={onClose} /><aside className="drawer"><div className="drawer-heading"><h2>{title}</h2><button type="button" onClick={onClose}><X size={18} /></button></div><div className="drawer-body">{children}</div></aside></>
}

function Inventory() {
  const [search, setSearch] = useState('')
  const [status, setStatus] = useState('')
  const [sort, setSort] = useState('product')
  const state = useLoad(async () => (await api.getInventory({ search: search || undefined })).data, [search])
  const items = useMemo(() => {
    let result = [...(state.data || [])]
    if (status === 'low') result = result.filter((item) => item.available_quantity > 0 && item.available_quantity <= 2)
    if (status === 'out') result = result.filter((item) => item.available_quantity === 0)
    if (status === 'in') result = result.filter((item) => item.available_quantity > 2)
    if (sort === 'low') result.sort((a, b) => a.available_quantity - b.available_quantity)
    if (sort === 'high') result.sort((a, b) => b.available_quantity - a.available_quantity)
    return result
  }, [state.data, status, sort])

  function stockStatus(quantity) { return quantity === 0 ? 'Out of stock' : quantity <= 2 ? 'Low stock' : 'In stock' }
  return <>
    <div className="toolbar">
      <div className="search-box"><Search size={16} /><input value={search} onChange={(event) => setSearch(event.target.value)} placeholder="Search product" /></div>
      <select value={status} onChange={(event) => setStatus(event.target.value)}><option value="">All stock</option><option value="in">In stock</option><option value="low">Low stock</option><option value="out">Out of stock</option></select>
      <select value={sort} onChange={(event) => setSort(event.target.value)}><option value="product">Sort: Product</option><option value="low">Sort: Lowest stock</option><option value="high">Sort: Highest stock</option></select>
    </div>
    <section className="table-panel">
      <div className="table-title"><h2>Inventory</h2><span>{items.length} products</span></div>
      <State loading={state.loading} error={state.error} empty={items.length === 0}>
        <div className="table-wrap"><table><thead><tr><th>Product ID</th><th>Product name</th><th>Unit price</th><th>Available</th><th>Stock status</th></tr></thead><tbody>{items.map((item) => (
          <tr key={item.product_id}><td><strong>{item.product_id}</strong></td><td>{item.name}</td><td>{Number(item.unit_price) > 0 ? formatRupees(item.unit_price) : <span className="unpriced">Not priced</span>}</td><td>{item.available_quantity}</td><td><span className={`stock-label ${item.available_quantity === 0 ? 'out' : item.available_quantity <= 2 ? 'low' : ''}`}><i />{stockStatus(item.available_quantity)}</span></td></tr>
        ))}</tbody></table></div>
      </State>
    </section>
  </>
}

function Payments() {
  const [status, setStatus] = useState('')
  const state = useLoad(async () => (await api.getPayments({ status_filter: status || undefined })).data, [status])
  return <>
    <div className="toolbar">
      <select value={status} onChange={(event) => setStatus(event.target.value)}><option value="">All outcomes</option><option value="SUCCESS">Successful</option><option value="FAILED">Failed</option><option value="PENDING">Pending</option></select>
      <span className="simulation-note">Simulated payments only</span>
    </div>
    <section className="table-panel">
      <div className="table-title"><h2>Payments</h2><span>{state.data?.length ?? 0} records</span></div>
      <State loading={state.loading} error={state.error} empty={state.data?.length === 0}>
        <div className="table-wrap"><table><thead><tr><th>Payment ID</th><th>Order</th><th>Product</th><th>Amount</th><th>Status</th><th>Timestamp</th></tr></thead><tbody>{state.data?.map((payment) => (
          <tr key={payment.payment_id}><td><strong>{payment.payment_id}</strong></td><td>{payment.order_id}</td><td>{payment.product_id}</td><td>{formatRupees(payment.amount)}</td><td><StatusBadge value={payment.status} /></td><td>{new Date(payment.created_at).toLocaleString()}</td></tr>
        ))}</tbody></table></div>
      </State>
    </section>
  </>
}

function Analytics() {
  const analytics = useLoad(async () => (await api.getAnalytics()).data)
  const orders = useLoad(async () => (await api.getOrders({ limit: 500 })).data)
  const inventory = useLoad(async () => (await api.getInventory()).data)
  const payments = useLoad(async () => (await api.getPayments()).data)
  const statusData = useMemo(() => {
    const counts = {}
    ;(orders.data || []).forEach((order) => { counts[order.status] = (counts[order.status] || 0) + 1 })
    return Object.entries(counts).map(([name, value]) => ({ name: name.replaceAll('_', ' '), value }))
  }, [orders.data])
  const stockData = (inventory.data || []).map((item) => ({ name: item.product_id, stock: item.available_quantity }))
  const paymentData = useMemo(() => {
    const counts = { SUCCESS: 0, FAILED: 0, PENDING: 0 }
    ;(payments.data || []).forEach((payment) => { counts[payment.status] = (counts[payment.status] || 0) + 1 })
    return Object.entries(counts).map(([name, value]) => ({ name, value }))
  }, [payments.data])
  const loading = analytics.loading || orders.loading || inventory.loading || payments.loading
  const error = analytics.error || orders.error || inventory.error || payments.error

  return <State loading={loading} error={error} empty={false}>
    <div className="metric-grid analytics-metrics">
      <Metric label="Total sales" value={formatRupees(analytics.data?.sales_total)} />
      <Metric label="Confirmed orders" value={analytics.data?.confirmed_orders ?? 0} />
      <Metric label="Rejected orders" value={analytics.data?.rejected_orders ?? 0} />
      <Metric label="Cancelled orders" value={analytics.data?.cancelled_orders ?? 0} />
    </div>
    <div className="dashboard-grid">
      <section className="panel chart-panel"><div className="panel-heading"><h3>Order status distribution</h3></div>{statusData.length ? <ChartPie data={statusData} animationId="analytics-order-status" /> : <div className="mini-empty">No order data</div>}</section>
      <section className="panel chart-panel"><div className="panel-heading"><h3>Payment success rate</h3></div>{paymentData.some((item) => item.value) ? <ChartPie data={paymentData} animationId="analytics-payment-rate" /> : <div className="mini-empty">No payment data</div>}</section>
      <section className="panel chart-panel wide"><div className="panel-heading"><h3>Inventory movement</h3><span>Current availability</span></div>{stockData.length ? <ResponsiveContainer width="100%" height={280}><BarChart data={stockData}><CartesianGrid stroke="#263B36" strokeOpacity={0.08} vertical={false} /><XAxis dataKey="name" tick={{ fill: '#263B36', fontSize: 12 }} /><YAxis allowDecimals={false} tick={{ fill: '#263B36', fontSize: 12 }} /><Tooltip /><Bar dataKey="stock" fill="#789589" radius={[3,3,0,0]} name="Available units" {...chartAnimationProps('analytics-stock')} /></BarChart></ResponsiveContainer> : <div className="mini-empty">No inventory data</div>}</section>
    </div>
  </State>
}

export default App
