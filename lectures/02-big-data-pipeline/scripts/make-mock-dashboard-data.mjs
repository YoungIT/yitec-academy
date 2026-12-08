// Generates the MOCK data for public/demo/ (a static copy of the pipeline's web dashboard).
// Nothing here comes from a real pipeline run: it simulates sessions, orders and payments with a
// fixed seed, then aggregates them the way the dashboard's SQL would, so every number agrees with
// the others. Output has the same shape as the demo server's /api/runs and /api/data?run=ID.
//
//   node lectures/02-big-data-pipeline/scripts/make-mock-dashboard-data.mjs
import { mkdirSync, writeFileSync } from 'node:fs'
import { resolve } from 'node:path'

const OUT = resolve(import.meta.dirname, '../public/demo/data')
const BUCKET = 10 * 60 * 1000

// Invented shop items: [id, name, category, list price ₫, popularity weight]
const CATALOG = [
  ['SP01', 'Tai nghe Bluetooth', 'Điện tử', 459000, 5],
  ['SP02', 'Cáp sạc USB-C 1m', 'Điện tử', 79000, 7],
  ['SP03', 'Sạc dự phòng 10.000 mAh', 'Điện tử', 349000, 4],
  ['SP04', 'Chuột không dây', 'Điện tử', 189000, 4],
  ['SP05', 'Loa mini cầm tay', 'Điện tử', 529000, 2],
  ['SP06', 'Áo thun cotton basic', 'Thời trang', 149000, 9],
  ['SP07', 'Quần short kaki', 'Thời trang', 219000, 5],
  ['SP08', 'Áo khoác gió', 'Thời trang', 399000, 3],
  ['SP09', 'Tất cổ ngắn (combo 3 đôi)', 'Thời trang', 59000, 6],
  ['SP10', 'Mũ lưỡi trai', 'Thời trang', 129000, 3],
  ['SP11', 'Nồi chiên không dầu 5L', 'Gia dụng', 1290000, 2],
  ['SP12', 'Giấy nến nướng (cuộn 10m)', 'Gia dụng', 45000, 3],
  ['SP13', 'Bình giữ nhiệt 500ml', 'Gia dụng', 199000, 5],
  ['SP14', 'Hộp đựng thực phẩm (bộ 3)', 'Gia dụng', 159000, 4],
  ['SP15', 'Đèn bàn LED', 'Gia dụng', 269000, 2],
  ['SP16', 'Sổ tay lập trình Python', 'Sách', 168000, 3],
  ['SP17', 'Truyện tranh thiếu nhi (tập 1)', 'Sách', 45000, 4],
  ['SP18', 'Truyện tranh thiếu nhi (tập 2)', 'Sách', 45000, 2],
  ['SP19', 'Sách nấu ăn gia đình', 'Sách', 125000, 2],
  ['SP20', 'Sách tô màu cho bé', 'Sách', 39000, 3],
  ['SP21', 'Sữa rửa mặt dịu nhẹ', 'Làm đẹp', 125000, 6],
  ['SP22', 'Kem chống nắng SPF50', 'Làm đẹp', 239000, 4],
  ['SP23', 'Son dưỡng môi', 'Làm đẹp', 69000, 5],
  ['SP24', 'Mặt nạ giấy (hộp 10 miếng)', 'Làm đẹp', 99000, 4],
  ['SP25', 'Dầu gội thảo mộc', 'Làm đẹp', 155000, 3],
  ['SP26', 'Vợt cầu lông', 'Thể thao', 489000, 3],
  ['SP27', 'Hộp cầu lông (12 quả)', 'Thể thao', 185000, 3],
  ['SP28', 'Thảm tập yoga', 'Thể thao', 259000, 3],
  ['SP29', 'Bình nước thể thao', 'Thể thao', 89000, 4],
  ['SP30', 'Dây nhảy thể dục', 'Thể thao', 49000, 3],
]
// Pairs planted for the "bought together" rules: [if, also, probability of adding the second]
const PAIRS = [['SP26', 'SP27', 0.5], ['SP01', 'SP02', 0.35], ['SP21', 'SP22', 0.4], ['SP11', 'SP12', 0.45],
  ['SP17', 'SP18', 0.5], ['SP06', 'SP07', 0.3], ['SP28', 'SP29', 0.3]]
const METHODS = ['cod', 'e_wallet', 'card', 'bank_transfer']
const STEP_LABELS = { viewed: 'Xem sản phẩm', carted: 'Thêm vào giỏ', checkout: 'Bắt đầu thanh toán', purchased: 'Thanh toán thành công' }

const RUNS = [
  {
    // A normal weekday morning: no promotion, a lunchtime bump, small voucher discounts only.
    run_id: 'mock-demo', seed: 20260314, start: '2026-10-06T08:00:00Z', hours: 6,
    sessionsPerBucket: 125, shape: (h) => 0.7 + 0.5 * Math.exp(-((h - 4) ** 2) / 1.5),
    promo: null, catBoost: {},
    pCart: 0.41, pCheckout: 0.6, pOrder: 0.96, pCancel: 0.035,
    methodMix: [0.38, 0.3, 0.2, 0.12], success: { cod: 0.97, e_wallet: 0.95, card: 0.91, bank_transfer: 0.93 },
    sendRate: 300, latency: [5.8, 9.4], generated: '2026-10-06T14:06:12Z',
  },
  {
    // A flash-sale evening: 90-minute promotion with 25% off, traffic ×3.4, electronics and home goods surge.
    run_id: 'mock-flash-sale', seed: 20261111, start: '2026-11-11T18:00:00Z', hours: 6,
    sessionsPerBucket: 110, shape: (h) => 0.8 + 0.25 * Math.sin(h / 2),
    promo: { from: 2, to: 3.5, traffic: 3.4, discount: 0.25, cartLift: 1.18 }, catBoost: { 'Điện tử': 2.2, 'Gia dụng': 2.6 },
    pCart: 0.39, pCheckout: 0.62, pOrder: 0.96, pCancel: 0.05,
    methodMix: [0.3, 0.4, 0.2, 0.1], success: { cod: 0.96, e_wallet: 0.94, card: 0.86, bank_transfer: 0.92 },
    sendRate: 800, latency: [8.3, 14.2], generated: '2026-11-12T00:07:45Z',
  },
]

function mulberry32(a) {
  return () => { a |= 0; a = (a + 0x6d2b79f5) | 0; let t = Math.imul(a ^ (a >>> 15), 1 | a); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296 }
}
const iso = (ms) => new Date(ms).toISOString().replace('.000Z', 'Z')
const round2 = (v) => Math.round(v * 100) / 100

function simulate(cfg) {
  const rnd = mulberry32(cfg.seed)
  const pick = (weights) => { let r = rnd() * weights.reduce((s, w) => s + w, 0); for (let i = 0; i < weights.length; i++) { r -= weights[i]; if (r < 0) return i } return weights.length - 1 }
  const t0 = Date.parse(cfg.start), t1 = t0 + cfg.hours * 3600e3
  const inPromo = (t) => cfg.promo && t >= t0 + cfg.promo.from * 3600e3 && t < t0 + cfg.promo.to * 3600e3
  const byId = Object.fromEntries(CATALOG.map(([id, name, category, price, w]) => [id, { id, name, category, price, w }]))

  const sessions = [], orders = []
  let sessionEvents = 0
  for (let b = t0; b < t1; b += BUCKET) {
    const promo = inPromo(b)
    const mean = cfg.sessionsPerBucket * cfg.shape((b - t0) / 3600e3) * (promo ? cfg.promo.traffic : 1)
    const n = Math.round(mean * (0.9 + 0.2 * rnd()))
    for (let i = 0; i < n; i++) {
      const start = b + Math.floor(rnd() * BUCKET)
      const s = { carted: false, checkout: false, paid: false }
      sessions.push(s)
      sessionEvents += 1 + Math.floor(-Math.log(1 - rnd()) * 2.5)            // product views
      if (rnd() >= cfg.pCart * (promo ? cfg.promo.cartLift : 1)) continue
      s.carted = true
      sessionEvents += 1 + (rnd() < 0.35 ? 1 : 0)                              // add_to_cart events
      if (rnd() >= cfg.pCheckout) continue
      s.checkout = true
      sessionEvents += 1
      if (rnd() >= cfg.pOrder) continue
      const time = Math.min(start + Math.floor((2 + rnd() * 7) * 60e3), t1 - 1000)
      const weights = CATALOG.map(([, , cat, , w]) => w * (inPromo(time) ? cfg.catBoost[cat] ?? 1 : 1))
      const ids = new Set()
      const nLines = 1 + pick([55, 28, 12, 5])
      while (ids.size < nLines) ids.add(CATALOG[pick(weights)][0])
      for (const [a, c, p] of PAIRS) if (ids.has(a) && rnd() < p) ids.add(c)
      const lines = [...ids].map((id) => {
        const p = byId[id], quantity = 1 + pick([78, 17, 5])
        const gross = quantity * p.price
        const rate = inPromo(time) ? cfg.promo.discount : rnd() < 0.12 ? 0.05 : 0
        const discount = Math.round((gross * rate) / 100) * 100
        return { product: p, quantity, gross, discount, net: gross - discount }
      })
      const method = METHODS[pick(cfg.methodMix)]
      const cardSqueeze = method === 'card' && inPromo(time) ? 0.05 : 0            // gateway is busier during the sale
      const order = { time, lines, status: rnd() < cfg.pCancel ? 'cancelled' : 'placed', method,
        payment: rnd() < cfg.success[method] - cardSqueeze ? 'success' : 'failed' }
      orders.push(order)
      if (order.status === 'placed' && order.payment === 'success') s.paid = true
    }
  }
  return { t0, t1, inPromo, sessions, orders, sessionEvents, rnd }
}

function aggregate(cfg) {
  const { t0, t1, inPromo, sessions, orders, sessionEvents, rnd } = simulate(cfg)
  const placed = orders.filter((o) => o.status === 'placed')
  const sum = (xs, f) => xs.reduce((s, x) => s + f(x), 0)
  const placedLines = placed.flatMap((o) => o.lines.map((l) => ({ ...l, order: o })))

  const prod = new Map()
  for (const l of placedLines) {
    const r = prod.get(l.product.id) ?? { product_id: l.product.id, product_name: l.product.name, category: l.product.category, units: 0, orders: new Set(), gross: 0, discount: 0, net: 0 }
    r.units += l.quantity; r.orders.add(l.order); r.gross += l.gross; r.discount += l.discount; r.net += l.net
    prod.set(l.product.id, r)
  }
  const products = [...prod.values()].map((r) => ({ ...r, orders: r.orders.size }))
    .sort((a, b) => b.units - a.units || b.net - a.net || a.product_id.localeCompare(b.product_id))

  const trend = []
  for (let b = t0; b < t1; b += BUCKET) {
    const ls = placedLines.filter((l) => l.order.time >= b && l.order.time < b + BUCKET)
    trend.push({ bucket: iso(b), net: sum(ls, (l) => l.net), units: sum(ls, (l) => l.quantity),
      orders: new Set(ls.map((l) => l.order)).size, phase: inPromo(b) ? 'promo' : 'normal' })
  }

  const counts = { viewed: sessions.length, carted: sum(sessions, (s) => s.carted), checkout: sum(sessions, (s) => s.checkout), purchased: sum(sessions, (s) => s.paid) }
  const funnel = Object.entries(counts).map(([step, n], i) => ({ step_no: i + 1, step, label: STEP_LABELS[step], sessions: n }))

  const payments = []
  for (const status of ['failed', 'success']) for (const m of [...METHODS].sort()) {
    const os = orders.filter((o) => o.payment === status && o.method === m)
    if (os.length) payments.push({ payment_method: m, status, payments: os.length, amount: sum(os, (o) => sum(o.lines, (l) => l.net)) })
  }

  // Association rules over placed baskets with at least 2 distinct products (one item → one item).
  const baskets = placed.filter((o) => o.lines.length >= 2).map((o) => new Set(o.lines.map((l) => l.product.id)))
  const N = baskets.length, single = new Map(), pair = new Map()
  for (const bk of baskets) {
    const ids = [...bk].sort()
    for (const a of ids) single.set(a, (single.get(a) ?? 0) + 1)
    for (let i = 0; i < ids.length; i++) for (let j = i + 1; j < ids.length; j++) { const k = ids[i] + '|' + ids[j]; pair.set(k, (pair.get(k) ?? 0) + 1) }
  }
  const name = (id) => CATALOG.find((p) => p[0] === id)[1]
  const rules = []
  for (const [k, n] of pair) {
    const [a, c] = k.split('|')
    for (const [x, y] of [[a, c], [c, a]]) {
      const support = n / N, confidence = n / single.get(x), lift = confidence / (single.get(y) / N)
      if (support >= 0.01 && confidence >= 0.05 && n >= 5) rules.push({ x, y, support, confidence, lift })
    }
  }
  rules.sort((p, q) => q.lift - p.lift || q.confidence - p.confidence || q.support - p.support)

  const gross = sum(placedLines, (l) => l.gross), discount = sum(placedLines, (l) => l.discount), net = sum(placedLines, (l) => l.net)
  const clean = sessionEvents + orders.length * 2                             // + one order and one payment event each
  const noise = Math.round(clean * (0.02 + 0.005 + 0.003 + rnd() * 0.002))      // duplicates, malformed, too late
  const summary = {
    run_id: cfg.run_id, net_revenue: net, gross_revenue: gross, discount, units: sum(placedLines, (l) => l.quantity),
    orders: placed.length, sessions: sessions.length, aov: round2(net / placed.length),
    cancelled_orders: orders.length - placed.length, clean_rows: clean,
    latency_p50_s: cfg.latency[0], latency_p95_s: cfg.latency[1], events_sent: clean + noise,
    send_rounds: 1, send_rate: cfg.sendRate, last_batch_at: iso(t1 + 4000),
    t_min: iso(t0 + 1000), t_max: iso(t1 - 1000),
  }
  const data = {
    run_id: cfg.run_id, generated_at: cfg.generated, summary: [summary], products, trend, funnel, payments,
    rules: rules.slice(0, 15).map((r, i) => ({ rank: i + 1, if_bought: name(r.x), also_bought: name(r.y),
      support: +r.support.toFixed(4), confidence: +r.confidence.toFixed(4), lift: +r.lift.toFixed(2), baskets: N })),
  }
  check(data, orders)
  const run = { run_id: cfg.run_id, seed: cfg.seed, sim_start: cfg.start, stream_started_at: iso(t0 - 60e3), last_update: summary.last_batch_at, rows_processed: clean }
  return { run, data }
}

function check(d, orders) {
  const s = d.summary[0], sum = (xs, k) => xs.reduce((a, x) => a + x[k], 0)
  const f = Object.fromEntries(d.funnel.map((r) => [r.step, r.sessions]))
  const pay = d.payments.reduce((a, p) => a + p.payments, 0)
  const ok = [
    ['products net = summary net', sum(d.products, 'net') === s.net_revenue],
    ['products units = summary units', sum(d.products, 'units') === s.units],
    ['net = gross − discount', s.net_revenue === s.gross_revenue - s.discount && d.products.every((p) => p.net === p.gross - p.discount)],
    ['trend net = summary net', sum(d.trend, 'net') === s.net_revenue],
    ['trend units = summary units', sum(d.trend, 'units') === s.units],
    ['trend orders = summary orders', sum(d.trend, 'orders') === s.orders],
    ['aov = net / orders', Math.abs(s.aov * s.orders - s.net_revenue) < s.orders],
    ['funnel decreasing', f.viewed >= f.carted && f.carted >= f.checkout && f.checkout >= f.purchased],
    ['sessions = viewed', s.sessions === f.viewed],
    ['purchased ≤ orders', f.purchased <= s.orders],
    ['payments = placed + cancelled orders', pay === s.orders + s.cancelled_orders && pay === orders.length],
    ['rules in range', d.rules.every((r) => r.support > 0 && r.support <= 1 && r.confidence > 0 && r.confidence <= 1 && r.lift > 0)],
  ]
  for (const [label, pass] of ok) if (!pass) throw new Error(`${d.run_id}: check failed: ${label}`)
}

mkdirSync(OUT, { recursive: true })
const runs = []
for (const cfg of RUNS) {
  const { run, data } = aggregate(cfg)
  runs.push(run)
  writeFileSync(resolve(OUT, `${cfg.run_id}.json`), JSON.stringify(data, null, 1) + '\n')
  const s = data.summary[0]
  console.log(cfg.run_id, { net: s.net_revenue, orders: s.orders, units: s.units, sessions: s.sessions, aov: s.aov, funnel: data.funnel.map((r) => r.sessions).join('/') })
}
writeFileSync(resolve(OUT, 'runs.json'), JSON.stringify(runs, null, 1) + '\n')
