// Mô hình pipeline chạy hoàn toàn trong trình duyệt (không có Kafka/Spark/PostgreSQL thật).
// Mỗi lớp làm theo đúng quy tắc của demo-pipeline:
//   Generator  ~ generator/ecom_generator.py (phiên mua sắm + lớp nhiễu, key = session_id)
//   Kafka      ~ topic ecommerce-events.<run_id>, 3 partition, offset tăng dần mỗi partition
//   Spark      ~ spark-apps/streaming/sales_streaming.py (trigger 5 s, maxOffsetsPerTrigger,
//                watermark 10 phút + dropDuplicatesWithinWatermark, foreachBatch: HDFS rồi PostgreSQL)
//   PostgreSQL ~ postgres/init.sql + common/pg.py (ON CONFLICT DO NOTHING, sales_minute chỉ cộng dòng mới)
//   Dashboard  ~ dashboard/queries.py, chỉ đọc PostgreSQL, làm mới mỗi 10 s
// Thời gian là thời gian mô phỏng (ms). Mọi thứ xác định theo seed: cùng seed + cùng thao tác => cùng kết quả.
(function () {
'use strict';
const D = window.SIM_DATA, SC = D.scenario;

const PARTITIONS = 3, TRIGGER_MS = 5000, WATERMARK_MS = 10 * 60000, MAX_OFFSETS = 50000, REFRESH_MS = 10000;
const REPLAY_WINDOW_MS = 15 * 60000, REPLAY_MAX = 400000, REPLAY_SPREAD_MS = 60000, MIN = 60000, DAY = 86400000;
const SIM_START = Date.UTC(2026, 11, 1, 23, 30, 0);
const SHUFFLE_PARTITIONS = 4, MAX_LOG = 40, MAX_MSG = 40, LAT_BIN = 100, LAT_BINS = 3000;

const T_VIEW = 0, T_CART = 1, T_CHECKOUT = 2, T_ORDER = 3, T_PAYMENT = 4;
const TYPES = ['view', 'add_to_cart', 'checkout', 'order', 'payment'];
const S_OK = 0, S_STARTED = 1, S_PLACED = 2, S_CANCELLED = 3, S_SUCCESS = 4, S_FAILED = 5;
const STATUSES = ['ok', 'started', 'placed', 'cancelled', 'success', 'failed'];
const METHODS = Object.keys(SC.payment_methods);
const K_NORMAL = 0, K_DIRTY = 1, K_DUP = 2, K_LATE = 3, K_JUNK = 4;
const KINDS = ['normal', 'dirty', 'duplicate', 'late', 'malformed'];
const JUNK = ['truncated', 'not_json', 'missing_id', 'bad_type', 'bad_qty', 'unknown_product', 'bad_time'];
const JUNK_REASON = ['malformed_json', 'malformed_json', 'missing_required_field', 'invalid_event_type', 'invalid_quantity', 'unknown_product', 'invalid_timestamp'];
const NONE = 255;
const F_REPLAY = 1, TRACE_SHIFT = 1, TRACE_MASK = 6;  // flags: bit0 = bản phát lại, bit1-2 = khe theo dõi (1..3)
// Cờ theo phiên trong PostgreSQL (phục vụ phễu và đếm đơn khác nhau)
const P_VIEW = 1, P_CART = 2, P_CHK = 4, P_PLACED = 8, P_PAID = 16, P_ORDER = 32, P_CANCEL = 64;

// ---------------------------------------------------------------- PRNG có seed
const HEX = '0123456789abcdef';
function xmur3(str) {
  let h = 1779033703 ^ str.length;
  for (let i = 0; i < str.length; i++) { h = Math.imul(h ^ str.charCodeAt(i), 3432918353); h = h << 13 | h >>> 19; }
  return () => { h = Math.imul(h ^ h >>> 16, 2246822507); h = Math.imul(h ^ h >>> 13, 3266489909); return (h ^= h >>> 16) >>> 0; };
}
function makeRng(str) {
  const s = xmur3(str);
  let a = s(), b = s(), c = s(), d = s();
  const f = () => {
    a >>>= 0; b >>>= 0; c >>>= 0; d >>>= 0;
    let t = (a + b) | 0; a = b ^ b >>> 9; b = c + (c << 3) | 0; c = (c << 21 | c >>> 11); d = d + 1 | 0; t = t + d | 0; c = c + t | 0;
    return (t >>> 0) / 4294967296;
  };
  return {
    random: f,
    int: (lo, hi) => lo + Math.floor(f() * (hi - lo + 1)),
    uniform: (lo, hi) => lo + (hi - lo) * f(),
    expo: mean => -Math.log(1 - f()) * mean,
    hex: n => { let o = ''; for (let i = 0; i < n; i++) o += HEX[(f() * 16) | 0]; return o; },
    weighted: cum => { const r = f() * cum[cum.length - 1]; let lo = 0, hi = cum.length - 1; while (lo < hi) { const m = (lo + hi) >> 1; if (cum[m] > r) hi = m; else lo = m + 1; } return lo; },
  };
}
// Mã phiên / mã đơn xác định theo (seed, số thứ tự phiên): tính lại được từ khóa sự kiện mà không phải lưu chuỗi
function hash32(a, b) {
  let h = Math.imul(a ^ 0x9e3779b9, 0x85ebca6b) ^ Math.imul((b + 0x632be5ab) | 0, 0xc2b2ae35);
  h ^= h >>> 15; h = Math.imul(h, 0x2c1b3c6d); h ^= h >>> 12; h = Math.imul(h, 0x297a2d39); h ^= h >>> 15;
  return h >>> 0;
}
function hexId(seed, idx, salt) {
  const a = hash32(Math.imul(seed | 0, 31) + salt, idx), b = hash32(a, idx ^ salt);
  return a.toString(16).padStart(8, '0') + '-' + (b >>> 16).toString(16).padStart(4, '0');
}
const E = 7;
// Bản sao một sự kiện (cùng dạng object với phiên) cho sự kiện bị giữ lại / gửi trùng: phiên gốc được giải phóng sớm
function detach(s, k) { return { idx: s.idx, base: s.base + k, sid: s.sid, oid: s.oid, part: s.part, promo: s.promo, e: s.e.slice(k * E, k * E + E), n: 1, i: 0 }; }
function cumulative(ws) { const out = []; let s = 0; for (const w of ws) out.push(s += w); return out; }

// librdkafka (confluent_kafka) mặc định partitioner = consistent_random: CRC32(key) % số partition; key rỗng -> ngẫu nhiên.
const CRC = (() => { const t = new Uint32Array(256); for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; t[n] = c >>> 0; } return t; })();
function crc32(s) { let c = 0xFFFFFFFF; for (let i = 0; i < s.length; i++) c = CRC[(c ^ s.charCodeAt(i)) & 255] ^ (c >>> 8); return (c ^ 0xFFFFFFFF) >>> 0; }

function grow(arr, need) {
  if (need <= arr.length) return arr;
  let n = Math.max(arr.length, 1024); while (n < need) n *= 2;
  const a = new arr.constructor(n); a.set(arr); return a;
}

class TimeHeap {  // hàng đợi ưu tiên theo (thời điểm, thứ tự chèn); khóa nằm trong Float64Array cho nhanh
  constructor() { this.k = new Float64Array(1024); this.q = new Float64Array(1024); this.v = []; this.n = 0; }
  get size() { return this.n; }
  shift(dt) { for (let i = 0; i < this.n; i++) this.k[i] += dt; }
  get items() { return this.v.slice(0, this.n); }
  peekKey() { return this.n ? this.k[0] : Infinity; }
  peek() { return this.v[0]; }
  push(x, key, seq) {
    if (this.n === this.k.length) { const k = new Float64Array(this.n * 2), q = new Float64Array(this.n * 2); k.set(this.k); q.set(this.q); this.k = k; this.q = q; }
    const K = this.k, Q = this.q, V = this.v;
    let i = this.n++;
    while (i > 0) { const p = (i - 1) >> 1; if (K[p] < key || (K[p] === key && Q[p] < seq)) break; K[i] = K[p]; Q[i] = Q[p]; V[i] = V[p]; i = p; }
    K[i] = key; Q[i] = seq; V[i] = x;
  }
  pop() {
    const K = this.k, Q = this.q, V = this.v, top = V[0], n = --this.n;
    if (n > 0) {
      const key = K[n], seq = Q[n], x = V[n];
      let i = 0;
      for (;;) {
        let m = 2 * i + 1; if (m >= n) break;
        const r = m + 1; if (r < n && (K[r] < K[m] || (K[r] === K[m] && Q[r] < Q[m]))) m = r;
        if (key < K[m] || (key === K[m] && seq < Q[m])) break;
        K[i] = K[m]; Q[i] = Q[m]; V[i] = V[m]; i = m;
      }
      K[i] = key; Q[i] = seq; V[i] = x;
    }
    V[n] = undefined;
    return top;
  }
}

// ---------------------------------------------------------------- Kafka: log của một partition (struct of arrays, theo khối)
const CH_SHIFT = 13, CH = 1 << CH_SHIFT, CH_MASK = CH - 1;
function newChunk() {
  return { key: new Float64Array(CH), time: new Float64Array(CH), sent: new Float64Array(CH), disc: new Float64Array(CH),
    type: new Uint8Array(CH), prod: new Uint8Array(CH), qty: new Uint8Array(CH), st: new Uint8Array(CH), meth: new Uint8Array(CH),
    kind: new Uint8Array(CH), junk: new Uint8Array(CH), flags: new Uint8Array(CH) };
}
class PartitionLog {
  constructor() { this.chunks = []; this.firstChunk = 0; this.end = 0; }
  get start() { return this.firstChunk << CH_SHIFT; }  // offset nhỏ nhất còn giữ trong bộ nhớ trình duyệt
  chunk(o) { return this.chunks[(o >> CH_SHIFT) - this.firstChunk]; }
  append(r) {
    const o = this.end, ci = (o >> CH_SHIFT) - this.firstChunk;
    if (ci === this.chunks.length) this.chunks.push(newChunk());
    const c = this.chunks[ci], j = o & CH_MASK;
    c.key[j] = r.key; c.time[j] = r.time; c.sent[j] = r.sent; c.disc[j] = r.disc; c.type[j] = r.type; c.prod[j] = r.prod;
    c.qty[j] = r.qty; c.st[j] = r.st; c.meth[j] = r.meth; c.kind[j] = r.kind; c.junk[j] = r.junk; c.flags[j] = r.flags;
    this.end = o + 1;
    return o;
  }
  firstSentAtLeast(t) {  // sent_at tăng dần trong một partition -> tìm nhị phân
    let lo = this.start, hi = this.end;
    while (lo < hi) { const m = Math.floor((lo + hi) / 2); if (this.chunk(m).sent[m & CH_MASK] >= t) hi = m; else lo = m + 1; }
    return lo;
  }
  trim(keepFrom) { while (this.chunks.length > 1 && ((this.firstChunk + 1) << CH_SHIFT) <= keepFrom) { this.chunks.shift(); this.firstChunk++; } }
}

// ---------------------------------------------------------------- Bộ sinh sự kiện
class Generator {
  constructor(sim) {
    this.sim = sim;
    const seed = sim.seed;
    this.rng = makeRng('sessions-' + seed);
    this.noise = makeRng('noise-' + seed);
    this.part = makeRng('partitioner-' + seed);
    this.prodCum = cumulative(sim.catalog.map(p => p.pop));
    this.methCum = cumulative(METHODS.map(m => SC.payment_methods[m]));
    this.heap = new TimeHeap(); this.q = 0;
    this.held = new TimeHeap();
    this.dups = [];
    this.n = 0;
    this.nSessions = 0;
    this.nextStart = SIM_START;
    this.paused = false; this.pausedAt = 0;
    this.promo = false; this.setNoisy(false);
    this.promoIntervals = [];  // giống runs.scenario: dashboard dùng để tô vùng khuyến mãi
    this.counts = { normal: 0, dirty: 0, duplicate: 0, late: 0, malformed: 0, replay: 0 };
    this.produced = 0;
    this.recent = []; this.recentPos = 0;  // vài bản ghi vừa gửi, để hiển thị
    this.replay = null;
    this.avgEvents = this.estimateEventsPerSession();
    this.scratch = { key: 0, time: 0, sent: 0, disc: 0, type: 0, prod: NONE, qty: 0, st: 0, meth: NONE, kind: 0, junk: 0, flags: 0 };
  }
  estimateEventsPerSession() {
    const saved = this.rng; this.rng = makeRng('estimate');
    let n = 0; const N = 4000;
    for (let i = 0; i < N; i++) n += this.session(0, false, true).n;
    this.rng = saved;
    return n / N;
  }
  setNoisy(on) {  // "Tăng lỗi dữ liệu": nhân mọi tỷ lệ nhiễu lên 5 lần
    const m = on ? 5 : 1, nz = SC.noise;
    this.noisy = on;
    this.nz = { late: nz.p_late * m, dirty: nz.p_dirty_format * m, dup: nz.p_duplicate * m, malformed: nz.p_malformed * m };
  }
  sessionMeanGap() {  // ms giữa hai lần bắt đầu phiên (Poisson)
    const perSec = this.sim.rate / this.avgEvents * (this.promo ? SC.phases.promo.traffic_mult : 1);
    return 1000 / perSec;
  }
  quantity(p) {
    if (p.price < SC.cheap_price_threshold) { let q = 1; while (q < SC.max_quantity_cheap && this.rng.random() < 0.45) q++; return q; }
    return this.rng.random() < 0.05 ? 2 : 1;
  }
  // Một phiên: xem -> thêm giỏ (kèm cặp mua cùng) -> bắt đầu thanh toán -> đặt đơn -> thanh toán
  session(start, promo, dry) {
    const rng = this.rng, fn = SC.funnel, cat = this.sim.catalog, ph = promo ? SC.phases.promo : SC.phases.normal;
    const conv = ph.conversion_mult;
    // Sự kiện thứ j nằm ở e[j*E .. j*E+6] = [event_time, type, status, product, quantity, discount, payment_method]
    const s = { idx: dry ? 0 : this.nSessions++, base: 0, sid: null, oid: null, part: 0, promo, e: [], n: 0, i: 0 };
    s.sid = this.sim.sidOf(s.idx * 64);
    let t = start;
    const cart = new Map();
    const add = (ty, st, p = NONE, q = 0, d = 0, m = NONE) => { s.e.push(Math.round(t), ty, st, p, q, d, m); s.n++; };
    const gap = () => rng.expo(fn.mean_gap_seconds * 1000);
    const nViews = rng.int(fn.views_per_session[0], fn.views_per_session[1]);
    for (let v = 0; v < nViews; v++) {
      const pi = rng.weighted(this.prodCum);
      add(T_VIEW, S_OK, pi); t += gap();
      if (cart.has(pi) || rng.random() >= Math.min(0.95, fn.p_add_to_cart * conv)) continue;
      const q = this.quantity(cat[pi]); cart.set(pi, q);
      add(T_CART, S_OK, pi, q); t += gap();
      const partner = this.sim.pairs[pi];
      if (partner !== undefined && !cart.has(partner) && rng.random() < SC.co_purchase_strength) {
        add(T_VIEW, S_OK, partner); t += gap();
        const q2 = this.quantity(cat[partner]); cart.set(partner, q2);
        add(T_CART, S_OK, partner, q2); t += gap();
      }
    }
    if (!cart.size || rng.random() >= Math.min(0.95, fn.p_checkout * conv)) return s;
    add(T_CHECKOUT, S_STARTED); t += gap();
    if (rng.random() >= Math.min(0.95, fn.p_order * conv)) return s;
    s.oid = 'O-' + hexId(this.sim.seed, s.idx, 2);
    const status = rng.random() < fn.p_cancel ? S_CANCELLED : S_PLACED;
    let rate = ph.discount_rate;
    if (rate === 0 && rng.random() < SC.voucher.p_voucher) rate = SC.voucher.rate;
    for (const [pi, q] of cart) {
      add(T_ORDER, status, pi, q, Math.round(q * cat[pi].price * rate));
      t += 1;
    }
    if (status === S_PLACED) {
      t += gap();
      add(T_PAYMENT, rng.random() < fn.p_payment_success ? S_SUCCESS : S_FAILED, NONE, 0, 0, rng.weighted(this.methCum));
    }
    return s;
  }
  setPromo(on, now) {
    if (on === this.promo) return;
    this.promo = on;
    if (on) this.promoIntervals.push([now, null]); else this.promoIntervals[this.promoIntervals.length - 1][1] = now;
  }
  setPaused(on, now) {
    if (on === this.paused) return;
    if (on) { this.paused = true; this.pausedAt = now; return; }
    // Tiếp tục: dời mọi thứ đang chờ một khoảng bằng thời gian tạm dừng (bộ sinh "đứng hình" lúc dừng).
    const dt = now - this.pausedAt;
    this.paused = false;
    this.nextStart += dt;
    for (const s of this.heap.items) for (let j = s.i; j < s.n; j++) s.e[j * E] += dt;
    this.heap.shift(dt); this.held.shift(dt);
  }
  advance(T) {
    for (;;) {
      const tR = this.replay ? this.replay.nextAt : Infinity;
      if (this.paused) {
        if (tR > T) return;
        this.replayNext(tR); continue;
      }
      const tS = this.nextStart, tE = this.heap.peekKey(), tH = this.held.peekKey();
      const t = Math.min(tS, tE, tH, tR);
      if (t > T) return;
      if (t === tH) { const h = this.held.pop(); this.emit(h.ev, 0, K_LATE, 0, t, h.delayMin); }
      else if (t === tE) {
        const s = this.heap.pop(), k = s.i++;
        this.onEvent(s, k, t);
        if (s.i < s.n) this.heap.push(s, s.e[s.i * E], this.q++);
      } else if (t === tS) {
        const s = this.session(tS, this.promo, false);
        s.part = crc32(s.sid) % PARTITIONS;
        this.heap.push(s, s.e[0], this.q++);
        this.nextStart = tS + this.rng.expo(this.sessionMeanGap());
      } else this.replayNext(t);
    }
  }
  // Lớp nhiễu, theo Noise.apply() của bộ sinh thật
  onEvent(s, k, t) {
    const nz = this.nz, r = this.noise;
    if (r.random() < nz.late) {
      const delayMin = r.uniform(SC.noise.late_minutes[0], SC.noise.late_minutes[1]);
      this.held.push({ ev: detach(s, k), delayMin }, t + delayMin * MIN, this.q++);
      return;
    }
    this.emit(s, k, r.random() < nz.dirty ? K_DIRTY : K_NORMAL, 0, t);
    this.n++;
    if (r.random() < nz.dup) this.dups.push({ due: this.n + r.int(1, 50), ev: detach(s, k) });
    if (this.dups.length) {
      let keep = null;
      for (const d of this.dups) { if (d.due <= this.n) this.emit(d.ev, 0, K_DUP, 0, t); else (keep || (keep = [])).push(d); }
      this.dups = keep || [];
    }
    if (r.random() < nz.malformed) this.emit(s, k, K_JUNK, r.int(0, JUNK.length - 1), t);
  }
  emit(s, k, kind, junk, sent, delayMin) {
    const r = this.scratch, e = s.e, j = k * E, time = e[j];
    r.key = s.idx * 64 + s.base + k; r.time = time; r.sent = sent; r.type = e[j + 1]; r.st = e[j + 2]; r.prod = e[j + 3]; r.qty = e[j + 4];
    r.disc = e[j + 5]; r.meth = e[j + 6]; r.kind = kind; r.junk = junk; r.flags = 0;
    // truncated / not_json là chuỗi thô, gửi với key rỗng -> partition ngẫu nhiên
    const p = kind === K_JUNK && junk <= 1 ? this.part.int(0, PARTITIONS - 1) : s.part;
    const log = this.sim.kafka[p];
    const o = log.append(r);
    this.produced++; this.counts[KINDS[kind]]++;
    const slot = this.sim.tracer.onEmit(s, k, kind, junk, p, o, sent, time, delayMin);
    if (slot) log.chunk(o).flags[o & CH_MASK] |= slot << TRACE_SHIFT;
    this.remember(r.key, p, o, r.type, kind, junk, false, sent);
  }
  remember(key, p, o, type, kind, junk, replay, sent) {  // vòng 8 bản ghi gần nhất (tái dùng object)
    const e = this.recent[this.recentPos] || (this.recent[this.recentPos] = {});
    e.key = key; e.p = p; e.o = o; e.type = type; e.kind = kind; e.junk = junk; e.replay = replay; e.sent = sent;
    this.recentPos = (this.recentPos + 1) % 8;
  }
  latest(n) { const out = []; for (let i = 1; i <= Math.min(n, this.recent.length); i++) out.push(this.recent[(this.recentPos - i + 8) % 8]); return out; }
  // ---- Phát lại: gửi lại y hệt các bản ghi đã gửi trong 15 phút gần nhất (giống `make replay`)
  startReplay(now) {
    if (this.replay) return false;
    const logs = this.sim.kafka, end = logs.map(l => l.end);
    let from = now - REPLAY_WINDOW_MS, cur = logs.map(l => l.firstSentAtLeast(from));
    let total = end.reduce((a, e, p) => a + e - cur[p], 0);
    if (total > REPLAY_MAX) {  // giới hạn bộ nhớ: thu hẹp cửa sổ cho tới khi còn tối đa REPLAY_MAX bản ghi
      let lo = from, hi = now;
      while (hi - lo > 1000) { const mid = (lo + hi) / 2, n = end.reduce((a, e, p) => a + e - logs[p].firstSentAtLeast(mid), 0); if (n > REPLAY_MAX) lo = mid; else hi = mid; }
      from = hi; cur = logs.map(l => l.firstSentAtLeast(from)); total = end.reduce((a, e, p) => a + e - cur[p], 0);
    }
    if (!total) return false;
    this.replay = { cur, end, total, sent: 0, startAt: now, nextAt: now, from };
    return true;
  }
  replayNext(t) {
    const rp = this.replay, logs = this.sim.kafka;
    let best = -1, bestSent = Infinity;
    for (let p = 0; p < PARTITIONS; p++) {
      if (rp.cur[p] >= rp.end[p]) continue;
      const o = rp.cur[p], s = logs[p].chunk(o).sent[o & CH_MASK];
      if (s < bestSent) { bestSent = s; best = p; }
    }
    const p = best, o = rp.cur[p]++, c = logs[p].chunk(o), j = o & CH_MASK, r = this.scratch;
    r.key = c.key[j]; r.time = c.time[j]; r.sent = t; r.disc = c.disc[j]; r.type = c.type[j]; r.prod = c.prod[j]; r.qty = c.qty[j];
    r.st = c.st[j]; r.meth = c.meth[j]; r.kind = c.kind[j]; r.junk = c.junk[j]; r.flags = (c.flags[j] & ~TRACE_MASK) | F_REPLAY;
    const no = logs[p].append(r);
    this.produced++; this.counts.replay++;
    this.sim.replayStats.sent++;
    this.remember(r.key, p, no, r.type, r.kind, r.junk, true, t);
    rp.sent++;
    if (rp.sent >= rp.total) { this.replay = null; this.sim.replayStats.doneAt = t; this.sim.msg('Bộ sinh đã gửi lại xong ' + rp.total + ' bản ghi.'); }
    else rp.nextAt = rp.startAt + REPLAY_SPREAD_MS * rp.sent / rp.total;
  }
}

// ---------------------------------------------------------------- PostgreSQL (tầng phục vụ)
class Postgres {
  constructor(sim) {
    this.sim = sim;
    const nP = sim.catalog.length;
    this.pkLo = new Uint32Array(0); this.pkHi = new Uint32Array(0);   // khóa chính (run_id, event_id) đã có
    this.sflags = new Uint8Array(0);                                  // cờ theo phiên
    this.bLo = new Uint32Array(0); this.bHi = new Uint32Array(0);     // giỏ hàng: sản phẩm của đơn placed (cho FP-Growth)
    this.orderSessions = new Uint32Array(0); this.nOrderSessions = 0;
    this.rows = { order_lines: 0, payments: 0, session_events: 0, sales_minute: 0, pipeline_batches: 0, invalid_counts: 0 };
    this.prod = { units: new Float64Array(nP), gross: new Float64Array(nP), disc: new Float64Array(nP), net: new Float64Array(nP), lines: new Float64Array(nP) };
    this.tot = { gross: 0, disc: 0, net: 0, units: 0, placedLines: 0, orders: 0, cancelledLines: 0, cancelledOrders: 0, sessions: 0 };
    this.funnel = [0, 0, 0, 0];
    this.pay = METHODS.map(() => [0, 0]);  // [success, failed]
    this.minutes = [];                      // sales_minute: minutes[m] = Float64Array(nP*5) [units, gross, disc, net, line_count]
    this.minuteUpdated = [];                // updated_at theo ô
    this.minuteNet = new Float64Array(0); this.minuteUnits = new Float64Array(0); this.maxMinute = -1;
    this.batches = new Map();               // pipeline_batches: batch_id -> dòng
    this.batchList = [];                    // vài dòng gần nhất để hiển thị
    this.invalid = {};                      // invalid_counts: batch_id -> {reason: n}
    this.invalidByReason = {};
    this.lat = new Float64Array(LAT_BINS + 1); this.latN = 0; this.latMax = 0; this.batchLat = [];
    this.conflicts = 0; this.replayConflicts = 0; this.replayInserted = 0; this.replayNet = 0; this.replayRecovered = 0;
    this.version = 0; this.lastCommitAt = null;
    this.history = [];                      // tổng theo từng phiên bản đã commit (để đối chiếu dashboard)
    this.preview = [];                      // các ô sales_minute vừa được cập nhật
    this.notices = [];
  }
  ensure(nSess) {
    if (nSess <= this.sflags.length) return;
    this.pkLo = grow(this.pkLo, nSess); this.pkHi = grow(this.pkHi, nSess); this.sflags = grow(this.sflags, nSess);
    this.bLo = grow(this.bLo, nSess); this.bHi = grow(this.bHi, nSess);
  }
  notice(text) { this.notices.unshift({ t: this.sim.now, text }); if (this.notices.length > 6) this.notices.pop(); }
  setFlags(sess, add) {
    const old = this.sflags[sess], nw = old | add;
    if (nw === old) return;
    this.sflags[sess] = nw;
    const a = funnelLevels(old), b = funnelLevels(nw);
    for (let i = 0; i < 4; i++) this.funnel[i] += b[i] - a[i];
    if (!(old & 7) && (nw & 7)) this.tot.sessions++;
  }
  // foreachBatch, bước 2: một transaction. Trả về số dòng chèn mới / bị ON CONFLICT bỏ qua.
  merge(b, t) {
    const sim = this.sim, cat = sim.catalog, buf = sim.spark.buf, nP = cat.length;
    const st = { order_lines: 0, payments: 0, session_events: 0, conflicts: 0, cells: 0 };
    const touched = new Map();
    let minT = Infinity, maxT = -Infinity, latSum = 0, latMax = 0;
    this.ensure(sim.gen.nSessions);
    for (let i = 0; i < b.nClean; i++) {
      const key = buf.key[i], sess = Math.floor(key / 64), bit = key % 64, time = buf.time[i];
      if (time < minT) minT = time; if (time > maxT) maxT = time;
      const lo = bit < 32, mask = 1 << (bit & 31);
      const has = lo ? (this.pkLo[sess] & mask) : (this.pkHi[sess] & mask);
      const replay = (buf.flags[i] & F_REPLAY) !== 0;
      if (has) {  // ON CONFLICT (run_id, event_id) DO NOTHING
        st.conflicts++; if (replay) this.replayConflicts++;
        sim.tracer.onCommitRow(buf.flags[i], b, 'conflict', null);
        continue;
      }
      if (lo) this.pkLo[sess] |= mask; else this.pkHi[sess] |= mask;
      if (replay) { if (b.dedup) this.replayInserted++; else this.replayRecovered++; }
      const lat = t - buf.sent[i];
      latSum += lat; if (lat > latMax) latMax = lat;
      this.lat[Math.min(LAT_BINS, Math.max(0, Math.floor(lat / LAT_BIN)))]++; this.latN++; if (lat > this.latMax) this.latMax = lat;
      const type = buf.type[i];
      let cell = null;
      if (type === T_ORDER) {
        st.order_lines++; this.rows.order_lines++;
        const p = buf.prod[i], q = buf.qty[i], gross = q * cat[p].price, disc = buf.disc[i], net = gross - disc;
        if (buf.st[i] === S_PLACED) {
          if (replay && b.dedup) this.replayNet += net;
          this.prod.units[p] += q; this.prod.gross[p] += gross; this.prod.disc[p] += disc; this.prod.net[p] += net; this.prod.lines[p]++;
          this.tot.units += q; this.tot.gross += gross; this.tot.disc += disc; this.tot.net += net; this.tot.placedLines++;
          // sales_minute: cộng dồn CHỈ từ dòng vừa chèn mới (RETURNING)
          const m = Math.floor((time - SIM_START) / MIN);
          let row = this.minutes[m];
          if (!row) { row = this.minutes[m] = new Float64Array(nP * 5); this.minuteUpdated[m] = new Float64Array(nP); }
          if (!row[p * 5 + 4]) { this.rows.sales_minute++; st.cells++; }
          row[p * 5] += q; row[p * 5 + 1] += gross; row[p * 5 + 2] += disc; row[p * 5 + 3] += net; row[p * 5 + 4] += 1;
          this.minuteUpdated[m][p] = t;
          touched.set(m * 64 + p, [m, p]);
          this.minuteNet = grow(this.minuteNet, m + 1); this.minuteUnits = grow(this.minuteUnits, m + 1);
          this.minuteNet[m] += net; this.minuteUnits[m] += q; if (m > this.maxMinute) this.maxMinute = m;
          const f = this.sflags[sess];
          if (!(f & P_ORDER)) {
            this.tot.orders++;
            this.orderSessions = grow(this.orderSessions, this.nOrderSessions + 1); this.orderSessions[this.nOrderSessions++] = sess;
          }
          if (p < 32) this.bLo[sess] |= 1 << p; else this.bHi[sess] |= 1 << (p - 32);
          this.setFlags(sess, P_ORDER | P_PLACED);
          cell = [m, p];
        } else {
          this.tot.cancelledLines++;
          if (!(this.sflags[sess] & P_CANCEL)) { this.tot.cancelledOrders++; this.setFlags(sess, P_CANCEL); }
        }
      } else if (type === T_PAYMENT) {
        st.payments++; this.rows.payments++;
        const ok = buf.st[i] === S_SUCCESS;
        this.pay[buf.meth[i]][ok ? 0 : 1]++;
        if (ok) this.setFlags(sess, P_PAID);
      } else {
        st.session_events++; this.rows.session_events++;
        this.setFlags(sess, type === T_VIEW ? P_VIEW : type === T_CART ? P_CART : P_CHK);
      }
      sim.tracer.onCommitRow(buf.flags[i], b, 'inserted', cell);
    }
    this.conflicts += st.conflicts;
    const row = { batch_id: b.id, n_rows: b.nClean, n_order_lines: st.order_lines, n_payments: st.payments, n_session_evts: st.session_events,
      n_conflicts: st.conflicts, min_event_time: b.nClean ? minT : null, max_event_time: b.nClean ? maxT : null, started_at: b.start, committed_at: t };
    const ins = st.order_lines + st.payments + st.session_events;
    st.latAvg = ins ? latSum / ins : null; st.latMax = ins ? latMax : null;
    this.batchLat.push({ t, avg: st.latAvg, max: st.latMax }); if (this.batchLat.length > 40) this.batchLat.shift();
    this.batches.set(b.id, row); this.rows.pipeline_batches++;
    this.batchList.unshift(row); if (this.batchList.length > 6) this.batchList.pop();
    this.saveInvalid(b.id, b.reasons);
    if (touched.size) {
      this.preview = [...touched.values()].sort((x, y) => y[0] - x[0] || x[1] - y[1]).slice(0, 6)
        .map(([m, p]) => this.cellRow(m, p));
    }
    if (st.conflicts) this.notice(`batch ${b.id}: ON CONFLICT DO NOTHING bỏ qua ${st.conflicts} dòng đã có (event_id trùng); sales_minute không cộng thêm.`);
    this.version++; this.lastCommitAt = t;
    this.history.push({ version: this.version, t, totals: this.totals() });
    if (this.history.length > 80) this.history.shift();
    return st;
  }
  saveInvalid(batchId, reasons) {  // ON CONFLICT (run_id, batch_id, reason) DO UPDATE SET n = EXCLUDED.n
    const prev = this.invalid[batchId] || {};
    for (const [r, n] of Object.entries(reasons)) {
      if (!(r in prev)) this.rows.invalid_counts++;
      this.invalidByReason[r] = (this.invalidByReason[r] || 0) - (prev[r] || 0) + n;
    }
    this.invalid[batchId] = { ...prev, ...reasons };
  }
  cellRow(m, p) {
    const row = this.minutes[m], c = this.sim.catalog[p];
    return { window_start: SIM_START + m * MIN, product_id: c.id, category: c.cat, units: row[p * 5], gross: row[p * 5 + 1], discount: row[p * 5 + 2], net: row[p * 5 + 3], line_count: row[p * 5 + 4], updated_at: this.minuteUpdated[m][p] };
  }
  totals() {
    const t = this.tot;
    return { net: t.net, gross: t.gross, disc: t.disc, units: t.units, orders: t.orders, sessions: t.sessions, placedLines: t.placedLines,
      cancelledOrders: t.cancelledOrders, order_lines: this.rows.order_lines, payments: this.rows.payments, session_events: this.rows.session_events,
      funnel: this.funnel.slice(), pay: this.pay.map(x => x.slice()) };
  }
  latencyQuantile(qt) {
    if (!this.latN) return null;
    const target = qt * this.latN; let c = 0;
    for (let i = 0; i <= LAT_BINS; i++) { c += this.lat[i]; if (c >= target) return (i + 0.5) * LAT_BIN; }
    return this.latMax;
  }
  // Truy vấn của dashboard: chỉ đọc các bảng ở trên
  snapshot(t) {
    const tot = this.totals();
    const n = this.maxMinute + 1;
    return {
      t, version: this.version, totals: tot,
      aov: tot.orders ? tot.net / tot.orders : null,
      products: { units: this.prod.units.slice(), net: this.prod.net.slice(), gross: this.prod.gross.slice(), lines: this.prod.lines.slice() },
      minuteNet: this.minuteNet.slice(0, Math.max(0, n)), minuteUnits: this.minuteUnits.slice(0, Math.max(0, n)),
      promo: this.sim.gen.promoIntervals.map(x => x.slice()),
      latency: { p50: this.latencyQuantile(0.5), p95: this.latencyQuantile(0.95), max: this.latMax, n: this.latN, batches: this.batchLat.slice() },
    };
  }
  // FP-Growth chạy theo yêu cầu trên giỏ = đơn placed có >= 2 sản phẩm (chỉ luật một vế => một vế)
  mineRules(minSupport = 0.005, minConfidence = 0.05) {
    const nP = this.sim.catalog.length, item = new Float64Array(nP), pair = new Float64Array(nP * nP);
    let n = 0; const items = [];
    for (let i = 0; i < this.nOrderSessions; i++) {
      const s = this.orderSessions[i], lo = this.bLo[s], hi = this.bHi[s];
      items.length = 0;
      for (let p = 0; p < 32; p++) if (lo & (1 << p)) items.push(p);
      for (let p = 32; p < nP; p++) if (hi & (1 << (p - 32))) items.push(p);
      if (items.length < 2) continue;
      n++;
      for (const a of items) { item[a]++; for (const b of items) if (a !== b) pair[a * nP + b]++; }
    }
    const rules = [];
    for (let a = 0; a < nP; a++) for (let b = 0; b < nP; b++) {
      const c = pair[a * nP + b]; if (!c) continue;
      const support = c / n, confidence = c / item[a], lift = confidence / (item[b] / n);
      if (support >= minSupport && confidence >= minConfidence) rules.push({ a, b, support, confidence, lift, count: c });
    }
    rules.sort((x, y) => y.lift - x.lift || y.confidence - x.confidence || y.support - x.support);
    return { n, rules, minSupport, minConfidence };
  }
}
function funnelLevels(f) {  // phễu nghiêm ngặt theo phiên: xem -> giỏ -> bắt đầu thanh toán -> đơn placed + thanh toán success
  const v = (f & P_VIEW) !== 0, c = v && (f & P_CART) !== 0, k = c && (f & P_CHK) !== 0, p = k && (f & P_PLACED) !== 0 && (f & P_PAID) !== 0;
  return [+v, +c, +k, +p];
}

// ---------------------------------------------------------------- Spark Structured Streaming (truy vấn clean + invalid)
const BUF = 65536;
class Spark {
  constructor(sim) {
    this.sim = sim;
    this.state = 'running';             // running | stopping | stopped | crashed
    this.committed = [0, 0, 0];         // offset tiếp theo cần đọc, theo commits/<batch> trong checkpoint
    this.nextBatchId = 0;
    this.nextTrigger = SIM_START;
    this.batch = null;
    this.rerun = null;
    this.crashNext = false;
    this.dedup = true;
    this.watermark = -Infinity; this.maxEventTime = -Infinity;
    this.seenLo = new Uint32Array(0); this.seenHi = new Uint32Array(0);   // state của dropDuplicatesWithinWatermark
    this.stateMin = new Float64Array(0); this.stateRows = 0; this.stateEvictMin = 0;
    this.log = [];
    this.totals = { batches: 0, input: 0, malformed: 0, invalid: 0, dup: 0, late: 0, clean: 0 };
    this.ckpt = { offsets: 0, commits: 0 };
    this.durations = [];
    this.rng = makeRng('spark-' + sim.seed);
    this.buf = { key: new Float64Array(BUF), time: new Float64Array(BUF), sent: new Float64Array(BUF), disc: new Float64Array(BUF),
      type: new Uint8Array(BUF), prod: new Uint8Array(BUF), qty: new Uint8Array(BUF), st: new Uint8Array(BUF), meth: new Uint8Array(BUF), flags: new Uint8Array(BUF) };
  }
  nextEventTime() {
    if (this.batch) return this.batch.phase === 0 ? this.batch.hdfsAt : this.batch.commitAt;
    return this.state === 'running' ? this.nextTrigger : Infinity;
  }
  handle(t) {
    const b = this.batch;
    if (!b) return this.trigger(t);
    if (b.phase === 0) { b.phase = 1; if (!b.skip) this.sim.hdfs.write(b, t); return; }
    this.finish(t);
  }
  lag() { return this.sim.kafka.reduce((a, l, p) => a + l.end - this.committed[p], 0); }
  ensure(n) { if (n > this.seenLo.length) { this.seenLo = grow(this.seenLo, n); this.seenHi = grow(this.seenHi, n); } }
  trigger(t) {
    const sim = this.sim, logs = sim.kafka;
    let ranges;
    if (this.rerun) ranges = this.rerun.ranges;  // offsets/<N> đã ghi nhưng chưa có commits/<N>: chạy lại đúng khoảng cũ
    else {
      // Driver hỏi Kafka offset mới nhất của từng partition, giới hạn tổng bằng maxOffsetsPerTrigger (chia theo tỷ lệ)
      const avail = logs.map((l, p) => l.end - this.committed[p]);
      const total = avail.reduce((a, x) => a + x, 0);
      if (!total) { this.nextTrigger = nextBoundary(t); return; }
      ranges = avail.map((a, p) => {
        let take = a;
        if (total > MAX_OFFSETS) { const pr = MAX_OFFSETS * a / total; take = Math.min(a, pr < 1 ? Math.ceil(pr) : Math.floor(pr)); }
        return [this.committed[p], this.committed[p] + take];
      });
      this.ckpt.offsets++;  // offsets/<N>: ghi kế hoạch trước (write-ahead log)
    }
    const id = this.rerun ? this.rerun.id : this.nextBatchId++;
    const wm = this.watermark;
    const c = { input: 0, malformed: 0, invalid: 0, dup: 0, late: 0, clean: 0 };
    const rp = { dup: 0, late: 0, invalid: 0, clean: 0 };
    const reasons = {}, added = [];
    let batchMax = -Infinity, n = 0;
    const buf = this.buf;
    this.ensure(sim.gen.nSessions);
    for (let p = 0; p < PARTITIONS; p++) {
      const log = logs[p];
      for (let o = ranges[p][0]; o < ranges[p][1]; o++) {
        const ch = log.chunk(o), j = o & CH_MASK, flags = ch.flags[j], replay = flags & F_REPLAY, slot = (flags & TRACE_MASK) >> TRACE_SHIFT;
        c.input++;
        if (ch.kind[j] === K_JUNK) {  // parse/validate thất bại -> truy vấn invalid -> quarantine
          const reason = JUNK_REASON[ch.junk[j]];
          if (reason === 'malformed_json') c.malformed++; else c.invalid++;
          if (replay) rp.invalid++;
          reasons[reason] = (reasons[reason] || 0) + 1;
          if (slot) sim.tracer.onSpark(slot, { batch: id, ranges, wm, outcome: 'quarantine', reason });
          continue;
        }
        const time = ch.time[j];
        if (time > batchMax) batchMax = time;
        const key = ch.key[j];
        if (this.dedup) {
          if (time < wm) { c.late++; if (replay) rp.late++; if (slot) sim.tracer.onSpark(slot, { batch: id, ranges, wm, outcome: 'late' }); continue; }
          const sess = Math.floor(key / 64), bit = key % 64, mask = 1 << (bit & 31);
          const seen = bit < 32 ? this.seenLo[sess] & mask : this.seenHi[sess] & mask;
          if (seen) { c.dup++; if (replay) rp.dup++; if (slot) sim.tracer.onSpark(slot, { batch: id, ranges, wm, outcome: 'dup' }); continue; }
          if (bit < 32) this.seenLo[sess] |= mask; else this.seenHi[sess] |= mask;
          added.push(key);
          this.addState(time, 1);
        }
        c.clean++; if (replay) rp.clean++;
        buf.key[n] = key; buf.time[n] = time; buf.sent[n] = ch.sent[j]; buf.disc[n] = ch.disc[j]; buf.type[n] = ch.type[j];
        buf.prod[n] = ch.prod[j]; buf.qty[n] = ch.qty[j]; buf.st[n] = ch.st[j]; buf.meth[n] = ch.meth[j]; buf.flags[n] = flags;
        n++;
        if (slot) sim.tracer.onSpark(slot, { batch: id, ranges, wm, outcome: 'clean', time });
      }
    }
    const skip = sim.pg.batches.has(id);  // foreachBatch: pg.batch_done() -> bỏ qua
    const dur = skip ? 500 + c.input * 0.02 : 1500 + c.input * 0.05 + this.rng.random() * 400;
    this.batch = { id, start: t, ranges, counts: c, replay: rp, reasons, added, wmBefore: wm, batchMax, nClean: n, skip, dedup: this.dedup,
      rerun: !!this.rerun, crash: this.crashNext && !this.rerun, hdfsAt: t + dur * 0.55, commitAt: t + dur, dur, phase: 0 };
    if (this.batch.crash) this.crashNext = false;
  }
  addState(time, d) {
    const m = Math.max(0, Math.floor((time - SIM_START) / MIN));
    this.stateMin = grow(this.stateMin, m + 1);
    this.stateMin[m] += d;
    if (m >= this.stateEvictMin) this.stateRows += d;
  }
  evictState() {  // state hết hạn khi watermark vượt event_time + 10 phút
    const lim = Math.floor((this.watermark - WATERMARK_MS - SIM_START) / MIN);
    while (this.stateEvictMin < lim) { this.stateRows -= this.stateMin[this.stateEvictMin] || 0; this.stateEvictMin++; }
  }
  finish(t) {
    const sim = this.sim, b = this.batch, pg = sim.pg;
    let st = null;
    if (b.skip) pg.notice(`batch ${b.id} chạy lại sau sự cố: đã có trong pipeline_batches nên bỏ qua (không ghi HDFS, không ghi PostgreSQL).`);
    else st = pg.merge(b, t);
    const entry = { id: b.id, start: b.start, end: t, ranges: b.ranges, ...b.counts, replay: b.replay, inserted: st ? st.order_lines + st.payments + st.session_events : 0,
      conflicts: st ? st.conflicts : 0, dur: b.dur, wm: b.wmBefore, status: b.skip ? 'skipped' : 'committed' };
    if (b.crash) {
      // Sập sau khi commit PostgreSQL nhưng trước khi ghi commits/<N>: state store và watermark quay về batch trước.
      for (const key of b.added) {
        const sess = Math.floor(key / 64), bit = key % 64, mask = 1 << (bit & 31);
        if (bit < 32) this.seenLo[sess] &= ~mask; else this.seenHi[sess] &= ~mask;
      }
      if (b.dedup) for (let i = 0; i < b.nClean; i++) this.addState(this.buf.time[i], -1);
      entry.status = 'crashed';
      this.pushLog(entry);
      this.rerun = { id: b.id, ranges: b.ranges };
      this.batch = null; this.state = 'crashed';
      sim.msg(`Spark sập sau khi commit batch ${b.id} vào PostgreSQL, trước khi ghi commits/${b.id}. Bấm “Chạy lại Spark”.`, 'bad');
      return;
    }
    this.ckpt.commits++;
    for (let p = 0; p < PARTITIONS; p++) this.committed[p] = b.ranges[p][1];
    this.watermark = Math.max(this.watermark, b.batchMax - WATERMARK_MS);
    if (b.batchMax > this.maxEventTime) this.maxEventTime = b.batchMax;
    this.evictState();
    const T = this.totals; T.batches++;
    for (const k of ['input', 'malformed', 'invalid', 'dup', 'late', 'clean']) T[k] += b.counts[k];
    const R = sim.replayStats; for (const k of ['dup', 'late', 'invalid', 'clean']) R[k] += b.replay[k];
    if (b.rerun) sim.msg(`Batch ${b.id} chạy lại từ offsets/${b.id}: pipeline_batches đã có → bỏ qua, tổng không đổi.`);
    this.rerun = null;
    this.pushLog(entry);
    this.durations.push(b.dur); if (this.durations.length > 20) this.durations.shift();
    this.batch = null;
    if (this.state === 'stopping') { this.state = 'stopped'; sim.msg('Spark đã dừng sau khi xong batch ' + b.id + '. Kafka vẫn nhận sự kiện.'); }
    else this.nextTrigger = Math.max(t, nextBoundary(b.start));
    sim.trimKafka();
    sim.tracer.onBatchDone(b, t);
  }
  pushLog(e) { this.log.unshift(e); if (this.log.length > MAX_LOG) this.log.pop(); }
  stop() { if (this.state === 'running') { this.state = this.batch ? 'stopping' : 'stopped'; if (this.state === 'stopped') this.sim.msg('Spark đã dừng. Kafka vẫn nhận sự kiện, lag tăng dần.'); } }
  start(t) {
    if (this.state === 'stopping') { this.state = 'running'; return; }
    if (this.state !== 'stopped' && this.state !== 'crashed') return;
    const wasCrashed = this.state === 'crashed';
    this.state = 'running';
    this.nextTrigger = t;  // query khởi động lại: trigger ngay, đọc tiếp từ offset trong checkpoint
    this.sim.msg(wasCrashed ? `Spark khởi động lại từ checkpoint: offsets/${this.rerun.id} có, commits/${this.rerun.id} chưa có → chạy lại batch ${this.rerun.id} với đúng khoảng offset cũ.`
      : `Spark khởi động lại từ checkpoint: đọc tiếp từ offset ${this.committed.map(x => fmtInt(x)).join(' / ')}, tối đa ${fmtInt(MAX_OFFSETS)} bản ghi mỗi batch.`);
  }
}
function nextBoundary(t) { return Math.floor(t / TRIGGER_MS) * TRIGGER_MS + TRIGGER_MS; }
function fmtInt(x) { return String(Math.round(x)).replace(/\B(?=(\d{3})+(?!\d))/g, '.'); }

// ---------------------------------------------------------------- HDFS (Parquet + quarantine + checkpoint)
class Hdfs {
  constructor(sim) { this.sim = sim; this.dates = {}; this.quarantine = { files: 0, rows: 0 }; this.cleanRows = 0; this.cleanFiles = 0; }
  write(b, t) {
    const buf = this.sim.spark.buf, per = new Map();
    for (let i = 0; i < b.nClean; i++) { const day = Math.floor(buf.time[i] / DAY); per.set(day, (per.get(day) || 0) + 1); }
    for (const [day, n] of per) {
      const d = isoDate(day * DAY);
      const files = Math.min(SHUFFLE_PARTITIONS, Math.max(1, Math.ceil(n / 20000)));
      const e = this.dates[d] || (this.dates[d] = { files: 0, rows: 0 });
      e.files += files; e.rows += n; this.cleanFiles += files; this.cleanRows += n;
    }
    const bad = b.counts.malformed + b.counts.invalid;
    if (bad) { this.quarantine.files++; this.quarantine.rows += bad; }
    b.hdfsWrittenAt = t;
  }
}
function isoDate(t) { return new Date(Math.floor(t / DAY) * DAY).toISOString().slice(0, 10); }

// ---------------------------------------------------------------- Dashboard: đọc PostgreSQL mỗi 10 giây
class Dashboard {
  constructor(sim) { this.sim = sim; this.nextRefresh = SIM_START + REFRESH_MS; this.snap = sim.pg.snapshot(SIM_START); this.count = 0; }
  refresh(t) { this.snap = this.sim.pg.snapshot(t); this.nextRefresh = t + REFRESH_MS; this.count++; this.sim.tracer.onDash(this.snap); }
}

// ---------------------------------------------------------------- Theo dõi một sự kiện
class Tracer {
  constructor(sim) { this.sim = sim; this.slots = { 1: null, 2: null, 3: null }; this.want = { 1: true, 2: true, 3: true }; this.preferDirty = true; this.version = 0; }
  request(slot) { this.want[slot] = true; this.slots[slot] = null; this.version++; }
  onEmit(s, k, kind, junk, p, o, sent, time, delayMin) {
    let slot = 0;
    if (this.want[1] && kind !== K_JUNK && kind !== K_DUP && s.e[k * E + 1] === T_ORDER && s.e[k * E + 2] === S_PLACED && (!this.preferDirty || kind === K_DIRTY)) slot = 1;
    else if (this.want[2] && kind === K_JUNK) slot = 2;
    // Đến muộn: khi đã chạy quá 11 phút, chọn sự kiện trễ hơn 11 phút để thấy watermark loại nó
    else if (this.want[3] && kind === K_LATE && (delayMin > 11 || this.sim.now - SIM_START < 11 * MIN)) slot = 3;
    if (!slot) return 0;
    this.want[slot] = false;
    const sim = this.sim;
    const ev = detach(s, k);
    this.slots[slot] = { slot, ev, kind, junk, p, o, sent, time, delayMin, key: ev.idx * 64 + ev.base, raw: rawJson(sim, ev, kind, junk, sent),
      lagAtSend: sim.spark.lag(), spark: null, commit: null, dash: null };
    this.version++;
    return slot;
  }
  onSpark(slot, info) {
    const tr = this.slots[slot]; if (!tr || tr.spark) return;
    tr.spark = { ...info, at: this.sim.now }; this.version++;
  }
  onCommitRow(flags, b, result, cell) {
    const slot = (flags & TRACE_MASK) >> TRACE_SHIFT; if (!slot) return;
    const tr = this.slots[slot]; if (!tr || tr.commit) return;
    tr.commit = { batch: b.id, result, at: this.sim.now, cell, hdfsAt: b.hdfsWrittenAt, smRow: cell ? this.sim.pg.cellRow(cell[0], cell[1]) : null };
    this.version++;
  }
  onBatchDone() { this.version++; }
  onDash(snap) {
    for (const tr of Object.values(this.slots)) if (tr && tr.commit && tr.commit.result === 'inserted' && !tr.dash && snap.t >= tr.commit.at) { tr.dash = { at: snap.t }; this.version++; }
  }
}

// event_id: uuid4 xác định theo (seed, khóa sự kiện); chỉ tạo khi cần hiển thị
function eventId(seed, key) { const r = makeRng('eid-' + seed + '-' + key); const h = r.hex(32); return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-${'89ab'[(r.random() * 4) | 0]}${h.slice(17, 20)}-${h.slice(20, 32)}`; }
function isoMs(t) { return new Date(t).toISOString(); }
function pyDumps(obj) {  // json.dumps(..., ensure_ascii=False): dấu phân cách ", " và ": "
  return '{' + Object.entries(obj).map(([k, v]) => JSON.stringify(k) + ': ' + (v === null || v === undefined ? 'null' : JSON.stringify(v))).join(', ') + '}';
}
function baseEvent(sim, ev) {  // ev: một sự kiện đã tách (detach)
  const e = ev.e, ty = e[1], p = e[3], cat = sim.catalog;
  return {
    event_id: eventId(sim.seed, ev.idx * 64 + ev.base), run_id: sim.runId, event_type: TYPES[ty], event_time: isoMs(e[0]), session_id: ev.sid,
    product_id: p === NONE ? null : cat[p].id, order_id: ty >= T_ORDER ? ev.oid : null,
    quantity: ty === T_CART || ty === T_ORDER ? e[4] : null, unit_price: ty === T_CART || ty === T_ORDER ? cat[p].price : null,
    discount_amount: ty === T_ORDER ? e[5] : null, payment_method: ty === T_PAYMENT ? METHODS[e[6]] : null, status: STATUSES[e[2]],
  };
}
function rawJson(sim, ev, kind, junk, sent) {
  const d = baseEvent(sim, ev), key = ev.idx * 64 + ev.base;
  if (kind === K_DIRTY) {  // Noise.dirty(): hợp lệ nhưng định dạng lộn xộn
    if (d.product_id) d.product_id = '  ' + d.product_id.toLowerCase() + ' ';
    d.event_type = d.event_type.toUpperCase();
    d.event_time = d.event_time.replace('T', ' ').replace(/Z$/, '');
    for (const f of ['quantity', 'unit_price', 'discount_amount']) if (d[f] !== null) d[f] = String(d[f]);
    if (d.status) d.status = d.status[0].toUpperCase() + d.status.slice(1);
  }
  if (kind === K_JUNK) {  // Noise.junk()
    const r = makeRng('junk-' + sim.seed + '-' + key);
    d.event_id = 'junk-' + eventId(sim.seed, 'j' + key);
    const kindName = JUNK[junk];
    if (kindName === 'truncated') { const str = pyDumps(d); return str.slice(0, r.int(10, Math.max(11, str.length - 5))); }
    if (kindName === 'not_json') return '<html><body>502 Bad Gateway</body></html>';
    if (kindName === 'missing_id') delete d.event_id;
    else if (kindName === 'bad_type') d.event_type = 'refund_request';
    else if (kindName === 'bad_qty') Object.assign(d, { event_type: 'order', order_id: d.order_id || 'O-junk', product_id: d.product_id || 'P001', quantity: -3, unit_price: 100000, discount_amount: 0, status: 'placed' });
    else if (kindName === 'unknown_product') Object.assign(d, { event_type: 'view', product_id: 'P999' });
    else if (kindName === 'bad_time') d.event_time = '31/12/2026 25:61';
  }
  d.sent_at = isoMs(sent);
  return pyDumps(d);
}

// ---------------------------------------------------------------- Toàn bộ mô phỏng
class Sim {
  constructor({ seed = 42, rate = 500 } = {}) {
    this.seed = seed; this.rate = rate; this.runId = 'sim' + seed; this.topic = 'ecommerce-events.' + this.runId;
    const r = makeRng('catalog-' + seed);
    this.catalog = D.products.map(([id, name, cat, brand, price, boost], i) => ({ i, id, name, cat, brand, price, pop: Math.round(boost * r.uniform(0.8, 1.25) * 1e4) / 1e4 }));
    const idx = Object.fromEntries(this.catalog.map(p => [p.id, p.i]));
    this.pairs = {}; for (const [a, b] of D.pairs) this.pairs[idx[a]] = idx[b];
    this.now = SIM_START;
    this.messages = [];
    this.replayStats = { presses: 0, sent: 0, dup: 0, late: 0, invalid: 0, clean: 0, doneAt: null, netAtPress: null, revenueByReplay: 0 };
    this.kafka = Array.from({ length: PARTITIONS }, () => new PartitionLog());
    this.tracer = new Tracer(this);
    this.gen = new Generator(this);
    this.pg = new Postgres(this);
    this.spark = new Spark(this);
    this.hdfs = new Hdfs(this);
    this.dash = new Dashboard(this);
  }
  msg(text, level) { this.messages.unshift({ t: this.now, text, level }); if (this.messages.length > MAX_MSG) this.messages.pop(); }
  sidOf(key) { return 'S-' + hexId(this.seed, Math.floor(key / 64), 1); }
  advanceTo(T) {
    for (let guard = 0; guard < 1e6; guard++) {
      const tS = this.spark.nextEventTime(), tD = this.dash.nextRefresh;
      const t = Math.min(tS, tD, T);
      this.gen.advance(t);
      this.now = t;
      if (tS <= t) { this.spark.handle(t); continue; }
      if (tD <= t) { this.dash.refresh(t); continue; }
      return;
    }
    throw new Error('advanceTo không tiến được');
  }
  trimKafka() {  // Kafka thật giữ 7 ngày; bản mô phỏng chỉ giữ phần chưa đọc + tối đa 15 phút / 400.000 bản ghi gần nhất (để phát lại)
    const rp = this.gen.replay, per = Math.ceil(REPLAY_MAX / PARTITIONS);
    this.kafka.forEach((l, p) => {
      let keep = Math.min(this.spark.committed[p], Math.max(l.firstSentAtLeast(this.now - REPLAY_WINDOW_MS), l.end - per));
      if (rp) keep = Math.min(keep, rp.cur[p]);
      if (this.spark.rerun) keep = Math.min(keep, this.spark.rerun.ranges[p][0]);
      l.trim(keep);
    });
  }
  // ---- thao tác của người dùng
  replay() {
    if (!this.gen.startReplay(this.now)) return false;
    const R = this.replayStats;
    R.presses++; R.netAtPress = this.pg.tot.net; R.insertedAtPress = this.pg.replayInserted; R.pressAt = this.now; R.total = this.gen.replay.total; R.doneAt = null;
    R.windowMin = (this.now - this.gen.replay.from) / MIN;
    this.msg(`Phát lại: bộ sinh gửi lại ${fmtInt(R.total)} bản ghi của ${R.windowMin.toFixed(1).replace('.', ',')} phút gần nhất (cùng event_id) trong 60 giây.`);
    return true;
  }
  // ---- kiểm tra bất biến
  check() {
    const out = [], ok = (name, cond, detail) => out.push({ name, ok: !!cond, detail });
    const pg = this.pg, sp = this.spark, T = sp.totals, g = this.gen, eps = 0.5;
    const logEnd = this.kafka.reduce((a, l) => a + l.end, 0), committed = sp.committed.reduce((a, x) => a + x, 0);
    ok('Kafka: tổng log-end offset = số bản ghi bộ sinh đã gửi', logEnd === g.produced, `${logEnd} = ${g.produced}`);
    ok('Kafka: offset đã commit ≤ log-end ở mọi partition', this.kafka.every((l, p) => sp.committed[p] <= l.end), sp.committed.join('/'));
    ok('Spark: tổng đầu vào các batch đã commit = tổng offset đã commit', T.input === committed, `${T.input} = ${committed}`);
    const parts = T.malformed + T.invalid + T.dup + T.late + T.clean;
    ok('Spark: lỗi JSON + không hợp lệ + trùng + muộn + sạch = đầu vào', parts === T.input, `${T.malformed}+${T.invalid}+${T.dup}+${T.late}+${T.clean} = ${T.input}`);
    ok('Spark: từng batch trong nhật ký cộng đủ', sp.log.every(e => e.malformed + e.invalid + e.dup + e.late + e.clean === e.input), `${sp.log.length} batch gần nhất`);
    let nRows = 0, nIns = 0, nConf = 0;
    for (const r of pg.batches.values()) { nRows += r.n_rows; nIns += r.n_order_lines + r.n_payments + r.n_session_evts; nConf += r.n_conflicts; }
    ok('PostgreSQL: n_rows = chèn mới + ON CONFLICT (pipeline_batches)', nRows === nIns + nConf, `${nRows} = ${nIns} + ${nConf}`);
    ok('PostgreSQL: số dòng order_lines + payments + session_events = tổng chèn mới', pg.rows.order_lines + pg.rows.payments + pg.rows.session_events === nIns, `${pg.rows.order_lines + pg.rows.payments + pg.rows.session_events} = ${nIns}`);
    const inflight = sp.batch && sp.batch.phase === 1 && !sp.batch.skip ? sp.batch.nClean : 0;
    ok('HDFS: số dòng Parquet sạch = n_rows đã commit (+ batch đang ghi)', this.hdfs.cleanRows === nRows + inflight, `${this.hdfs.cleanRows} = ${nRows} + ${inflight}`);
    let smNet = 0, smUnits = 0, smLines = 0, smGross = 0, cells = 0;
    for (const row of pg.minutes) if (row) for (let i = 0; i < row.length; i += 5) if (row[i + 4]) { smUnits += row[i]; smGross += row[i + 1]; smNet += row[i + 3]; smLines += row[i + 4]; cells++; }
    ok('sales_minute: Σ net = Σ net của order_lines placed', Math.abs(smNet - pg.tot.net) < eps, `${fmtInt(smNet)} = ${fmtInt(pg.tot.net)}`);
    ok('sales_minute: Σ units, Σ gross, Σ line_count khớp order_lines placed', smUnits === pg.tot.units && Math.abs(smGross - pg.tot.gross) < eps && smLines === pg.tot.placedLines, `${smUnits} sp, ${smLines} dòng`);
    ok('sales_minute: số dòng của bảng = số ô (phút × sản phẩm) có dữ liệu', cells === pg.rows.sales_minute, `${cells}`);
    const prodNet = pg.prod.net.reduce((a, x) => a + x, 0);
    ok('order_lines: Σ theo sản phẩm = tổng', Math.abs(prodNet - pg.tot.net) < eps, fmtInt(prodNet));
    const snap = this.dash.snap, h = snap.version === pg.version ? { totals: pg.totals() } : pg.history.find(x => x.version === snap.version);
    const same = h && ['net', 'units', 'orders', 'sessions'].every(k => Math.abs(h.totals[k] - snap.totals[k]) < eps) && h.totals.funnel.every((x, i) => x === snap.totals.funnel[i]);
    ok('Dashboard: số liệu = PostgreSQL ở phiên bản đã đọc', snap.version === 0 || same, `phiên bản ${snap.version} / hiện tại ${pg.version}`);
    const f = pg.funnel;
    ok('Phễu: xem ≥ giỏ ≥ bắt đầu thanh toán ≥ đã thanh toán', f[0] >= f[1] && f[1] >= f[2] && f[2] >= f[3], f.join(' ≥ '));
    ok('Phát lại (cấu hình thật, có loại trùng): không dòng nào được chèn mới, doanh thu không đổi', pg.replayInserted === 0 && pg.replayNet === 0, `chèn mới ${pg.replayInserted}, doanh thu thêm ${fmtInt(pg.replayNet)} ₫`);
    return { ok: out.every(x => x.ok), passed: out.filter(x => x.ok).length, total: out.length, at: this.now, checks: out };
  }
}

window.Sim = Sim;
window.SIM = { SIM_START, TRIGGER_MS, WATERMARK_MS, MAX_OFFSETS, REFRESH_MS, PARTITIONS, REPLAY_WINDOW_MS, TYPES, STATUSES, METHODS, KINDS, JUNK, JUNK_REASON, NONE,
  K_JUNK, K_DIRTY, K_DUP, K_LATE, CH_MASK, baseEvent, isoDate, eventId };
})();
