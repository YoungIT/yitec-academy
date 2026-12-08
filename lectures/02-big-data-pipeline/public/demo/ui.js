// Giao diện: vòng lặp requestAnimationFrame đẩy đồng hồ mô phỏng, rồi vẽ lại từng tầng.
// Phần đổi liên tục (đồng hồ, Kafka) vẽ ~15 lần/giây; phần còn lại chỉ vẽ khi có batch mới hoặc dashboard làm mới.
(() => {
'use strict';
const C = window.SIM, MIN = 60000;
const $ = id => document.getElementById(id);
const loc = d3.formatLocale({ decimal: ',', thousands: '.', grouping: [3], currency: ['', ' ₫'] });
const int = loc.format(',d'), pct = loc.format('.1%'), dec1 = loc.format(',.1f'), dec2 = loc.format(',.2f');
const money = v => { v = +v; if (Math.abs(v) >= 1e9) return dec2(v / 1e9) + ' tỷ ₫'; if (Math.abs(v) >= 1e6) return dec1(v / 1e6) + ' triệu ₫'; return int(Math.round(v)) + ' ₫'; };
const moneyFull = v => int(Math.round(v)) + ' ₫';
const fT = d3.utcFormat('%H:%M:%S'), fTms = d3.utcFormat('%H:%M:%S.%L'), fHM = d3.utcFormat('%H:%M');
const T = t => fT(new Date(t)), Tms = t => fTms(new Date(t)), HM = t => fHM(new Date(t));
const secs = ms => dec1(Math.max(0, ms) / 1000) + ' s';
const reduced = matchMedia('(prefers-reduced-motion: reduce)');
const CATS = ['Điện tử', 'Thời trang', 'Gia dụng', 'Sách', 'Làm đẹp', 'Thể thao'];
const CAT_COLORS = ['#257de0', '#f47230', '#00a383', '#d49a00', '#e0679a', '#6a4ce2'];
const catColor = c => CAT_COLORS[Math.max(0, CATS.indexOf(c))];
const METHOD_NAMES = { cod: 'COD (tiền mặt)', card: 'Thẻ', e_wallet: 'Ví điện tử', bank_transfer: 'Chuyển khoản' };
const JUNK_TEXT = {
  truncated: 'JSON bị cắt cụt giữa chừng', not_json: 'không phải JSON (trang lỗi 502)', missing_id: 'thiếu event_id',
  bad_type: 'event_type lạ (refund_request)', bad_qty: 'quantity âm (−3)', unknown_product: 'product_id không có trong danh mục (P999)', bad_time: 'event_time sai định dạng',
};

function el(tag, attrs, ...kids) {
  const e = document.createElement(tag);
  if (attrs) for (const [k, v] of Object.entries(attrs)) { if (v == null) continue; if (k === 'class') e.className = v; else if (k === 'text') e.textContent = v; else e.setAttribute(k, v); }
  for (const k of kids) if (k != null && k !== false) e.append(k);
  return e;
}
const td = (text, cls) => el('td', { class: cls, text });
const th = (text, cls) => el('th', { class: cls, text, scope: 'col' });

let sim, running = false, started = false, speed = 5, lastWall = 0, lastFast = 0, lastCheck = 0, dirty = true;
let seen = {};
let slotTab = 1, rankBy = 'units', rateSamples = [], colors = {};

function make() {
  const seed = Math.max(0, Math.min(999999, parseInt($('seed').value, 10) || 0));
  $('seed').value = seed;
  sim = new Sim({ seed, rate: +$('rate').value });
  sim.tracer.preferDirty = $('chk-dirty').checked;
  sim.spark.dedup = !$('chk-dedup').checked;
  window.__sim = sim;
  seen = { log: null, dash: -1, trace: -1, pgv: -1, hdfs: -1, msg: null, replay: '' };
  rateSamples = [];
  $('rules').replaceChildren();
  $('replay-panel').hidden = true;
  buildParts();
  dirty = true;
}
window.__simCheck = () => sim.check();

// ---------------------------------------------------------------- vòng lặp
function frame(now) {
  requestAnimationFrame(frame);
  if (running) {
    sim.advanceTo(sim.now + Math.min(100, now - lastWall) * speed);
    dirty = true;
  }
  lastWall = now;
  if (dirty && now - lastFast >= (reduced.matches ? 250 : 66)) { lastFast = now; renderFast(); renderOnChange(); dirty = running; }
  if (now - lastCheck >= 1000) { lastCheck = now; renderCheck(); }
}

function flash(id) {
  if (reduced.matches) return;
  const s = $(id); s.classList.add('tick'); clearTimeout(s._t); s._t = setTimeout(() => s.classList.remove('tick'), 450);
}

// ---------------------------------------------------------------- phần đổi liên tục
function renderFast() {
  const g = sim.gen, sp = sim.spark, pg = sim.pg, now = sim.now;
  rateSamples.push([now, g.produced]);
  while (rateSamples.length > 2 && now - rateSamples[0][0] > 10000) rateSamples.shift();
  const [t0, n0] = rateSamples[0], rate = now > t0 ? (g.produced - n0) / (now - t0) * 1000 : 0;
  $('clock').innerHTML = '';
  $('clock').append('Giờ mô phỏng ', el('b', { text: T(now) }), ' UTC · đã chạy ' + dec1((now - C.SIM_START) / MIN) + ' phút');
  // sơ đồ
  $('f-gen').textContent = int(g.produced) + ' bản ghi';
  const gen2 = $('f-gen2'); gen2.replaceChildren((g.paused ? 'tạm dừng' : '≈ ' + int(rate) + '/giây') + ' ');
  if (g.promo) gen2.append(el('span', { class: 'tag', text: 'khuyến mãi' }));
  if (g.noisy) gen2.append(el('span', { class: 'tag bad', text: 'lỗi ×5' }));
  if (g.replay) gen2.append(el('span', { class: 'tag warn', text: 'đang phát lại' }));
  const logEnd = sim.kafka.reduce((a, l) => a + l.end, 0), lag = sp.lag();
  $('f-kafka').textContent = 'lag ' + int(lag);
  $('f-kafka2').textContent = 'log-end Σ ' + int(logEnd) + ' · 3 partition';
  const b = sp.batch;
  $('f-spark').textContent = b ? `batch ${b.id}${b.skip ? ' · chạy lại' : ''} · ${int(b.counts.input)} dòng` : sp.state === 'running' ? 'chờ trigger ' + secs(sp.nextTrigger - now) : sp.state === 'crashed' ? 'đã sập' : 'đã dừng';
  $('f-spark').classList.toggle('bad', sp.state === 'crashed');
  $('f-spark2').textContent = isFinite(sp.watermark) ? 'watermark ' + T(sp.watermark) : 'watermark: chưa có';
  $('f-hdfs').textContent = int(sim.hdfs.cleanRows) + ' dòng sạch';
  $('f-hdfs2').textContent = int(sim.hdfs.cleanFiles) + ' tệp Parquet · quarantine ' + int(sim.hdfs.quarantine.rows);
  $('f-pg').textContent = int(pg.rows.order_lines) + ' order_lines';
  $('f-pg2').textContent = pg.lastCommitAt ? 'commit lúc ' + T(pg.lastCommitAt) : 'chưa có transaction';
  $('f-dash').textContent = sim.dash.count ? 'đọc lúc ' + T(sim.dash.snap.t) : 'chưa đọc';
  $('f-dash2').textContent = 'làm mới sau ' + secs(sim.dash.nextRefresh - now);
  if (sim.hdfs.cleanRows !== seen.hdfs) { if (seen.hdfs >= 0) flash('st-hdfs'); seen.hdfs = sim.hdfs.cleanRows; }
  if (pg.version !== seen.pgv) { if (seen.pgv >= 0) flash('st-pg'); seen.pgv = pg.version; }
  renderKafka();
  renderSparkLive();
  renderButtons();
  renderMsgs();
  const pending = pg.version - sim.dash.snap.version;
  $('dash-when').textContent = (sim.dash.count ? 'Đọc PostgreSQL lúc ' + T(sim.dash.snap.t) : 'Chưa đọc lần nào') + ' · làm mới sau ' + secs(sim.dash.nextRefresh - now)
    + (pending > 0 ? ` · PostgreSQL đã có thêm ${pending} transaction chưa hiện ở đây` : '');
  if (sim.replayStats.presses) renderReplay();
  if (seen.trace >= 0 && sim.tracer.slots[slotTab] && !sim.tracer.slots[slotTab].spark) renderTrace();  // cập nhật “còn N bản ghi phía trước”
}

function buildParts() {
  const box = $('parts'); box.replaceChildren();
  for (let p = 0; p < C.PARTITIONS; p++) {
    box.append(el('div', { class: 'part' }, el('span', { class: 'part-name', text: 'partition ' + p }), el('canvas', { id: 'tape' + p, 'aria-hidden': 'true' }), el('p', { class: 'part-stats', id: 'pstat' + p })));
  }
  readColors();
  $('kafka-info').replaceChildren('topic ', el('code', { text: sim.topic }), ' · 3 partition · retention 168 giờ · producer ', el('code', { text: 'acks=all' }), ', ', el('code', { text: 'enable.idempotence=true' }), ' · key = ', el('code', { text: 'session_id' }), ' → partition = CRC32(key) mod 3');
}
function readColors() {
  const cs = getComputedStyle(document.documentElement);
  for (const k of ['read', 'inflight', 'lag', 'bad', 'warn', 'fg', 'grid', 'kafka', 'spark']) colors[k] = cs.getPropertyValue('--' + k).trim();
}
function renderKafka() {
  const sp = sim.spark, b = sp.batch;
  for (let p = 0; p < C.PARTITIONS; p++) {
    const log = sim.kafka[p], end = log.end, com = sp.committed[p], lag = end - com;
    const inf = b ? b.ranges[p] : null;
    drawTape($('tape' + p), log, com, inf);
    const s = $('pstat' + p); s.replaceChildren();
    s.append('log-end ', el('b', { text: int(end) }), ' · Spark đã đọc tới ', el('b', { text: int(com) }), ' · lag ', el('span', { class: 'lagv', text: int(lag) }));
    if (inf && inf[1] > inf[0]) s.append(' · batch đang đọc ' + int(inf[0]) + '→' + int(inf[1]));
  }
  const tk = $('ticker'); tk.replaceChildren();
  for (const r of sim.gen.latest(6)) {
    const noKey = r.kind === C.K_JUNK && r.junk <= 1;
    const li = el('li', null, el('span', { text: Tms(r.sent) }), el('span', { class: 'k', text: noKey ? 'key rỗng' : sim.sidOf(r.key) }), el('span', { class: 'p', text: '→ p' + r.p + ' @ ' + int(r.o) }),
      el('span', { class: r.kind === C.K_JUNK ? 'bad' : null, text: r.kind === C.K_JUNK ? 'lỗi: ' + C.JUNK[r.junk] : C.TYPES[r.type] }));
    if (r.kind === C.K_DIRTY) li.append(el('span', { class: 'warn', text: 'bẩn' }));
    if (r.kind === C.K_DUP) li.append(el('span', { class: 'warn', text: 'trùng' }));
    if (r.kind === C.K_LATE) li.append(el('span', { class: 'warn', text: 'đến muộn' }));
    if (r.replay) li.append(el('span', { class: 'warn', text: 'phát lại' }));
    tk.append(li);
  }
}
function drawTape(cv, log, com, inf) {
  const dpr = window.devicePixelRatio || 1, W = cv.clientWidth || 300, H = 22;
  if (cv.width !== Math.round(W * dpr)) { cv.width = Math.round(W * dpr); cv.height = H * dpr; }
  const ctx = cv.getContext('2d'); ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, W, H);
  const end = log.end, lag = end - com;
  const span = Math.max(120, Math.ceil(lag * 1.25), inf ? end - inf[0] + 20 : 0);
  const lo = Math.max(0, end - span), x = o => (o - lo) / span * W;
  ctx.fillStyle = colors.grid; ctx.fillRect(0, 0, W, H);
  ctx.fillStyle = colors.read; ctx.fillRect(x(lo), 4, x(Math.max(lo, com)) - x(lo), H - 8);
  ctx.fillStyle = colors.lag; ctx.fillRect(x(Math.max(lo, com)), 4, x(end) - x(Math.max(lo, com)), H - 8);
  if (inf && inf[1] > inf[0]) { ctx.fillStyle = colors.inflight; ctx.fillRect(x(Math.max(lo, inf[0])), 4, x(inf[1]) - x(Math.max(lo, inf[0])), H - 8); }
  if (span <= 400) {  // đủ chỗ: đánh dấu từng bản ghi lỗi / trùng / muộn
    const from = Math.max(lo, log.start), cw = Math.max(1.5, W / span - 0.5);
    for (let o = from; o < end; o++) {
      const k = log.chunk(o).kind[o & C.CH_MASK];
      if (k === C.K_JUNK) ctx.fillStyle = colors.bad; else if (k === C.K_DUP || k === C.K_LATE) ctx.fillStyle = colors.warn; else continue;
      ctx.fillRect(x(o), 0, cw, H);
    }
    ctx.fillStyle = 'rgba(255,255,255,.55)';
    for (let o = Math.ceil(lo); o < end; o++) ctx.fillRect(x(o) - 0.25, 4, 0.5, H - 8);
  }
  ctx.fillStyle = colors.fg; ctx.fillRect(Math.min(W - 2, x(Math.max(lo, com))) - 1, 0, 2, H);
}

function renderSparkLive() {
  const sp = sim.spark, b = sp.batch, now = sim.now;
  const chip = $('spark-state');
  const st = { running: ['đang chạy', ''], stopping: ['đang dừng…', 'idle'], stopped: ['đã dừng', 'idle'], crashed: ['đã sập', 'bad'] }[sp.state];
  chip.textContent = st[0]; chip.className = 'chip ' + st[1];
  $('spark-conf').innerHTML = '';
  $('spark-conf').append('trigger 5 giây · ', el('code', { text: 'maxOffsetsPerTrigger' }), ' ' + int(C.MAX_OFFSETS) + ' · watermark 10 phút · ',
    el('code', { text: 'dropDuplicatesWithinWatermark(run_id, event_id)' }), sp.dedup ? '' : ' (thí nghiệm: đang tắt)', ' · checkpoint ', el('code', { text: `hdfs://namenode:9000/checkpoints/ecommerce/${sim.runId}/clean` }));
  const box = $('batchnow'); box.replaceChildren();
  if (b) {
    const rng = b.ranges.map((r, p) => `p${p} ${int(r[0])}→${int(r[1])}`).join(' · ');
    box.append(el('p', null, el('b', { text: `Batch ${b.id}${b.rerun ? ' (chạy lại sau sự cố)' : ''}` }), `: ${int(b.counts.input)} bản ghi, offset ${rng}`));
    const steps = b.skip
      ? ['offsets/' + b.id + ' (có sẵn)', 'parse + kiểm tra', 'watermark + loại trùng', 'pipeline_batches: đã có → bỏ qua', 'commits/' + b.id]
      : ['offsets/' + b.id, 'parse + kiểm tra', 'watermark + loại trùng', 'ghi Parquet lên HDFS', 'transaction PostgreSQL', (b.crash ? 'sập trước ' : '') + 'commits/' + b.id];
    let cur;
    if (b.skip) cur = b.phase === 0 ? (now - b.start < (b.hdfsAt - b.start) / 2 ? 1 : 2) : 3;
    else cur = b.phase === 0 ? (now - b.start < (b.hdfsAt - b.start) / 2 ? 1 : 2) : 4;
    box.append(el('ol', { class: 'phases' }, ...steps.map((s, i) => el('li', { class: i < cur ? 'done' : i === cur ? 'now' : '', text: s }))));
  } else if (sp.state === 'running') box.append(el('p', { text: `Chờ trigger tiếp theo lúc ${T(sp.nextTrigger)} (còn ${secs(sp.nextTrigger - now)}). Không có dữ liệu mới thì không chạy batch.` }));
  else if (sp.state === 'crashed') box.append(el('p', { class: 'bad', text: `Driver chết sau khi commit PostgreSQL của batch ${sp.rerun.id}, trước khi ghi commits/${sp.rerun.id}. Checkpoint còn offsets/${sp.rerun.id}, nên khi chạy lại Spark sẽ làm lại đúng batch này.` }));
  else box.append(el('p', { text: `Truy vấn đã dừng. Checkpoint giữ offset sẽ đọc tiếp: ${sp.committed.map((c, p) => 'p' + p + ' ' + int(c)).join(' · ')}.` }));
  const kv = $('spark-kv'); kv.replaceChildren();
  const avgDur = sp.durations.length ? sp.durations.reduce((a, x) => a + x, 0) / sp.durations.length : null;
  for (const [k, v] of [
    ['Watermark (event_time lớn nhất − 10 phút)', isFinite(sp.watermark) ? T(sp.watermark) : 'chưa có'],
    ['event_time lớn nhất đã thấy', isFinite(sp.maxEventTime) ? T(sp.maxEventTime) : '—'],
    ['State loại trùng (state rows)', int(sp.dedup ? sp.stateRows : 0)],
    ['Batch đã commit', int(sp.totals.batches)],
    ['Checkpoint', `offsets/ ${int(sp.ckpt.offsets)} · commits/ ${int(sp.ckpt.commits)}`],
    ['Thời gian batch trung bình', avgDur ? secs(avgDur) : '—'],
  ]) kv.append(el('div', null, el('dt', { text: k }), el('dd', { text: v })));
}

function renderButtons() {
  const sp = sim.spark, g = sim.gen;
  $('btn-run').textContent = running ? 'Tạm dừng' : started ? 'Tiếp tục' : 'Bắt đầu';
  $('btn-spark').textContent = sp.state === 'running' ? 'Dừng Spark' : sp.state === 'stopping' ? 'Đang dừng… (bấm để hủy)' : 'Chạy lại Spark';
  $('btn-crash').disabled = sp.state !== 'running' || sp.crashNext;
  $('btn-crash').textContent = sp.crashNext ? 'Batch tới sẽ sập…' : 'Spark sập giữa batch';
  $('btn-replay').disabled = !!g.replay;
  $('btn-promo').textContent = g.promo ? 'Tắt khuyến mãi' : 'Bật khuyến mãi'; $('btn-promo').setAttribute('aria-pressed', String(g.promo));
  $('btn-noise').textContent = g.noisy ? 'Lỗi dữ liệu bình thường' : 'Tăng lỗi dữ liệu'; $('btn-noise').setAttribute('aria-pressed', String(g.noisy));
  $('btn-gen').textContent = g.paused ? 'Chạy bộ sinh' : 'Dừng bộ sinh'; $('btn-gen').setAttribute('aria-pressed', String(g.paused));
}
function renderMsgs() {
  if (seen.msg === sim.messages[0]) return;
  seen.msg = sim.messages[0];
  $('msgs').replaceChildren(...sim.messages.slice(0, 3).map(m => el('li', { class: m.level || null }, el('time', { text: T(m.t) }), m.text)));
}

// ---------------------------------------------------------------- phần đổi theo batch
function renderOnChange() {
  if (sim.spark.log[0] !== seen.log) {
    const fresh = seen.log !== null;
    seen.log = sim.spark.log[0];
    renderLog(fresh); renderAcct(); renderHdfs(); renderPg();
  }
  if (sim.dash.count !== seen.dash) { if (seen.dash >= 0) flash('st-dash'); seen.dash = sim.dash.count; renderDash(); }
  if (sim.tracer.version !== seen.trace) { seen.trace = sim.tracer.version; renderTrace(); }
}
function renderLog(fresh) {
  const t = $('log-tbl');
  const head = el('tr', null, th('Batch'), th('Bắt đầu'), th('Offset đọc'), th('Đầu vào', 'num'), th('Lỗi JSON → quarantine', 'num'), th('Không hợp lệ', 'num'),
    th('Trùng bị loại', 'num'), th('Muộn bị loại', 'num'), th('Sạch', 'num'), th('Chèn mới', 'num'), th('ON CONFLICT', 'num'), th('Thời gian', 'num'), th('Trạng thái'));
  const n = (v, cls) => td(int(v), 'num ' + (v ? cls || '' : 'zero'));
  const rows = sim.spark.log.slice(0, 12).map((e, i) => {
    const off = el('td', { class: 'off' }); e.ranges.forEach((r, p) => { if (p) off.append(el('br')); off.append(`p${p} ${int(r[0])}→${int(r[1])}`); });
    const status = { committed: 'đã commit', skipped: 'bỏ qua: đã có trong pipeline_batches', crashed: 'sập sau commit PostgreSQL, chưa có commits/' }[e.status];
    return el('tr', { class: e.status + (fresh && i === 0 && !reduced.matches ? ' fresh' : '') }, td(String(e.id)), td(T(e.start)), off, n(e.input), n(e.malformed, 'bad'), n(e.invalid, 'bad'),
      n(e.dup, 'warn'), n(e.late, 'warn'), n(e.clean), n(e.inserted), n(e.conflicts, 'warn'), td(secs(e.dur), 'num'), td(status, 'status ' + (e.status === 'committed' ? '' : 'bad')));
  });
  t.replaceChildren(el('thead', null, head), el('tbody', null, ...rows));
  if (!rows.length) t.tBodies[0].append(el('tr', null, el('td', { colspan: '13', class: 'zero', text: 'Chưa có batch nào. Bấm Bắt đầu.' })));
}
function renderAcct() {
  const T_ = sim.spark.totals, box = $('spark-acct'); box.replaceChildren();
  const parts = [['c-mal', T_.malformed, 'lỗi JSON'], ['c-inv', T_.invalid, 'không hợp lệ'], ['c-dup', T_.dup, 'trùng'], ['c-late', T_.late, 'muộn'], ['c-clean', T_.clean, 'sạch']];
  const bar = el('div', { class: 'bar', role: 'img', 'aria-label': 'Tỷ lệ các loại bản ghi đầu vào' });
  for (const [c, v] of parts) if (v) { const s = el('span', { class: c }); s.style.width = (v / T_.input * 100) + '%'; bar.append(s); }
  const eq = el('p', { class: 'eq' }, 'Tổng các batch đã commit: đầu vào ', el('b', { text: int(T_.input) }), ' = ');
  parts.forEach(([, v, lbl], i) => { if (i) eq.append(' + '); eq.append(lbl + ' ', el('b', { text: int(v) })); });
  box.append(bar, eq);
}
function renderHdfs() {
  const h = sim.hdfs, t = $('hdfs-tbl');
  const rows = Object.entries(h.dates).sort().map(([d, e]) => el('tr', null, el('td', null, el('code', { text: `clean/events/run_id=${sim.runId}/event_date=${d}/` })), td(int(e.files), 'num'), td(int(e.rows), 'num')));
  rows.push(el('tr', null, el('td', null, el('code', { text: `quarantine/events/run_id=${sim.runId}/` })), td(int(h.quarantine.files), 'num'), td(int(h.quarantine.rows), 'num ' + (h.quarantine.rows ? 'bad' : 'zero'))));
  rows.push(el('tr', null, el('td', null, el('code', { text: `checkpoints/ecommerce/${sim.runId}/clean/offsets/` })), td(int(sim.spark.ckpt.offsets), 'num'), td('—', 'num zero')));
  rows.push(el('tr', null, el('td', null, el('code', { text: `checkpoints/ecommerce/${sim.runId}/clean/commits/` })), td(int(sim.spark.ckpt.commits), 'num'), td('—', 'num zero')));
  t.replaceChildren(el('thead', null, el('tr', null, th('Thư mục'), th('Tệp', 'num'), th('Dòng', 'num'))), el('tbody', null, ...rows));
}
function renderPg() {
  const pg = sim.pg;
  const desc = { order_lines: 'dòng hàng của sự kiện order (placed + cancelled)', payments: 'sự kiện payment', session_events: 'view / add_to_cart / checkout (cho phễu)',
    sales_minute: 'phút × sản phẩm, chỉ đơn placed', pipeline_batches: 'một dòng mỗi batch đã commit', invalid_counts: '(batch, lý do) của bản ghi lỗi' };
  $('pg-tbl').replaceChildren(el('thead', null, el('tr', null, th('Bảng'), th('Số dòng', 'num'), th('Chứa gì'))),
    el('tbody', null, ...Object.keys(desc).map(k => el('tr', null, el('td', null, el('code', { text: k })), td(int(pg.rows[k]), 'num'), td(desc[k])))));
  const last = pg.batchList[0];
  $('pg-last').textContent = last ? `Transaction gần nhất: batch ${last.batch_id} lúc ${T(last.committed_at)}: +${int(last.n_order_lines)} order_lines, +${int(last.n_payments)} payments, +${int(last.n_session_evts)} session_events, ON CONFLICT bỏ qua ${int(last.n_conflicts)}.` : 'Chưa có transaction nào.';
  $('sm-tbl').replaceChildren(el('thead', null, el('tr', null, th('window_start'), th('product_id'), th('units', 'num'), th('net', 'num'), th('line_count', 'num'), th('updated_at'))),
    el('tbody', null, ...pg.preview.map(r => { const live = pg.cellRow((r.window_start - C.SIM_START) / MIN, sim.catalog.findIndex(p => p.id === r.product_id));
      return el('tr', null, td(HM(live.window_start)), td(live.product_id), td(int(live.units), 'num'), td(int(live.net), 'num'), td(int(live.line_count), 'num'), td(T(live.updated_at))); })));
  if (!pg.preview.length) $('sm-tbl').tBodies[0].append(el('tr', null, el('td', { colspan: '6', class: 'zero', text: 'Chưa có đơn placed nào.' })));
  $('pg-notices').replaceChildren(...pg.notices.slice(0, 3).map(n => el('li', null, el('time', { text: T(n.t) }), n.text)));
}

// ---------------------------------------------------------------- theo dõi một sự kiện
function pretty(raw) {
  try { const o = JSON.parse(raw); return '{\n' + Object.entries(o).map(([k, v]) => `  ${JSON.stringify(k)}: ${JSON.stringify(v)}`).join(',\n') + '\n}'; } catch { return raw; }
}
function step(cls, title, when, pre, text) {
  return el('li', { class: 'step ' + cls }, el('div', { class: 'step-head' }, el('strong', { text: title }), el('span', { text: when })), pre != null ? el('pre', { text: pre }) : null, text ? el('p', { text }) : null);
}
function renderTrace() {
  const tr = sim.tracer.slots[slotTab], hint = $('trace-hint'), box = $('steps');
  for (const b of document.querySelectorAll('[data-slot]')) b.setAttribute('aria-selected', String(+b.dataset.slot === slotTab));
  $('chk-dirty').parentElement.hidden = slotTab !== 1;
  if (!tr) {
    hint.textContent = { 1: 'Đang chờ bộ sinh gửi một dòng đơn hàng (order, placed)' + (sim.tracer.preferDirty ? ' có định dạng bẩn' : '') + '…',
      2: 'Đang chờ một bản ghi lỗi (khoảng 0,5% bản ghi)…', 3: 'Đang chờ một sự kiện bị bộ sinh giữ lại rồi gửi muộn (khoảng 2%)…' }[slotTab] + (running ? '' : ' Bấm Bắt đầu.');
    box.replaceChildren();
    return;
  }
  const ev = tr.ev, e = ev.e, cat = sim.catalog, prod = e[3] === C.NONE ? null : cat[e[3]];
  const base = C.baseEvent(sim, ev), sp = tr.spark, cm = tr.commit, junkName = tr.kind === C.K_JUNK ? C.JUNK[tr.junk] : null;
  hint.textContent = { 1: 'Một dòng hàng của đơn ' + ev.oid + ', từ lúc bộ sinh gửi tới khi hiện trên dashboard.', 2: 'Một bản ghi lỗi (' + JUNK_TEXT[junkName] + '): Spark tách nó ra vùng cách ly.',
    3: `Một sự kiện ${base.event_type} bị giữ ${dec1(tr.delayMin)} phút rồi mới gửi: event_time cũ, sent_at mới.` }[slotTab];
  const kindText = tr.kind === C.K_DIRTY ? 'Nhiễu “định dạng bẩn”: event_type viết hoa, product_id có khoảng trắng và chữ thường, số gửi dạng chuỗi, status viết hoa chữ đầu, event_time thiếu T và Z. Vẫn sửa được.'
    : tr.kind === C.K_LATE ? `Bộ sinh giữ sự kiện này ${dec1(tr.delayMin)} phút rồi mới gửi (event_time ${T(tr.time)}, sent_at ${T(tr.sent)}).`
    : tr.kind === C.K_JUNK ? 'Nhiễu “bản ghi lỗi”: ' + JUNK_TEXT[junkName] + '.' : 'Bản ghi sạch, đúng định dạng.';
  const steps = [step('gen', '1 · Bộ sinh gửi', T(tr.sent), pretty(tr.raw), kindText)];
  const noKey = tr.kind === C.K_JUNK && tr.junk <= 1;
  const ahead = sp ? null : Math.max(0, tr.o - sim.spark.committed[tr.p]);
  steps.push(step('kafka', '2 · Kafka', T(tr.sent), `topic:     ${sim.topic}\npartition: ${tr.p}\noffset:    ${int(tr.o)}\nkey:       ${noKey ? '(rỗng)' : JSON.stringify(ev.sid) + '   (session_id)'}\nvalue:     ${tr.raw.slice(0, 48)}…`,
    (noKey ? 'Chuỗi thô không có key nên rơi vào một partition ngẫu nhiên.' : `CRC32(key) mod 3 = ${tr.p}, nên mọi sự kiện của phiên này nằm ở partition ${tr.p}.`) + (sp ? '' : ` Đang chờ Spark: còn ${int(ahead)} bản ghi phía trước trong partition này.`)));
  if (!sp) { steps.push(step('spark wait', '3 · Spark: parse + chuẩn hóa', 'đang chờ', null, 'Chưa tới batch nào đọc offset này.')); box.replaceChildren(...steps); return; }
  const r = sp.ranges[tr.p];
  if (sp.outcome === 'quarantine') {
    const parseLine = tr.junk <= 1 ? 'from_json(raw_value) → null  → malformed_json' : `from_json → OK\nkiểm tra theo thứ tự → lý do đầu tiên: ${sp.reason}`;
    steps.push(step('spark drop', `3 · Spark batch ${sp.batch}`, T(sp.at), `đọc offset ${int(r[0])}→${int(r[1])} của partition ${tr.p}\n${parseLine}`, 'Mọi trường được đọc dạng chuỗi rồi mới ép kiểu, nên bản lỗi bị bắt chứ không làm hỏng cả batch.'));
    steps.push(step('store drop', '4 · Vùng cách ly', T(sp.at), `HDFS  quarantine/events/run_id=${sim.runId}/  (+ batch_id ${sp.batch})\nPG    invalid_counts(batch ${sp.batch}, ${sp.reason}) +1`, 'Truy vấn invalid ghi riêng; bản ghi này không bao giờ vào order_lines hay dashboard.'));
    box.replaceChildren(...steps); return;
  }
  const norm = [];
  const raw = (() => { try { return JSON.parse(tr.raw); } catch { return {}; } })();
  const show = (k, v) => norm.push(`${k.padEnd(16)}${JSON.stringify(raw[k])}${JSON.stringify(raw[k]) === JSON.stringify(v) ? '' : '  → ' + v}`);
  show('event_type', base.event_type);
  if (base.product_id) show('product_id', base.product_id);
  if (base.quantity != null) { show('quantity', base.quantity); show('unit_price', base.unit_price + '.00'); }
  if (base.discount_amount != null) show('discount_amount', base.discount_amount + '.00');
  show('status', base.status);
  show('event_time', base.event_time.replace('T', ' ').replace('Z', ' UTC'));
  steps.push(step('spark', `3 · Spark batch ${sp.batch}: parse + chuẩn hóa`, T(sp.at), `đọc offset ${int(r[0])}→${int(r[1])} của partition ${tr.p}\n` + norm.join('\n') + '\n14 phép kiểm tra: đều qua', 'Trim, viết hoa/thường lại, ép kiểu số và thời gian (UTC).'));
  const wmTxt = isFinite(sp.wm) ? T(sp.wm) : 'chưa có';
  if (sp.outcome === 'late' || sp.outcome === 'dup') {
    const pre = sp.outcome === 'late' ? `watermark lúc đọc  ${wmTxt}\nevent_time         ${T(tr.time)}  < watermark\n→ bị loại (dropped by watermark)` : `event_id đã có trong state loại trùng\n→ bị loại (duplicate)`;
    steps.push(step('spark drop', '4 · Watermark + loại trùng', T(sp.at), pre, sp.outcome === 'late' ? 'Cửa sổ thời gian cũ hơn watermark coi như đã chốt; sự kiện này được đếm ở cột “Muộn bị loại” của batch, không vào PostgreSQL.' : 'Bản sao này không đi tiếp.'));
    box.replaceChildren(...steps); return;
  }
  const lines = [`watermark lúc đọc  ${wmTxt}  ≤ event_time ${T(tr.time)} → giữ`, 'event_id chưa có trong state → giữ (bản đầu tiên)'];
  if (prod && base.event_type === 'order') {
    const gross = base.quantity * prod.price, net = gross - base.discount_amount;
    lines.push(`product_id ${prod.id} → ${prod.name} · ${prod.cat}`, `gross = ${base.quantity} × ${int(prod.price)} = ${int(gross)}`, `net_revenue = ${int(gross)} − ${int(base.discount_amount)} = ${int(net)}`);
  } else if (prod) lines.push(`product_id ${prod.id} → ${prod.name} · ${prod.cat}`);
  lines.push(`window_start ${HM(Math.floor(tr.time / MIN) * MIN)} · event_date ${C.isoDate(tr.time)}`);
  steps.push(step('spark', '4 · Watermark, loại trùng, làm giàu', T(sp.at), lines.join('\n'), tr.kind === C.K_LATE ? `Đến muộn ${dec1(tr.delayMin)} phút nhưng vẫn mới hơn watermark nên được nhận.` : 'Nối danh mục sản phẩm (broadcast join), tính doanh thu và cửa sổ 1 phút.'));
  if (!cm) { steps.push(step('store wait', '5 · HDFS + PostgreSQL', 'đang chờ', null, 'foreachBatch: ghi Parquet trước, rồi một transaction PostgreSQL.')); box.replaceChildren(...steps); return; }
  const table = base.event_type === 'order' ? 'order_lines' : base.event_type === 'payment' ? 'payments' : 'session_events';
  steps.push(step('store', `5 · foreachBatch của batch ${cm.batch}`, T(cm.at),
    `HDFS  clean/events/run_id=${sim.runId}/event_date=${C.isoDate(tr.time)}/  (ghi lúc ${T(cm.hdfsAt)})\nPG    ${table}: ${cm.result === 'inserted' ? 'INSERT … ON CONFLICT DO NOTHING → chèn mới' : 'ON CONFLICT → đã có, bỏ qua'}\n      batch_id ${cm.batch} · COMMIT lúc ${T(cm.at)}\n      pipeline_batches: thêm batch ${cm.batch}`,
    'Dashboard không bao giờ thấy nửa batch: mọi bảng đổi cùng lúc khi transaction commit.'));
  if (cm.smRow) {
    const s = cm.smRow, now = sim.pg.cellRow((s.window_start - C.SIM_START) / MIN, sim.catalog.findIndex(p => p.id === s.product_id));
    steps.push(step('dash' + (tr.dash ? '' : ' wait'), '6 · sales_minute + dashboard', tr.dash ? T(tr.dash.at) : 'chờ làm mới',
      `sales_minute (${HM(s.window_start)}, ${s.product_id}) ngay sau commit:\n  units ${int(s.units)} · net ${int(s.net)} · line_count ${int(s.line_count)}` + (now.line_count !== s.line_count ? `\nbây giờ: units ${int(now.units)} · net ${int(now.net)} · line_count ${int(now.line_count)}` : ''),
      tr.dash ? `Dashboard đọc lúc ${T(tr.dash.at)}: ${prod.name} +${base.quantity} sản phẩm, +${moneyFull(base.quantity * prod.price - base.discount_amount)} vào phút ${HM(s.window_start)}. Trễ ${secs(tr.dash.at - tr.sent)} kể từ lúc gửi.` : 'Đã nằm trong PostgreSQL; dashboard sẽ thấy ở lần làm mới tiếp theo (mỗi 10 giây).'));
  } else steps.push(step('dash', '6 · Dashboard', tr.dash ? T(tr.dash.at) : '—', null, 'Sự kiện này vào ' + table + ' và được tính ở phễu / thanh toán khi dashboard làm mới.'));
  box.replaceChildren(...steps);
}

// ---------------------------------------------------------------- phát lại
function renderReplay() {
  const R = sim.replayStats, pg = sim.pg, g = sim.gen;
  const key = [R.sent, R.dup, R.late, R.invalid, R.clean, pg.replayConflicts, pg.version].join();
  if (key === seen.replay) return; seen.replay = key;
  $('replay-panel').hidden = false;
  const processed = R.dup + R.late + R.invalid + R.clean, total = R.total;
  const stat = (lbl, val, cls) => el('div', { class: 'stat' }, el('span', { class: 'lbl', text: lbl }), el('span', { class: 'big ' + (cls || ''), text: val }));
  const body = $('replay-body');
  body.replaceChildren(
    el('p', { class: 'hint', text: `Lần phát lại thứ ${R.presses}: bộ sinh gửi lại y hệt ${int(total)} bản ghi của ${dec1(R.windowMin)} phút gần nhất (cùng event_id, sent_at mới) vào cùng topic. Đã gửi ${int(R.sent)}, Spark đã xử lý ${int(processed)} bản (cộng dồn mọi lần phát lại).` }),
    el('div', { class: 'replay-grid' },
      stat('Spark loại trùng (còn trong state)', int(R.dup)),
      stat('Cũ hơn watermark, bị loại', int(R.late)),
      stat('Bản lỗi, vào quarantine lần nữa', int(R.invalid)),
      stat('Lọt qua Spark (sạch)', int(R.clean)),
      stat('ON CONFLICT DO NOTHING bỏ qua', int(pg.replayConflicts)),
      stat('Dòng chèn mới vào PostgreSQL', int(pg.replayInserted), pg.replayInserted ? '' : 'ok')),
    el('div', { class: 'replay-grid' },
      stat('Doanh thu sau giảm giá lúc bấm', moneyFull(R.netAtPress)),
      stat('Doanh thu bây giờ', moneyFull(pg.tot.net)),
      stat('Phần do bản phát lại đóng góp', moneyFull(pg.replayNet), pg.replayNet ? '' : 'ok')),
    el('p', { class: 'hint', text: g.paused ? 'Bộ sinh đang dừng, nên doanh thu bây giờ phải đúng bằng lúc bấm.'
      : 'Doanh thu vẫn tăng vì bộ sinh còn gửi đơn mới. Muốn thấy tổng đứng yên: bấm “Dừng bộ sinh”, chờ lag về 0, rồi mới phát lại.' }),
  );
  if (pg.replayRecovered) body.append(el('p', { class: 'hint', text: `Khi tắt loại trùng (thí nghiệm), ${int(pg.replayRecovered)} bản phát lại của các sự kiện trước đó bị loại vì quá muộn đã được chèn: không còn watermark nào chặn chúng.` }));
}

// ---------------------------------------------------------------- dashboard
function bars(box, items, max) {
  const m = max ?? (d3.max(items, i => d3.sum(i.segments, s => s.value)) || 1);
  const list = el('div', { class: 'bars' });
  for (const it of items) {
    const track = el('div', { class: 'bar-track' });
    it.segments.forEach((s, i) => { if (!s.value) return; const b = el('span', { class: 'bar' + (i === it.segments.length - 1 ? ' end' : '') }); b.style.width = (s.value / m * 46) + '%'; b.style.background = s.color; track.append(b); });
    track.append(el('span', { class: 'bar-val' }, it.value, it.valueSub ? el('span', { class: 'm', text: it.valueSub }) : null));
    list.append(el('div', { class: 'bar-row', title: it.title || null }, el('div', { class: 'bar-label' }, el('span', { class: 'bar-name', text: it.label }), it.meta ? el('span', { class: 'bar-meta' + (it.warn ? ' warn' : ''), text: it.meta }) : null), track));
  }
  box.replaceChildren(list);
}
function renderDash() {
  const s = sim.dash.snap, t = s.totals;
  const kpi = (lbl, val, sub) => el('div', { class: 'kpi' }, el('span', { class: 'lbl', text: lbl }), el('span', { class: 'val', text: val }), el('span', { class: 'sub', text: sub }));
  $('kpis').replaceChildren(
    kpi('Doanh thu sau giảm giá', money(t.net), `Gộp ${money(t.gross)}, giảm giá ${money(t.disc)}`),
    kpi('Đơn hàng hợp lệ', int(t.orders), `Không tính ${int(t.cancelledOrders)} đơn đã hủy`),
    kpi('Sản phẩm đã bán', int(t.units), 'Tổng quantity của dòng hàng placed'),
    kpi('Giá trị đơn trung bình (AOV)', s.aov == null ? '—' : moneyFull(s.aov), 'Doanh thu sau giảm giá ÷ số đơn'),
    kpi('Phiên mua sắm', int(t.sessions), t.funnel[0] ? pct(t.funnel[3] / t.funnel[0]) + ' phiên xem hàng đã thanh toán thành công' : 'Phiên có ít nhất một session_event'));
  renderTop(); renderTrend(); renderFunnel(); renderPay(); renderLatency();
}
function renderTop() {
  const s = sim.dash.snap, P = s.products, box = $('top-chart');
  for (const b of document.querySelectorAll('[data-set-by]')) b.setAttribute('aria-pressed', String(b.dataset.setBy === rankBy));
  for (const x of document.querySelectorAll('[data-by]')) x.hidden = x.dataset.by !== rankBy;
  const rows = sim.catalog.map(p => ({ p, units: P.units[p.i], net: P.net[p.i], orders: P.lines[p.i] })).filter(r => r.units)
    .sort((a, b) => rankBy === 'units' ? b.units - a.units || b.net - a.net || a.p.id.localeCompare(b.p.id) : b.net - a.net || b.units - a.units || a.p.id.localeCompare(b.p.id)).slice(0, 10);
  if (!rows.length) { box.replaceChildren(el('p', { class: 'empty', text: 'Chưa có đơn placed nào trong PostgreSQL.' })); return; }
  bars(box, rows.map(r => ({ label: r.p.name, meta: r.p.id + ' · ' + r.p.cat, segments: [{ value: r[rankBy], color: catColor(r.p.cat) }],
    value: rankBy === 'units' ? int(r.units) : money(r.net), valueSub: rankBy === 'units' ? ' cái · ' + money(r.net) : ' · ' + int(r.units) + ' cái',
    title: `${r.p.name}: ${int(r.units)} cái, ${moneyFull(r.net)}, ${int(r.orders)} đơn` })));
}
function renderTrend() {
  const s = sim.dash.snap, box = $('trend-chart'), n = s.minuteNet.length;
  if (!n) { box.replaceChildren(el('p', { class: 'empty', text: 'Chưa có dòng nào trong sales_minute.' })); return; }
  const first = Math.max(0, n - 180);
  const rows = []; for (let m = first; m < n; m++) rows.push({ t: C.SIM_START + m * MIN, v: s.minuteNet[m], u: s.minuteUnits[m] });
  const W = Math.max(260, box.clientWidth), H = 210;
  const y = d3.scaleLinear([0, d3.max(rows, r => r.v) || 1], [H - 22, 8]).nice();
  const ticks = y.ticks(4), tick = v => int(Math.round(v / 1e6));
  const ml = 10 + 7 * d3.max(ticks, v => tick(v).length);
  const x = d3.scaleUtc([rows[0].t, rows[rows.length - 1].t + MIN], [ml, W - 8]);
  const svg = d3.create('svg').attr('viewBox', `0 0 ${W} ${H}`).attr('height', H).attr('role', 'img').attr('aria-label', 'Doanh thu sau giảm giá theo từng phút');
  for (const [a, b] of s.promo) {
    const x0 = x(Math.max(a, rows[0].t)), x1 = x(Math.min(b ?? s.t, rows[rows.length - 1].t + MIN));
    if (x1 > x0) { svg.append('rect').attr('x', x0).attr('y', 2).attr('width', x1 - x0).attr('height', H - 24).style('fill', 'var(--dash)').style('opacity', 0.1); svg.append('text').attr('x', x0 + 4).attr('y', 14).text('Khuyến mãi'); }
  }
  svg.append('g').selectAll('line').data(ticks).join('line').attr('x1', ml).attr('x2', W - 8).attr('y1', y).attr('y2', y).style('stroke', 'var(--grid)');
  svg.append('g').selectAll('text').data(ticks).join('text').attr('x', ml - 6).attr('y', v => y(v) + 4).attr('text-anchor', 'end').text(tick);
  svg.append('g').selectAll('text').data(x.ticks(W < 480 ? 4 : 7)).join('text').attr('x', x).attr('y', H - 5).attr('text-anchor', 'middle').text(d => fHM(d));
  svg.append('line').attr('x1', ml).attr('x2', W - 8).attr('y1', y(0)).attr('y2', y(0)).style('stroke', 'var(--axis)');
  const mid = r => x(r.t + MIN / 2);
  svg.append('path').datum(rows).attr('d', d3.area().x(mid).y0(y(0)).y1(r => y(r.v))).style('fill', 'var(--dash)').style('opacity', 0.12);
  svg.append('path').datum(rows).attr('d', d3.line().x(mid).y(r => y(r.v))).style('fill', 'none').style('stroke', 'var(--dash)').style('stroke-width', 2);
  const cross = svg.append('line').attr('y1', 4).attr('y2', H - 22).style('stroke', 'var(--muted)').style('opacity', 0);
  const tip = el('div', { class: 'tip', hidden: '' });
  svg.append('rect').attr('x', ml).attr('y', 0).attr('width', W - 8 - ml).attr('height', H - 18).style('fill', 'transparent')
    .on('pointermove', ev => {
      const [px] = d3.pointer(ev), i = Math.max(0, Math.min(rows.length - 1, Math.floor((x.invert(px) - rows[0].t) / MIN))), r = rows[i];
      cross.attr('x1', mid(r)).attr('x2', mid(r)).style('opacity', 1);
      tip.replaceChildren(el('strong', { text: HM(r.t) + '–' + HM(r.t + MIN) }), el('span', { text: 'Doanh thu sau giảm giá: ' + money(r.v) }), el('span', { text: 'Sản phẩm bán: ' + int(r.u) }));
      tip.hidden = false;
      const k = W / box.clientWidth;
      tip.style.left = Math.max(0, Math.min(mid(r) / k + 12, box.clientWidth - tip.offsetWidth)) + 'px'; tip.style.top = Math.max(0, y(r.v) / k - tip.offsetHeight - 8) + 'px';
    })
    .on('pointerleave', () => { cross.style('opacity', 0); tip.hidden = true; });
  box.replaceChildren(svg.node(), tip);
}
function renderFunnel() {
  const f = sim.dash.snap.totals.funnel, box = $('funnel-chart');
  if (!f[0]) { box.replaceChildren(el('p', { class: 'empty', text: 'Chưa có phiên nào trong session_events.' })); return; }
  const labels = ['Xem sản phẩm', 'Thêm vào giỏ', 'Bắt đầu thanh toán', 'Thanh toán thành công'];
  const drops = f.map((v, i) => i ? 1 - v / (f[i - 1] || 1) : -1), maxDrop = Math.max(...drops);
  bars(box, f.map((v, i) => ({ label: labels[i], meta: i ? pct(v / (f[i - 1] || 1)) + ' đi tiếp' + (drops[i] === maxDrop ? ' · rời bỏ nhiều nhất' : '') : 'Điểm bắt đầu', warn: i && drops[i] === maxDrop,
    segments: [{ value: v, color: 'var(--dash)' }], value: int(v), valueSub: ' phiên' })), f[0]);
}
function renderPay() {
  const pay = sim.dash.snap.totals.pay, box = $('pay-chart');
  const rows = C.METHODS.map((m, i) => ({ m, ok: pay[i][0], bad: pay[i][1], n: pay[i][0] + pay[i][1] })).filter(r => r.n).sort((a, b) => b.n - a.n);
  if (!rows.length) { box.replaceChildren(el('p', { class: 'empty', text: 'Chưa có dòng nào trong payments.' })); return; }
  bars(box, rows.map(r => ({ label: METHOD_NAMES[r.m], meta: int(r.n) + ' giao dịch', segments: [{ value: r.ok, color: 'var(--ok)' }, { value: r.bad, color: 'var(--bad)' }], value: pct(r.ok / r.n), valueSub: ' thành công' })));
}
function renderLatency() {
  const L = sim.dash.snap.latency;
  $('lat').replaceChildren(el('div', { class: 'lat-nums' },
    el('span', null, 'p50 ', el('b', { text: L.p50 == null ? '—' : secs(L.p50) })), el('span', null, 'p95 ', el('b', { text: L.p95 == null ? '—' : secs(L.p95) })),
    el('span', null, 'lớn nhất ', el('b', { text: L.n ? secs(L.max) : '—' })), el('span', null, 'trên ', el('b', { text: int(L.n) }), ' dòng')));
  const box = $('lat-chart'), rows = L.batches.filter(b => b.avg != null);
  if (!rows.length) { box.replaceChildren(); return; }
  const W = Math.max(260, box.clientWidth), H = 110;
  const y = d3.scaleLinear([0, d3.max(rows, r => r.max) || 1], [H - 18, 6]).nice(), ticks = y.ticks(3);
  const bw = (W - 40) / Math.max(rows.length, 20);
  const svg = d3.create('svg').attr('viewBox', `0 0 ${W} ${H}`).attr('height', H).attr('role', 'img').attr('aria-label', 'Độ trễ trung bình và lớn nhất của các batch gần nhất');
  svg.append('g').selectAll('line').data(ticks).join('line').attr('x1', 36).attr('x2', W).attr('y1', y).attr('y2', y).style('stroke', 'var(--grid)');
  svg.append('g').selectAll('text').data(ticks).join('text').attr('x', 30).attr('y', v => y(v) + 4).attr('text-anchor', 'end').text(v => int(v / 1000) + ' s');
  svg.append('g').selectAll('rect').data(rows).join('rect').attr('x', (r, i) => 40 + i * bw).attr('width', Math.max(1, bw - 2)).attr('y', r => y(r.avg)).attr('height', r => y(0) - y(r.avg)).style('fill', 'var(--pg)');
  svg.append('g').selectAll('line.mx').data(rows).join('line').attr('x1', (r, i) => 40 + i * bw).attr('x2', (r, i) => 40 + i * bw + Math.max(1, bw - 2)).attr('y1', r => y(r.max)).attr('y2', r => y(r.max)).style('stroke', 'var(--fg)').style('stroke-width', 1.5);
  svg.append('text').attr('x', 40).attr('y', H - 4).text('40 batch gần nhất: cột = trung bình, vạch = lớn nhất');
  box.replaceChildren(svg.node());
}
function renderRules() {
  const res = sim.pg.mineRules(), box = $('rules'), cat = sim.catalog;
  if (!res.n) { box.replaceChildren(el('p', { class: 'empty', text: 'Chưa có đơn placed nào có từ 2 sản phẩm.' })); return; }
  const top = res.rules.slice(0, 8);
  box.replaceChildren(el('p', { class: 'hint', text: `Lúc ${T(sim.now)}: ${int(res.n)} giỏ, ${int(res.rules.length)} luật qua ngưỡng. 7 cặp được cài sẵn trong bộ sinh nên đứng đầu theo lift.` }),
    el('div', { class: 'table-wrap' }, el('table', { class: 'tbl' },
      el('thead', null, el('tr', null, th('Nếu đơn có'), th('Thường có thêm'), th('Độ tin cậy', 'num'), th('Lift', 'num'), th('Support', 'num'))),
      el('tbody', null, ...top.map(r => el('tr', null, td(cat[r.a].name), td(cat[r.b].name), td(pct(r.confidence), 'num'), td(dec1(r.lift) + '×', 'num'), td(pct(r.support), 'num')))))));
}

// ---------------------------------------------------------------- kiểm tra
function renderCheck() {
  const c = sim.check(), line = $('check-line');
  line.textContent = c.ok ? `Kiểm tra: ${c.passed}/${c.total} bất biến đúng (lúc ${T(c.at)})` : `Kiểm tra: ${c.total - c.passed} bất biến SAI (lúc ${T(c.at)})`;
  line.classList.toggle('fail', !c.ok);
  $('check-tbl').replaceChildren(el('thead', null, el('tr', null, th('Bất biến'), th('Kết quả'), th('Chi tiết'))),
    el('tbody', null, ...c.checks.map(x => el('tr', null, td(x.name), td(x.ok ? 'đúng' : 'SAI', x.ok ? 'ok' : 'bad'), td(x.detail)))));
  if (!c.ok) console.error('Bất biến sai', c.checks.filter(x => !x.ok));
}

// ---------------------------------------------------------------- điều khiển
function act(fn) { return (...a) => { fn(...a); dirty = true; lastFast = 0; }; }
$('btn-run').addEventListener('click', act(() => { running = !running; started = true; lastWall = performance.now(); }));
$('btn-reset').addEventListener('click', act(() => { running = false; started = false; make(); }));
$('rate').addEventListener('input', act(() => { sim.rate = +$('rate').value; $('rate-val').textContent = $('rate').value + '/giây'; }));
for (const b of document.querySelectorAll('[data-speed]')) b.addEventListener('click', act(() => {
  speed = +b.dataset.speed; for (const x of document.querySelectorAll('[data-speed]')) x.setAttribute('aria-pressed', String(x === b));
}));
$('seed').addEventListener('change', act(() => { running = false; started = false; make(); sim.msg('Seed mới: mô phỏng bắt đầu lại từ đầu.'); }));
$('btn-spark').addEventListener('click', act(() => { const sp = sim.spark; if (sp.state === 'running') sp.stop(); else sp.start(sim.now); }));
$('btn-crash').addEventListener('click', act(() => { sim.spark.crashNext = true; sim.msg('Batch tiếp theo sẽ sập ngay sau khi commit PostgreSQL, trước khi ghi commits/ vào checkpoint.', 'bad'); }));
$('btn-replay').addEventListener('click', act(() => { if (!sim.replay()) sim.msg('Chưa có bản ghi nào để phát lại.'); }));
$('btn-promo').addEventListener('click', act(() => { const on = !sim.gen.promo; sim.gen.setPromo(on, sim.now); sim.msg(on ? 'Bật khuyến mãi: lượt truy cập ×2,5, chuyển đổi ×1,3, giảm giá 20% cho phiên mới.' : 'Tắt khuyến mãi.'); }));
$('btn-noise').addEventListener('click', act(() => { const on = !sim.gen.noisy; sim.gen.setNoisy(on); sim.msg(on ? 'Tăng lỗi dữ liệu ×5: trùng 10%, đến muộn 10%, lỗi 2,5%, định dạng bẩn 15%.' : 'Tỷ lệ lỗi dữ liệu trở lại bình thường.'); }));
$('btn-gen').addEventListener('click', act(() => { const on = !sim.gen.paused; sim.gen.setPaused(on, sim.now); sim.msg(on ? 'Bộ sinh dừng gửi sự kiện mới (phát lại vẫn gửi được).' : 'Bộ sinh gửi tiếp.'); }));
$('chk-dedup').addEventListener('change', act(() => { sim.spark.dedup = !$('chk-dedup').checked; sim.msg(sim.spark.dedup ? 'Bật lại dropDuplicatesWithinWatermark.' : 'Thí nghiệm: Spark không còn loại trùng hay loại bản muộn; chỉ còn ON CONFLICT ở PostgreSQL.', sim.spark.dedup ? null : 'bad'); }));
for (const b of document.querySelectorAll('[data-slot]')) b.addEventListener('click', act(() => { slotTab = +b.dataset.slot; renderTrace(); }));
$('btn-trace').addEventListener('click', act(() => { sim.tracer.request(slotTab); }));
$('chk-dirty').addEventListener('change', act(() => { sim.tracer.preferDirty = $('chk-dirty').checked; if (!sim.tracer.slots[1] || !sim.tracer.slots[1].commit) sim.tracer.request(1); }));
for (const b of document.querySelectorAll('[data-set-by]')) b.addEventListener('click', () => { rankBy = b.dataset.setBy; renderTop(); });
$('btn-rules').addEventListener('click', renderRules);
let lastW = window.innerWidth;
window.addEventListener('resize', () => { if (Math.abs(window.innerWidth - lastW) < 8) return; lastW = window.innerWidth; clearTimeout(window.__rz); window.__rz = setTimeout(() => { renderDash(); dirty = true; lastFast = 0; }, 150); });
matchMedia('(prefers-color-scheme: dark)').addEventListener('change', () => { readColors(); dirty = true; });

make();
renderFast(); renderOnChange(); renderCheck();
requestAnimationFrame(t => { lastWall = t; frame(t); });
})();
