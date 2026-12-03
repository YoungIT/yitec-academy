import { useState } from "react";
import { api, num, REASONS } from "./lib.js";

// Nút gọi API: hiện trạng thái bận và lỗi ngay cạnh nút
function useAction() {
  const [busy, setBusy] = useState(false);
  const [msg, setMsg] = useState(null);
  const run = async (fn) => {
    setBusy(true); setMsg(null);
    try { const r = await fn(); setMsg(r?.detail ? { ok: true, text: r.detail } : null); return r; }
    catch (e) { setMsg({ ok: false, text: e.message }); }
    finally { setBusy(false); }
  };
  const view = msg && <div className={msg.ok ? "okmsg" : "err"}>{msg.text}</div>;
  return [run, busy, view];
}

// ---------------------------------------------------------------- a. Bộ sinh JSON
function GeneratorTab({ s, runId, disabled }) {
  const [total, setTotal] = useState(2000);
  const [rateV, setRateV] = useState(200);
  const [duration, setDuration] = useState(0);
  const [act, busy, msg] = useAction();
  const g = s?.generator || {};
  const running = g.job?.running;
  const start = (body) => act(() => api(`/api/runs/${runId}/generator/start`, body));
  return (
    <div>
      <p className="hint">Dùng lại bộ sinh kịch bản của dự án (cùng seed, có nhiễu: trùng, muộn, sai định dạng).
        Mỗi lần gửi lấy <b>tiếp</b> các sự kiện kế tiếp của kịch bản, không phát lại từ đầu.</p>
      <div className="form">
        <label>Tổng số sự kiện <input type="number" min={0} value={total} onChange={(e) => setTotal(e.target.value)} /> <small>0 = không giới hạn</small></label>
        <label>Tốc độ (bản ghi/giây) <input type="number" min={0} value={rateV} onChange={(e) => setRateV(e.target.value)} /> <small>0 = nhanh nhất</small></label>
        <label>Thời lượng tối đa (giây) <input type="number" min={0} value={duration} onChange={(e) => setDuration(e.target.value)} /> <small>0 = không giới hạn</small></label>
      </div>
      <div className="btns">
        <button className="primary" disabled={disabled || busy || running}
                onClick={() => start({ total: Number(total), rate: Number(rateV), duration: Number(duration) })}>▶ Bắt đầu gửi</button>
        <button disabled={disabled || busy || !running} onClick={() => act(() => api(`/api/runs/${runId}/generator/stop`, {}))}>■ Dừng</button>
      </div>
      <div className="btns">
        <span className="hint">Gửi nhanh:</span>
        {[1, 100, 1000].map((n) => (
          <button key={n} disabled={disabled || busy || running} onClick={() => start({ total: n, rate: 0, duration: 0 })}>
            +{num(n)}</button>))}
      </div>
      {msg}
      <div className="status">
        {running ? <>Đang gửi: <b>{num(g.job.sent)}</b>{g.job.target ? ` / ${num(g.job.target)}` : ""} ở {g.job.rate || "tối đa"}/s</> : "Không gửi."}
        {" "}Vị trí trong kịch bản: <b>{num(g.position)}</b>
      </div>
      <KindCounts byKind={g.by_kind} />
      {g.last_record && <details><summary>Bản ghi gần nhất</summary>
        <pre className="json">{typeof g.last_record === "string" ? g.last_record : JSON.stringify(g.last_record, null, 1)}</pre></details>}
    </div>
  );
}

const KIND_LABEL = {
  event: "hợp lệ", dirty: "bẩn (sửa được)", duplicate: "trùng", late: "muộn", malformed: "sai định dạng",
  special_order: "đơn hợp lệ (nút)", special_duplicate: "trùng (nút)", special_late: "muộn (nút)",
  special_malformed: "JSON hỏng (nút)", special_unknown_product: "SP lạ (nút)", custom: "JSON tùy chỉnh",
};

function KindCounts({ byKind }) {
  const e = Object.entries(byKind || {});
  if (!e.length) return null;
  return <div className="chips">{e.map(([k, v]) => <span key={k} className="chip">{KIND_LABEL[k] || k}: <b>{num(v)}</b></span>)}</div>;
}

// ---------------------------------------------------------------- b. Sự kiện đặc biệt
function SpecialTab({ s, runId, disabled }) {
  const [act, busy, msg] = useAction();
  const st = s?.pg?.status || {};
  const inv = Object.fromEntries((s?.pg?.invalid_by_reason || []).map((r) => [r.reason, r.n]));
  const items = [
    ["valid_order", "Một đơn hợp lệ", "1 dòng hàng + thanh toán thành công", "Đơn hợp lệ", s?.pg?.kpis?.orders],
    ["duplicate", "Bản trùng", "gửi lại event_id vừa gửi", "Trùng bị loại (Spark + PG)", (st.spark_duplicates ?? 0) + (st.pg_duplicates ?? 0)],
    ["late", "Sự kiện muộn", "event_time cũ hơn watermark", "Muộn bị loại", st.dropped_late],
    ["malformed", "JSON hỏng", "chuỗi JSON bị cắt cụt", "malformed_json", inv.malformed_json ?? 0],
    ["unknown_product", "Sản phẩm lạ", "product_id P999", "unknown_product", inv.unknown_product ?? 0],
  ];
  return (
    <div>
      <p className="hint">Mỗi nút gửi đúng một trường hợp vào topic. Theo dõi bộ đếm bên phải thay đổi sau micro-batch kế tiếp
        (streaming phải đang chạy; “muộn” chỉ bị loại ở streaming vì batch không dùng watermark).</p>
      <table className="special">
        <tbody>
          {items.map(([kind, label, desc, counter, val]) => (
            <tr key={kind}>
              <td><button disabled={disabled || busy} onClick={() => act(() => api(`/api/runs/${runId}/special`, { kind }))}>{label}</button></td>
              <td className="hint">{desc}</td>
              <td className="counter"><small>{counter}</small><b>{num(val)}</b></td>
            </tr>))}
        </tbody>
      </table>
      {msg}
    </div>
  );
}

// ---------------------------------------------------------------- c. JSON tùy chỉnh
function CustomTab({ s, runId, disabled }) {
  const [text, setText] = useState("");
  const [lines, setLines] = useState(null);
  const [includeInvalid, setIncludeInvalid] = useState(false);
  const [act, busy, msg] = useAction();
  const sample = () => {
    const t = s?.generator?.max_event_time || new Date().toISOString();
    const id = () => crypto.randomUUID();
    const base = { run_id: runId, event_time: t, session_id: "S-custom-1" };
    setText([
      { ...base, event_id: id(), event_type: "view", product_id: "P011", status: "ok" },
      { ...base, event_id: id(), event_type: "order", order_id: "O-custom-1", product_id: "P011", quantity: 2, unit_price: 99000, discount_amount: 0, status: "placed" },
      { ...base, event_id: id(), event_type: "payment", order_id: "O-custom-1", payment_method: "card", status: "success" },
      { ...base, event_id: id(), event_type: "order", order_id: "O-custom-2", product_id: "P011", quantity: -1, unit_price: 99000, status: "placed" },
    ].map((o) => JSON.stringify(o)).join("\n"));
    setLines(null);
  };
  const upload = (e) => { const f = e.target.files[0]; if (f) f.text().then((t) => { setText(t); setLines(null); }); };
  const check = () => act(async () => { const r = await api(`/api/runs/${runId}/custom/validate`, { text }); setLines(r.lines); });
  const send = () => act(async () => { const r = await api(`/api/runs/${runId}/custom/send`, { text, include_invalid: includeInvalid }); return r; });
  const bad = lines?.filter((l) => l.reason).length ?? 0;
  return (
    <div>
      <p className="hint">Mỗi dòng một bản ghi JSON. Kiểm tra trước theo đúng các luật của Spark (transform.py);
        trùng lặp và đến muộn chỉ biết được khi Spark xử lý.</p>
      <textarea rows={7} value={text} onChange={(e) => { setText(e.target.value); setLines(null); }}
                placeholder='{"event_id": "...", "run_id": "...", "event_type": "view", ...}' />
      <div className="btns">
        <button onClick={sample} disabled={disabled}>Chèn mẫu</button>
        <label className="file">Tải tệp .jsonl<input type="file" accept=".json,.jsonl,.txt" onChange={upload} /></label>
        <button onClick={check} disabled={disabled || busy || !text.trim()}>Kiểm tra</button>
        <button className="primary" onClick={send} disabled={disabled || busy || !lines || (lines.length === bad && !includeInvalid)}>Gửi vào Kafka</button>
      </div>
      <label className="check"><input type="checkbox" checked={includeInvalid} onChange={(e) => setIncludeInvalid(e.target.checked)} />
        Gửi cả dòng không hợp lệ (để xem chúng vào vùng cách ly)</label>
      {msg}
      {lines && <div className="lines">
        <div className="status">{lines.length - bad} dòng hợp lệ · {bad} dòng không hợp lệ</div>
        {lines.slice(0, 50).map((l) => (
          <div key={l.line_no} className={`line ${l.reason ? "bad" : "good"}`}>
            <span>#{l.line_no}</span><span>{l.reason ? `${REASONS[l.reason] || l.reason} (${l.reason})` : "hợp lệ"}</span>
          </div>))}
      </div>}
    </div>
  );
}

// ---------------------------------------------------------------- d. Nguồn cơ sở dữ liệu
function DbTab({ s, runId, disabled }) {
  const [n, setN] = useState(5);
  const [act, busy, msg] = useAction();
  const c = s?.cdc || {};
  const post = (path, body) => act(() => api(`/api/runs/${runId}/db/${path}`, body));
  return (
    <div>
      <p className="hint">Bảng nguồn kiểu OLTP <code>shop_src.orders</code> + <code>order_items</code> trong cùng PostgreSQL.
        Connector là <b>polling CDC</b> (không phải Debezium): mỗi giây quét các dòng có <code>(updated_at, order_id)</code> lớn hơn
        vị trí đã lưu, đổi thành sự kiện <code>order</code>/<code>payment</code> rồi gửi vào topic.</p>
      <p className="hint warn">Sự kiện CDC dùng giờ thật (updated_at), còn bộ sinh dùng giờ mô phỏng. Nên dùng một lần chạy riêng cho nguồn DB,
        nếu không watermark sẽ nhảy lên và sự kiện mô phỏng bị coi là muộn. Hủy đơn sau khi đặt chỉ thêm dòng “cancelled”:
        pipeline chỉ ghi thêm (append-only) nên doanh thu đã tính không bị trừ (xem “Giới hạn đã biết” trong README).</p>
      <div className="btns">
        <label>N <input type="number" min={1} max={1000} value={n} onChange={(e) => setN(e.target.value)} style={{ width: 70 }} /></label>
        <button disabled={disabled || busy} onClick={() => post("insert", { n: Number(n) })}>INSERT N đơn</button>
      </div>
      <div className="btns">
        <button disabled={disabled || busy} onClick={() => post("update", { action: "pay_success", n: Number(n) })}>Thanh toán thành công N đơn</button>
        <button disabled={disabled || busy} onClick={() => post("update", { action: "pay_failed", n: Number(n) })}>Thanh toán lỗi</button>
        <button disabled={disabled || busy} onClick={() => post("update", { action: "cancel", n: Number(n) })}>Hủy N đơn</button>
      </div>
      <div className="btns">
        <button className={c.enabled ? "" : "primary"} disabled={disabled || busy}
                onClick={() => post("connector", { enabled: !c.enabled })}>{c.enabled ? "■ Tắt connector" : "▶ Bật connector"}</button>
      </div>
      {msg}
      {c.ok ? <table className="kvtable"><tbody>
        <tr><td>Connector</td><td><b>{c.enabled ? "đang quét mỗi 1 giây" : "tắt"}</b></td></tr>
        <tr><td>Vị trí (high-watermark)</td><td className="mono small">{c.position_updated_at ? `${c.position_updated_at.slice(0, 23)} · ${c.position_order_id}` : "chưa chụp"}</td></tr>
        <tr><td>Dòng nguồn của lần chạy</td><td>{num(c.source_rows)} (chờ thanh toán: {num(c.pending_orders)})</td></tr>
        <tr><td>Đã chụp / sự kiện đã gửi</td><td>{num(c.rows_captured)} / {num(c.events_produced)}</td></tr>
        <tr><td>Độ trễ connector</td><td>{num(c.lag_rows)} dòng chưa chụp{c.lag_rows ? `, cũ nhất ${c.lag_seconds.toFixed(1)} s` : ""}</td></tr>
      </tbody></table> : <div className="unavail">PostgreSQL không truy cập được: {c.error}</div>}
    </div>
  );
}

const TABS = [["gen", "Bộ sinh JSON", GeneratorTab], ["special", "Sự kiện đặc biệt", SpecialTab],
  ["custom", "JSON tùy chỉnh", CustomTab], ["db", "Nguồn DB", DbTab]];

export function SourcePanel(props) {
  const [tab, setTab] = useState(() => new URLSearchParams(location.search).get("tab") || "gen");
  const Tab = TABS.find((t) => t[0] === tab)[2];
  return (
    <section className="card">
      <h2>1 · Nguồn dữ liệu</h2>
      <div className="tabs">{TABS.map(([id, label]) => (
        <button key={id} className={tab === id ? "on" : ""} onClick={() => setTab(id)}>{label}</button>))}</div>
      <Tab {...props} />
    </section>
  );
}

// ---------------------------------------------------------------- Xử lý: streaming / batch
export function ProcessingPanel({ s, runId, disabled }) {
  const [act, busy, msg] = useAction();
  const [mode, setMode] = useState("all");
  const [range, setRange] = useState({});
  const running = (s?.jobs?.running || {})[runId] || [];
  const streaming = running.includes("stream");
  const batching = running.includes("batch");
  const parts = s?.kafka?.partitions || [];
  const m = s?.master || {};
  const free = m.ok ? m.cores - m.coresused : null;
  const batchApp = (s?.apps?.apps || []).find((a) => a.name.startsWith("ecommerce-kafka-batch-"));
  const res = s?.batch?.result;

  const startBatch = () => {
    let body = {};
    if (mode === "range") {
      const st = {}, en = {};
      for (const p of parts) {
        st[p.partition] = Number(range[`s${p.partition}`] ?? p.start);
        en[p.partition] = Number(range[`e${p.partition}`] ?? p.end);
      }
      body = { starting: st, ending: en };
    }
    return act(() => api(`/api/runs/${runId}/batch/start`, body));
  };

  return (
    <section className="card">
      <h2>2 · Xử lý</h2>
      <p className="hint">Cụm Spark: {m.ok ? <><b>{free}</b> / {m.cores} lõi trống</> : "không truy cập được"}. Mỗi job dùng 2 lõi.</p>
      <div className="mode">
        <h3>Streaming <span className={`badge ${streaming ? "on" : ""}`}>{streaming ? "đang chạy" : "dừng"}</span></h3>
        <p className="hint">sales_streaming.py: micro-batch 5 giây, watermark 10 phút, checkpoint riêng của lần chạy.</p>
        <div className="btns">
          <button className="primary" disabled={disabled || busy || streaming} onClick={() => act(() => api(`/api/runs/${runId}/stream/start`, {}))}>▶ Chạy streaming</button>
          <button disabled={disabled || busy || !streaming} onClick={() => act(() => api(`/api/runs/${runId}/stream/stop`, {}))}>■ Dừng (giữ checkpoint)</button>
        </div>
        {s?.stream_log?.length > 0 && <details><summary>Log streaming</summary><pre className="log">{s.stream_log.join("\n")}</pre></details>}
      </div>
      <div className="mode">
        <h3>Batch <span className={`badge ${batching ? "on" : ""}`}>{batching ? "đang chạy" : "rảnh"}</span></h3>
        <p className="hint">kafka_batch_ingest.py: đọc topic trong khoảng offset cố định, cùng transform và cùng đường ghi
          HDFS/PostgreSQL với streaming. Chạy lại không nhân đôi (ON CONFLICT).</p>
        <label className="check"><input type="radio" checked={mode === "all"} onChange={() => setMode("all")} /> Toàn bộ topic (earliest → latest)</label>
        <label className="check"><input type="radio" checked={mode === "range"} onChange={() => setMode("range")} /> Khoảng offset tự chọn</label>
        {mode === "range" && <table className="range"><thead><tr><th>Partition</th><th>Từ</th><th>Đến (không gồm)</th></tr></thead><tbody>
          {parts.map((p) => (<tr key={p.partition}><td>P{p.partition}</td>
            <td><input type="number" min={p.start} max={p.end} value={range[`s${p.partition}`] ?? p.start}
                       onChange={(e) => setRange({ ...range, [`s${p.partition}`]: e.target.value })} /></td>
            <td><input type="number" min={p.start} max={p.end} value={range[`e${p.partition}`] ?? p.end}
                       onChange={(e) => setRange({ ...range, [`e${p.partition}`]: e.target.value })} /></td></tr>))}
        </tbody></table>}
        <div className="btns">
          <button className="primary" disabled={disabled || busy || batching} onClick={startBatch}>▶ Chạy batch</button>
        </div>
        {batchApp && <div className="status">Ứng dụng {batchApp.id}: job xong {batchApp.jobs.SUCCEEDED}, đang chạy {batchApp.jobs.RUNNING}
          {batchApp.active_stages.map((st) => <div key={st.id} className="progress"><span>stage {st.id}: {st.done}/{st.tasks} task</span>
            <div className="bar"><div style={{ width: `${(st.done / Math.max(1, st.tasks)) * 100}%` }} /></div></div>)}</div>}
        {res && <div className="result">
          <b>Kết quả batch #{res.batch_id}</b> <small>({res.finished_at?.slice(11, 19)} UTC)</small>
          <div>Đọc {num(res.messages_read)} bản ghi Kafka → {num(res.valid_unique)} sự kiện hợp lệ (đã loại trùng)</div>
          <div>Chèn mới: {num(res.inserted.order_lines)} dòng hàng, {num(res.inserted.payments)} thanh toán, {num(res.inserted.session_events)} sự kiện phiên</div>
          <div>Đã có sẵn (bỏ qua): <b>{num(res.already_present)}</b> · không hợp lệ: {num(Object.values(res.invalid).reduce((a, b) => a + b, 0))}</div>
          <div className="mono small">{Object.entries(res.kafka_ranges).map(([p, r]) => `P${p}: ${r.from}→${r.to}`).join("  ")}</div>
        </div>}
        {s?.batch?.log?.length > 0 && <details><summary>Log batch</summary><pre className="log">{s.batch.log.join("\n")}</pre></details>}
      </div>
      {msg}
    </section>
  );
}
