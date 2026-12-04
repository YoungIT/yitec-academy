import { useEffect, useState } from "react";
import { api, bytes, num, rate, REASONS, time, vnd } from "./lib.js";
import Delta from "./Delta.jsx";

const Unavailable = ({ b }) => <div className="unavail" title={b?.error}>Không truy cập được{b?.error ? `: ${b.error}` : ""}</div>;
const Waiting = () => <div className="unavail">Đang tải…</div>;

function block(b, render) {
  if (!b) return <Waiting />;
  if (!b.ok) return <Unavailable b={b} />;
  return render(b);
}

// Khối chi tiết: thu gọn mặc định
const Fold = ({ title, children }) => (
  <details className="card fold"><summary><h2>{title}</h2></summary>{children}</details>);

// ---------------------------------------------------------------- Kafka: mỗi partition là một log chỉ ghi thêm
const ZOOM = 15, FREE = 5;   // ô phóng to: 15 offset cuối đang chiếm + 5 chỗ trống sau end
const pct = (v, total) => `${total ? (v / total) * 100 : 0}%`;

function retentionText(ms) {
  if (ms === null || ms === undefined) return "retention 7 ngày";
  if (ms < 0) return "retention vô hạn";
  return ms % 86400000 === 0 ? `retention ${ms / 86400000} ngày` : `retention ${num(Math.round(ms / 3600000))} giờ`;
}

function PartitionLog({ p, batch, retentionMs }) {
  const read = p.consumer !== null && p.consumer !== undefined;
  const pos = read ? Math.min(Math.max(p.consumer, p.start), p.end) : p.start;   // streaming đã đọc tới đây
  const done = pos - p.start, waiting = p.end - pos;
  const cls = (o) => (o >= p.end ? "zc free" : read && o < p.consumer ? "zc done"
    : batch && o >= batch.from && o < batch.to ? "zc batch" : "zc pending");
  const first = Math.max(p.start, p.end - ZOOM);
  const cells = [];
  for (let o = first; o < p.end + FREE; o++) cells.push(o);
  return (
    <div className="plog">
      <b>P{p.partition}</b>
      <div className="pbar-wrap">
        <div className="pbar">
          {p.start > 0 && <div className="seg deleted" style={{ left: 0, width: pct(p.start, p.end) }} title={`đã xoá (retention): offset 0–${num(p.start - 1)}`} />}
          <div className="seg done" style={{ left: pct(p.start, p.end), width: pct(done, p.end) }} title={`đã xử lý (streaming): ${num(done)}`} />
          <div className="seg wait" style={{ left: pct(pos, p.end), width: pct(waiting, p.end) }} title={`chờ xử lý: ${num(waiting)}`} />
          {batch && <div className="seg batch" style={{ left: pct(batch.from, p.end), width: pct(Math.min(batch.to, p.end) - batch.from, p.end) }}
                         title={`batch gần nhất: ${num(batch.from)}–${num(batch.to - 1)}`} />}
        </div>
        <div className="pend" title={`ghi tiếp tại offset ${num(p.end)}`} />
        <div className="pfree" title="Sau end là chỗ trống không giới hạn">trống</div>
      </div>
      <div className="zoom">
        {cells.map((o) => <span key={o} className={cls(o)} title={o >= p.end ? `offset ${num(o)} (trống)` : `offset ${num(o)}`} />)}
      </div>
      <span />
      <div className="pcap" title={`${retentionMs === null || retentionMs === undefined ? "Không đọc được retention.ms của topic; dùng mặc định của broker (168 giờ). " : ""}Kafka không có số ô cố định; đọc không giải phóng chỗ; chỉ retention xoá bản ghi cũ ở đầu log.`}>
        {p.end > p.start
          ? <><b>{num(p.start)} – {num(p.end - 1)}</b> ({num(p.end - p.start)}<Delta value={p.end - p.start} /> bản ghi)</>
          : "trống"}
        {" "}· đã xử lý <b>{num(done)}</b><Delta value={done} />
        {" "}· chờ <b className={waiting ? "bad-text" : ""}>{num(waiting)}</b><Delta value={waiting} />
        {" "}· ghi tiếp tại <b>{num(p.end)}</b><Delta value={p.end} />
        {batch && <>{" "}· batch gần nhất {batch.to > batch.from
          ? <>{num(batch.from)} – {num(batch.to - 1)} ({num(batch.to - batch.from)}<Delta value={batch.to - batch.from} />)</> : "trống"}</>}
        {" "}· {rate(p.in_rate)}<Delta value={p.in_rate} format={rate} min={0.1} />
        {" "}· {retentionText(retentionMs)}
      </div>
      <small className="zoom-label">{p.end > p.start ? `${num(p.end - first)} offset cuối: ${num(first)}–${num(p.end - 1)}` : "chưa có bản ghi"}</small>
    </div>
  );
}

function Inspector({ runId }) {
  const [data, setData] = useState(null);
  const [err, setErr] = useState(null);
  const load = () => api(`/api/runs/${encodeURIComponent(runId)}/kafka/tail?n=5`).then((d) => { setData(d); setErr(null); }, (e) => setErr(e.message));
  useEffect(() => { setData(null); }, [runId]);
  const rows = data ? Object.values(data.partitions).flat().sort((a, b) => b.timestamp - a.timestamp) : [];
  return (
    <div className="inspector">
      <div className="btns"><button onClick={load}>Xem 5 bản ghi cuối mỗi partition</button></div>
      {err && <div className="err">{err}</div>}
      {data && <table className="msgs"><thead><tr><th>P</th><th>offset</th><th>key</th><th>value</th></tr></thead><tbody>
        {rows.map((m) => (<tr key={`${m.partition}-${m.offset}`}><td>{m.partition}</td><td>{m.offset}</td>
          <td className="mono small">{m.key || "∅"}</td><td className="mono small val" title={m.value}>{m.value}</td></tr>))}
        {!rows.length && <tr><td colSpan={4}>Topic chưa có bản ghi.</td></tr>}
      </tbody></table>}
    </div>
  );
}

export function KafkaPanel({ s, runId }) {
  return (
    <section className="card">
      <h2>Kafka <small>{s?.kafka?.topic}</small></h2>
      {block(s?.kafka, (k) => !k.exists ? <div className="unavail">Topic chưa tồn tại (chưa prepare).</div> : <>
        <div className="legend" title="Vị trí streaming lấy từ checkpoint offsets/ trên HDFS; ô bên phải là các offset cuối và chỗ trống sau end">
          <span className="sw k-done" /> đã xử lý <span className="sw k-batch" /> batch gần nhất <span className="sw k-pending" /> chờ
          <span className="sw k-free" /> trống
          <span>· Vào <b>{rate(k.in_rate)}</b><Delta value={k.in_rate} format={rate} min={0.1} />
            {" "}· Spark đọc <b>{rate(k.consumed_rate)}</b><Delta value={k.consumed_rate} format={rate} min={0.1} /></span></div>
        {k.partitions.map((p) => <PartitionLog key={p.partition} p={p} batch={s?.batch?.result?.kafka_ranges?.[p.partition]} retentionMs={k.retention_ms} />)}
      </>)}
      <Inspector runId={runId} />
    </section>
  );
}

// ---------------------------------------------------------------- Spark
export function TimelinePanel({ s }) {
  return <Fold title="Micro-batch (pipeline_batches)">{block(s?.pg, (p) => <BatchTimeline batches={p.batches} />)}</Fold>;
}

function BatchTimeline({ batches }) {
  if (!batches?.length) return <div className="unavail">Chưa có micro-batch nào được ghi vào pipeline_batches.</div>;
  const max = Math.max(1, ...batches.map((b) => b.n_rows));
  const W = 560, H = 90, bw = W / Math.max(batches.length, 20);
  const last = [...batches].reverse().find((b) => b.n_rows > 0) || batches[batches.length - 1];
  return (
    <div>
      <svg viewBox={`0 0 ${W} ${H + 14}`} className="timeline">
        {batches.map((b, i) => {
          const h = Math.max(1, (b.n_rows / max) * H);
          const c = b.n_rows - b.n_conflicts;
          return (<g key={`${b.query_name}-${b.batch_id}`}>
            <rect x={i * bw + 1} y={H - h} width={bw - 2} height={h} className={b.query_name === "batch" ? "bar-batch" : "bar-stream"} />
            <rect x={i * bw + 1} y={H - (c / max) * H} width={bw - 2} height={(c / max) * H} className="bar-new" />
            <title>{`${b.query_name} #${b.batch_id}: ${b.n_rows} dòng, mới ${c}, trùng ${b.n_conflicts}, ghi ${Number(b.duration_s).toFixed(2)} s` +
              (b.latency_p50_s !== null ? `, độ trễ p50 ${Number(b.latency_p50_s).toFixed(1)} s` : "")}</title>
          </g>);
        })}
        <line x1={0} x2={W} y1={H} y2={H} className="axis" />
        <text x={0} y={H + 12} className="tiny">cũ</text><text x={W - 22} y={H + 12} className="tiny">mới</text>
      </svg>
      <div className="legend"><span className="sw new" /> dòng chèn mới <span className="sw stream" /> trùng (streaming) <span className="sw batch" /> trùng (batch)</div>
      <table className="kvtable small"><tbody><tr>
        <td>Batch cuối có dữ liệu</td><td><b>{last.query_name} #{last.batch_id}</b></td>
        <td>dòng</td><td><b>{num(last.n_rows)}</b></td>
        <td>ghi</td><td><b>{Number(last.duration_s).toFixed(2)} s</b></td>
        <td>độ trễ p50</td><td><b>{last.latency_p50_s !== null ? `${Number(last.latency_p50_s).toFixed(1)} s` : "—"}</b></td>
      </tr></tbody></table>
    </div>
  );
}

export function SparkPanel({ s }) {
  return (
    <Fold title="Spark">
      {block(s?.master, (m) => <>
        <div className="workers">{m.workers.map((w) => (
          <div key={w.id} className="worker" title={w.id}>
            <span>{w.host}</span>
            <div className="cores">{Array.from({ length: w.cores }, (_, i) => <span key={i} className={i < w.coresused ? "core used" : "core"} />)}</div>
            <small>{w.state}</small>
          </div>))}</div>
        <div className="apps">{m.activeapps.map((a) => (
          <div key={a.id} className={`app-row ${a.name.endsWith(`-${s.run_id}`) ? "mine" : ""}`}>
            <span className="mono small">{a.name}</span><span>{a.cores} lõi</span><span>{Math.round(a.duration / 1000)} s</span></div>))}
          {!m.activeapps.length && <div className="unavail">Không có ứng dụng nào đang chạy.</div>}</div>
      </>)}
      {s?.apps?.ok && s.apps.apps.map((a) => (
        <div key={a.id} className="appdetail">
          <div><b>{a.name}</b> <small>(UI cổng {a.port})</small> · job đang chạy: {a.running_jobs}{" "}
            · executor: {a.executors.map((e) => `${e.host.split(":")[0]} (${e.done} task)`).join(", ")}</div>
          {a.active_stages.map((st) => <div key={st.id} className="progress"><span>stage {st.id} {st.name.slice(0, 40)}: {st.done}/{st.tasks}</span>
            <div className="bar"><div style={{ width: `${(st.done / Math.max(1, st.tasks)) * 100}%` }} /></div></div>)}
        </div>))}
    </Fold>
  );
}

// ---------------------------------------------------------------- PostgreSQL
export function PgPanel({ s }) {
  return (
    <Fold title="PostgreSQL">
      {block(s?.pg, (p) => <>
          <div className="kpis">
            <div><small>Đơn hợp lệ</small><b>{num(p.kpis.orders)}</b></div>
            <div><small>Doanh thu sau giảm giá</small><b>{vnd(p.kpis.net)}</b></div>
            <div><small>Sản phẩm bán</small><b>{num(p.kpis.units)}</b></div>
            <div><small>AOV</small><b>{vnd(p.kpis.aov)}</b></div>
          </div>
          <table className="kvtable"><tbody>
            {Object.entries(p.counts).map(([t, n]) => <tr key={t}><td className="mono">{t}</td><td><b>{num(n)}</b></td></tr>)}
            <tr><td>Trùng bị loại (Spark state)</td><td><b>{num(p.status.spark_duplicates)}</b></td></tr>
            <tr><td>Trùng bị bỏ qua (ON CONFLICT)</td><td><b>{num(p.status.pg_duplicates)}</b></td></tr>
            <tr><td>Muộn bị loại (watermark)</td><td><b>{num(p.status.dropped_late)}</b></td></tr>
            <tr><td>Cập nhật lúc</td><td>{time(p.status.last_update)}</td></tr>
          </tbody></table>
        </>)}
    </Fold>
  );
}

export function InvalidPanel({ s }) {
  return (
    <Fold title={<>Không hợp lệ theo lý do <small>{num(s?.pg?.status?.invalid)}</small></>}>
      {block(s?.pg, (p) => {
        const maxInv = Math.max(1, ...p.invalid_by_reason.map((r) => r.n));
        return p.invalid_by_reason.length ? p.invalid_by_reason.map((r) => (
          <div key={r.reason} className="hbar"><span title={r.reason}>{REASONS[r.reason] || r.reason}</span>
            <div className="bar bad"><div style={{ width: `${(r.n / maxInv) * 100}%` }} /></div><b>{num(r.n)}</b></div>))
          : <div className="unavail">Chưa có bản ghi lỗi.</div>;
      })}
    </Fold>
  );
}

// ---------------------------------------------------------------- HDFS
export function HdfsPanel({ s }) {
  return (
    <Fold title="HDFS">
      {block(s?.hdfs, (h) => <>
        <table className="kvtable"><tbody>
          <tr><td>Parquet sạch</td><td><b>{num(h.clean.files)}</b> tệp · <b>{bytes(h.clean.bytes)}</b> · tăng {bytes(h.bytes_rate)}/s</td></tr>
          <tr><td>Vùng cách ly</td><td><b>{num(h.quarantine.files)}</b> tệp · <b>{bytes(h.quarantine.bytes)}</b></td></tr>
        </tbody></table>
        <div className="mono small path">{h.clean.path}</div>
        <table className="msgs"><thead><tr><th>Phân vùng</th><th>Tệp</th><th>Dung lượng</th><th>Sửa lúc</th></tr></thead><tbody>
          {h.partitions.map((p) => <tr key={p.name}><td className="mono">{p.name}</td><td>{num(p.files)}</td><td>{bytes(p.bytes)}</td>
            <td>{new Date(p.modified).toLocaleTimeString("vi-VN")}</td></tr>)}
          {!h.partitions.length && <tr><td colSpan={4}>Chưa có phân vùng nào.</td></tr>}
        </tbody></table>
        <p className="hint">Streaming ghi một nhóm tệp nhỏ mỗi micro-batch (xem <code>make compact</code>).</p>
      </>)}
    </Fold>
  );
}

// ---------------------------------------------------------------- Nhật ký thao tác
export function ActivityPanel({ s }) {
  const items = [...(s?.activity || [])].reverse();
  return (
    <Fold title="Nhật ký thao tác">
      <div className="activity">
        {items.map((a, i) => (
          <div key={i} className={`act ${a.ok ? "" : "bad"}`}>
            <span className="t">{time(a.ts)}</span><b>{a.action}</b><span>{a.detail}</span></div>))}
        {!items.length && <div className="unavail">Chưa có thao tác nào.</div>}
      </div>
    </Fold>
  );
}
