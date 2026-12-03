import { useEffect, useState } from "react";
import { api, bytes, num, rate, REASONS, time, vnd } from "./lib.js";

const Unavailable = ({ b }) => <div className="unavail" title={b?.error}>Không truy cập được{b?.error ? `: ${b.error}` : ""}</div>;
const Waiting = () => <div className="unavail">Đang tải…</div>;

function block(b, render) {
  if (!b) return <Waiting />;
  if (!b.ok) return <Unavailable b={b} />;
  return render(b);
}

// ---------------------------------------------------------------- Kafka: 3 partition vẽ như log
const CELLS = 48;

function PartitionLog({ p, batch }) {
  const cls = (o) => (p.consumer !== null && p.consumer !== undefined && o < p.consumer ? "cell done"
    : batch && o >= batch.from && o < batch.to ? "cell batch" : "cell pending");
  const first = Math.max(p.start, p.end - CELLS);
  const cells = [];
  for (let o = first; o < p.end; o++) cells.push(o);
  const w = 7, gap = 1.5;
  return (
    <div className="plog">
      <div className="plog-head"><b>Partition {p.partition}</b>
        <span>offset {num(p.start)} → {num(p.end)}</span>
        <span>Streaming: {p.consumer ?? "chưa đọc"}</span>
        {batch && <span>Batch gần nhất: {batch.from}→{batch.to}</span>}
        <span className={p.lag ? "bad-text" : ""}>lag {p.lag ?? "—"}</span>
        <span>{rate(p.in_rate)}</span></div>
      <svg viewBox={`0 0 ${CELLS * (w + gap) + 60} 26`} className="plog-svg">
        {first > p.start && <text x={0} y={16} className="tiny">…{num(first - p.start)}</text>}
        {cells.map((o, i) => (
          <rect key={o} x={60 + i * (w + gap)} y={4} width={w} height={14} rx={1.5}
                className={cls(o)}>
            <title>offset {o}</title></rect>))}
        {p.consumer !== null && p.consumer !== undefined && p.consumer >= first && (
          <path d={`M${60 + (p.consumer - first) * (w + gap) - gap / 2},1 v22`} className="cursor" />)}
      </svg>
    </div>
  );
}

function Inspector({ runId }) {
  const [data, setData] = useState(null);
  const [err, setErr] = useState(null);
  const [auto, setAuto] = useState(false);
  const load = () => api(`/api/runs/${encodeURIComponent(runId)}/kafka/tail?n=5`).then((d) => { setData(d); setErr(null); }, (e) => setErr(e.message));
  useEffect(() => { setData(null); }, [runId]);
  useEffect(() => { if (!auto) return; load(); const t = setInterval(load, 3000); return () => clearInterval(t); }, [auto, runId]);
  const rows = data ? Object.values(data.partitions).flat().sort((a, b) => b.timestamp - a.timestamp) : [];
  return (
    <div className="inspector">
      <div className="btns"><button onClick={load}>Xem 5 bản ghi cuối mỗi partition</button>
        <label className="check"><input type="checkbox" checked={auto} onChange={(e) => setAuto(e.target.checked)} /> tự làm mới 3 s</label></div>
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
    <section className="card wide">
      <h2>Kafka <small>{s?.kafka?.topic}</small></h2>
      {block(s?.kafka, (k) => !k.exists ? <div className="unavail">Topic chưa tồn tại (chưa prepare).</div> : <>
        <p className="hint">Mỗi ô là một bản ghi ({CELLS} offset cuối). Ô xanh = Spark streaming đã đọc và commit
          (vị trí lấy từ checkpoint <code>offsets/</code> trên HDFS, vì nguồn Kafka của Spark không commit vào consumer group);
          ô cam = nằm trong khoảng offset của job batch gần nhất; ô viền đỏ = chưa xử lý. “lag” tính theo streaming.
          Vào: <b>{rate(k.in_rate)}</b> · Spark đọc: <b>{rate(k.consumed_rate)}</b>
          {s?.checkpoint?.ok && s.checkpoint.clean && <> · checkpoint batch #{s.checkpoint.clean.batch_id}</>}</p>
        {k.partitions.map((p) => <PartitionLog key={p.partition} p={p} batch={s?.batch?.result?.kafka_ranges?.[p.partition]} />)}
      </>)}
      <Inspector runId={runId} />
    </section>
  );
}

// ---------------------------------------------------------------- Spark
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
    <section className="card">
      <h2>Spark</h2>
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
          <div><b>{a.name}</b> <small>(UI cổng {a.port})</small> · job: {a.jobs.SUCCEEDED} xong, {a.jobs.RUNNING} chạy, {a.jobs.FAILED} lỗi
            · executor: {a.executors.map((e) => `${e.host.split(":")[0]} (${e.done} task)`).join(", ")}</div>
          {a.active_stages.map((st) => <div key={st.id} className="progress"><span>stage {st.id} {st.name.slice(0, 40)}: {st.done}/{st.tasks}</span>
            <div className="bar"><div style={{ width: `${(st.done / Math.max(1, st.tasks)) * 100}%` }} /></div></div>)}
        </div>))}
      <h3>Micro-batch (pipeline_batches)</h3>
      {block(s?.pg, (p) => <BatchTimeline batches={p.batches} />)}
    </section>
  );
}

// ---------------------------------------------------------------- PostgreSQL
export function PgPanel({ s }) {
  return (
    <section className="card">
      <h2>PostgreSQL <small>tầng phục vụ, cùng định nghĩa với dashboard</small></h2>
      {block(s?.pg, (p) => {
        const maxInv = Math.max(1, ...p.invalid_by_reason.map((r) => r.n));
        return <>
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
          <h3>Không hợp lệ theo lý do (invalid_counts) · {num(p.status.invalid)}</h3>
          {p.invalid_by_reason.length ? p.invalid_by_reason.map((r) => (
            <div key={r.reason} className="hbar"><span title={r.reason}>{REASONS[r.reason] || r.reason}</span>
              <div className="bar bad"><div style={{ width: `${(r.n / maxInv) * 100}%` }} /></div><b>{num(r.n)}</b></div>))
            : <div className="unavail">Chưa có bản ghi lỗi.</div>}
        </>;
      })}
    </section>
  );
}

// ---------------------------------------------------------------- HDFS
export function HdfsPanel({ s }) {
  return (
    <section className="card">
      <h2>HDFS <small>WebHDFS</small></h2>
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
    </section>
  );
}

// ---------------------------------------------------------------- Nhật ký thao tác
export function ActivityPanel({ s }) {
  const items = [...(s?.activity || [])].reverse();
  return (
    <section className="card">
      <h2>Nhật ký thao tác</h2>
      <div className="activity">
        {items.map((a, i) => (
          <div key={i} className={`act ${a.ok ? "" : "bad"}`}>
            <span className="t">{time(a.ts)}</span><b>{a.action}</b><span>{a.detail}</span></div>))}
        {!items.length && <div className="unavail">Chưa có thao tác nào.</div>}
      </div>
    </section>
  );
}
