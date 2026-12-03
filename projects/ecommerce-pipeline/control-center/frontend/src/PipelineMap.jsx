import { useEffect, useRef, useState } from "react";
import { bytes, num, rate, vndShort } from "./lib.js";

// Bản đồ pipeline: các nút là dịch vụ thật, hạt chạy trên cạnh có mật độ theo tốc độ ĐO ĐƯỢC
// (chênh lệch offset Kafka, checkpoint Spark, pipeline_batches, invalid_counts trong ~20 giây gần nhất).

const NODES = {
  gen: { x: 20, y: 24, w: 200, h: 140, title: "Bộ sinh JSON" },
  db: { x: 20, y: 226, w: 200, h: 150, title: "Nguồn DB · polling CDC" },
  kafka: { x: 300, y: 84, w: 220, h: 232, title: "Kafka" },
  spark: { x: 600, y: 104, w: 200, h: 192, title: "Spark" },
  hdfs: { x: 880, y: 14, w: 210, h: 170, title: "HDFS" },
  pg: { x: 880, y: 214, w: 210, h: 172, title: "PostgreSQL" },
};

const EDGES = [
  { id: "gen", d: "M220,94 C260,94 260,170 300,170", color: "#2563eb" },
  { id: "db", d: "M220,300 C260,300 260,240 300,240", color: "#7c3aed" },
  { id: "consume", d: "M520,200 C560,200 560,200 600,200", color: "#2563eb" },
  { id: "hdfs", d: "M800,170 C840,170 840,80 880,80", color: "#059669" },
  { id: "quar", d: "M800,190 C845,190 840,150 880,150", color: "#dc2626" },
  { id: "pg", d: "M800,230 C840,230 840,300 880,300", color: "#059669" },
];

const TRAVEL_MS = 1500;
const spawnPerSec = (r) => (r > 0 ? Math.min(40, Math.max(0.4, Math.sqrt(r) * 2)) : 0);

function useParticles(rates) {
  const paths = useRef({});
  const parts = useRef([]);
  const acc = useRef({});
  const clock = useRef(0);   // thời điểm của khung rAF gần nhất (dùng chung cho sinh hạt và vẽ)
  const ratesRef = useRef(rates);
  ratesRef.current = rates;
  const [, setTick] = useState(0);
  useEffect(() => {
    let raf, last = performance.now();
    const step = (now) => {
      const dt = Math.min(100, now - last);
      last = now;
      clock.current = now;
      for (const e of EDGES) {
        acc.current[e.id] = (acc.current[e.id] || 0) + (spawnPerSec(ratesRef.current[e.id] || 0) * dt) / 1000;
        while (acc.current[e.id] >= 1) {
          acc.current[e.id] -= 1;
          parts.current.push({ edge: e.id, color: e.color, born: now - Math.random() * dt });
        }
      }
      parts.current = parts.current.filter((p) => now - p.born < TRAVEL_MS);
      setTick((t) => t + 1);
      raf = requestAnimationFrame(step);
    };
    raf = requestAnimationFrame(step);
    return () => cancelAnimationFrame(raf);
  }, []);
  const now = clock.current;
  const dots = parts.current.map((p, i) => {
    const el = paths.current[p.edge];
    if (!el) return null;
    const pt = el.getPointAtLength(((now - p.born) / TRAVEL_MS) * el.getTotalLength());
    return <circle key={i} cx={pt.x} cy={pt.y} r={3.2} fill={p.color} />;
  });
  return [paths, dots];
}

function Node({ id, ok, children, active }) {
  const n = NODES[id];
  return (
    <foreignObject x={n.x} y={n.y} width={n.w} height={n.h}>
      <div className={`node ${ok === false ? "down" : ""} ${active ? "active" : ""}`}>
        <div className="node-title">
          <span>{n.title}</span>
          <span className={`dot ${ok === undefined ? "" : ok ? "ok" : "bad"}`} title={ok === false ? "không truy cập được" : "ổn"} />
        </div>
        {children}
      </div>
    </foreignObject>
  );
}

const Row = ({ k, v }) => <div className="kv"><span>{k}</span><b>{v}</b></div>;
const Down = ({ b }) => <div className="unavail" title={b?.error}>không truy cập được</div>;

export default function PipelineMap({ s }) {
  const g = s?.generator || {};
  const c = s?.cdc || {};
  const k = s?.kafka || {};
  const pg = s?.pg || {};
  const h = s?.hdfs || {};
  const m = s?.master || {};
  const running = (s?.jobs?.running || {})[s?.run_id] || [];
  const rates = {
    gen: g.rate, db: c.ok ? c.rate : 0,
    consume: Math.max(k.consumed_rate || 0, (pg.rows_rate || 0) + (pg.invalid_rate || 0)),
    hdfs: pg.rows_rate, quar: pg.invalid_rate, pg: pg.inserted_rate,
  };
  const [paths, dots] = useParticles(rates);
  const lastBatch = [...(pg.batches || [])].reverse().find((b) => b.n_rows > 0);

  return (
    <section className="card map">
      <h2>Bản đồ pipeline <small>hạt = bản ghi; mật độ theo tốc độ đo thật trong ~20 giây gần nhất</small></h2>
      <svg viewBox="0 0 1110 400" className="map-svg">
        {EDGES.map((e) => (
          <path key={e.id} ref={(el) => (paths.current[e.id] = el)} d={e.d} fill="none"
                stroke={e.color} strokeOpacity={rates[e.id] > 0 ? 0.45 : 0.15} strokeWidth={rates[e.id] > 0 ? 3 : 2}
                strokeDasharray={rates[e.id] > 0 ? "" : "5 5"} />))}
        <g className="edge-labels">
          <text x={232} y={128}>{rate(g.rate)}</text>
          <text x={232} y={282}>{c.ok ? rate(c.rate) : "—"}</text>
          <text x={530} y={190}>{rate(rates.consume)}</text>
          <text x={808} y={112}>{rate(pg.rows_rate)}</text>
          <text x={808} y={214} fill="#dc2626">{rate(pg.invalid_rate)} lỗi</text>
          <text x={808} y={272}>{rate(pg.inserted_rate)}</text>
        </g>
        {dots}

        <Node id="gen" ok={g.prepared} active={g.job?.running}>
          <Row k="Đã gửi (từ đây)" v={num(g.sent_total)} />
          <Row k="Tốc độ" v={rate(g.rate)} />
          <Row k="Tiến độ" v={g.job?.running ? `▶ ${num(g.job.sent)}${g.job.target ? "/" + num(g.job.target) : ""}` : "nghỉ"} />
          <Row k="Giờ mô phỏng" v={g.max_event_time ? g.max_event_time.slice(11, 19) : "—"} />
        </Node>

        <Node id="db" ok={s ? c.ok : undefined} active={c.enabled}>
          {c.ok ? <>
            <Row k="Connector" v={c.enabled ? "đang quét" : "tắt"} />
            <Row k="Dòng nguồn" v={num(c.source_rows)} />
            <Row k="Đã chụp" v={`${num(c.rows_captured)} → ${num(c.events_produced)} sk`} />
            <Row k="Độ trễ" v={`${num(c.lag_rows)} dòng · ${c.lag_seconds ? c.lag_seconds.toFixed(1) + "s" : "0s"}`} />
          </> : <Down b={c} />}
        </Node>

        <Node id="kafka" ok={s ? k.ok : undefined}>
          {k.ok ? (k.exists ? <>
            <div className="mono small">{k.topic}</div>
            {k.partitions.map((p) => (
              <div key={p.partition} className="part">
                <div className="part-head"><span>P{p.partition}</span><span>end {num(p.end)}</span></div>
                <div className="part-bar">
                  <div className="part-done" style={{ width: `${p.end ? ((p.consumer ?? 0) / p.end) * 100 : 0}%` }} />
                </div>
                <div className="part-foot"><span>Streaming tới {p.consumer ?? "—"}</span><span>lag {p.lag ?? "—"}</span></div>
              </div>))}
            <Row k="Vào" v={rate(k.in_rate)} />
          </> : <div className="unavail">chưa có topic</div>) : <Down b={k} />}
        </Node>

        <Node id="spark" ok={s ? m.ok : undefined} active={running.length > 0}>
          {m.ok ? <>
            <Row k="Chế độ" v={running.length ? running.map((r) => (r === "stream" ? "streaming" : "batch")).join(" + ") : "không chạy"} />
            <Row k="Lõi dùng" v={`${m.coresused}/${m.cores}`} />
            <Row k="Ứng dụng" v={num(m.activeapps?.length)} />
            <Row k="Batch cuối" v={lastBatch ? `#${lastBatch.batch_id} · ${num(lastBatch.n_rows)} dòng` : "—"} />
            <Row k="Watermark" v={pg.status?.watermark ? String(pg.status.watermark).slice(11, 19) : "—"} />
          </> : <Down b={m} />}
        </Node>

        <Node id="hdfs" ok={s ? h.ok : undefined}>
          {h.ok ? <>
            <div className="sub">Parquet sạch</div>
            <Row k="Tệp" v={`${num(h.clean.files)} · ${bytes(h.clean.bytes)}`} />
            <Row k="Tăng" v={`${bytes(h.bytes_rate)}/s`} />
            <div className="sub bad-text">Vùng cách ly</div>
            <Row k="Tệp" v={`${num(h.quarantine.files)} · ${bytes(h.quarantine.bytes)}`} />
          </> : <Down b={h} />}
        </Node>

        <Node id="pg" ok={s ? pg.ok : undefined}>
          {pg.ok ? <>
            <Row k="Đơn hợp lệ" v={num(pg.kpis.orders)} />
            <Row k="Doanh thu net" v={vndShort(pg.kpis.net)} />
            <Row k="Dòng order_lines" v={num(pg.counts.order_lines)} />
            <Row k="Không hợp lệ" v={num(pg.status.invalid)} />
            <Row k="Muộn bị loại" v={num(pg.status.dropped_late)} />
          </> : <Down b={pg} />}
        </Node>
      </svg>
    </section>
  );
}
