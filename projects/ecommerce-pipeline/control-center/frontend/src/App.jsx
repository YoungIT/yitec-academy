import { useEffect, useState } from "react";
import { api } from "./lib.js";
import PipelineMap from "./PipelineMap.jsx";
import { SourcePanel, ProcessingPanel } from "./Controls.jsx";
import { KafkaPanel, SparkPanel, TimelinePanel, HdfsPanel, PgPanel, InvalidPanel, ActivityPanel } from "./Panels.jsx";

// Thăm dò /api/state mỗi 5 giây (backend dùng chung một ảnh chụp cho mọi trình duyệt)
function useLiveState(runId) {
  const [s, setS] = useState(null);
  const [live, setLive] = useState(false);
  useEffect(() => {
    if (!runId) return;
    setS(null);
    let stop = false, timer;
    const tick = async () => {
      try {
        const r = await fetch(`/api/state?run_id=${encodeURIComponent(runId)}`);
        if (!r.ok) throw new Error(r.status);
        const d = await r.json();
        if (!stop) { setS(d); setLive(true); }
      } catch { if (!stop) setLive(false); }
      if (!stop) timer = setTimeout(tick, 5000);
    };
    tick();
    return () => { stop = true; clearTimeout(timer); };
  }, [runId]);
  return [s, live];
}

function RunBar({ runs, runId, setRunId, reload, canControl, s }) {
  const [name, setName] = useState("");
  const [busy, setBusy] = useState(false);
  const [seed, setSeed] = useState(42);
  const [msg, setMsg] = useState(null);
  const create = async () => {
    const id = `cc-${name.trim()}`;
    try {
      await api("/api/runs", { run_id: id, seed: Number(seed) });
      setMsg(null); setName("");
      await reload(); setRunId(id);
    } catch (e) { setMsg(e.message); }
  };
  // Bật streaming nếu chưa chạy (backend chặn khởi động hai lần), rồi gửi 500 sự kiện ở 50/giây
  const quick = async () => {
    setBusy(true);
    try { await api(`/api/runs/${runId}/quick-test`, {}); setMsg(null); } catch (e) { setMsg(e.message); }
    setBusy(false);
  };
  return (
    <div className="runbar">
      <label>Lần chạy
        <select value={runId || ""} onChange={(e) => setRunId(e.target.value)}>
          {runs.map((r) => (
            <option key={r.run_id} value={r.run_id}>
              {r.run_id}{r.controllable ? "" : " (chỉ xem)"}{r.rows_processed ? ` · ${r.rows_processed.toLocaleString("vi-VN")} dòng` : ""}
            </option>))}
        </select>
      </label>
      {canControl && <button className="primary" disabled={busy || s?.generator?.job?.running} onClick={quick}
                             title="Bật streaming nếu chưa chạy, rồi gửi 500 sự kiện ở 50/giây">▶ Chạy thử nhanh</button>}
      <span className="sep" />
      <label>Tạo mới <span className="prefix">cc-</span>
        <input value={name} onChange={(e) => setName(e.target.value)} placeholder="demo1" size={10} />
      </label>
      <label>seed <input type="number" value={seed} onChange={(e) => setSeed(e.target.value)} style={{ width: 64 }} /></label>
      <button onClick={create} disabled={!name.trim()}>Chuẩn bị (prepare)</button>
      {msg && <span className="err">{msg}</span>}
    </div>
  );
}

function Health({ s, live }) {
  const items = [
    ["Kafka", s?.kafka], ["Spark", s?.master], ["HDFS", s?.hdfs], ["PostgreSQL", s?.pg], ["Docker", s?.jobs],
  ];
  return (
    <div className="health">
      <span className={`pill ${live ? "ok" : "bad"}`} title="Kết nối tới backend">{live ? "● Trực tiếp" : "○ Mất kết nối"}</span>
      {items.map(([n, b]) => (
        <span key={n} className={`pill ${!b ? "" : b.ok ? "ok" : "bad"}`} title={b?.error || ""}>
          {n}: {!b ? "…" : b.ok ? "ổn" : "không truy cập được"}
        </span>))}
    </div>
  );
}

export default function App() {
  const [runs, setRuns] = useState([]);
  const [runId, setRunId] = useState(() => new URLSearchParams(location.search).get("run") || localStorage.getItem("cc-run"));
  const [s, live] = useLiveState(runId);

  const reload = async () => {
    try {
      const d = await api("/api/runs");
      setRuns(d.runs);
      // lần chạy nhớ từ trước (localStorage/URL) có thể đã bị xóa: chuyển sang lần chạy đầu danh sách
      // (cc- cập nhật gần nhất); effect bên dưới ghi đè localStorage
      setRunId((cur) => (d.runs.some((r) => r.run_id === cur) ? cur : d.runs[0]?.run_id ?? null));
    } catch { /* backend chưa sẵn sàng */ }
  };
  useEffect(() => { reload(); const t = setInterval(reload, 30000); return () => clearInterval(t); }, []);
  useEffect(() => { if (runId) localStorage.setItem("cc-run", runId); }, [runId]);

  const run = runs.find((r) => r.run_id === runId);
  const canControl = !!run?.controllable;
  const latestCc = runs.find((r) => r.controllable);

  return (
    <div className="app">
      <header>
        <h1>Trung tâm điều khiển <small>pipeline phân tích bán hàng TMĐT</small></h1>
        <Health s={s} live={live} />
      </header>
      <RunBar runs={runs} runId={runId} setRunId={setRunId} reload={reload} canControl={canControl} s={s} />
      {run && !canControl && <p className="note viewonly">
        Lần chạy này chỉ xem (không phải cc-…). Chọn một lần chạy cc- hoặc tạo mới để điều khiển.
        {latestCc && <button className="primary" onClick={() => setRunId(latestCc.run_id)}>Chuyển sang {latestCc.run_id}</button>}</p>}
      {!runId ? <p className="empty">Chưa có lần chạy nào. Tạo một lần chạy mới (tiền tố cc-) ở trên.</p> : (
        <div className="layout">
          <aside>
            <SourcePanel s={s} runId={runId} disabled={!canControl} />
            <ProcessingPanel s={s} runId={runId} disabled={!canControl} />
          </aside>
          <main>
            <PipelineMap s={s} />
            <KafkaPanel s={s} runId={runId} />
            <div className="grid">
              <SparkPanel s={s} />
              <TimelinePanel s={s} />
              <PgPanel s={s} />
              <InvalidPanel s={s} />
              <HdfsPanel s={s} />
              <ActivityPanel s={s} />
            </div>
          </main>
        </div>)}
    </div>
  );
}
