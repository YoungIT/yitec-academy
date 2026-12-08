"""Đọc trạng thái THẬT của từng dịch vụ cho một lần chạy. Mỗi khối trả về {"ok": bool, "error": ...};
dịch vụ nào không truy cập được thì chỉ khối đó báo lỗi, phần còn lại vẫn hiển thị."""
import collections
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

import requests

sys.path.insert(0, os.getenv("DASHBOARD_DIR", "/opt/dashboard"))
import queries as dq  # noqa: E402  (cùng định nghĩa chỉ số với dashboard)

import commands  # noqa: E402

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
WEBHDFS = os.getenv("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
SPARK_MASTER = os.getenv("SPARK_MASTER_URL", "http://spark-master:8080")
SPARK_APP_HOST = os.getenv("SPARK_APP_HOST", "spark-master")
SPARK_APP_PORTS = range(4040, 4045)
TIMEOUT = 2.5
CACHE_SECONDS = 4.5


def _block(fn, *a):
    try:
        return {"ok": True, **fn(*a)}
    except Exception as e:  # dịch vụ không truy cập được
        return {"ok": False, "error": f"{type(e).__name__}: {e}"[:300]}


# ---------------------------------------------------------------- Kafka
class Kafka:
    def __init__(self, topic_prefix):
        self.prefix = topic_prefix
        self.lock = threading.Lock()
        self.c = None
        self.admin = None
        self.retention = {}   # topic -> (thời điểm đọc, retention.ms hoặc None)

    def _consumer(self):
        from confluent_kafka import Consumer
        if self.c is None:
            self.c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "control-center-meta",
                               "enable.auto.commit": False, "socket.timeout.ms": 3000})
        return self.c

    def offsets(self, run_id):
        from confluent_kafka import TopicPartition
        topic = f"{self.prefix}.{run_id}"
        with self.lock:
            c = self._consumer()
            md = c.list_topics(topic, timeout=TIMEOUT).topics.get(topic)
            if md is None or md.error is not None:
                return {"topic": topic, "exists": False, "partitions": []}
            parts = []
            for p in sorted(md.partitions):
                lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=TIMEOUT)
                parts.append({"partition": p, "start": lo, "end": hi})
        return {"topic": topic, "exists": True, "partitions": parts, "retention_ms": self.retention_ms(topic)}

    def retention_ms(self, topic):
        """retention.ms của topic qua AdminClient (cache 5 phút); None nếu không đọc được."""
        hit = self.retention.get(topic)
        if hit and time.time() - hit[0] < 300:
            return hit[1]
        from confluent_kafka.admin import AdminClient, ConfigResource
        try:
            if self.admin is None:
                self.admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
            fut = self.admin.describe_configs([ConfigResource("topic", topic)])
            cfg = next(iter(fut.values())).result(timeout=TIMEOUT)
            v = int(cfg["retention.ms"].value)
        except Exception:
            v = None
        self.retention[topic] = (time.time(), v)
        return v

    def tail(self, run_id, n):
        """N bản ghi cuối của mỗi partition (consumer tạm, không commit offset)."""
        from confluent_kafka import Consumer, TopicPartition
        topic = f"{self.prefix}.{run_id}"
        info = self.offsets(run_id)
        c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "control-center-inspector",
                      "enable.auto.commit": False})
        out = {}
        try:
            want = {}
            for p in info["partitions"]:
                if p["end"] > p["start"]:
                    want[p["partition"]] = (max(p["start"], p["end"] - n), p["end"])
                out[p["partition"]] = []
            if want:
                c.assign([TopicPartition(topic, p, s) for p, (s, _) in want.items()])
                deadline = time.time() + 5
                left = sum(e - s for s, e in want.values())
                while left > 0 and time.time() < deadline:
                    for m in c.consume(500, timeout=0.5):
                        if m.error():
                            continue
                        out[m.partition()].append({
                            "partition": m.partition(), "offset": m.offset(),
                            "key": (m.key() or b"").decode("utf-8", "replace"),
                            "timestamp": m.timestamp()[1],
                            "value": (m.value() or b"").decode("utf-8", "replace")[:2000]})
                        left -= 1
        finally:
            c.close()
        return {"topic": topic, "partitions": {str(p): v[-n:] for p, v in out.items()}}


# ---------------------------------------------------------------- HDFS (WebHDFS)
def _hdfs(path, op, **params):
    r = requests.get(f"{WEBHDFS}{path}", params={"op": op, **params}, timeout=TIMEOUT)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r


def checkpoint_offsets(run_id, query="clean"):
    """Vị trí consumer của Spark: offsets/<n> với n = batch đã commit gần nhất trong checkpoint.
    (Nguồn Kafka của Spark không commit vào consumer group nên phải đọc checkpoint.)"""
    base = f"/checkpoints/ecommerce/{run_id}/{query}"
    r = _hdfs(f"{base}/commits", "LISTSTATUS")
    if r is None:
        return None
    ids = [int(f["pathSuffix"]) for f in r.json()["FileStatuses"]["FileStatus"] if f["pathSuffix"].isdigit()]
    if not ids:
        return None
    n = max(ids)
    text = _hdfs(f"{base}/offsets/{n}", "OPEN").text
    lines = [ln for ln in text.splitlines() if ln.startswith("{")]
    return {"batch_id": n, "offsets": json.loads(lines[-1])}


def hdfs_stats(run_id):
    out = {}
    for name, path in (("clean", f"/data/ecommerce/clean/events/run_id={run_id}"),
                       ("quarantine", f"/data/ecommerce/quarantine/events/run_id={run_id}")):
        r = _hdfs(path, "GETCONTENTSUMMARY")
        s = r.json()["ContentSummary"] if r else {"fileCount": 0, "length": 0}
        out[name] = {"path": path, "files": s["fileCount"], "bytes": s["length"]}
    parts = []
    r = _hdfs(out["clean"]["path"], "LISTSTATUS")
    for f in (r.json()["FileStatuses"]["FileStatus"] if r else []):
        if f["type"] == "DIRECTORY":
            s = _hdfs(f"{out['clean']['path']}/{f['pathSuffix']}", "GETCONTENTSUMMARY").json()["ContentSummary"]
            parts.append({"name": f["pathSuffix"], "files": s["fileCount"], "bytes": s["length"],
                          "modified": f["modificationTime"]})
    out["partitions"] = parts
    return out


def hdfs_health():
    r = requests.get(f"{WEBHDFS}/?op=GETFILESTATUS", timeout=TIMEOUT)
    r.raise_for_status()
    return {}


# ---------------------------------------------------------------- Spark
def spark_master():
    d = requests.get(f"{SPARK_MASTER}/json/", timeout=TIMEOUT).json()
    return {"status": d.get("status"), "cores": d.get("cores"), "coresused": d.get("coresused"),
            "workers": [{"id": w["id"], "host": w["host"], "cores": w["cores"], "coresused": w["coresused"],
                         "state": w["state"]} for w in d.get("workers", [])],
            "activeapps": [{"id": a["id"], "name": a["name"], "cores": a["cores"], "starttime": a["starttime"],
                            "duration": a["duration"]} for a in d.get("activeapps", [])]}


def spark_apps(run_id):
    """UI REST của các ứng dụng đang chạy trên driver (cổng 4040+). Chỉ lấy ứng dụng của lần chạy này."""
    apps = []
    for port in SPARK_APP_PORTS:
        base = f"http://{SPARK_APP_HOST}:{port}/api/v1/applications"
        try:
            lst = requests.get(base, timeout=1.5).json()
        except Exception:
            continue
        for a in lst:
            if not a["name"].endswith(f"-{run_id}"):
                continue
            # chỉ job đang chạy: danh sách đầy đủ của app streaming có tới hàng nghìn job
            jobs = requests.get(f"{base}/{a['id']}/jobs", params={"status": "running"}, timeout=TIMEOUT).json()
            stages = requests.get(f"{base}/{a['id']}/stages", params={"status": "active"}, timeout=TIMEOUT).json()
            ex = requests.get(f"{base}/{a['id']}/executors", timeout=TIMEOUT).json()
            apps.append({
                "id": a["id"], "name": a["name"], "port": port,
                "running_jobs": len(jobs),
                "active_stages": [{"id": s["stageId"], "name": s["name"][:80], "tasks": s["numTasks"],
                                   "done": s["numCompleteTasks"], "active": s["numActiveTasks"]} for s in stages],
                "executors": [{"id": e["id"], "host": e["hostPort"], "cores": e["totalCores"],
                               "active": e["activeTasks"], "done": e["completedTasks"]}
                              for e in ex if e["id"] != "driver"],
            })
    return {"apps": apps}


# ---------------------------------------------------------------- PostgreSQL
TABLES = ["order_lines", "payments", "session_events", "sales_minute", "pipeline_batches"]


def pg_stats(run_id):
    conn = dq.connect()
    try:
        counts = dq.q(conn, " UNION ALL ".join(
            f"SELECT '{t}' AS t, count(*) AS n FROM {t} WHERE run_id = %(r)s" for t in TABLES), {"r": run_id})
        k = dq.kpis(conn, dq.Filters(run_id=run_id))
        st = dq.pipeline_status(conn, run_id)
        inv = dq.invalid_by_reason(conn, run_id)
        batches = dq.q(conn, """
            WITH b AS (SELECT * FROM pipeline_batches WHERE run_id = %(r)s ORDER BY committed_at DESC LIMIT 40),
            lat AS (
                SELECT x.query_name, x.batch_id,
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM b.committed_at - x.sent_at)) AS p50
                FROM (SELECT 'clean' AS query_name, batch_id, sent_at FROM order_lines WHERE run_id = %(r)s
                      UNION ALL SELECT 'clean', batch_id, sent_at FROM payments WHERE run_id = %(r)s
                      UNION ALL SELECT 'clean', batch_id, sent_at FROM session_events WHERE run_id = %(r)s) x
                JOIN b ON b.batch_id = x.batch_id AND b.query_name = 'clean'
                GROUP BY 1, 2)
            SELECT b.query_name, b.batch_id, b.n_rows, b.n_order_lines, b.n_payments, b.n_session_evts,
                   b.n_conflicts, extract(epoch FROM b.committed_at - b.started_at) AS duration_s,
                   b.committed_at, lat.p50 AS latency_p50_s
            FROM b LEFT JOIN lat ON lat.batch_id = b.batch_id AND lat.query_name = b.query_name
            ORDER BY b.committed_at""", {"r": run_id})
        totals = dq.q(conn, """SELECT coalesce(sum(n_rows), 0) AS rows, coalesce(sum(n_rows - n_conflicts), 0) AS inserted
                               FROM pipeline_batches WHERE run_id = %(r)s""", {"r": run_id}).iloc[0]
    finally:
        conn.close()
    return {
        "counts": {r.t: int(r.n) for r in counts.itertuples()},
        "kpis": {"orders": int(k["orders"]), "net": float(k["net"]), "gross": float(k["gross"]),
                 "units": int(k["units"]), "sessions": int(k["sessions"]),
                 "aov": float(k["aov"]) if k["aov"] else None},
        "status": {"last_update": st["last_update"], "batches": int(st["batches"] or 0),
                   "pg_duplicates": int(st["pg_duplicates"]), "dropped_late": int(st["dropped_late"]),
                   "spark_duplicates": int(st["spark_duplicates"]), "invalid": int(st["invalid"]),
                   "watermark": st["watermark"]},
        "invalid_by_reason": [{"reason": r.reason, "n": int(r.n)} for r in inv.itertuples()],
        "batches": [{k: (float(v) if isinstance(v, Decimal) else None if v != v else v) for k, v in r.items()}
                    for r in batches.to_dict("records")],
        "rows_total": int(totals["rows"]), "inserted_total": int(totals["inserted"]),
    }


def pg_runs():
    conn = dq.connect()
    try:
        return dq.runs(conn).to_dict("records")
    finally:
        conn.close()


# ---------------------------------------------------------------- tốc độ (đo từ chênh lệch giữa các mẫu)
class Rates:
    def __init__(self, window=30.0):  # mẫu mỗi 5 s, micro-batch 5–10 s: cửa sổ phải bao vài batch
        self.window = window
        self.h = collections.defaultdict(collections.deque)

    def rate(self, key, value):
        if value is None:
            return None
        now = time.time()
        d = self.h[key]
        d.append((now, value))
        while len(d) > 2 and now - d[0][0] > self.window:
            d.popleft()
        if len(d) < 2 or d[-1][0] - d[0][0] < 0.5:
            return 0.0
        return max(0.0, (d[-1][1] - d[0][1]) / (d[-1][0] - d[0][0]))


class Snapshotter:
    """Gộp mọi khối thành một ảnh chụp; ảnh của mỗi lần chạy được dùng chung trong CACHE_SECONDS
    (giao diện hỏi mỗi 5 giây, nên mỗi lần hỏi nhận ảnh mới mà nhiều trình duyệt không làm tăng tải)."""

    def __init__(self, kafka, jobs_fn, extra_fn):
        self.kafka = kafka
        self.jobs_fn = jobs_fn
        self.extra_fn = extra_fn
        self.rates = Rates()
        self.pool = ThreadPoolExecutor(8)
        self.cache = {}
        self.lock = threading.Lock()

    def get(self, run_id):
        with self.lock:
            hit = self.cache.get(run_id)
            if hit and time.time() - hit[0] < CACHE_SECONDS:
                return hit[1]
            snap = self._collect(run_id)
            self.cache[run_id] = (time.time(), snap)
            return snap

    def _collect(self, run_id):
        f = {
            "kafka": self.pool.submit(_block, self.kafka.offsets, run_id),
            "checkpoint": self.pool.submit(_block, lambda r: {"clean": checkpoint_offsets(r)}, run_id),
            "hdfs": self.pool.submit(_block, hdfs_stats, run_id),
            "master": self.pool.submit(_block, spark_master),
            "apps": self.pool.submit(_block, spark_apps, run_id),
            "pg": self.pool.submit(_block, pg_stats, run_id),
            "jobs": self.pool.submit(_block, self.jobs_fn),
        }
        s = {k: v.result() for k, v in f.items()}
        s["run_id"] = run_id
        s["ts"] = time.time()
        s.update(self.extra_fn(run_id))
        r = self.rates
        k, cp, h, pg = s["kafka"], s["checkpoint"], s["hdfs"], s["pg"]
        topic = f"{self.kafka.prefix}.{run_id}"
        if k["ok"] and k["exists"]:
            pos = (cp.get("clean") or {}).get("offsets", {}).get(topic, {}) if cp["ok"] else {}
            for p in k["partitions"]:
                p["consumer"] = pos.get(str(p["partition"]))
                p["lag"] = p["end"] - p["consumer"] if p["consumer"] is not None else None
                p["in_rate"] = r.rate((run_id, "kafka", p["partition"]), p["end"])
            k["in_rate"] = r.rate((run_id, "kafka"), sum(p["end"] for p in k["partitions"]))
            k["consumed_rate"] = r.rate((run_id, "consumed"), sum(pos.values())) if pos else 0.0
        if pg["ok"]:
            pg["rows_rate"] = r.rate((run_id, "pg_rows"), pg["rows_total"])
            pg["inserted_rate"] = r.rate((run_id, "pg_ins"), pg["inserted_total"])
            pg["invalid_rate"] = r.rate((run_id, "invalid"), pg["status"]["invalid"])
        if h["ok"]:
            h["bytes_rate"] = r.rate((run_id, "hdfs"), h["clean"]["bytes"])
            h["quarantine_rate"] = r.rate((run_id, "hdfsq"), h["quarantine"]["bytes"])
        gen = s.get("generator") or {}
        gen["rate"] = r.rate((run_id, "gen"), gen.get("sent_total", 0))
        cdc_ = s.get("cdc") or {}
        if cdc_.get("ok"):
            cdc_["rate"] = r.rate((run_id, "cdc"), cdc_["events_produced"])
        return json.loads(json.dumps(s, default=str))


def run_ps(container):
    return commands.running_jobs(container.exec_run(commands.PS).output.decode())
