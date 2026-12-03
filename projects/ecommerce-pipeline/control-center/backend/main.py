"""Control Center: API + SSE để tự điều khiển pipeline và xem dữ liệu thật chảy qua từng dịch vụ.

Lệnh Spark chạy qua docker.sock, nhưng CHỈ các lệnh trong commands.py (danh sách trắng).
"""
import asyncio
import collections
import datetime as dt
import glob
import json
import os
import threading
import time

import docker
import psycopg2
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

import cdc
import collect
import commands
import sources
import validation
from catalog import build_catalog

DATA_DIR = os.getenv("DATA_DIR", "/data")
PG_DSN = os.getenv("PG_DSN", "host=postgres port=5432 dbname=ecommerce user=ecom password=ecom")
PROJECT = os.getenv("COMPOSE_PROJECT", "ecommerce-pipeline")
SPARK_APPS_DIR = os.getenv("SPARK_APPS_DIR", "/opt/spark-apps")   # đường dẫn TRONG container spark-master
ACTIVITY_FILE = os.path.join(DATA_DIR, "logs", "control-center-activity.jsonl")

app = FastAPI(title="Control Center")
producer = None
kafka = collect.Kafka(sources.TOPIC_PREFIX)
generators = {}          # run_id -> sources.Generator
connectors = set()       # run_id có connector CDC đang bật
locks = collections.defaultdict(threading.Lock)


# ---------------------------------------------------------------- nhật ký thao tác
activity = collections.deque(maxlen=500)
if os.path.exists(ACTIVITY_FILE):
    with open(ACTIVITY_FILE, encoding="utf-8") as f:
        activity.extend(json.loads(ln) for ln in f.readlines()[-500:] if ln.strip())


def log(run_id, action, detail, ok=True):
    e = {"ts": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "run_id": run_id,
         "action": action, "detail": detail, "ok": ok}
    activity.append(e)
    os.makedirs(os.path.dirname(ACTIVITY_FILE), exist_ok=True)
    with open(ACTIVITY_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(e, ensure_ascii=False) + "\n")
    return e


def fail(run_id, action, msg, code=400):
    log(run_id, action, msg, ok=False)
    raise HTTPException(code, msg)


def get_producer():
    global producer
    if producer is None:
        producer = sources.Producer()
    return producer


def controllable(run_id):
    try:
        commands.check_run_id(run_id)
    except commands.CommandError as e:
        raise HTTPException(400, f"{e}. Lần chạy khác chỉ được xem.")
    if not sources.manifest(run_id):
        raise HTTPException(404, f"Lần chạy {run_id} chưa được chuẩn bị")
    return run_id


def pg():
    conn = psycopg2.connect(PG_DSN)
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
    return conn


_src_ready = {"done": False}


def pg_src():
    """Kết nối tới PostgreSQL, bảo đảm schema nguồn shop_src đã có (tạo idempotent, một lần)."""
    conn = pg()
    if not _src_ready["done"]:
        cdc.ensure_schema(conn)
        conn.commit()
        _src_ready["done"] = True
    return conn


# ---------------------------------------------------------------- docker (spark-master)
def spark_container():
    c = docker.from_env().containers.list(filters={"label": [f"com.docker.compose.project={PROJECT}",
                                                             "com.docker.compose.service=spark-master"]})
    if not c:
        raise RuntimeError("Không thấy container spark-master")
    return c[0]


_jobs_cache = {"t": 0, "v": {}}


def running_jobs():
    if time.time() - _jobs_cache["t"] > 1.0:
        _jobs_cache["v"] = {k: sorted(v) for k, v in collect.run_ps(spark_container()).items()}
        _jobs_cache["t"] = time.time()
    return {"running": _jobs_cache["v"]}


def _tail(path, n=12):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8", errors="replace") as f:
        return [ln.rstrip() for ln in f.readlines()[-n:]]


def extra(run_id):
    g = generators.get(run_id)
    st = g.state if g else sources.load_state(run_id) if sources.manifest(run_id) else None
    job = g.job if g else None
    out = {"generator": {
        "prepared": st is not None,
        "sent_total": sum(st["by_kind"].values()) if st else 0,
        "by_kind": st["by_kind"] if st else {}, "position": st["position"] if st else 0,
        "max_event_time": st["max_event_time"] if st else None, "last_record": st["last_record"] if st else None,
        "job": None if not job else {k: job[k] for k in ("target", "rate", "sent", "started", "running")},
    }}
    try:
        conn = pg_src()
        try:
            out["cdc"] = {"ok": True, "enabled": run_id in connectors, **cdc.status(conn, run_id)}
        finally:
            conn.close()
    except Exception as e:
        out["cdc"] = {"ok": False, "enabled": run_id in connectors, "error": str(e)[:300]}
    result_path = os.path.join(DATA_DIR, "outputs", run_id, "kafka_batch_ingest.json")
    out["batch"] = {"result": json.load(open(result_path)) if os.path.exists(result_path) else None,
                    "log": _tail(os.path.join(DATA_DIR, "logs", f"batch-{run_id}.log"))}
    out["stream_log"] = _tail(os.path.join(DATA_DIR, "logs", f"stream-{run_id}.log"))
    out["activity"] = [a for a in activity if a["run_id"] in (run_id, None)][-60:]
    return out


snap = collect.Snapshotter(kafka, running_jobs, extra)


# ---------------------------------------------------------------- lần chạy
class NewRun(BaseModel):
    run_id: str
    seed: int = 42


@app.get("/api/runs")
def list_runs():
    runs = {}
    for p in glob.glob(os.path.join(DATA_DIR, "runs", "*", "manifest.json")):
        rid = os.path.basename(os.path.dirname(p))
        runs[rid] = {"run_id": rid, "prepared": True}
    try:
        for r in collect.pg_runs():
            runs.setdefault(r["run_id"], {"run_id": r["run_id"], "prepared": False}).update(
                in_pg=True, rows_processed=int(r["rows_processed"]), last_update=str(r["last_update"] or ""))
    except Exception as e:
        return {"runs": sorted(runs.values(), key=lambda r: r["run_id"]), "pg_error": str(e)[:200]}
    for r in runs.values():
        r["controllable"] = bool(commands.RUN_ID_RE.match(r["run_id"])) and r["prepared"]
    return {"runs": sorted(runs.values(), key=lambda r: (not r["controllable"], r["run_id"]))}


@app.post("/api/runs")
def create_run(body: NewRun):
    try:
        commands.check_run_id(body.run_id)
    except commands.CommandError as e:
        fail(body.run_id, "Tạo lần chạy", str(e))
    if sources.manifest(body.run_id):
        fail(body.run_id, "Tạo lần chạy", f"{body.run_id} đã tồn tại", 409)
    m = sources.prepare(body.run_id, body.seed)
    return log(body.run_id, "Tạo lần chạy",
               f"seed {m['seed']}, sim_start {m['sim_start']}, {m['n_products']} sản phẩm, topic "
               f"{sources.topic_for(body.run_id)} (3 partition)")


# ---------------------------------------------------------------- trạng thái trực tiếp
@app.get("/api/state")
def state(run_id: str):
    return snap.get(run_id)


@app.get("/api/events")
async def events(run_id: str):
    async def gen():
        while True:
            s = await asyncio.to_thread(snap.get, run_id)
            yield f"data: {json.dumps(s, ensure_ascii=False)}\n\n"
            await asyncio.sleep(1.5)
    return StreamingResponse(gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


@app.get("/api/runs/{run_id}/kafka/tail")
def kafka_tail(run_id: str, n: int = 8):
    return kafka.tail(run_id, max(1, min(n, 50)))


# ---------------------------------------------------------------- nguồn: bộ sinh JSON
class GenJob(BaseModel):
    total: int = Field(0, ge=0, le=5_000_000)      # 0 = không giới hạn (tới khi bấm Dừng / hết thời lượng)
    rate: float = Field(200, ge=0, le=5000)         # 0 = nhanh nhất có thể
    duration: float = Field(0, ge=0, le=3600)


def generator(run_id):
    if run_id not in generators:
        generators[run_id] = sources.Generator(run_id)
    return generators[run_id]


@app.post("/api/runs/{run_id}/generator/start")
def gen_start(run_id: str, body: GenJob):
    controllable(run_id)
    g = generator(run_id)
    if g.job and g.job["running"]:
        fail(run_id, "Bộ sinh", "Bộ sinh đang gửi; hãy dừng trước", 409)
    stop = threading.Event()
    g.job = {"target": body.total, "rate": body.rate, "sent": 0, "running": True,
             "started": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "stop": stop}
    desc = (f"{body.total:,} sự kiện" if body.total else "không giới hạn") + \
           (f", {body.rate:g}/giây" if body.rate else ", nhanh nhất") + (f", tối đa {body.duration:g}s" if body.duration else "")
    log(run_id, "Bộ sinh: bắt đầu gửi", desc)

    def work():
        t0 = time.monotonic()
        try:
            n = g.run(get_producer(), body.total, body.rate, body.duration, stop)
            log(run_id, "Bộ sinh: xong", f"đã gửi {n:,} bản ghi trong {time.monotonic() - t0:.1f}s "
                                         f"(vị trí kịch bản {g.state['position']:,})")
        except Exception as e:
            log(run_id, "Bộ sinh: lỗi", str(e)[:300], ok=False)
        finally:
            g.job["running"] = False

    threading.Thread(target=work, daemon=True).start()
    return {"ok": True}


@app.post("/api/runs/{run_id}/generator/stop")
def gen_stop(run_id: str):
    g = generators.get(run_id)
    if not g or not g.job or not g.job["running"]:
        raise HTTPException(409, "Bộ sinh không chạy")
    g.job["stop"].set()
    log(run_id, "Bộ sinh: dừng", f"đã gửi {g.job['sent']:,} bản ghi")
    return {"ok": True}


# ---------------------------------------------------------------- nguồn: sự kiện đặc biệt
class Special(BaseModel):
    kind: str


@app.post("/api/runs/{run_id}/special")
def special(run_id: str, body: Special):
    controllable(run_id)
    g = generator(run_id)
    with locks[run_id]:
        try:
            records, desc, kind = g.special(body.kind)
        except ValueError as e:
            fail(run_id, "Sự kiện đặc biệt", str(e))
        n = get_producer().send(run_id, records)
        for r in records:
            g.note(kind, r)
        sources.save_state(run_id, g.state)
    return log(run_id, f"Sự kiện đặc biệt: {body.kind}", f"{desc} ({n} bản ghi)")


# ---------------------------------------------------------------- nguồn: JSON tùy chỉnh
class Custom(BaseModel):
    text: str
    include_invalid: bool = False


def _products(run_id):
    return {p["product_id"] for p in build_catalog(sources.manifest(run_id)["seed"])}


@app.post("/api/runs/{run_id}/custom/validate")
def custom_validate(run_id: str, body: Custom):
    controllable(run_id)
    try:
        return {"lines": validation.check_lines(body.text, run_id, _products(run_id))}
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/api/runs/{run_id}/custom/send")
def custom_send(run_id: str, body: Custom):
    lines = custom_validate(run_id, body)["lines"]
    chosen = [ln for ln in lines if body.include_invalid or ln["reason"] is None]
    if not chosen:
        fail(run_id, "JSON tùy chỉnh", "Không có dòng nào để gửi")
    # gửi nguyên văn từng dòng (không sửa), để Spark thấy đúng những gì người dùng dán
    n = get_producer().send(run_id, [ln["raw"] for ln in chosen])
    g = generator(run_id)
    for ln in chosen:
        g.note("custom", ln["raw"])
    sources.save_state(run_id, g.state)
    bad = sum(1 for ln in chosen if ln["reason"])
    return log(run_id, "JSON tùy chỉnh", f"đã gửi {n} dòng ({bad} dòng dự đoán không hợp lệ)")


# ---------------------------------------------------------------- nguồn: cơ sở dữ liệu + CDC polling
class DbInsert(BaseModel):
    n: int = Field(5, ge=1, le=1000)


class DbUpdate(BaseModel):
    action: str
    n: int = Field(3, ge=1, le=1000)


class Toggle(BaseModel):
    enabled: bool


@app.post("/api/runs/{run_id}/db/insert")
def db_insert(run_id: str, body: DbInsert):
    controllable(run_id)
    conn = pg_src()
    try:
        cdc.insert_orders(conn, run_id, build_catalog(sources.manifest(run_id)["seed"]), body.n)
        conn.commit()
    finally:
        conn.close()
    return log(run_id, "Nguồn DB: thêm đơn", f"INSERT {body.n} đơn vào shop_src.orders (+ order_items)")


@app.post("/api/runs/{run_id}/db/update")
def db_update(run_id: str, body: DbUpdate):
    controllable(run_id)
    if body.action not in cdc.UPDATES:
        raise HTTPException(400, "action không hợp lệ")
    conn = pg_src()
    try:
        n = cdc.update_orders(conn, run_id, body.action, body.n)
        conn.commit()
    finally:
        conn.close()
    return log(run_id, "Nguồn DB: cập nhật", f"UPDATE {n} đơn: {cdc.UPDATES[body.action]}")


@app.post("/api/runs/{run_id}/db/connector")
def db_connector(run_id: str, body: Toggle):
    controllable(run_id)
    (connectors.add if body.enabled else connectors.discard)(run_id)
    return log(run_id, "Connector CDC", "bật (quét mỗi 1 giây)" if body.enabled else "tắt")


def connector_loop():
    while True:
        time.sleep(1)
        for run_id in list(connectors):
            try:
                conn = pg_src()
                try:
                    rows, evs = cdc.poll_once(conn, run_id, lambda e: get_producer().send(run_id, e))
                finally:
                    conn.close()
                if rows:
                    log(run_id, "Connector CDC", f"chụp {rows} dòng thay đổi -> {evs} sự kiện vào Kafka")
            except Exception as e:
                connectors.discard(run_id)
                log(run_id, "Connector CDC: lỗi, đã tắt", str(e)[:300], ok=False)


threading.Thread(target=connector_loop, daemon=True).start()


# ---------------------------------------------------------------- xử lý: streaming / batch
def _free_cores():
    m = collect.spark_master()
    return m["cores"] - m["coresused"]


@app.post("/api/runs/{run_id}/stream/start")
def stream_start(run_id: str):
    controllable(run_id)
    if "stream" in collect.run_ps(spark_container()).get(run_id, ()):
        fail(run_id, "Streaming", "Streaming của lần chạy này đang chạy", 409)
    if _free_cores() < commands.STREAM_CORES:
        fail(run_id, "Streaming", f"Cụm Spark không còn đủ {commands.STREAM_CORES} lõi trống", 409)
    spark_container().exec_run(commands.build("stream_start", run_id), detach=True)
    _jobs_cache["t"] = 0
    return log(run_id, "Streaming: khởi động",
               f"spark-submit sales_streaming.py ({commands.STREAM_CORES} lõi), log data/logs/stream-{run_id}.log")


@app.post("/api/runs/{run_id}/stream/stop")
def stream_stop(run_id: str):
    controllable(run_id)
    r = spark_container().exec_run(commands.build("stream_stop", run_id))
    _jobs_cache["t"] = 0
    if r.exit_code != 0:
        fail(run_id, "Streaming: dừng", "Không có tiến trình streaming nào của lần chạy này", 409)
    return log(run_id, "Streaming: dừng", "đã gửi SIGTERM (dừng êm, giữ checkpoint)")


class BatchRange(BaseModel):
    starting: dict | None = None    # {partition: offset}; None = earliest
    ending: dict | None = None      # {partition: offset}; None = latest


@app.post("/api/runs/{run_id}/batch/start")
def batch_start(run_id: str, body: BatchRange):
    controllable(run_id)
    jobs = collect.run_ps(spark_container()).get(run_id, ())
    if "batch" in jobs:
        fail(run_id, "Batch", "Job batch của lần chạy này đang chạy", 409)
    if _free_cores() < commands.BATCH_CORES:
        fail(run_id, "Batch", f"Cụm Spark không còn đủ {commands.BATCH_CORES} lõi trống", 409)
    try:
        argv = commands.build("batch_start", run_id, SPARK_APPS_DIR, sources.TOPIC_PREFIX,
                              body.starting, body.ending)
    except commands.CommandError as e:
        fail(run_id, "Batch", str(e))
    spark_container().exec_run(argv, detach=True)
    _jobs_cache["t"] = 0
    rng = "earliest → latest" if body.starting is None and body.ending is None else \
        f"{body.starting or 'earliest'} → {body.ending or 'latest'}"
    msg = f"spark-submit kafka_batch_ingest.py, offset {rng}"
    if "stream" in jobs:
        msg += " (lưu ý: streaming cũng đang chạy)"
    return log(run_id, "Batch: khởi động", msg)


@app.get("/api/activity")
def get_activity(run_id: str | None = None):
    return [a for a in activity if run_id is None or a["run_id"] == run_id][-200:]


STATIC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
if os.path.isdir(STATIC):
    app.mount("/", StaticFiles(directory=STATIC, html=True), name="static")
