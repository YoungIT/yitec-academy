"""Danh sách trắng các lệnh chạy trong container spark-master (qua docker exec).

Chỉ có các hành động cố định dưới đây, mô phỏng đúng các target trong Makefile
(`make stream`, `make stop-stream`, và job batch mới). Không bao giờ chạy chuỗi do người dùng nhập:
run_id phải khớp RUN_ID_RE, offset phải là số nguyên, mọi giá trị đều được shlex.quote.
"""
import json
import re
import shlex

# Control Center chỉ điều khiển các lần chạy do nó tạo (tiền tố cc-); lần chạy khác chỉ được xem.
RUN_ID_RE = re.compile(r"^cc-[A-Za-z0-9_-]{1,61}$")
STREAM_APP = "/opt/spark-apps/streaming/sales_streaming.py"
STREAM_CORES = 2
BATCH_CORES = 2


class CommandError(ValueError):
    pass


def check_run_id(run_id):
    if not isinstance(run_id, str) or not RUN_ID_RE.match(run_id):
        raise CommandError("run_id phải có dạng cc-<chữ, số, - hoặc _> (tối đa 64 ký tự)")
    return run_id


def offsets_spec(topic, offsets, default):
    """{partition: offset} -> chuỗi JSON cho option startingOffsets/endingOffsets của Spark.
    None -> 'earliest' / 'latest'."""
    if offsets is None:
        return default
    if not isinstance(offsets, dict) or not offsets:
        raise CommandError("offsets phải là {partition: offset}")
    clean = {}
    for p, o in offsets.items():
        if not str(p).isdigit() or isinstance(o, bool) or not isinstance(o, int) or o < 0:
            raise CommandError(f"offset không hợp lệ: {p}={o!r}")
        clean[str(int(p))] = o
    return json.dumps({topic: clean}, separators=(",", ":"))


def build(action, run_id, spark_apps_dir="/opt/spark-apps", topic_prefix="ecommerce-events",
          starting=None, ending=None):
    """Trả về argv cho `docker exec`, hoặc raise CommandError."""
    run_id = check_run_id(run_id)
    r = shlex.quote(run_id)
    if action == "stream_start":
        return ["bash", "-c",
                f"spark-submit --total-executor-cores {STREAM_CORES} {STREAM_APP} --run-id {r} "
                f"> /opt/data/logs/stream-{run_id}.log 2>&1"]
    if action == "stream_stop":
        return ["pkill", "-TERM", "-f", f"^python3 {STREAM_APP} --run-id {run_id}( |$)"]
    if action == "batch_start":
        topic = f"{topic_prefix}.{run_id}"
        app = shlex.quote(f"{spark_apps_dir.rstrip('/')}/batch/kafka_batch_ingest.py")
        s = shlex.quote(offsets_spec(topic, starting, "earliest"))
        e = shlex.quote(offsets_spec(topic, ending, "latest"))
        return ["bash", "-c",
                f"spark-submit --total-executor-cores {BATCH_CORES} {app} --run-id {r} "
                f"--starting-offsets {s} --ending-offsets {e} > /opt/data/logs/batch-{run_id}.log 2>&1"]
    raise CommandError(f"hành động không được phép: {action!r}")


# Liệt kê tiến trình (chỉ đọc), dùng để biết job nào đang chạy
PS = ["ps", "-eo", "pid,args"]


def running_jobs(ps_output):
    """Từ output `ps -eo pid,args` -> {run_id: set('stream'|'batch')}.
    Tính mọi tiến trình của job (bash -c, JVM spark-submit, driver Python) để không lỡ lúc job vừa khởi động."""
    out = {}
    for line in ps_output.splitlines():
        m = re.search(r"/(streaming/sales_streaming|batch/kafka_batch_ingest)\.py --run-id ([A-Za-z0-9_-]+)", line)
        if m:
            out.setdefault(m.group(2), set()).add("stream" if m.group(1).startswith("streaming") else "batch")
    return out
