#!/usr/bin/env python3
"""Tổng hợp số đo của một lần chạy streaming (N1, E4) từ PostgreSQL + manifest của bộ sinh dữ liệu."""
import argparse
import json
import os
import sys

sys.path.insert(0, os.getenv("DASHBOARD_DIR", "/opt/dashboard"))
import queries as dq  # noqa: E402

from common.config import DATA_DIR, run_dir  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--docker-stats", help="CSV do bench/stream_bench.sh lấy mẫu (CPU/RAM)")
    args = ap.parse_args()
    conn = dq.connect()

    with open(os.path.join(run_dir(args.run_id), "manifest.json"), encoding="utf-8") as f:
        manifest = json.load(f)
    send = manifest["sends"][-1] if manifest.get("sends") else {}
    prog = dq.progress_series(conn, args.run_id)
    active = prog[prog["num_input_rows"] > 0]
    lat = dq.latency(conn, args.run_id)
    status = dq.pipeline_status(conn, args.run_id)

    result = {
        "run_id": args.run_id,
        "generator": {k: send.get(k) for k in ("target_rate", "actual_rate", "messages_sent",
                                               "delivered_ok", "delivery_failed", "elapsed_sec")},
        "spark": {
            "micro_batches": int(len(active)),
            "input_rows": int(active["num_input_rows"].sum()),
            "input_rps_median": float(active["input_rps"].median()) if len(active) else None,
            "processed_rps_median": float(active["processed_rps"].median()) if len(active) else None,
            "processed_rps_max": float(active["processed_rps"].max()) if len(active) else None,
            "batch_ms_median": float(active["trigger_ms"].median()) if len(active) else None,
            "batch_ms_p95": float(active["trigger_ms"].quantile(0.95)) if len(active) else None,
            "max_offsets_behind": int(active["max_offsets_behind"].max()) if len(active) else None,
            "dropped_late": int(status["dropped_late"]),
            "dropped_duplicates_spark": int(status["spark_duplicates"]),
            "duplicates_postgres": int(status["pg_duplicates"]),
            "invalid_records": int(status["invalid"]),
        },
        "latency_ms": {k: (float(v) if v is not None else None) for k, v in lat.items()},
        "targets": {"latency_note": "Mục tiêu thiết kế: dashboard làm mới 5-10 giây; báo cáo p50/p95 thực đo."},
    }
    if args.docker_stats and os.path.exists(args.docker_stats):
        import pandas as pd
        ds = pd.read_csv(args.docker_stats)
        ds["cpu"] = ds["cpu"].str.rstrip("%").astype(float)
        ds["mem_mib"] = ds["mem"].str.split("/").str[0].str.strip().map(_to_mib)
        result["resources"] = (ds.groupby("container")
                               .agg(cpu_pct_median=("cpu", "median"), cpu_pct_max=("cpu", "max"),
                                    mem_mib_max=("mem_mib", "max")).round(1).reset_index()
                               .to_dict("records"))
    out = os.path.join(DATA_DIR, "outputs", "bench")
    os.makedirs(out, exist_ok=True)
    path = os.path.join(out, f"stream-{args.run_id}.json")
    with open(path, "w") as f:
        json.dump(result, f, indent=2, default=str)
    print(json.dumps(result, indent=2, default=str))


def _to_mib(s):
    s = s.strip()
    for unit, mult in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024), ("B", 1 / 1024 / 1024)):
        if s.endswith(unit):
            return float(s[: -len(unit)]) * mult
    return None


if __name__ == "__main__":
    main()
