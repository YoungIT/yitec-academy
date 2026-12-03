#!/usr/bin/env python3
"""Benchmark batch (N4, E5): cùng một file sự kiện, đo pipeline batch đầy đủ
(đọc JSON -> kiểm tra/chuẩn hóa/làm giàu -> loại trùng -> ghi Parquet -> tính chỉ số F4).

Mỗi cấu hình: chạy làm nóng rồi đo N lần; báo trung vị, min, max, bản ghi/giây,
shuffle và spill (lấy từ REST API của Spark UI), dung lượng Parquet đầu ra.
Cấu hình tài nguyên đặt qua spark-submit (--total-executor-cores, --executor-memory, ...).
"""
import argparse
import datetime as dt
import json
import os
import statistics
import time
import urllib.request

from pyspark.sql import functions as F

from common import metrics
from common.config import DATA_DIR, Paths
from common.io import load_products_pdf, products_df, spark_session
from common.transform import dedup, from_text, prepare, valid_events

from batch.compact import file_stats


def stage_metrics(spark, seen):
    url = spark.sparkContext.uiWebUrl
    app = spark.sparkContext.applicationId
    with urllib.request.urlopen(f"{url}/api/v1/applications/{app}/stages?status=complete") as r:
        stages = json.load(r)
    tot = {"shuffle_read_bytes": 0, "shuffle_write_bytes": 0, "memory_spill_bytes": 0,
           "disk_spill_bytes": 0, "stages": 0}
    for s in stages:
        key = (s["stageId"], s["attemptId"])
        if key in seen:
            continue
        seen.add(key)
        tot["shuffle_read_bytes"] += s.get("shuffleReadBytes", 0)
        tot["shuffle_write_bytes"] += s.get("shuffleWriteBytes", 0)
        tot["memory_spill_bytes"] += s.get("memoryBytesSpilled", 0)
        tot["disk_spill_bytes"] += s.get("diskBytesSpilled", 0)
        tot["stages"] += 1
    return tot


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="vd file:///opt/data/bench/events_1m.jsonl")
    ap.add_argument("--run-id", required=True, help="run đã prepare (lấy danh mục sản phẩm)")
    ap.add_argument("--label", required=True, help="tên cấu hình, vd 1m-2c-8p")
    ap.add_argument("--partitions", type=int, default=8)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1)
    args = ap.parse_args()

    spark = spark_session(f"bench-batch-{args.label}",
                          **{"spark.sql.shuffle.partitions": str(args.partitions)})
    sc = spark.sparkContext
    products = products_df(spark, load_products_pdf(args.run_id)).cache()
    out_path = f"{Paths.bench}/{args.label}"
    seen = set()
    stage_metrics(spark, seen)

    runs = []
    for i in range(args.warmup + args.repeat):
        t0 = time.perf_counter()
        raw = spark.read.text(args.input).repartition(args.partitions)
        prepared = prepare(from_text(raw), products, expected_run_id=args.run_id).cache()
        n_in = prepared.count()
        clean = dedup(valid_events(prepared))
        clean.write.mode("overwrite").partitionBy("event_date").parquet(out_path)
        ev = spark.read.parquet(out_path).withColumn("run_id", F.lit(args.run_id))
        n_clean = ev.count()
        metrics.sales_summary(ev).collect()
        metrics.top_products(ev, "units").collect()
        metrics.top_products(ev, "revenue").collect()
        metrics.sales_by_category(ev).collect()
        metrics.funnel(ev).collect()
        elapsed = time.perf_counter() - t0
        prepared.unpersist()
        sm = stage_metrics(spark, seen)
        phase = "warmup" if i < args.warmup else "measure"
        runs.append({"phase": phase, "seconds": round(elapsed, 3), "input_records": n_in,
                     "clean_records": n_clean, **sm})
        print(f"[{args.label}] lần {i + 1} ({phase}): {elapsed:.2f}s, {n_in / elapsed:,.0f} bản ghi/giây", flush=True)

    measured = [r for r in runs if r["phase"] == "measure"]
    secs = [r["seconds"] for r in measured]
    med = statistics.median(secs)
    conf = sc.getConf()
    result = {
        "label": args.label,
        "input": args.input,
        "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
        "partitions": args.partitions,
        "executor_cores": conf.get("spark.executor.cores", None),
        "executor_memory": conf.get("spark.executor.memory", None),
        "cores_max": conf.get("spark.cores.max", None),
        "default_parallelism": sc.defaultParallelism,
        "input_records": measured[0]["input_records"],
        "median_seconds": med,
        "min_seconds": min(secs),
        "max_seconds": max(secs),
        "records_per_sec": round(measured[0]["input_records"] / med, 1),
        "shuffle_write_bytes_median": statistics.median(r["shuffle_write_bytes"] for r in measured),
        "spill_bytes_median": statistics.median(r["memory_spill_bytes"] + r["disk_spill_bytes"] for r in measured),
        "parquet_output": file_stats(spark, out_path),
        "runs": runs,
    }
    os.makedirs(os.path.join(DATA_DIR, "outputs", "bench"), exist_ok=True)
    path = os.path.join(DATA_DIR, "outputs", "bench", f"batch-{args.label}.json")
    with open(path, "w") as f:
        json.dump(result, f, indent=2)
    print(json.dumps({k: v for k, v in result.items() if k != "runs"}, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
