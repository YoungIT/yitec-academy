#!/usr/bin/env python3
"""Gộp tệp nhỏ (N4). Streaming ghi một nhóm tệp Parquet mỗi micro-batch (5 giây) nên sinh rất nhiều
tệp nhỏ; job này đọc lại một lần chạy, loại trùng, ghi thành ít tệp hơn và báo số tệp trước/sau."""
import argparse
import json
import os

from common.config import HDFS_BASE, Paths, output_dir
from common.io import read_clean_events, spark_session


def file_stats(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return {"files": 0, "bytes": 0}
    it = fs.listFiles(p, True)
    n = size = 0
    while it.hasNext():
        st = it.next()
        if st.getPath().getName().endswith(".parquet"):
            n += 1
            size += st.getLen()
    return {"files": n, "bytes": size, "avg_kb": round(size / n / 1024, 1) if n else 0}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--files-per-day", type=int, default=1)
    args = ap.parse_args()

    spark = spark_session(f"ecommerce-compact-{args.run_id}")
    src = f"{Paths.clean_events}/run_id={args.run_id}"
    dst_root = f"{HDFS_BASE}/clean/events_compacted"
    dst = f"{dst_root}/run_id={args.run_id}"
    before = file_stats(spark, src)
    df = read_clean_events(spark, args.run_id)
    (df.repartition(args.files_per_day, "event_date").drop("run_id")
       .write.mode("overwrite").partitionBy("event_date").parquet(dst))
    after = file_stats(spark, dst)
    result = {"run_id": args.run_id, "source": src, "compacted": dst, "before": before, "after": after}
    print(json.dumps(result, indent=2))
    with open(os.path.join(output_dir(args.run_id), "compaction.json"), "w") as f:
        json.dump(result, f, indent=2)
    spark.stop()


if __name__ == "__main__":
    main()
