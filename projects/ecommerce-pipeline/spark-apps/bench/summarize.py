#!/usr/bin/env python3
"""Gộp kết quả benchmark batch thành một bảng; tính speedup và efficiency (E5).

speedup(c)    = thời gian trung vị của cấu hình ít lõi nhất / thời gian của cấu hình c (cùng input)
efficiency(c) = speedup(c) / (số lõi của c / số lõi của cấu hình cơ sở)
"""
import glob
import json
import os

import pandas as pd

from common.config import DATA_DIR


def main():
    files = sorted(glob.glob(os.path.join(DATA_DIR, "outputs", "bench", "batch-*.json")))
    if not files:
        raise SystemExit("Chưa có kết quả benchmark batch (data/outputs/bench/batch-*.json).")
    rows = []
    for path in files:
        with open(path) as f:
            r = json.load(f)
        rows.append({
            "label": r["label"], "input_records": r["input_records"],
            "cores": int(r["cores_max"] or r["default_parallelism"]),
            "partitions": r["partitions"], "median_s": r["median_seconds"],
            "min_s": r["min_seconds"], "max_s": r["max_seconds"],
            "records_per_s": r["records_per_sec"],
            "shuffle_MB": round(r["shuffle_write_bytes_median"] / 2**20, 1),
            "spill_MB": round(r["spill_bytes_median"] / 2**20, 1),
            "parquet_files": r["parquet_output"]["files"],
            "parquet_MB": round(r["parquet_output"]["bytes"] / 2**20, 1),
        })
    df = pd.DataFrame(rows).sort_values(["input_records", "cores", "partitions"])
    out = []
    for _, g in df.groupby("input_records"):
        base = g.sort_values(["cores", "median_s"]).iloc[0]
        g = g.copy()
        g["speedup"] = (base["median_s"] / g["median_s"]).round(2)
        g["efficiency"] = (g["speedup"] / (g["cores"] / base["cores"])).round(2)
        out.append(g)
    res = pd.concat(out)
    path = os.path.join(DATA_DIR, "outputs", "bench", "batch_summary.csv")
    res.to_csv(path, index=False)
    print(res.to_string(index=False))
    print(f"\n-> {path}")


if __name__ == "__main__":
    main()
