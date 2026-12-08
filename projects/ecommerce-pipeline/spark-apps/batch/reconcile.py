#!/usr/bin/env python3
"""Đối chiếu streaming với batch (F7, N2, E2).

So sánh, trên cùng tập sự kiện đủ điều kiện của một lần chạy:
  1. Tổng hợp theo cửa sổ 1 phút x sản phẩm: bảng sales_minute (streaming cộng dồn)
     vs Spark batch tính lại từ Parquet trên HDFS.
  2. Chỉ số tổng (đơn, sản phẩm, doanh thu, AOV): truy vấn dashboard vs Spark batch.
  3. Top 10 theo số lượng và theo doanh thu: truy vấn dashboard vs Spark batch.
  4. Số sự kiện theo loại: PostgreSQL vs HDFS (sau loại trùng).

Nên chạy khi streaming đã xử lý hết dữ liệu (lag = 0). Thoát mã 1 nếu có sai lệch.
"""
import argparse
import json
import os
import sys
from decimal import Decimal

import pandas as pd

sys.path.insert(0, os.getenv("DASHBOARD_DIR", "/opt/dashboard"))
import queries as dq  # noqa: E402  (chính module truy vấn mà dashboard dùng)

from common import metrics  # noqa: E402
from common.config import output_dir  # noqa: E402
from common.io import read_clean_events, spark_session  # noqa: E402


def _num(v):
    return float(v) if isinstance(v, Decimal) else v


def _ts(s):
    s = pd.to_datetime(s, utc=True)
    return s.dt.tz_convert("UTC").dt.tz_localize(None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    args = ap.parse_args()
    run_id = args.run_id

    spark = spark_session(f"ecommerce-reconcile-{run_id}")
    ev = read_clean_events(spark, run_id).cache()
    conn = dq.connect()
    report = {"run_id": run_id, "checks": {}}
    ok = True

    # 1) Cửa sổ 1 phút x sản phẩm
    b = metrics.sales_by_minute_product(ev).toPandas()
    s = dq.q(conn, """SELECT window_start, product_id, units, gross, discount, net, line_count
                      FROM sales_minute WHERE run_id = %(r)s""", {"r": run_id})
    b["window_start"], s["window_start"] = _ts(b["window_start"]), _ts(s["window_start"])
    m = b.merge(s, on=["window_start", "product_id"], how="outer", suffixes=("_batch", "_stream"),
                indicator=True)
    diff_rows = []
    for col in ("units", "gross", "discount", "net", "line_count"):
        cb, cs = m[f"{col}_batch"].map(_num).fillna(0), m[f"{col}_stream"].map(_num).fillna(0)
        bad = (cb - cs).abs() > 1e-6
        if bad.any():
            diff_rows.append(m.loc[bad, ["window_start", "product_id", f"{col}_batch", f"{col}_stream"]])
    n_diff = sum(len(d) for d in diff_rows)
    report["checks"]["sales_minute"] = {
        "cells_batch": int(len(b)), "cells_stream": int(len(s)),
        "only_in_batch": int((m["_merge"] == "left_only").sum()),
        "only_in_stream": int((m["_merge"] == "right_only").sum()),
        "mismatched_values": n_diff, "ok": n_diff == 0}
    if diff_rows:
        print(pd.concat(diff_rows).head(20).to_string())

    # 2) Chỉ số tổng
    bs = metrics.sales_summary(ev).toPandas().iloc[0]
    f = dq.Filters(run_id=run_id)
    ds = dq.kpis(conn, f)
    pairs = [("orders", bs["orders"], ds["orders"]), ("units", bs["units"], ds["units"]),
             ("gross_revenue", bs["gross_revenue"], ds["gross"]),
             ("net_revenue", bs["net_revenue"], ds["net"]),
             ("aov_net", bs["aov_net"], ds["aov"])]
    totals = {k: {"batch": _num(x), "dashboard": _num(y), "ok": abs(_num(x) - _num(y)) < 0.01}
              for k, x, y in pairs}
    report["checks"]["totals"] = totals

    # 3) Top 10
    for by in ("units", "revenue"):
        bt = metrics.top_products(ev, by, 10).toPandas()["product_id"].tolist()
        dt = dq.top_products(conn, f, by, 10)["product_id"].tolist()
        report["checks"][f"top10_by_{by}"] = {"batch": bt, "dashboard": dt, "ok": bt == dt}

    # 4) Số sự kiện theo loại
    hc = {r["event_type"]: r["count"] for r in ev.groupBy("event_type").count().collect()}
    pc = dq.q(conn, """
        SELECT 'order' AS t, count(*) FROM order_lines WHERE run_id = %(r)s
        UNION ALL SELECT 'payment', count(*) FROM payments WHERE run_id = %(r)s
        UNION ALL SELECT event_type, count(*) FROM session_events WHERE run_id = %(r)s GROUP BY event_type""",
                  {"r": run_id})
    pcd = dict(zip(pc["t"], pc["count"]))
    report["checks"]["event_counts"] = {
        t: {"hdfs": int(hc.get(t, 0)), "postgres": int(pcd.get(t, 0)), "ok": int(hc.get(t, 0)) == int(pcd.get(t, 0))}
        for t in sorted(set(hc) | set(pcd))}

    for name, chk in report["checks"].items():
        items = chk.values() if all(isinstance(v, dict) for v in chk.values()) else [chk]
        good = all(i.get("ok", True) for i in items)
        ok &= good
        print(f"{'OK ' if good else 'SAI'} {name}")
    report["ok"] = bool(ok)

    path = os.path.join(output_dir(run_id), "reconcile.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, ensure_ascii=False, indent=2, default=str)
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    print(f"\nKết quả đối chiếu: {'KHỚP' if ok else 'CÓ SAI LỆCH'} -> {path}")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
