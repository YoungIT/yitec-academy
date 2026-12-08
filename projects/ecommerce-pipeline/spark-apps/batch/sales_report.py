#!/usr/bin/env python3
"""Báo cáo bán hàng batch (F4, F8) bằng Spark trên dữ liệu lịch sử ở HDFS.

Xuất CSV + JSON vào data/outputs/<run_id>/reports/ và Parquet vào HDFS.
Đồng thời so tổng với "đáp án đúng" do bộ sinh dữ liệu ghi trong manifest.
"""
import argparse
import datetime as dt
import json
import os

from common import metrics
from common.config import Paths, output_dir
from common.io import load_manifest, read_clean_events, save_pdf, spark_session


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--from", dest="date_from", help="event_time >= (ISO, UTC)")
    ap.add_argument("--to", dest="date_to", help="event_time < (ISO, UTC)")
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--granularity", default="hour", choices=["minute", "hour", "day"])
    args = ap.parse_args()

    spark = spark_session(f"ecommerce-report-{args.run_id}")
    ev = read_clean_events(spark, args.run_id, args.date_from, args.date_to).cache()

    reports = {
        "summary": metrics.sales_summary(ev),
        "top_by_units": metrics.top_products(ev, "units", args.top),
        "top_by_revenue": metrics.top_products(ev, "revenue", args.top),
        "sales_by_time": metrics.sales_by_time(ev, args.granularity),
        "sales_by_category": metrics.sales_by_category(ev),
        "funnel": metrics.funnel(ev),
        "payments": metrics.payment_stats(ev),
    }
    out = output_dir(args.run_id, "reports")
    for name, df in reports.items():
        pdf = df.toPandas()
        save_pdf(pdf, os.path.join(out, name))
        df.write.mode("overwrite").parquet(f"{Paths.reports}/run_id={args.run_id}/{name}")
        print(f"\n=== {name} ===")
        print(pdf.to_string(index=False, max_rows=30))

    summary = reports["summary"].toPandas().iloc[0].to_dict()
    manifest = load_manifest(args.run_id)
    check = None
    if manifest.get("sends") and not (args.date_from or args.date_to):
        gt = manifest["sends"][-1]["ground_truth"]
        check = {
            k: {"pipeline": float(summary[pk]), "generator": gt[gk],
                "diff": float(summary[pk]) - gt[gk]}
            for k, pk, gk in [("orders", "orders", "valid_orders"), ("units", "units", "units_sold"),
                              ("net_revenue", "net_revenue", "net_revenue")]
        }
        check["note"] = ("Chênh lệch (nếu có) đến từ sự kiện đến muộn quá watermark bị loại "
                         f"(bộ sinh ghi nhận {gt['late_events_over_watermark']} sự kiện trễ hơn ngưỡng).")
        print("\n=== So với đáp án đúng của bộ sinh dữ liệu ===")
        print(json.dumps(check, ensure_ascii=False, indent=2))

    meta = {"run_id": args.run_id, "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "from": args.date_from, "to": args.date_to, "top": args.top,
            "granularity": args.granularity, "revenue_definition": "net_revenue = doanh thu sau giảm giá của đơn hợp lệ (status=placed)",
            "ground_truth_check": check}
    with open(os.path.join(out, "report_meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2, default=str)
    print(f"\nĐã xuất báo cáo vào {out}")
    spark.stop()


if __name__ == "__main__":
    main()
