#!/usr/bin/env python3
"""Chạy các truy vấn Spark SQL trong sql/f7_queries.sql trên dữ liệu lịch sử ở HDFS (F7)."""
import argparse
import os
import re

from common.config import output_dir
from common.io import read_clean_events, save_pdf, spark_session

SQL_FILE = os.path.join(os.path.dirname(__file__), "..", "sql", "f7_queries.sql")


def parse_blocks(text):
    blocks = []
    for chunk in re.split(r"^-- name:\s*", text, flags=re.M)[1:]:
        name, _, body = chunk.partition("\n")
        body = "\n".join(line for line in body.splitlines() if not line.strip().startswith("--")).strip()
        blocks.append((name.strip(), body.rstrip(";").strip()))
    return blocks


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--from", dest="date_from")
    ap.add_argument("--to", dest="date_to")
    ap.add_argument("--product", default="")
    ap.add_argument("--file", default=SQL_FILE)
    args = ap.parse_args()
    if args.product and not re.fullmatch(r"[A-Za-z0-9_-]+", args.product):
        raise SystemExit("--product chỉ gồm chữ, số, '-' và '_'")

    spark = spark_session(f"ecommerce-sql-{args.run_id}")
    read_clean_events(spark, args.run_id, args.date_from, args.date_to).createOrReplaceTempView("events")
    spark.read.parquet(f"hdfs://namenode:9000/data/ecommerce/dim/products/run_id={args.run_id}") \
        .createOrReplaceTempView("products")

    with open(args.file, encoding="utf-8") as f:
        blocks = parse_blocks(f.read())
    out = output_dir(args.run_id, "sql")
    for name, sql in blocks:
        sql = sql.replace("${product_id}", args.product)
        df = spark.sql(sql)
        if sql.lstrip().upper().startswith("CREATE"):
            continue
        pdf = df.toPandas()
        save_pdf(pdf, os.path.join(out, name))
        print(f"\n=== {name} ({len(pdf)} dòng) ===")
        print(pdf.head(20).to_string(index=False))
    print(f"\nĐã xuất vào {out}")
    spark.stop()


if __name__ == "__main__":
    main()
