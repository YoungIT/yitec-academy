"""Đọc/ghi dữ liệu dùng chung cho các job."""
import json
import os
from decimal import Decimal

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.config import Paths, run_dir
from common.schema import PRODUCT_SCHEMA
from common.transform import dedup


def spark_session(app_name, **conf):
    b = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC")
    for k, v in conf.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_manifest(run_id):
    path = os.path.join(run_dir(run_id), "manifest.json")
    if not os.path.exists(path):
        raise SystemExit(f"Không thấy {path}. Chạy 'make prepare RUN_ID={run_id}' trước.")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def load_products_pdf(run_id):
    path = os.path.join(run_dir(run_id), "products.csv")
    pdf = pd.read_csv(path, dtype={"product_id": str})
    pdf["list_price"] = pdf["list_price"].map(lambda v: Decimal(str(v)))
    return pdf[["product_id", "product_name", "category", "brand", "list_price"]]


def products_df(spark, pdf):
    return spark.createDataFrame(pdf.to_dict("records"), schema=PRODUCT_SCHEMA)


def read_clean_events(spark, run_id, date_from=None, date_to=None):
    """Đọc sự kiện sạch của một lần chạy từ HDFS và LOẠI TRÙNG theo event_id.

    Streaming có thể ghi lặp một micro-batch xuống HDFS nếu sự cố xảy ra giữa lúc ghi
    Parquet và lúc commit Postgres, nên mọi phép đọc batch đều phải dedup.
    """
    df = spark.read.parquet(Paths.clean_events).filter(F.col("run_id") == run_id)
    if date_from:
        df = df.filter(F.col("event_time") >= F.to_timestamp(F.lit(date_from)))
    if date_to:
        df = df.filter(F.col("event_time") < F.to_timestamp(F.lit(date_to)))
    return dedup(df)


def save_pdf(pdf, path_no_ext):
    """Xuất CSV + JSON (F8)."""
    pdf.to_csv(path_no_ext + ".csv", index=False)
    pdf.to_json(path_no_ext + ".json", orient="records", force_ascii=False, indent=2,
                date_format="iso", default_handler=str)
