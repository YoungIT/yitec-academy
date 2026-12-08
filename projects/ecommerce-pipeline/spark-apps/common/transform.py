"""Kiểm tra, chuẩn hóa, làm giàu sự kiện (F3). Dùng chung cho streaming, batch và kiểm thử.

Luồng: raw_value (chuỗi JSON) -> parse -> chuẩn hóa -> nối danh mục sản phẩm -> kiểm tra
      -> invalid_reason (NULL nếu hợp lệ) -> tính doanh thu, cửa sổ thời gian.
"""
from pyspark.sql import functions as F

from common.schema import (CLEAN_COLUMNS, EVENT_TYPES, MONEY, ORDER_STATUSES, PAYMENT_STATUSES,
                           PRODUCT_EVENT_TYPES, RAW_FIELDS, RAW_SCHEMA)

# Thứ tự kiểm tra: lý do đầu tiên khớp sẽ được ghi nhận.
INVALID_REASONS = [
    "malformed_json", "missing_required_field", "invalid_event_type", "invalid_timestamp",
    "wrong_run", "missing_product_id", "unknown_product", "missing_order_id",
    "invalid_quantity", "invalid_price", "invalid_discount", "invalid_order_status",
    "invalid_payment_status", "missing_payment_method",
]


def from_kafka(kafka_df):
    return kafka_df.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )


def from_text(text_df):
    """Cho dữ liệu đọc bằng spark.read.text(...) (file JSONL)."""
    return text_df.select(
        F.col("value").alias("raw_value"),
        F.lit(None).cast("int").alias("kafka_partition"),
        F.lit(None).cast("long").alias("kafka_offset"),
        F.lit(None).cast("timestamp").alias("kafka_timestamp"),
    )


def _s(c):
    """Chuỗi đã trim; chuỗi rỗng -> NULL."""
    t = F.trim(c)
    return F.when(t == "", None).otherwise(t)


def parse_and_normalize(df):
    d = F.col("d")
    all_null = None
    for f in RAW_FIELDS:
        cond = d[f].isNull()
        all_null = cond if all_null is None else (all_null & cond)
    return (
        df.withColumn("d", F.from_json("raw_value", RAW_SCHEMA))
        .select(
            "raw_value", "kafka_partition", "kafka_offset", "kafka_timestamp",
            (d.isNull() | all_null).alias("_malformed"),
            _s(d.event_id).alias("event_id"),
            _s(d.run_id).alias("run_id"),
            F.lower(_s(d.event_type)).alias("event_type"),
            _s(d.event_time).alias("_event_time_raw"),
            F.to_timestamp(_s(d.event_time)).alias("event_time"),
            F.to_timestamp(_s(d.sent_at)).alias("sent_at"),
            _s(d.session_id).alias("session_id"),
            F.upper(_s(d.product_id)).alias("product_id"),
            _s(d.order_id).alias("order_id"),
            _s(d.quantity).alias("_quantity_raw"),
            _s(d.quantity).cast("double").alias("_quantity_d"),
            _s(d.unit_price).alias("_unit_price_raw"),
            _s(d.unit_price).cast(MONEY).alias("unit_price"),
            _s(d.discount_amount).alias("_discount_raw"),
            F.coalesce(_s(d.discount_amount).cast(MONEY), F.lit(0).cast(MONEY)).alias("discount_amount"),
            F.lower(_s(d.payment_method)).alias("payment_method"),
            F.lower(_s(d.status)).alias("status"),
        )
    )


def enrich(df, products_df):
    """Nối danh mục sản phẩm (stream-static join, broadcast vì danh mục nhỏ)."""
    dim = F.broadcast(products_df.select(
        F.col("product_id").alias("_pid"), "product_name", "category"))
    return df.join(dim, df.product_id == dim._pid, "left").drop("_pid")


def validate(df, expected_run_id=None):
    et = F.col("event_type")
    qd = F.col("_quantity_d")
    gross = F.col("_quantity_d") * F.col("unit_price")
    needs_qty = et.isin("add_to_cart", "order")
    checks = [
        ("malformed_json", F.col("_malformed")),
        ("missing_required_field", F.col("event_id").isNull() | F.col("run_id").isNull()
         | et.isNull() | F.col("_event_time_raw").isNull() | F.col("session_id").isNull()),
        ("invalid_event_type", ~et.isin(*EVENT_TYPES)),
        ("invalid_timestamp", F.col("event_time").isNull()),
        ("wrong_run", F.lit(False) if expected_run_id is None else (F.col("run_id") != F.lit(expected_run_id))),
        ("missing_product_id", et.isin(*PRODUCT_EVENT_TYPES) & F.col("product_id").isNull()),
        ("unknown_product", et.isin(*PRODUCT_EVENT_TYPES) & F.col("category").isNull()),
        ("missing_order_id", et.isin("order", "payment") & F.col("order_id").isNull()),
        ("invalid_quantity", needs_qty & (qd.isNull() | (qd <= 0) | (qd != F.floor(qd)))),
        ("invalid_price", needs_qty & (F.col("unit_price").isNull() | (F.col("unit_price") < 0))),
        ("invalid_discount", (et == "order") & (
            (F.col("_discount_raw").isNotNull() & F.col("_discount_raw").cast(MONEY).isNull())
            | (F.col("discount_amount") < 0) | (F.col("discount_amount") > gross))),
        ("invalid_order_status", (et == "order") & ~F.coalesce(F.col("status").isin(*ORDER_STATUSES), F.lit(False))),
        ("invalid_payment_status", (et == "payment") & ~F.coalesce(F.col("status").isin(*PAYMENT_STATUSES), F.lit(False))),
        ("missing_payment_method", (et == "payment") & F.col("payment_method").isNull()),
    ]
    reason = None
    for name, cond in checks:
        reason = F.when(cond, F.lit(name)) if reason is None else reason.when(cond, F.lit(name))
    return df.withColumn("invalid_reason", reason)


def add_measures(df):
    is_order = F.col("event_type") == "order"
    qty = F.col("_quantity_d").cast("int")
    gross = F.when(is_order, (qty * F.col("unit_price")).cast(MONEY))
    return (
        df.withColumn("quantity", qty)
        .withColumn("gross_revenue", gross)
        .withColumn("net_revenue", F.when(is_order, (gross - F.col("discount_amount")).cast(MONEY)))
        .withColumn("discount_amount", F.when(is_order, F.col("discount_amount")))
        .withColumn("window_start", F.date_trunc("minute", F.col("event_time")))
        .withColumn("event_date", F.to_date("event_time"))
    )


def prepare(raw_df, products_df, expected_run_id=None):
    """raw_df có cột raw_value + kafka_*; trả về DataFrame có invalid_reason."""
    return add_measures(validate(enrich(parse_and_normalize(raw_df), products_df), expected_run_id))


def valid_events(prepared):
    return prepared.filter(F.col("invalid_reason").isNull()).select(*CLEAN_COLUMNS)


def invalid_events(prepared, run_id):
    return prepared.filter(F.col("invalid_reason").isNotNull()).select(
        F.lit(run_id).alias("run_id"),
        F.col("run_id").alias("claimed_run_id"),
        "event_id", "invalid_reason", "raw_value",
        "kafka_partition", "kafka_offset", "kafka_timestamp",
    )


def dedup(clean_df):
    """Batch: cùng (run_id, event_id) chỉ giữ một bản."""
    return clean_df.dropDuplicates(["run_id", "event_id"])
