#!/usr/bin/env python3
"""Spark Structured Streaming: Kafka -> kiểm tra/chuẩn hóa/loại trùng -> HDFS (Parquet) + PostgreSQL.

Hai truy vấn đọc cùng topic của một lần chạy (mỗi truy vấn có checkpoint riêng):

  clean   : bản ghi hợp lệ -> watermark(event_time) -> dropDuplicatesWithinWatermark(event_id)
            -> foreachBatch: (1) ghi Parquet lên HDFS, phân vùng run_id/event_date
                             (2) một transaction PostgreSQL: bảng sự kiện + cộng dồn sales_minute
  invalid : bản ghi lỗi -> vùng cách ly trên HDFS + đếm theo lý do vào PostgreSQL

Quy tắc dữ liệu (công bố trong README):
  * Trùng event_id: chỉ giữ bản đầu tiên (Spark state trong phạm vi watermark + khóa chính Postgres).
  * Đến muộn: sự kiện có event_time cũ hơn watermark (= event_time lớn nhất đã thấy - WATERMARK_DELAY)
    bị loại, được đếm ở stream_progress.dropped_by_watermark. Cửa sổ cũ hơn watermark coi như đã chốt.
"""
import argparse
import datetime as dt
import signal
import time

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common import pg
from common.config import KAFKA_BOOTSTRAP, TRIGGER_INTERVAL, WATERMARK_DELAY, Paths, topic_for
from common.io import load_manifest, load_products_pdf, products_df, spark_session
from common.transform import from_kafka, invalid_events, prepare, valid_events

STOP = {"flag": False}


class ProgressListener(StreamingQueryListener):
    """Ghi số đo của từng micro-batch vào PostgreSQL (thông lượng, watermark, lag, bản ghi bị loại)."""

    def __init__(self, run_id):
        self.run_id = run_id

    def onQueryStarted(self, event):
        print(f"[listener] query started: {event.name}", flush=True)

    def onQueryProgress(self, event):
        try:
            pg.save_progress(self.run_id, event.progress)
        except Exception as e:  # không để lỗi ghi số đo làm chết pipeline
            print(f"[listener] không ghi được progress: {e}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[listener] query terminated: {event.id} {event.exception or ''}", flush=True)


def clean_sink(run_id, query_name):
    def handle(df, batch_id):
        started = dt.datetime.now(dt.timezone.utc)
        if pg.batch_done(run_id, query_name, batch_id):
            print(f"[clean] batch {batch_id} đã được ghi trước đó -> bỏ qua", flush=True)
            return
        df = df.persist()
        n = df.count()
        pdf = None
        if n:
            (df.withColumn("batch_id", F.lit(batch_id))
               .withColumn("ingested_at", F.current_timestamp())
               .write.mode("append").partitionBy("run_id", "event_date").parquet(Paths.clean_events))
            pdf = df.select(*pg.PG_COLUMNS).toPandas()
        stats = pg.merge_clean_batch(run_id, query_name, batch_id, pdf, started)
        df.unpersist()
        if n:
            took = (dt.datetime.now(dt.timezone.utc) - started).total_seconds()
            print(f"[clean] batch {batch_id}: {n} bản ghi | order_lines +{stats['order_lines']} "
                  f"payments +{stats['payments']} session +{stats['session_events']} "
                  f"trùng {stats['conflicts']} | {took:.1f}s", flush=True)
    return handle


def invalid_sink(run_id):
    def handle(df, batch_id):
        df = df.persist()
        counts = [(r["invalid_reason"], r["count"]) for r in df.groupBy("invalid_reason").count().collect()]
        if counts:
            (df.withColumn("batch_id", F.lit(batch_id))
               .write.mode("append").partitionBy("run_id").parquet(Paths.quarantine))
            pg.save_invalid_counts(run_id, batch_id, counts)
            print(f"[invalid] batch {batch_id}: {dict(counts)}", flush=True)
        df.unpersist()
    return handle


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--trigger", default=TRIGGER_INTERVAL)
    ap.add_argument("--watermark", default=WATERMARK_DELAY)
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--max-offsets-per-trigger", type=int, default=50000)
    ap.add_argument("--shuffle-partitions", type=int, default=4)
    ap.add_argument("--idle-stop-sec", type=int, default=0,
                    help="Tự dừng khi không có dữ liệu mới trong N giây (0 = chạy mãi)")
    args = ap.parse_args()
    run_id = args.run_id

    manifest = load_manifest(run_id)
    pg.ensure_schema()
    pg.register_run(run_id, manifest)

    spark = spark_session(f"ecommerce-stream-{run_id}",
                          **{"spark.sql.shuffle.partitions": str(args.shuffle_partitions)})

    # Danh mục sản phẩm: HDFS (cho batch) + Postgres (cho dashboard) + DataFrame tĩnh để join
    ppdf = load_products_pdf(run_id)
    products = products_df(spark, ppdf).cache()
    products.write.mode("overwrite").parquet(f"{Paths.products}/run_id={run_id}")
    pg.upsert_products(run_id, ppdf)

    topic = topic_for(run_id)
    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("subscribe", topic)
             .option("startingOffsets", args.starting_offsets)
             .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
             .option("failOnDataLoss", "false")
             .load())
    prepared = prepare(from_kafka(kafka), products, expected_run_id=run_id)

    clean = (valid_events(prepared)
             .withWatermark("event_time", args.watermark)
             .dropDuplicatesWithinWatermark(["run_id", "event_id"]))
    invalid = invalid_events(prepared, run_id)

    spark.streams.addListener(ProgressListener(run_id))
    q_clean = (clean.writeStream.queryName("clean")
               .foreachBatch(clean_sink(run_id, "clean"))
               .option("checkpointLocation", Paths.checkpoint(run_id, "clean"))
               .trigger(processingTime=args.trigger).start())
    q_invalid = (invalid.writeStream.queryName("invalid")
                 .foreachBatch(invalid_sink(run_id))
                 .option("checkpointLocation", Paths.checkpoint(run_id, "invalid"))
                 .trigger(processingTime=args.trigger).start())
    queries = [q_clean, q_invalid]
    print(f"Đang xử lý topic {topic} | trigger {args.trigger} | watermark {args.watermark}", flush=True)

    def on_signal(signum, _frame):
        print(f"Nhận tín hiệu {signum}, dừng các truy vấn ...", flush=True)
        STOP["flag"] = True

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    last_data = time.time()
    seen_data = False
    while not STOP["flag"]:
        time.sleep(2)
        for q in queries:
            if not q.isActive:
                exc = q.exception()
                raise SystemExit(f"Truy vấn {q.name} đã dừng: {exc}")
        lp = q_clean.lastProgress
        if lp and lp.get("numInputRows", 0) > 0:
            last_data, seen_data = time.time(), True
        if args.idle_stop_sec and seen_data and time.time() - last_data > args.idle_stop_sec:
            print(f"Không có dữ liệu mới trong {args.idle_stop_sec}s -> dừng.", flush=True)
            break
    for q in queries:
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
