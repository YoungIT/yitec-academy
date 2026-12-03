#!/usr/bin/env python3
"""Spark batch: đọc topic Kafka của một lần chạy trong một KHOẢNG OFFSET CỐ ĐỊNH rồi ghi y như streaming.

Dùng lại đúng transform (F3) và đường ghi của streaming:
  * bản ghi hợp lệ -> loại trùng event_id -> Parquet trên HDFS (run_id/event_date)
    -> pg.merge_clean_batch: order_lines/payments/session_events ON CONFLICT DO NOTHING và cộng dồn
       sales_minute CHỈ từ dòng thật sự được chèn mới => chạy lại không nhân đôi doanh thu.
    pipeline_batches ghi với query_name = 'batch' và batch_id tăng dần.
  * bản ghi lỗi -> vùng cách ly HDFS + invalid_counts. Khóa của invalid_counts là một batch_id ÂM suy ra
    từ khoảng offset được yêu cầu, nên chạy lại CÙNG khoảng sẽ ghi đè chứ không cộng thêm.
    Khoảng earliest -> latest là đếm lại TOÀN BỘ topic nên thay mọi số đếm lỗi cũ của lần chạy (kể cả của
    streaming); khoảng tự chọn chồng lên phần streaming đã đếm thì số lỗi có thể bị tính hai lần.

Khác streaming: không có watermark (dữ liệu có biên), nên sự kiện đến muộn vẫn được tính.

Ví dụ:
  spark-submit batch/kafka_batch_ingest.py --run-id cc-demo
  spark-submit batch/kafka_batch_ingest.py --run-id cc-demo \
      --starting-offsets '{"ecommerce-events.cc-demo":{"0":0,"1":0,"2":0}}' \
      --ending-offsets '{"ecommerce-events.cc-demo":{"0":500,"1":500,"2":500}}'
"""
import argparse
import datetime as dt
import json
import os
import zlib

from pyspark.sql import functions as F

from common import pg
from common.config import KAFKA_BOOTSTRAP, Paths, output_dir, topic_for
from common.io import load_manifest, load_products_pdf, products_df, spark_session
from common.transform import dedup, from_kafka, invalid_events, prepare, valid_events

QUERY_NAME = "batch"


def next_batch_id(run_id):
    df = pg.read_sql("SELECT coalesce(max(batch_id) + 1, 0) AS n FROM pipeline_batches "
                     "WHERE run_id = %(r)s AND query_name = %(q)s", {"r": run_id, "q": QUERY_NAME})
    return int(df.iloc[0]["n"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--ending-offsets", default="latest")
    args = ap.parse_args()
    run_id = args.run_id
    started = dt.datetime.now(dt.timezone.utc)

    manifest = load_manifest(run_id)
    pg.ensure_schema()
    pg.register_run(run_id, manifest)
    spark = spark_session(f"ecommerce-kafka-batch-{run_id}", **{"spark.sql.shuffle.partitions": "4"})

    ppdf = load_products_pdf(run_id)
    products = products_df(spark, ppdf).cache()
    products.write.mode("overwrite").parquet(f"{Paths.products}/run_id={run_id}")
    pg.upsert_products(run_id, ppdf)

    kafka = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("subscribe", topic_for(run_id))
             .option("startingOffsets", args.starting_offsets)
             .option("endingOffsets", args.ending_offsets)
             .option("failOnDataLoss", "false")
             .load()).cache()
    ranges = {str(r["partition"]): {"from": r["lo"], "to": r["hi"] + 1, "messages": r["n"]}
              for r in kafka.groupBy("partition").agg(F.min("offset").alias("lo"), F.max("offset").alias("hi"),
                                                       F.count("*").alias("n")).collect()}
    prepared = prepare(from_kafka(kafka), products, expected_run_id=run_id).cache()

    # 1) bản ghi hợp lệ: cùng đường ghi với streaming
    clean = dedup(valid_events(prepared)).persist()
    n = clean.count()
    batch_id = next_batch_id(run_id)
    pdf = None
    if n:
        (clean.withColumn("batch_id", F.lit(batch_id))
              .withColumn("ingested_at", F.current_timestamp())
              .write.mode("append").partitionBy("run_id", "event_date").parquet(Paths.clean_events))
        pdf = clean.select(*pg.PG_COLUMNS).toPandas()
    stats = pg.merge_clean_batch(run_id, QUERY_NAME, batch_id, pdf, started)

    # 2) bản ghi lỗi: vùng cách ly + đếm theo lý do (ghi đè khi chạy lại cùng khoảng offset)
    invalid = invalid_events(prepared, run_id).persist()
    counts = [(r["invalid_reason"], r["count"]) for r in invalid.groupBy("invalid_reason").count().collect()]
    invalid_key = -1 - zlib.crc32(f"{args.starting_offsets}|{args.ending_offsets}".encode()) % (2 ** 31)
    if args.starting_offsets == "earliest" and args.ending_offsets == "latest":
        with pg.connect() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM invalid_counts WHERE run_id = %s", (run_id,))
        conn.close()
    if counts:
        (invalid.withColumn("batch_id", F.lit(invalid_key))
                .write.mode("append").partitionBy("run_id").parquet(Paths.quarantine))
        pg.save_invalid_counts(run_id, invalid_key, counts)

    result = {
        "run_id": run_id, "batch_id": batch_id, "query_name": QUERY_NAME,
        "starting_offsets": args.starting_offsets, "ending_offsets": args.ending_offsets,
        "kafka_ranges": ranges, "messages_read": sum(r["messages"] for r in ranges.values()),
        "valid_unique": n, "inserted": {k: stats[k] for k in ("order_lines", "payments", "session_events")},
        "already_present": stats["conflicts"], "invalid": dict(counts), "invalid_key": invalid_key,
        "started_at": started.isoformat(), "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    with open(os.path.join(output_dir(run_id), "kafka_batch_ingest.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    spark.stop()


if __name__ == "__main__":
    main()
