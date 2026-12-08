#!/usr/bin/env python3
"""Khai phá luật kết hợp bằng Spark MLlib FP-Growth (F6, V7).

Đầu vào: giỏ hàng của các đơn HỢP LỆ, đã loại trùng sản phẩm trong cùng đơn, chỉ lấy đơn có
>= 2 sản phẩm (đơn 1 sản phẩm không tạo được luật). Vì vậy support được tính trên tập đơn này.

  support(A=>B)    = tỷ lệ đơn chứa cả A và B
  confidence(A=>B) = P(B | A)  = support(A u B) / support(A)
  lift(A=>B)       = confidence / support(B)  (> 1: A và B xuất hiện cùng nhau nhiều hơn ngẫu nhiên)

Luật kết hợp chỉ mô tả đồng xuất hiện, KHÔNG phải quan hệ nhân quả.
Kết quả được lưu vào PostgreSQL để dashboard lọc theo ngưỡng mà không phải khai phá lại.
"""
import argparse
import os

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F

from common import metrics, pg
from common.config import Paths, output_dir
from common.io import load_products_pdf, read_clean_events, save_pdf, spark_session


def mine(baskets_df, min_support, min_confidence):
    model = FPGrowth(itemsCol="items", minSupport=min_support, minConfidence=min_confidence).fit(baskets_df)
    rules = model.associationRules.select("antecedent", "consequent", "support", "confidence", "lift")
    return model.freqItemsets, rules


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--min-support", type=float, default=0.005)
    ap.add_argument("--min-confidence", type=float, default=0.05)
    ap.add_argument("--top-n", type=int, default=200)
    ap.add_argument("--from", dest="date_from")
    ap.add_argument("--to", dest="date_to")
    args = ap.parse_args()

    spark = spark_session(f"ecommerce-rules-{args.run_id}")
    ev = read_clean_events(spark, args.run_id, args.date_from, args.date_to)
    baskets = metrics.baskets(ev).cache()
    n_baskets = baskets.count()
    print(f"Số giỏ hàng (đơn hợp lệ, >= 2 sản phẩm): {n_baskets}")
    if n_baskets == 0:
        pg.replace_rules(args.run_id, [])
        print("Không có giỏ hàng nào để khai phá.")
        return

    itemsets, rules = mine(baskets, args.min_support, args.min_confidence)
    rules = (rules.orderBy(F.desc("lift"), F.desc("confidence"), F.desc("support"))
             .limit(args.top_n))
    rpdf = rules.toPandas()

    names = load_products_pdf(args.run_id).set_index("product_id")["product_name"].to_dict()
    label = lambda items: " + ".join(names.get(i, i) for i in items)  # noqa: E731
    rpdf["antecedent_names"] = rpdf["antecedent"].map(label)
    rpdf["consequent_names"] = rpdf["consequent"].map(label)

    rows = [(args.run_id, i + 1, list(r.antecedent), list(r.consequent), r.antecedent_names,
             r.consequent_names, float(r.support), float(r.confidence), float(r.lift), n_baskets,
             args.min_support, args.min_confidence) for i, r in enumerate(rpdf.itertuples())]
    pg.replace_rules(args.run_id, rows)

    out = output_dir(args.run_id, "association_rules")
    export = rpdf.copy()
    export["antecedent"] = export["antecedent"].map(list)
    export["consequent"] = export["consequent"].map(list)
    save_pdf(export, os.path.join(out, "rules"))
    ipdf = itemsets.orderBy(F.desc("freq")).toPandas()
    ipdf["items"] = ipdf["items"].map(list)
    ipdf["support"] = ipdf["freq"] / n_baskets
    save_pdf(ipdf, os.path.join(out, "frequent_itemsets"))
    rules.write.mode("overwrite").parquet(f"{Paths.rules}/run_id={args.run_id}")

    print(f"Đã lưu {len(rpdf)} luật (minSupport={args.min_support}, minConfidence={args.min_confidence})")
    print(rpdf[["antecedent_names", "consequent_names", "support", "confidence", "lift"]]
          .head(15).to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
