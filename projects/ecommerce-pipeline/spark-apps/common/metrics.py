"""Chỉ số bán hàng tính bằng Spark (F4) trên bảng sự kiện sạch ĐÃ loại trùng.

Dùng chung cho job batch, đối chiếu và kiểm thử, để mọi nơi có cùng một định nghĩa.
Quy tắc xếp hạng khi bằng nhau (V2):
  * theo số lượng : units giảm dần -> net_revenue giảm dần -> product_id tăng dần
  * theo doanh thu: net_revenue giảm dần -> units giảm dần -> product_id tăng dần
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common.schema import PAYMENT_SUCCESS, VALID_ORDER_STATUS

ORDER_BY = {
    "units": [("units", "desc"), ("net_revenue", "desc"), ("product_id", "asc")],
    "revenue": [("net_revenue", "desc"), ("units", "desc"), ("product_id", "asc")],
}


def _order(by):
    return [F.desc(c) if d == "desc" else F.asc(c) for c, d in ORDER_BY[by]]


def order_lines(ev, statuses=(VALID_ORDER_STATUS,)):
    return ev.filter((F.col("event_type") == "order") & F.col("status").isin(*statuses))


def paid_orders(ev):
    return (ev.filter((F.col("event_type") == "payment") & (F.col("status") == PAYMENT_SUCCESS))
            .select("run_id", "order_id").distinct())


def _sales_aggs():
    return [
        F.coalesce(F.sum("quantity"), F.lit(0)).alias("units"),
        F.coalesce(F.sum("gross_revenue"), F.lit(0)).alias("gross_revenue"),
        F.coalesce(F.sum("discount_amount"), F.lit(0)).alias("discount"),
        F.coalesce(F.sum("net_revenue"), F.lit(0)).alias("net_revenue"),
        F.countDistinct("order_id").alias("orders"),
    ]


def sales_summary(ev):
    lines = order_lines(ev)
    paid = lines.join(paid_orders(ev), ["run_id", "order_id"], "left_semi")
    s = lines.agg(*_sales_aggs())
    p = paid.agg(F.coalesce(F.sum("net_revenue"), F.lit(0)).alias("paid_net_revenue"))
    sessions = ev.select("session_id").distinct().agg(F.count("*").alias("sessions"))
    return (s.crossJoin(p).crossJoin(sessions)
            .withColumn("aov_net", F.when(F.col("orders") > 0,
                                          F.round(F.col("net_revenue") / F.col("orders"), 2))))


def product_sales(ev):
    return order_lines(ev).groupBy("product_id", "product_name", "category").agg(*_sales_aggs())


def top_products(ev, by="units", n=10):
    w = Window.orderBy(*_order(by))
    return (product_sales(ev).withColumn("rank", F.row_number().over(w))
            .filter(F.col("rank") <= n).orderBy("rank"))


def sales_by_time(ev, unit="hour"):
    return (order_lines(ev).withColumn("bucket", F.date_trunc(unit, "event_time"))
            .groupBy("bucket").agg(*_sales_aggs()).orderBy("bucket"))


def sales_by_category(ev):
    total = Window.partitionBy()
    return (order_lines(ev).groupBy("category").agg(*_sales_aggs())
            .withColumn("revenue_share", F.round(F.col("net_revenue") / F.sum("net_revenue").over(total), 4))
            .orderBy(F.desc("net_revenue")))


def sales_by_minute_product(ev):
    """Cùng hạt (grain) với bảng sales_minute do streaming cộng dồn -> dùng để đối chiếu."""
    return (order_lines(ev).groupBy("run_id", "window_start", "product_id")
            .agg(F.sum("quantity").alias("units"), F.sum("gross_revenue").alias("gross"),
                 F.sum("discount_amount").alias("discount"), F.sum("net_revenue").alias("net"),
                 F.count("*").alias("line_count")))


def funnel(ev):
    """Phễu NGHIÊM NGẶT theo phiên: bước k chỉ tính phiên đã qua mọi bước trước đó.

    viewed    : phiên có >= 1 lượt xem
    carted    : ... và có thêm vào giỏ
    checkout  : ... và có bắt đầu thanh toán
    purchased : ... và có đơn hợp lệ được thanh toán thành công
    """
    flags = (ev.filter(F.col("event_type").isin("view", "add_to_cart", "checkout"))
             .groupBy("run_id", "session_id")
             .agg(F.max(F.col("event_type") == "view").alias("v"),
                  F.max(F.col("event_type") == "add_to_cart").alias("c"),
                  F.max(F.col("event_type") == "checkout").alias("k")))
    bought = (order_lines(ev).join(paid_orders(ev), ["run_id", "order_id"], "left_semi")
              .select("run_id", "session_id").distinct().withColumn("p", F.lit(True)))
    j = flags.join(bought, ["run_id", "session_id"], "left").fillna(False, subset=["p"])
    v = F.col("v")
    c = v & F.col("c")
    k = c & F.col("k")
    p = k & F.col("p")
    return j.agg(
        F.sum(v.cast("int")).alias("viewed"),
        F.sum(c.cast("int")).alias("carted"),
        F.sum(k.cast("int")).alias("checkout"),
        F.sum(p.cast("int")).alias("purchased"),
    )


def payment_stats(ev):
    return (ev.filter(F.col("event_type") == "payment")
            .groupBy("status", "payment_method").agg(F.count("*").alias("payments"))
            .orderBy("status", "payment_method"))


def baskets(ev):
    """Giỏ hàng cho luật kết hợp: đơn hợp lệ, loại trùng sản phẩm trong đơn, chỉ đơn >= 2 sản phẩm."""
    return (order_lines(ev).groupBy("run_id", "order_id")
            .agg(F.array_sort(F.collect_set("product_id")).alias("items"))
            .filter(F.size("items") >= 2))
