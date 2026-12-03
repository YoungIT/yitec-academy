"""E1: kiểm tra tính đúng của chỉ số trên tập dữ liệu nhỏ tính tay (mục 9 của tài liệu yêu cầu).

| Đơn | Nội dung                          | Trạng thái |
| O1  | A: 2 x 100.000; B: 1 x 50.000      | Hợp lệ     |
| O2  | A: 1 x 100.000; C: 1 x 200.000     | Hợp lệ     |
| O3  | C: 10 x 200.000                   | Đã hủy     |

Lưu ý: tài liệu ghi "C đứng đầu theo doanh thu", nhưng theo chính số liệu trên A có doanh thu
300.000 > C 200.000 (O3 bị hủy nên không tính). Kiểm thử khẳng định A dẫn đầu cả hai bảng xếp hạng;
C chỉ dẫn đầu nếu tính cả đơn hủy (2.200.000) -> được kiểm tra riêng ở test cuối.
"""
from decimal import Decimal

from conftest import clean, line, pay
from pyspark.sql import functions as F

from common import metrics

E1 = [
    line("O1", "A", 2, 100000), line("O1", "B", 1, 50000), pay("O1"),
    line("O2", "A", 1, 100000, session="S2"), line("O2", "C", 1, 200000, session="S2"), pay("O2", session="S2"),
    line("O3", "C", 10, 200000, status="cancelled", session="S3"),
]


def _by_product(df):
    return {r["product_id"]: (int(r["units"]), Decimal(r["net_revenue"])) for r in df.collect()}


def test_product_units_and_revenue(spark, products):
    ev = clean(spark, products, E1)
    p = _by_product(metrics.product_sales(ev))
    assert p["A"] == (3, Decimal("300000"))
    assert p["C"] == (1, Decimal("200000"))
    assert p["B"] == (1, Decimal("50000"))


def test_totals_orders_aov(spark, products):
    s = metrics.sales_summary(clean(spark, products, E1)).collect()[0]
    assert Decimal(s["net_revenue"]) == Decimal("550000")
    assert Decimal(s["gross_revenue"]) == Decimal("550000")
    assert s["orders"] == 2
    assert int(s["units"]) == 5
    assert Decimal(s["aov_net"]) == Decimal("275000")
    assert Decimal(s["paid_net_revenue"]) == Decimal("550000")


def test_rankings(spark, products):
    ev = clean(spark, products, E1)
    by_units = [r["product_id"] for r in metrics.top_products(ev, "units").collect()]
    by_rev = [r["product_id"] for r in metrics.top_products(ev, "revenue").collect()]
    assert by_units[0] == "A"
    assert by_rev == ["A", "C", "B"]
    # B và C cùng 1 đơn vị -> phân hạng theo doanh thu (C 200k > B 50k)
    assert by_units == ["A", "C", "B"]


def test_cancelled_order_excluded_but_reportable(spark, products):
    ev = clean(spark, products, E1)
    assert metrics.order_lines(ev, statuses=("cancelled",)).count() == 1
    # Nếu (sai) tính cả đơn hủy thì C mới đứng đầu doanh thu -> giải thích câu trong tài liệu
    with_cancelled = ev.withColumn("status", F.when(F.col("event_type") == "order", F.lit("placed"))
                                   .otherwise(F.col("status")))
    top = [r["product_id"] for r in metrics.top_products(with_cancelled, "revenue").collect()]
    assert top[0] == "C"


def test_discount_and_net_revenue(spark, products):
    ev = clean(spark, products, [line("O9", "A", 2, 100000, discount=20000), pay("O9")])
    s = metrics.sales_summary(ev).collect()[0]
    assert Decimal(s["gross_revenue"]) == Decimal("200000")
    assert Decimal(s["discount"]) == Decimal("20000")
    assert Decimal(s["net_revenue"]) == Decimal("180000")
