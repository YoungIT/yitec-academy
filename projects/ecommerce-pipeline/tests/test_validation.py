"""F3: kiểm tra schema, chuẩn hóa, cách ly bản ghi lỗi, loại trùng; V5: phễu nghiêm ngặt."""
import json

from conftest import RUN, ev, line, pay, to_raw

from common import metrics
from common.transform import dedup, prepare, valid_events


def _prepared(spark, products, records):
    return prepare(to_raw(spark, records), products, expected_run_id=RUN)


def test_invalid_records_get_reasons(spark, products):
    good = ev("view", product_id="A")
    records = [
        good,
        '{"event_id": "x1", "run_id": "te',                       # JSON cụt
        "<html>502</html>",                                        # không phải JSON
        {**ev("view", product_id="A"), "event_id": None},          # thiếu trường bắt buộc
        {**ev("view", product_id="A"), "event_type": "refund"},    # loại sự kiện lạ
        {**ev("view", product_id="A"), "event_time": "31/12/2026 25:61"},
        {**ev("view", product_id="A"), "run_id": "other-run"},
        ev("view", product_id="P999"),                             # sản phẩm không có trong danh mục
        line("O1", "A", -3, 100000),                               # số lượng âm
        line("O1", "A", 1.5, 100000),                              # số lượng không nguyên
        line("O1", "A", 1, 100000, status="weird"),
        line("O1", "A", 1, 100000, discount=999999),               # giảm giá > giá trị dòng
        pay("O1", status="pending"),
        {**pay("O1"), "payment_method": None},
    ]
    rows = _prepared(spark, products, records).select("event_id", "invalid_reason").collect()
    reasons = [r["invalid_reason"] for r in rows]
    assert reasons == [
        None, "malformed_json", "malformed_json", "missing_required_field", "invalid_event_type",
        "invalid_timestamp", "wrong_run", "unknown_product", "invalid_quantity", "invalid_quantity",
        "invalid_order_status", "invalid_discount", "invalid_payment_status", "missing_payment_method",
    ]


def test_dirty_but_fixable_records_are_normalized(spark, products):
    d = line("O1", "A", 2, 100000)
    d.update(product_id="  a ", event_type="ORDER", event_time="2026-12-01 00:01:00.000",
             quantity="2", unit_price="100000", discount_amount="0", status="Placed")
    r = valid_events(_prepared(spark, products, [d])).collect()
    assert len(r) == 1
    r = r[0]
    assert (r["product_id"], r["event_type"], r["status"], r["quantity"]) == ("A", "order", "placed", 2)
    assert str(r["event_time"]) == "2026-12-01 00:01:00"
    assert int(r["net_revenue"]) == 200000
    assert r["category"] == "Nhóm 1"


def test_duplicates_counted_once(spark, products):
    a = line("O1", "A", 2, 100000)
    records = [a, dict(a, sent_at="2026-12-01T00:05:00.000Z"), json.dumps(a), pay("O1")]
    ev_ = dedup(valid_events(_prepared(spark, products, records)))
    s = metrics.sales_summary(ev_).collect()[0]
    assert int(s["units"]) == 2 and int(s["net_revenue"]) == 200000


def test_strict_funnel(spark, products):
    recs = [
        # S1: đi hết phễu
        ev("view", session="S1", product_id="A"), ev("add_to_cart", session="S1", product_id="A", quantity=1, unit_price=100000),
        ev("checkout", session="S1", status="started"), line("O1", "A", 1, 100000, session="S1"), pay("O1", session="S1"),
        # S2: xem + thêm giỏ
        ev("view", session="S2", product_id="B"), ev("add_to_cart", session="S2", product_id="B", quantity=1, unit_price=50000),
        # S3: chỉ xem
        ev("view", session="S3", product_id="C"),
        # S4: thanh toán thất bại -> dừng ở bước checkout
        ev("view", session="S4", product_id="A"), ev("add_to_cart", session="S4", product_id="A", quantity=1, unit_price=100000),
        ev("checkout", session="S4", status="started"), line("O4", "A", 1, 100000, session="S4"), pay("O4", "failed", session="S4"),
        # S5: thêm giỏ nhưng không có lượt xem -> không vào phễu nghiêm ngặt
        ev("add_to_cart", session="S5", product_id="A", quantity=1, unit_price=100000),
    ]
    f = metrics.funnel(dedup(valid_events(_prepared(spark, products, recs)))).collect()[0]
    assert (f["viewed"], f["carted"], f["checkout"], f["purchased"]) == (4, 3, 2, 1)
