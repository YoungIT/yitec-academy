"""Control Center: phần thuần (không cần dịch vụ) — kiểm tra JSON tùy chỉnh, ánh xạ CDC, danh sách trắng lệnh."""
import datetime as dt
import json
import os
import sys

import pytest
from conftest import RUN, ev, line, pay, to_raw

sys.path.insert(0, os.getenv("CONTROL_CENTER_DIR", "/opt/control-center"))
import cdc  # noqa: E402
import commands  # noqa: E402
import validation  # noqa: E402

from common import schema, transform  # noqa: E402

PRODUCTS = {"A", "B", "C"}   # giống fixture `products` trong conftest


def _spark_reasons(spark, products, records):
    df = transform.prepare(to_raw(spark, records), products, expected_run_id=RUN)
    return [r["invalid_reason"] for r in df.select("invalid_reason").collect()]


# ---------------------------------------------------------------- JSON tùy chỉnh
def test_validation_constants_match_spark():
    assert validation.RAW_FIELDS == schema.RAW_FIELDS
    assert validation.EVENT_TYPES == schema.EVENT_TYPES
    assert validation.PRODUCT_EVENT_TYPES == schema.PRODUCT_EVENT_TYPES
    assert validation.ORDER_STATUSES == schema.ORDER_STATUSES
    assert validation.PAYMENT_STATUSES == schema.PAYMENT_STATUSES
    assert validation.INVALID_REASONS == transform.INVALID_REASONS


def test_custom_json_reasons_match_spark(spark, products):
    dirty = line("O2", "A", 2, 100000)
    dirty.update(product_id="  a ", event_type="ORDER", event_time="2026-12-01 00:01:00.000",
                 quantity="2", unit_price="100000", discount_amount="0", status="Placed")
    records = [
        ev("view", product_id="A"), dirty, line("O1", "A", 1, 100000), pay("O1"),
        '{"event_id": "x1", "run_id": "te', "<html>502</html>", "[1, 2]", "{}",
        {**ev("view", product_id="A"), "event_id": None},
        {**ev("view", product_id="A"), "event_id": "   "},
        {**ev("view", product_id="A"), "event_type": "refund"},
        {**ev("view", product_id="A"), "event_time": "31/12/2026 25:61"},
        {**ev("view", product_id="A"), "run_id": "other-run"},
        ev("view"), ev("view", product_id="P999"), {**pay("O1"), "order_id": None},
        line("O1", "A", -3, 100000), line("O1", "A", 1.5, 100000), line("O1", "A", "abc", 100000),
        line("O1", "A", 1, "free"), line("O1", "A", 1, 100000, discount="x"),
        line("O1", "A", 1, 100000, discount=999999), line("O1", "A", 1, 100000, status="weird"),
        pay("O1", status="pending"), {**pay("O1"), "payment_method": None},
    ]
    expected = _spark_reasons(spark, products, records)
    text = "\n".join(r if isinstance(r, str) else json.dumps(r) for r in records)
    got = [x["reason"] for x in validation.check_lines(text, RUN, PRODUCTS)]
    assert got == expected
    assert expected[:4] == [None] * 4 and None not in expected[4:]


def test_check_lines_skips_blank_lines_and_keeps_line_numbers():
    text = json.dumps(ev("view", product_id="A")) + "\n\n  \n{oops"
    assert [(x["line_no"], x["reason"]) for x in validation.check_lines(text, RUN, PRODUCTS)] == \
        [(1, None), (4, "malformed_json")]


# ---------------------------------------------------------------- CDC: dòng nguồn -> sự kiện
T = dt.datetime(2026, 12, 3, 9, 30, 15, 123000, tzinfo=dt.timezone.utc)
ITEMS = [{"order_id": "O-db-1", "line_no": 2, "product_id": "B", "quantity": 1,
          "unit_price": 50000, "discount_amount": 0},
         {"order_id": "O-db-1", "line_no": 1, "product_id": "A", "quantity": 3,
          "unit_price": 100000, "discount_amount": 10000}]


def _order(**kw):
    return {"order_id": "O-db-1", "session_id": "S-db-1", "status": "placed", "payment_method": "card",
            "payment_status": "pending", "updated_at": T, **kw}


def test_cdc_new_order_maps_to_order_lines_only():
    evs = cdc.row_to_events(RUN, _order(), ITEMS)
    assert [(e["event_type"], e["product_id"], e["quantity"]) for e in evs] == [("order", "A", 3), ("order", "B", 1)]
    assert [e["event_id"] for e in evs] == ["cdc:O-db-1:1:placed", "cdc:O-db-1:2:placed"]
    assert all(e["event_time"] == "2026-12-03T09:30:15.123Z" and e["run_id"] == RUN for e in evs)


def test_cdc_payment_and_cancel_create_new_events_with_stable_ids():
    paid = cdc.row_to_events(RUN, _order(payment_status="success"), ITEMS)
    assert paid[-1]["event_type"] == "payment" and paid[-1]["status"] == "success"
    assert paid[-1]["event_id"] == "cdc:O-db-1:pay:success"
    # quét lại cùng trạng thái -> cùng event_id (pipeline loại trùng)
    assert [e["event_id"] for e in paid] == [e["event_id"] for e in cdc.row_to_events(RUN, _order(payment_status="success"), ITEMS)]
    cancelled = cdc.row_to_events(RUN, _order(status="cancelled"), ITEMS)
    assert {e["status"] for e in cancelled} == {"cancelled"} and all(e["event_type"] == "order" for e in cancelled)
    assert not {e["event_id"] for e in cancelled} & {e["event_id"] for e in paid}


def test_cdc_events_pass_spark_validation(spark, products):
    evs = cdc.row_to_events(RUN, _order(payment_status="failed"), ITEMS) + \
        cdc.row_to_events(RUN, _order(status="cancelled"), ITEMS)
    assert _spark_reasons(spark, products, evs) == [None] * len(evs)
    rows = transform.valid_events(transform.prepare(to_raw(spark, evs[:2]), products, RUN)).collect()
    assert sorted(int(r["net_revenue"]) for r in rows) == [50000, 290000]


# ---------------------------------------------------------------- danh sách trắng lệnh
def test_command_whitelist_builds_fixed_commands():
    argv = commands.build("stream_start", "cc-demo1")
    assert argv[:2] == ["bash", "-c"]
    assert argv[2] == ("spark-submit --total-executor-cores 2 /opt/spark-apps/streaming/sales_streaming.py "
                       "--run-id cc-demo1 > /opt/data/logs/stream-cc-demo1.log 2>&1")
    assert commands.build("stream_stop", "cc-demo1") == [
        "pkill", "-TERM", "-f", "^python3 /opt/spark-apps/streaming/sales_streaming.py --run-id cc-demo1( |$)"]
    b = commands.build("batch_start", "cc-demo1", starting={"0": 5, 1: 0}, ending=None)[2]
    assert "--starting-offsets '{\"ecommerce-events.cc-demo1\":{\"0\":5,\"1\":0}}'" in b
    assert "--ending-offsets latest" in b


@pytest.mark.parametrize("action,run_id,kw", [
    ("rm", "cc-demo1", {}),                                    # hành động ngoài danh sách
    ("stream_start", "demo1", {}),                             # không phải lần chạy của Control Center
    ("stream_start", "cc-x; rm -rf /", {}),                    # chèn lệnh shell
    ("stream_stop", "cc-$(id)", {}),
    ("stream_start", "cc-" + "a" * 70, {}),
    ("batch_start", "cc-demo1", {"starting": {"0": "1; ls"}}),
    ("batch_start", "cc-demo1", {"starting": {"x": 1}}),
    ("batch_start", "cc-demo1", {"ending": {"0": -1}}),
    ("batch_start", "cc-demo1", {"ending": {}}),
])
def test_command_whitelist_rejects(action, run_id, kw):
    with pytest.raises(commands.CommandError):
        commands.build(action, run_id, **kw)


def test_running_jobs_parses_ps():
    ps = """  PID ARGS
    1 /opt/java/bin/java ... org.apache.spark.deploy.master.Master
  193 python3 /opt/spark-apps/streaming/sales_streaming.py --run-id cc-a
  250 python3 /tmp/cc-spark-apps/batch/kafka_batch_ingest.py --run-id cc-a --starting-offsets earliest
  300 bash -c spark-submit ... /opt/spark-apps/streaming/sales_streaming.py --run-id cc-b > x
  301 python3 /opt/spark-apps/streaming/sales_streaming.py --run-id e2e1
  302 /opt/java/bin/java ... org.apache.spark.deploy.SparkSubmit /tmp/x/batch/kafka_batch_ingest.py --run-id cc-c --x"""
    assert commands.running_jobs(ps) == {"cc-a": {"stream", "batch"}, "cc-b": {"stream"}, "e2e1": {"stream"},
                                         "cc-c": {"batch"}}
