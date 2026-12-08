import json
import os
import sys
from decimal import Decimal

import pandas as pd
import pytest

sys.path.insert(0, os.getenv("SPARK_APPS_DIR", "/opt/spark-apps"))
sys.path.insert(0, os.getenv("GENERATOR_DIR", "/opt/generator"))

from pyspark.sql import SparkSession  # noqa: E402

RUN = "test"


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def products(spark):
    from common.io import products_df
    pdf = pd.DataFrame([
        {"product_id": "A", "product_name": "Sản phẩm A", "category": "Nhóm 1", "brand": "X", "list_price": Decimal("100000")},
        {"product_id": "B", "product_name": "Sản phẩm B", "category": "Nhóm 1", "brand": "X", "list_price": Decimal("50000")},
        {"product_id": "C", "product_name": "Sản phẩm C", "category": "Nhóm 2", "brand": "Y", "list_price": Decimal("200000")},
    ])
    return products_df(spark, pdf)


_counter = {"n": 0}


def ev(event_type, minute=0, session="S1", status="ok", **kw):
    _counter["n"] += 1
    d = {"event_id": f"e{_counter['n']:05d}", "run_id": RUN, "event_type": event_type,
         "event_time": f"2026-12-01T00:{minute:02d}:00.000Z", "sent_at": "2026-12-01T00:00:01.000Z",
         "session_id": session, "status": status}
    d.update(kw)
    return d


def line(order, product, qty, price, status="placed", minute=1, session="S1", discount=0):
    return ev("order", minute, session, status, order_id=order, product_id=product,
              quantity=qty, unit_price=price, discount_amount=discount)


def pay(order, status="success", session="S1", method="card", minute=2):
    return ev("payment", minute, session, status, order_id=order, payment_method=method)


def to_raw(spark, records):
    from common.transform import from_text
    rows = [(r if isinstance(r, str) else json.dumps(r),) for r in records]
    return from_text(spark.createDataFrame(rows, "value string"))


def clean(spark, products, records):
    from common.transform import dedup, prepare, valid_events
    return dedup(valid_events(prepare(to_raw(spark, records), products, expected_run_id=RUN)))
