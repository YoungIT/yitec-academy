"""F1/N3: bộ sinh dữ liệu tái lập được và có đủ các kịch bản yêu cầu (mục 4.4)."""
import datetime as dt
import itertools
import json
import os

from catalog import CO_PURCHASE_PAIRS, build_catalog
from ecom_generator import Noise, Simulator

SCENARIO = json.load(open(os.path.join(os.getenv("GENERATOR_DIR", "/opt/generator"), "scenarios", "default.json")))
START = dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc)


def _events(seed, n=20000, run_id="r"):
    sim = Simulator(SCENARIO, build_catalog(seed), seed, run_id, START)
    noise = Noise(SCENARIO["noise"], seed)
    return list(itertools.islice(noise.apply(sim.stream()), n))


def test_same_seed_same_data():
    a, b = _events(7), _events(7)
    assert [(k, json.dumps(p, sort_keys=True) if isinstance(p, dict) else p) for k, p, _ in a] == \
           [(k, json.dumps(p, sort_keys=True) if isinstance(p, dict) else p) for k, p, _ in b]


def test_different_seed_different_data():
    assert _events(1, 500)[0][1]["event_id"] != _events(2, 500)[0][1]["event_id"]


def test_scenario_features_present():
    out = _events(42)
    kinds = {k for k, _, _ in out}
    assert {"event", "dirty", "duplicate", "late", "malformed"} <= kinds
    evs = [p for k, p, _ in out if k == "event"]
    orders = {}
    for e in evs:
        if e["event_type"] == "order":
            orders.setdefault(e["order_id"], []).append(e)
    assert any(len(v) >= 2 for v in orders.values()), "cần đơn nhiều mặt hàng"
    assert any(v[0]["status"] == "cancelled" for v in orders.values()), "cần đơn hủy"
    assert any(e["event_type"] == "payment" and e["status"] == "failed" for e in evs), "cần thanh toán thất bại"
    pair_hits = sum(1 for v in orders.values()
                    if any({a, b} <= {x["product_id"] for x in v} for a, b in CO_PURCHASE_PAIRS))
    assert pair_hits > 0, "cần cặp sản phẩm mua cùng nhau"


def test_events_emitted_in_time_order_except_late():
    out = _events(3, 5000)
    times = [p["event_time"] for k, p, _ in out if k in ("event",)]
    assert times == sorted(times)
