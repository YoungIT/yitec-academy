"""Nguồn dữ liệu đi vào Kafka: bộ sinh kịch bản (dùng lại generator/), sự kiện đặc biệt, JSON tùy chỉnh.

Bộ sinh có tính tái lập: chạy `send` lại từ đầu sẽ phát lại đúng các event_id cũ (pipeline loại trùng hết).
Vì vậy Control Center giữ VỊ TRÍ trong chuỗi sự kiện của mỗi lần chạy (data/runs/<run>/control_center.json)
và mỗi lần gửi lấy tiếp N sự kiện kế tiếp.
"""
import argparse
import datetime as dt
import itertools
import json
import os
import random
import sys
import threading
import time
import uuid

sys.path.insert(0, os.getenv("GENERATOR_DIR", "/opt/generator"))
import ecom_generator as gen  # noqa: E402
from catalog import build_catalog  # noqa: E402

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_PREFIX = os.getenv("KAFKA_TOPIC_PREFIX", "ecommerce-events")
WATERMARK_MINUTES = float(os.getenv("WATERMARK_MINUTES", "10"))


def topic_for(run_id):
    return f"{TOPIC_PREFIX}.{run_id}"


def manifest(run_id):
    path = os.path.join(gen.run_dir(run_id), "manifest.json")
    return gen.load_json(path) if os.path.exists(path) else None


def prepare(run_id, seed):
    """Giống `make prepare`: danh mục + topic 3 partition + manifest."""
    args = argparse.Namespace(run_id=run_id, seed=seed, sim_start=None, force=False, no_topic=False,
                              scenario=os.path.join(os.path.dirname(gen.__file__), "scenarios", "default.json"),
                              bootstrap=BOOTSTRAP, topic_prefix=TOPIC_PREFIX, partitions=3)
    return gen.cmd_prepare(args)


class Producer:
    """Một producer dùng chung; đếm số bản ghi Kafka xác nhận theo từng lần chạy."""

    def __init__(self):
        from confluent_kafka import Producer as P
        self.p = P({"bootstrap.servers": BOOTSTRAP, "linger.ms": 20, "acks": "all",
                    "enable.idempotence": True})
        self.lock = threading.Lock()

    def send(self, run_id, records, flush=True):
        """records: list dict (thêm sent_at) hoặc str thô. Trả về số bản ghi giao thành công."""
        ok = {"n": 0, "err": None}

        def cb(err, _msg):
            if err is None:
                ok["n"] += 1
            else:
                ok["err"] = str(err)

        topic = topic_for(run_id)
        for r in records:
            if isinstance(r, dict):
                r = dict(r, sent_at=gen.iso(dt.datetime.now(dt.timezone.utc)))
                value, key = json.dumps(r, ensure_ascii=False).encode(), (r.get("session_id") or "").encode()
            else:
                value, key = r.encode(), b""
            while True:
                try:
                    self.p.produce(topic, value=value, key=key, on_delivery=cb)
                    break
                except BufferError:
                    self.p.poll(0.05)
            self.p.poll(0)
        if flush:
            self.p.flush(30)
        if ok["err"] and not ok["n"]:
            raise RuntimeError(f"Kafka từ chối: {ok['err']}")
        return ok["n"]


# ---------------------------------------------------------------- trạng thái bộ sinh theo lần chạy
def _state_path(run_id):
    return os.path.join(gen.run_dir(run_id), "control_center.json")


def load_state(run_id):
    p = _state_path(run_id)
    st = gen.load_json(p) if os.path.exists(p) else {}
    st.setdefault("position", 0)            # số phần tử đã lấy từ chuỗi Noise.apply(Simulator.stream())
    st.setdefault("by_kind", {})            # event / dirty / duplicate / late / malformed / special_* / custom
    st.setdefault("max_event_time", None)   # event_time lớn nhất đã gửi (đồng hồ mô phỏng)
    st.setdefault("last_event", None)       # sự kiện hợp lệ gần nhất (để gửi bản trùng)
    st.setdefault("last_record", None)     # bản ghi gần nhất đã gửi (hiển thị)
    return st


def save_state(run_id, st):
    gen.save_json(st, _state_path(run_id))


class Generator:
    """Chuỗi sự kiện của một lần chạy, có thể gửi tiếp nhiều lần (giữ vị trí)."""

    def __init__(self, run_id):
        m = manifest(run_id)
        if not m:
            raise ValueError(f"Lần chạy {run_id} chưa được chuẩn bị")
        self.run_id = run_id
        self.state = load_state(run_id)
        sim = gen.Simulator(m["scenario"], build_catalog(m["seed"]), m["seed"], run_id,
                            gen.parse_iso(m["sim_start"]), cycle=True)
        self.it = itertools.islice(gen.Noise(m["scenario"]["noise"], m["seed"]).apply(sim.stream()),
                                   self.state["position"], None)
        self.job = None   # {"target", "rate", "sent", "started", "stop": Event}

    def note(self, kind, payload):
        st = self.state
        st["by_kind"][kind] = st["by_kind"].get(kind, 0) + 1
        if isinstance(payload, dict):
            et = payload.get("event_time")
            if kind in ("event", "late", "duplicate", "special_order") and et and \
                    (st["max_event_time"] is None or et > st["max_event_time"]):
                st["max_event_time"] = et
            if kind in ("event", "special_order"):
                st["last_event"] = payload
        st["last_record"] = payload

    def run(self, producer, total, rate, duration, stop):
        """Gửi `total` sự kiện kế tiếp (0 = không giới hạn) ở `rate` bản ghi/giây (0 = nhanh nhất)."""
        t0 = time.monotonic()
        sent = 0
        batch = []
        while not stop.is_set():
            if total and sent >= total:
                break
            if duration and time.monotonic() - t0 >= duration:
                break
            if rate > 0:
                wait = t0 + sent / rate - time.monotonic()
                if wait > 0.002:
                    stop.wait(wait)
            kind, payload, _info = next(self.it)
            self.state["position"] += 1
            self.note(kind, payload)
            batch.append(payload)
            sent += 1
            self.job["sent"] = sent
            if len(batch) >= (500 if rate == 0 or rate > 500 else max(1, int(rate // 5))):
                producer.send(self.run_id, batch, flush=False)
                batch = []
        if batch:
            producer.send(self.run_id, batch, flush=False)
        producer.p.flush(30)
        save_state(self.run_id, self.state)
        return sent

    # ------------------------------------------------------------ sự kiện đặc biệt
    def special(self, kind):
        """Trả về (bản ghi, giải thích) cho một nút 'sự kiện đặc biệt'."""
        st = self.state
        m = manifest(self.run_id)
        now = gen.parse_iso(st["max_event_time"] or m["sim_start"])
        rng = random.Random()
        p = rng.choice(build_catalog(m["seed"]))
        sid = "S-cc-" + uuid.uuid4().hex[:10]
        base = {"run_id": self.run_id, "session_id": sid, "event_time": gen.iso(now),
                "product_id": None, "order_id": None, "quantity": None, "unit_price": None,
                "discount_amount": None, "payment_method": None}
        if kind == "valid_order":
            oid = "O-cc-" + uuid.uuid4().hex[:10]
            order = {**base, "event_id": str(uuid.uuid4()), "event_type": "order", "product_id": p["product_id"],
                     "order_id": oid, "quantity": 1, "unit_price": p["list_price"], "discount_amount": 0,
                     "status": "placed"}
            pay = {**base, "event_id": str(uuid.uuid4()), "event_type": "payment", "order_id": oid,
                   "payment_method": "card", "status": "success"}
            return [order, pay], f"Đơn {oid}: 1 × {p['product_name']} + thanh toán thành công", "special_order"
        if kind == "duplicate":
            if not st["last_event"]:
                raise ValueError("Chưa có sự kiện hợp lệ nào để nhân bản. Hãy gửi dữ liệu trước.")
            e = st["last_event"]
            return [e], f"Gửi lại event_id {e['event_id']} (Spark/PostgreSQL phải bỏ qua)", "special_duplicate"
        if kind == "late":
            if not st["max_event_time"]:
                raise ValueError("Chưa có dữ liệu nên chưa có watermark. Hãy gửi dữ liệu trước.")
            late = now - dt.timedelta(minutes=WATERMARK_MINUTES + 10)
            e = {**base, "event_id": str(uuid.uuid4()), "event_type": "view", "product_id": p["product_id"],
                 "event_time": gen.iso(late), "status": "ok"}
            return [e], (f"event_time {gen.iso(late)} cũ hơn sự kiện mới nhất {WATERMARK_MINUTES + 10:.0f} phút "
                         f"(watermark trễ {WATERMARK_MINUTES:.0f} phút) -> streaming loại bỏ"), "special_late"
        if kind == "malformed":
            return ['{"event_id": "cc-bad-' + uuid.uuid4().hex[:6] + '", "run_id": "' + self.run_id + '", "event_ty'], \
                "JSON bị cắt cụt -> malformed_json", "special_malformed"
        if kind == "unknown_product":
            e = {**base, "event_id": str(uuid.uuid4()), "event_type": "view", "product_id": "P999", "status": "ok"}
            return [e], "product_id P999 không có trong danh mục -> unknown_product", "special_unknown_product"
        raise ValueError(f"Loại sự kiện không hỗ trợ: {kind}")
