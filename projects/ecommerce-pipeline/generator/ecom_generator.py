#!/usr/bin/env python3
"""Bộ sinh dữ liệu thương mại điện tử (F1, F2).

Ba lệnh:
  prepare  Tạo danh mục sản phẩm + manifest cho một lần chạy (run_id). Bắt buộc chạy trước.
  send     Gửi sự kiện vào Kafka topic riêng của lần chạy, theo tốc độ cấu hình.
  file     Ghi sự kiện ra file JSONL (phục vụ benchmark batch E5), không cần Kafka.

Tính tái lập (N3): cùng seed + kịch bản + sim_start => cùng chuỗi sự kiện (kể cả event_id).
Chỉ `sent_at` (giờ gửi thật) là khác giữa các lần gửi. Gửi lại cùng run_id = phát lại dữ liệu;
pipeline phải loại trùng theo event_id nên doanh thu không bị nhân đôi (N2).

Thời gian mô phỏng (event_time) chạy độc lập với đồng hồ thật: sự kiện được phát ra theo thứ tự
event_time với tốc độ --rate sự kiện/giây, nên 5 phút thật có thể bao trùm vài giờ mô phỏng.
"""
import argparse
import copy
import datetime as dt
import heapq
import json
import os
import random
import re
import sys
import time
import uuid

from catalog import CO_PURCHASE_PAIRS, build_catalog, write_catalog_csv

UTC = dt.timezone.utc
DATA_DIR = os.getenv("DATA_DIR", "/data")
WATERMARK_MINUTES = float(os.getenv("WATERMARK_MINUTES", "10"))
RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def parse_iso(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(UTC)


def run_dir(run_id):
    return os.path.join(DATA_DIR, "runs", run_id)


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def save_json(obj, path):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, default=str)
    os.replace(tmp, path)


# --------------------------------------------------------------------------------------
# Mô phỏng nghiệp vụ
# --------------------------------------------------------------------------------------
class Simulator:
    """Sinh các phiên mua sắm và trả về sự kiện theo thứ tự event_time."""

    def __init__(self, scenario, catalog, seed, run_id, sim_start, cycle=False):
        self.sc = scenario
        self.rng = random.Random(seed)
        self.run_id = run_id
        self.sim_start = sim_start
        self.cycle = cycle
        self.products = {p["product_id"]: p for p in catalog}
        self.pids = [p["product_id"] for p in catalog]
        self.weights = [p["popularity"] for p in catalog]
        self.pairs = dict(CO_PURCHASE_PAIRS)
        methods = scenario["payment_methods"]
        self.methods = list(methods)
        self.method_w = [methods[m] for m in self.methods]
        self.total_min = scenario["phases"][-1]["end_min"]

    def phase_at(self, minute):
        if minute >= self.total_min:
            if not self.cycle:
                return None
            minute %= self.total_min
        for ph in self.sc["phases"]:
            if ph["start_min"] <= minute < ph["end_min"]:
                return ph
        return self.sc["phases"][-1]

    def _uuid(self):
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _event(self, etype, t, session_id, status, product_id=None, order_id=None,
               quantity=None, unit_price=None, discount_amount=None, payment_method=None):
        return {
            "event_id": self._uuid(),
            "run_id": self.run_id,
            "event_type": etype,
            "event_time": iso(t),
            "session_id": session_id,
            "product_id": product_id,
            "order_id": order_id,
            "quantity": quantity,
            "unit_price": unit_price,
            "discount_amount": discount_amount,
            "payment_method": payment_method,
            "status": status,
        }

    def _gap(self):
        return dt.timedelta(seconds=self.rng.expovariate(1.0 / self.sc["funnel"]["mean_gap_seconds"]))

    def _quantity(self, product):
        if product["list_price"] < self.sc["cheap_price_threshold"]:
            q = 1
            while q < self.sc["max_quantity_cheap"] and self.rng.random() < 0.45:
                q += 1
            return q
        return 2 if self.rng.random() < 0.05 else 1

    def session(self, start, phase):
        """Trả về list (event_time, event) của một phiên."""
        fn = self.sc["funnel"]
        conv = phase.get("conversion_mult", 1.0)
        sid = "S-" + self._uuid()[:13]
        out = []
        t = start
        cart = {}  # product_id -> quantity

        def add(etype, status, **kw):
            out.append((t, self._event(etype, t, sid, status, **kw)))

        n_views = self.rng.randint(*fn["views_per_session"])
        for pid in self.rng.choices(self.pids, weights=self.weights, k=n_views):
            p = self.products[pid]
            add("view", "ok", product_id=pid)
            t += self._gap()
            if pid in cart or self.rng.random() >= min(0.95, fn["p_add_to_cart"] * conv):
                continue
            qty = self._quantity(p)
            cart[pid] = qty
            add("add_to_cart", "ok", product_id=pid, quantity=qty, unit_price=p["list_price"])
            t += self._gap()
            partner = self.pairs.get(pid)
            if partner and partner not in cart and self.rng.random() < self.sc["co_purchase_strength"]:
                pp = self.products[partner]
                add("view", "ok", product_id=partner)
                t += self._gap()
                cart[partner] = self._quantity(pp)
                add("add_to_cart", "ok", product_id=partner, quantity=cart[partner],
                    unit_price=pp["list_price"])
                t += self._gap()

        if not cart or self.rng.random() >= min(0.95, fn["p_checkout"] * conv):
            return out
        add("checkout", "started")
        t += self._gap()
        if self.rng.random() >= min(0.95, fn["p_order"] * conv):
            return out

        order_id = "O-" + self._uuid()[:13]
        status = "cancelled" if self.rng.random() < fn["p_cancel"] else "placed"
        rate = phase.get("discount_rate", 0.0)
        if rate == 0.0 and self.rng.random() < self.sc["voucher"]["p_voucher"]:
            rate = self.sc["voucher"]["rate"]
        for pid, qty in cart.items():
            price = self.products[pid]["list_price"]
            discount = int(round(qty * price * rate))
            add("order", status, product_id=pid, order_id=order_id, quantity=qty,
                unit_price=price, discount_amount=discount)
            t += dt.timedelta(milliseconds=1)
        if status == "placed":
            t += self._gap()
            pay_status = "success" if self.rng.random() < fn["p_payment_success"] else "failed"
            method = self.rng.choices(self.methods, weights=self.method_w, k=1)[0]
            add("payment", pay_status, order_id=order_id, payment_method=method)
        return out

    def stream(self):
        """Yield (event_time, event) theo thứ tự thời gian, ghép nhiều phiên song song."""
        heap, seq = [], 0
        next_start = self.sim_start
        generating = True
        while True:
            while generating and (not heap or heap[0][0] >= next_start):
                minute = (next_start - self.sim_start).total_seconds() / 60
                ph = self.phase_at(minute)
                if ph is None:
                    generating = False
                    break
                for t, ev in self.session(next_start, ph):
                    heapq.heappush(heap, (t, seq, ev))
                    seq += 1
                per_sec = self.sc["sessions_per_minute"] * ph.get("traffic_mult", 1.0) / 60.0
                next_start += dt.timedelta(seconds=self.rng.expovariate(per_sec))
            if not heap:
                return
            t, _, ev = heapq.heappop(heap)
            yield t, ev


# --------------------------------------------------------------------------------------
# Lớp nhiễu: trùng lặp, đến muộn, sai định dạng, định dạng "bẩn" nhưng sửa được
# --------------------------------------------------------------------------------------
class Noise:
    def __init__(self, cfg, seed):
        self.cfg = cfg
        self.rng = random.Random(f"noise-{seed}")

    def _uuid(self):
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def dirty(self, ev):
        """Bản ghi hợp lệ nhưng định dạng lộn xộn; Spark phải chuẩn hóa được (F3)."""
        d = dict(ev)
        if d.get("product_id"):
            d["product_id"] = f"  {d['product_id'].lower()} "
        d["event_type"] = d["event_type"].upper()
        d["event_time"] = d["event_time"].replace("T", " ").rstrip("Z")
        for k in ("quantity", "unit_price", "discount_amount"):
            if d.get(k) is not None:
                d[k] = str(d[k])
        if d.get("status"):
            d["status"] = d["status"].capitalize()
        return d

    def junk(self, ev):
        """Bản ghi không hợp lệ: Spark phải tách ra vùng cách ly (quarantine)."""
        kind = self.rng.choice(["truncated", "not_json", "missing_id", "bad_type",
                                "bad_qty", "unknown_product", "bad_time"])
        d = dict(ev)
        d["event_id"] = "junk-" + self._uuid()
        if kind == "truncated":
            s = json.dumps(d)
            return kind, s[: self.rng.randint(10, max(11, len(s) - 5))]
        if kind == "not_json":
            return kind, "<html><body>502 Bad Gateway</body></html>"
        if kind == "missing_id":
            d.pop("event_id")
        elif kind == "bad_type":
            d["event_type"] = "refund_request"
        elif kind == "bad_qty":
            d.update(event_type="order", order_id=d.get("order_id") or "O-junk",
                     product_id=d.get("product_id") or "P001", quantity=-3,
                     unit_price=100000, discount_amount=0, status="placed")
        elif kind == "unknown_product":
            d.update(event_type="view", product_id="P999")
        elif kind == "bad_time":
            d["event_time"] = "31/12/2026 25:61"
        return kind, d

    def apply(self, stream):
        """Yield (kind, payload, info). payload là dict (sẽ thêm sent_at) hoặc str thô."""
        c = self.cfg
        held, hseq = [], 0          # sự kiện bị giữ lại để gửi muộn
        dups = []                   # (gửi lại sau N bản ghi, event)
        n = 0
        last = None
        for t, ev in stream:
            while held and held[0][0] <= t:
                _, _, delay, hev = heapq.heappop(held)
                yield "late", hev, {"delay_min": delay}
            if self.rng.random() < c["p_late"]:
                delay = self.rng.uniform(*c["late_minutes"])
                heapq.heappush(held, (t + dt.timedelta(minutes=delay), hseq, delay, ev))
                hseq += 1
                continue
            if self.rng.random() < c["p_dirty_format"]:
                yield "dirty", self.dirty(ev), None
            else:
                yield "event", ev, None
            n += 1
            last = ev
            if self.rng.random() < c["p_duplicate"]:
                dups.append((n + self.rng.randint(1, 50), ev))
            if dups and dups[0][0] <= n:
                ready = [d for d in dups if d[0] <= n]
                dups = [d for d in dups if d[0] > n]
                for _, dev in ready:
                    yield "duplicate", dev, None
            if self.rng.random() < c["p_malformed"]:
                kind, payload = self.junk(last)
                yield "malformed", payload, {"junk_kind": kind}
        while held:
            _, _, delay, hev = heapq.heappop(held)
            yield "late", hev, {"delay_min": delay}
        for _, dev in dups:
            yield "duplicate", dev, None


# --------------------------------------------------------------------------------------
# Đáp án đúng (ground truth) tính từ các sự kiện nghiệp vụ đã gửi
# --------------------------------------------------------------------------------------
class Truth:
    def __init__(self):
        self.seen = set()
        self.sessions = set()
        self.orders_placed = set()
        self.orders_cancelled = set()
        self.units = 0
        self.gross = 0
        self.discount = 0
        self.by_product = {}
        self.payments = {"success": 0, "failed": 0}
        self.events_by_type = {}
        self.late_over_watermark = 0
        self.min_t = None
        self.max_t = None

    def add(self, ev, delay_min=None):
        if ev["event_id"] in self.seen:
            return
        self.seen.add(ev["event_id"])
        if delay_min is not None and delay_min > WATERMARK_MINUTES:
            self.late_over_watermark += 1
        et = ev["event_type"]
        self.events_by_type[et] = self.events_by_type.get(et, 0) + 1
        self.sessions.add(ev["session_id"])
        t = ev["event_time"]
        self.min_t = t if self.min_t is None or t < self.min_t else self.min_t
        self.max_t = t if self.max_t is None or t > self.max_t else self.max_t
        if et == "order":
            if ev["status"] == "placed":
                self.orders_placed.add(ev["order_id"])
                g = ev["quantity"] * ev["unit_price"]
                self.units += ev["quantity"]
                self.gross += g
                self.discount += ev["discount_amount"]
                bp = self.by_product.setdefault(ev["product_id"], [0, 0])
                bp[0] += ev["quantity"]
                bp[1] += g - ev["discount_amount"]
            else:
                self.orders_cancelled.add(ev["order_id"])
        elif et == "payment":
            self.payments[ev["status"]] += 1

    def summary(self):
        net = self.gross - self.discount
        n_orders = len(self.orders_placed)
        top_units = sorted(self.by_product.items(), key=lambda kv: (-kv[1][0], -kv[1][1], kv[0]))[:10]
        top_rev = sorted(self.by_product.items(), key=lambda kv: (-kv[1][1], -kv[1][0], kv[0]))[:10]
        return {
            "note": "Tính trên sự kiện nghiệp vụ duy nhất đã gửi; chưa trừ sự kiện đến muộn quá watermark.",
            "sessions": len(self.sessions),
            "events_by_type": self.events_by_type,
            "valid_orders": n_orders,
            "cancelled_orders": len(self.orders_cancelled),
            "units_sold": self.units,
            "gross_revenue": self.gross,
            "discount": self.discount,
            "net_revenue": net,
            "aov_net": round(net / n_orders, 2) if n_orders else None,
            "payments": self.payments,
            "late_events_over_watermark": self.late_over_watermark,
            "event_time_min": self.min_t,
            "event_time_max": self.max_t,
            "top10_by_units": [{"product_id": k, "units": v[0], "net_revenue": v[1]} for k, v in top_units],
            "top10_by_net_revenue": [{"product_id": k, "units": v[0], "net_revenue": v[1]} for k, v in top_rev],
        }


# --------------------------------------------------------------------------------------
# Đầu ra
# --------------------------------------------------------------------------------------
def ensure_topic(bootstrap, topic, partitions):
    """Tạo topic riêng cho lần chạy (idempotent). Streaming cần topic tồn tại trước khi khởi động."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=15).topics:
        return
    fut = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    try:
        fut[topic].result()
        print(f"Đã tạo topic {topic} ({partitions} partition)")
    except Exception as e:  # topic có thể vừa được tạo bởi tiến trình khác
        print(f"Không tạo được topic (có thể đã tồn tại): {e}")


class KafkaSink:
    def __init__(self, bootstrap, topic, partitions):
        from confluent_kafka import Producer

        ensure_topic(bootstrap, topic, partitions)
        self.topic = topic
        self.delivered = 0
        self.failed = 0
        self.p = Producer({"bootstrap.servers": bootstrap, "linger.ms": 20,
                           "batch.num.messages": 2000, "acks": "all",
                           "enable.idempotence": True})

    def _cb(self, err, _msg):
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1

    def send(self, key, value):
        while True:
            try:
                self.p.produce(self.topic, value=value, key=key, on_delivery=self._cb)
                break
            except BufferError:
                self.p.poll(0.05)
        self.p.poll(0)

    def close(self):
        self.p.flush(60)


class FileSink:
    def __init__(self, path):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.f = open(path, "w", encoding="utf-8")
        self.delivered = 0
        self.failed = 0

    def send(self, _key, value):
        self.f.write(value.decode("utf-8") + "\n")
        self.delivered += 1

    def close(self):
        self.f.close()


# --------------------------------------------------------------------------------------
# Lệnh
# --------------------------------------------------------------------------------------
def cmd_prepare(args):
    os.makedirs(run_dir(args.run_id), exist_ok=True)
    if not args.no_topic:
        ensure_topic(args.bootstrap, f"{args.topic_prefix}.{args.run_id}", args.partitions)
    manifest_path = os.path.join(run_dir(args.run_id), "manifest.json")
    if os.path.exists(manifest_path) and not args.force:
        print(f"Run {args.run_id} đã được chuẩn bị ({manifest_path}). Dùng --force để tạo lại.")
        return load_json(manifest_path)
    scenario = load_json(args.scenario)
    if args.sim_start:
        sim_start = parse_iso(args.sim_start)
    else:
        today = dt.datetime.now(UTC).date()
        sim_start = dt.datetime(today.year, today.month, today.day, tzinfo=UTC)
    catalog = build_catalog(args.seed)
    write_catalog_csv(catalog, os.path.join(run_dir(args.run_id), "products.csv"))
    manifest = {
        "run_id": args.run_id,
        "seed": args.seed,
        "scenario_file": os.path.basename(args.scenario),
        "scenario": scenario,
        "sim_start": iso(sim_start),
        "n_products": len(catalog),
        "prepared_at": iso(dt.datetime.now(UTC)),
        "sends": [],
    }
    save_json(manifest, manifest_path)
    print(f"Đã chuẩn bị run {args.run_id}: seed={args.seed}, sim_start={iso(sim_start)}, "
          f"{len(catalog)} sản phẩm -> {run_dir(args.run_id)}")
    return manifest


def _run(args, sink, rate, label):
    manifest_path = os.path.join(run_dir(args.run_id), "manifest.json")
    if not os.path.exists(manifest_path):
        sys.exit(f"Chưa có manifest cho run {args.run_id}. Chạy lệnh 'prepare' trước.")
    manifest = load_json(manifest_path)
    catalog = build_catalog(manifest["seed"])
    sim = Simulator(manifest["scenario"], catalog, manifest["seed"], args.run_id,
                    parse_iso(manifest["sim_start"]), cycle=args.cycle)
    noise = Noise(manifest["scenario"]["noise"], manifest["seed"])
    truth = Truth()
    counts = {}
    junk_kinds = {}

    started_wall = dt.datetime.now(UTC)
    t0 = time.monotonic()
    last_report = t0
    sent = 0
    for kind, payload, info in noise.apply(sim.stream()):
        if args.max_events and sent >= args.max_events:
            break
        if args.duration and time.monotonic() - t0 >= args.duration:
            break
        if rate > 0:
            wait = t0 + sent / rate - time.monotonic()
            if wait > 0.002:
                time.sleep(wait)
        if isinstance(payload, dict):
            msg = dict(payload)
            msg["sent_at"] = iso(dt.datetime.now(UTC))
            value = json.dumps(msg, ensure_ascii=False).encode("utf-8")
            key = (payload.get("session_id") or "").encode("utf-8")
        else:
            value, key = payload.encode("utf-8"), b""
        sink.send(key, value)
        sent += 1
        counts[kind] = counts.get(kind, 0) + 1
        if kind in ("event", "dirty"):
            truth.add(payload if kind == "event" else _undirty(payload))
        elif kind == "late":
            truth.add(payload, delay_min=info["delay_min"])
        elif kind == "malformed":
            junk_kinds[info["junk_kind"]] = junk_kinds.get(info["junk_kind"], 0) + 1
        now = time.monotonic()
        if now - last_report >= 5:
            print(f"[{label}] đã gửi {sent:,} bản ghi | {sent / (now - t0):,.0f} bản ghi/giây | "
                  f"sim tới {truth.max_t}", flush=True)
            last_report = now
    sink.close()
    elapsed = time.monotonic() - t0

    record = {
        "mode": label,
        "started_at": iso(started_wall),
        "finished_at": iso(dt.datetime.now(UTC)),
        "target_rate": rate,
        "actual_rate": round(sent / elapsed, 1) if elapsed > 0 else None,
        "elapsed_sec": round(elapsed, 2),
        "messages_sent": sent,
        "delivered_ok": sink.delivered,
        "delivery_failed": sink.failed,
        "by_kind": counts,
        "malformed_kinds": junk_kinds,
        "ground_truth": truth.summary(),
        "args": {k: v for k, v in vars(args).items() if k != "func"},
    }
    manifest["sends"].append(record)
    save_json(manifest, manifest_path)
    print(json.dumps({k: record[k] for k in ("messages_sent", "delivered_ok", "delivery_failed",
                                              "actual_rate", "by_kind")}, ensure_ascii=False))
    gt = record["ground_truth"]
    print(f"Đáp án đúng: {gt['valid_orders']:,} đơn hợp lệ, {gt['units_sold']:,} sản phẩm, "
          f"doanh thu sau giảm giá {gt['net_revenue']:,} đ, sim {gt['event_time_min']} -> {gt['event_time_max']}")
    return record


def _undirty(d):
    """Đảo ngược định dạng bẩn để tính đáp án đúng (giống những gì Spark phải làm)."""
    ev = dict(d)
    if ev.get("product_id"):
        ev["product_id"] = ev["product_id"].strip().upper()
    ev["event_type"] = ev["event_type"].lower()
    ev["status"] = ev["status"].lower() if ev.get("status") else ev.get("status")
    ev["event_time"] = ev["event_time"].replace(" ", "T") + "Z"
    for k in ("quantity", "unit_price", "discount_amount"):
        if ev.get(k) is not None:
            ev[k] = int(ev[k])
    return ev


def cmd_send(args):
    topic = f"{args.topic_prefix}.{args.run_id}"
    sink = KafkaSink(args.bootstrap, topic, args.partitions)
    print(f"Gửi vào Kafka topic {topic} với tốc độ {args.rate}/giây ...", flush=True)
    _run(args, sink, args.rate, "kafka")


def cmd_file(args):
    sink = FileSink(args.output)
    print(f"Ghi sự kiện ra {args.output} ...", flush=True)
    _run(args, sink, 0, "file")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(required=True)

    def run_id_arg(p):
        p.add_argument("--run-id", required=True, help="Định danh lần chạy (chữ, số, - và _)")

    p = sub.add_parser("prepare", help="Tạo danh mục sản phẩm + manifest")
    run_id_arg(p)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--scenario", default=os.path.join(os.path.dirname(__file__), "scenarios", "default.json"))
    p.add_argument("--sim-start", help="Thời điểm bắt đầu mô phỏng (ISO, UTC). Mặc định: 00:00 UTC hôm nay")
    p.add_argument("--force", action="store_true")
    p.add_argument("--no-topic", action="store_true", help="Không tạo topic Kafka (vd chỉ dùng chế độ file)")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--topic-prefix", default=os.getenv("KAFKA_TOPIC_PREFIX", "ecommerce-events"))
    p.add_argument("--partitions", type=int, default=3)
    p.set_defaults(func=cmd_prepare)

    def common(p):
        run_id_arg(p)
        p.add_argument("--max-events", type=int, default=0, help="Dừng sau N bản ghi (0 = không giới hạn)")
        p.add_argument("--cycle", action="store_true", help="Lặp lại kịch bản khi hết (dùng cho test tải dài)")

    p = sub.add_parser("send", help="Gửi sự kiện vào Kafka")
    common(p)
    p.add_argument("--rate", type=float, default=200, help="Số bản ghi/giây")
    p.add_argument("--duration", type=float, default=0, help="Dừng sau N giây (0 = tới hết kịch bản)")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--topic-prefix", default=os.getenv("KAFKA_TOPIC_PREFIX", "ecommerce-events"))
    p.add_argument("--partitions", type=int, default=3)
    p.set_defaults(func=cmd_send)

    p = sub.add_parser("file", help="Ghi sự kiện ra file JSONL")
    common(p)
    p.add_argument("--output", required=True)
    p.set_defaults(func=cmd_file, duration=0)

    args = ap.parse_args()
    if not RUN_ID_RE.match(args.run_id):
        sys.exit("run-id chỉ gồm chữ, số, '-' và '_' (tối đa 64 ký tự)")
    args.func(args)


if __name__ == "__main__":
    main()
