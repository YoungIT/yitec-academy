"""Nguồn dữ liệu kiểu OLTP (schema shop_src trong cùng PostgreSQL) + connector CDC kiểu POLLING.

Đây KHÔNG phải Debezium (không đọc WAL). Connector định kỳ truy vấn các dòng có
(updated_at, order_id) lớn hơn vị trí đã lưu (high-watermark), chuyển mỗi dòng thành sự kiện JSON
đúng định dạng của pipeline rồi gửi vào topic Kafka của lần chạy. Vị trí lưu trong shop_src.cdc_offsets.

Giới hạn của polling CDC: không thấy được dòng bị xóa và các thay đổi trung gian giữa hai lần quét
(chỉ thấy trạng thái cuối), và giao dịch commit trễ với updated_at cũ hơn vị trí hiện tại có thể bị bỏ sót.

event_id được suy ra từ TRẠNG THÁI của dòng (vd `cdc:O-1:1:placed`), nên quét lại cùng dòng sinh
cùng event_id (pipeline loại trùng), còn đổi trạng thái (hủy, thanh toán) sinh sự kiện mới.
"""
import datetime as dt
import random
import uuid

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS shop_src;
-- run_id chỉ để tách các lần chạy demo; một hệ OLTP thật không có cột này
CREATE TABLE IF NOT EXISTS shop_src.orders (
    order_id       text PRIMARY KEY,
    run_id         text NOT NULL,
    session_id     text NOT NULL,
    status         text NOT NULL CHECK (status IN ('placed', 'cancelled')),
    payment_method text NOT NULL,
    payment_status text NOT NULL CHECK (payment_status IN ('pending', 'success', 'failed')),
    created_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS orders_cdc ON shop_src.orders (run_id, updated_at, order_id);
CREATE TABLE IF NOT EXISTS shop_src.order_items (
    order_id        text REFERENCES shop_src.orders (order_id),
    line_no         integer,
    product_id      text NOT NULL,
    quantity        integer NOT NULL,
    unit_price      numeric(18,2) NOT NULL,
    discount_amount numeric(18,2) NOT NULL DEFAULT 0,
    PRIMARY KEY (order_id, line_no)
);
CREATE TABLE IF NOT EXISTS shop_src.cdc_offsets (
    run_id          text PRIMARY KEY,
    last_updated_at timestamptz,
    last_order_id   text,
    rows_captured   bigint NOT NULL DEFAULT 0,
    events_produced bigint NOT NULL DEFAULT 0,
    last_poll_at    timestamptz
);
"""


def _iso(t):
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def _num(v):
    """numeric -> int nếu là số nguyên (giống bộ sinh), không thì float."""
    f = float(v)
    return int(f) if f == int(f) else f


def row_to_events(run_id, order, items):
    """Một dòng shop_src.orders (dict) + các dòng order_items -> danh sách sự kiện của pipeline.

    * mỗi dòng hàng -> sự kiện `order` mang trạng thái hiện tại của đơn (placed / cancelled)
    * thanh toán đã có kết quả (success / failed) -> sự kiện `payment`
    event_time = updated_at của dòng nguồn (thời điểm thay đổi được ghi nhận).
    """
    t = _iso(order["updated_at"])
    base = {"run_id": run_id, "event_time": t, "session_id": order["session_id"],
            "order_id": order["order_id"]}
    out = []
    for it in sorted(items, key=lambda i: i["line_no"]):
        out.append({**base, "event_id": f"cdc:{order['order_id']}:{it['line_no']}:{order['status']}",
                    "event_type": "order", "product_id": it["product_id"], "quantity": it["quantity"],
                    "unit_price": _num(it["unit_price"]), "discount_amount": _num(it["discount_amount"]),
                    "payment_method": None, "status": order["status"]})
    if order["status"] == "placed" and order["payment_status"] in ("success", "failed"):
        out.append({**base, "event_id": f"cdc:{order['order_id']}:pay:{order['payment_status']}",
                    "event_type": "payment", "product_id": None, "quantity": None, "unit_price": None,
                    "discount_amount": None, "payment_method": order["payment_method"],
                    "status": order["payment_status"]})
    return out


# ---------------------------------------------------------------- thao tác trên nguồn
def ensure_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)


def insert_orders(conn, run_id, catalog, n, rng=random):
    """Chèn n đơn ngẫu nhiên (1–3 mặt hàng, giá niêm yết), trạng thái placed, thanh toán pending."""
    methods = ["cod", "card", "e_wallet", "bank_transfer"]
    with conn.cursor() as cur:
        for _ in range(n):
            oid = "O-db-" + uuid.uuid4().hex[:10]
            cur.execute("""INSERT INTO shop_src.orders (order_id, run_id, session_id, status, payment_method,
                               payment_status) VALUES (%s, %s, %s, 'placed', %s, 'pending')""",
                        (oid, run_id, "S-db-" + uuid.uuid4().hex[:10], rng.choice(methods)))
            for i, p in enumerate(rng.sample(catalog, rng.randint(1, 3)), 1):
                cur.execute("""INSERT INTO shop_src.order_items (order_id, line_no, product_id, quantity, unit_price)
                               VALUES (%s, %s, %s, %s, %s)""",
                            (oid, i, p["product_id"], rng.randint(1, 3), p["list_price"]))


UPDATES = {
    "pay_success": "payment_status = 'success'",
    "pay_failed": "payment_status = 'failed'",
    "cancel": "status = 'cancelled'",
}


def random_update(conn, run_id, n, rng=random):
    """Chọn ngẫu nhiên tối đa n đơn đang 'placed + pending'; mỗi đơn được thanh toán thành công, thanh toán lỗi
    hoặc bị hủy (ngẫu nhiên). Trả về {hành động: số đơn}."""
    done = {}
    with conn.cursor() as cur:
        cur.execute("""SELECT order_id FROM shop_src.orders
                       WHERE run_id = %s AND status = 'placed' AND payment_status = 'pending'
                       ORDER BY random() LIMIT %s""", (run_id, n))
        for (oid,) in cur.fetchall():
            action = rng.choices(list(UPDATES), weights=[6, 2, 2])[0]
            cur.execute(f"UPDATE shop_src.orders SET {UPDATES[action]}, updated_at = clock_timestamp() "
                        "WHERE order_id = %s", (oid,))
            done[action] = done.get(action, 0) + 1
    return done


# ---------------------------------------------------------------- connector
def poll_once(conn, run_id, produce, limit=500):
    """Một vòng quét: đọc thay đổi sau vị trí đã lưu -> gửi Kafka -> lưu vị trí mới (cùng transaction).
    produce(list_sự_kiện) phải gửi xong (flush) trước khi hàm trả về để không mất sự kiện."""
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO shop_src.cdc_offsets (run_id) VALUES (%s) ON CONFLICT DO NOTHING""", (run_id,))
        cur.execute("SELECT last_updated_at, last_order_id FROM shop_src.cdc_offsets WHERE run_id = %s FOR UPDATE",
                    (run_id,))
        last_t, last_id = cur.fetchone()
        cur.execute("""SELECT order_id, session_id, status, payment_method, payment_status, updated_at
                       FROM shop_src.orders WHERE run_id = %(r)s
                         AND (%(t)s::timestamptz IS NULL OR (updated_at, order_id) > (%(t)s, %(i)s))
                       ORDER BY updated_at, order_id LIMIT %(n)s""",
                    {"r": run_id, "t": last_t, "i": last_id or "", "n": limit})
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        n_events = 0
        if rows:
            cur.execute("""SELECT order_id, line_no, product_id, quantity, unit_price, discount_amount
                           FROM shop_src.order_items WHERE order_id = ANY(%s)""", ([r["order_id"] for r in rows],))
            icols = [d[0] for d in cur.description]
            items = {}
            for it in cur.fetchall():
                it = dict(zip(icols, it))
                items.setdefault(it["order_id"], []).append(it)
            events = [e for r in rows for e in row_to_events(run_id, r, items.get(r["order_id"], []))]
            produce(events)
            n_events = len(events)
            last = rows[-1]
            last_t, last_id = last["updated_at"], last["order_id"]
        cur.execute("""UPDATE shop_src.cdc_offsets SET last_updated_at = %s, last_order_id = %s,
                           rows_captured = rows_captured + %s, events_produced = events_produced + %s,
                           last_poll_at = clock_timestamp() WHERE run_id = %s""",
                    (last_t, last_id, len(rows), n_events, run_id))
    conn.commit()
    return len(rows), n_events


def status(conn, run_id):
    """Vị trí connector + độ trễ (số dòng nguồn chưa chụp, tuổi của thay đổi cũ nhất chưa chụp).
    Schema nguồn chỉ được tạo khi người dùng thao tác với nguồn DB; trước đó trả về số 0."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('shop_src.cdc_offsets')")
        if cur.fetchone()[0] is None:
            conn.rollback()
            return {"position_updated_at": None, "position_order_id": None, "rows_captured": 0, "events_produced": 0,
                    "last_poll_at": None, "source_rows": 0, "lag_rows": 0, "lag_seconds": 0.0, "pending_orders": 0}
        cur.execute("""
            SELECT o.last_updated_at, o.last_order_id, coalesce(o.rows_captured, 0), coalesce(o.events_produced, 0),
                   o.last_poll_at,
                   (SELECT count(*) FROM shop_src.orders s WHERE s.run_id = %(r)s),
                   (SELECT count(*) FROM shop_src.orders s WHERE s.run_id = %(r)s AND (o.last_updated_at IS NULL
                        OR (s.updated_at, s.order_id) > (o.last_updated_at, coalesce(o.last_order_id, '')))),
                   (SELECT extract(epoch FROM clock_timestamp() - min(s.updated_at)) FROM shop_src.orders s
                     WHERE s.run_id = %(r)s AND (o.last_updated_at IS NULL
                        OR (s.updated_at, s.order_id) > (o.last_updated_at, coalesce(o.last_order_id, '')))),
                   (SELECT count(*) FROM shop_src.orders s WHERE s.run_id = %(r)s
                     AND s.status = 'placed' AND s.payment_status = 'pending')
            FROM (SELECT %(r)s AS run_id) x LEFT JOIN shop_src.cdc_offsets o ON o.run_id = x.run_id""", {"r": run_id})
        r = cur.fetchone()
    conn.rollback()
    return {"position_updated_at": r[0], "position_order_id": r[1], "rows_captured": r[2],
            "events_produced": r[3], "last_poll_at": r[4], "source_rows": r[5], "lag_rows": r[6],
            "lag_seconds": float(r[7]) if r[7] is not None else 0.0, "pending_orders": r[8]}
