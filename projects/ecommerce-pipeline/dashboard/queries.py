"""Truy vấn PostgreSQL cho dashboard. Không phụ thuộc Streamlit để job đối chiếu (Spark) gọi lại được.

Định nghĩa giống hệt spark-apps/common/schema.py và metrics.py:
  * Đơn hợp lệ: order_status = 'placed'; thanh toán thành công: payments.status = 'success'.
  * Doanh thu gộp = quantity*unit_price; sau giảm giá = gộp - discount; đã thanh toán = sau giảm giá
    của đơn có thanh toán thành công.
  * Xếp hạng khi bằng nhau: theo số lượng (units, net, product_id) / theo doanh thu (revenue, units, product_id).
"""
import os
from dataclasses import dataclass, field

import pandas as pd
import psycopg2

PG_DSN = os.getenv("PG_DSN", "host=postgres port=5432 dbname=ecommerce user=ecom password=ecom")

MEASURES = {
    "net": ("net_revenue", "Doanh thu sau giảm giá"),
    "gross": ("gross_revenue", "Doanh thu gộp"),
    "paid": ("net_revenue", "Doanh thu đã thanh toán"),
}
TIME_UNITS = {"minute": "Phút", "hour": "Giờ", "day": "Ngày"}


@dataclass
class Filters:
    run_id: str
    t_from: object = None          # datetime UTC hoặc None (toàn kỳ)
    t_to: object = None
    categories: list = field(default_factory=list)
    products: list = field(default_factory=list)
    order_statuses: list = field(default_factory=lambda: ["placed"])
    payment_statuses: list = field(default_factory=list)
    measure: str = "net"

    def params(self):
        return {"run_id": self.run_id, "t_from": self.t_from, "t_to": self.t_to,
                "cats": list(self.categories), "prods": list(self.products),
                "ostat": list(self.order_statuses), "pstat": list(self.payment_statuses)}

    @property
    def revenue_col(self):
        return MEASURES[self.measure][0]

    @property
    def revenue_label(self):
        return MEASURES[self.measure][1]

    def overall(self):
        """Cùng lần chạy, bỏ mọi bộ lọc (để so 'toàn kỳ' với 'khoảng đã chọn')."""
        return Filters(run_id=self.run_id, measure=self.measure)

    def is_filtered(self):
        return bool(self.t_from or self.t_to or self.categories or self.products
                    or self.order_statuses != ["placed"])


def connect():
    conn = psycopg2.connect(PG_DSN)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
    return conn


def q(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params or {})
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


PAID_EXISTS = ("EXISTS (SELECT 1 FROM payments p WHERE p.run_id = {a}.run_id AND p.order_id = {a}.order_id "
               "AND p.status = 'success')")


def line_where(f, a="ol", time_col="event_time", with_status=True):
    w = [f"{a}.run_id = %(run_id)s"]
    if with_status:
        w.append(f"{a}.order_status = ANY(%(ostat)s)")
    if f.t_from:
        w.append(f"{a}.{time_col} >= %(t_from)s")
    if f.t_to:
        w.append(f"{a}.{time_col} < %(t_to)s")
    if f.categories:
        w.append(f"{a}.category = ANY(%(cats)s)")
    if f.products:
        w.append(f"{a}.product_id = ANY(%(prods)s)")
    if f.measure == "paid" and with_status:
        w.append(PAID_EXISTS.format(a=a))
    return " AND ".join(w)


# ---------------------------------------------------------------- danh mục, lần chạy
def runs(conn):
    return q(conn, """
        SELECT r.run_id, r.seed, r.sim_start, r.stream_started_at,
               max(b.committed_at) AS last_update, coalesce(sum(b.n_rows), 0) AS rows_processed
        FROM runs r LEFT JOIN pipeline_batches b ON b.run_id = r.run_id
        GROUP BY r.run_id, r.seed, r.sim_start, r.stream_started_at
        ORDER BY coalesce(max(b.committed_at), r.stream_started_at) DESC NULLS LAST""")


def products(conn, run_id):
    return q(conn, "SELECT product_id, product_name, category, brand, list_price FROM products "
                   "WHERE run_id = %(r)s ORDER BY category, product_id", {"r": run_id})


def time_bounds(conn, run_id):
    df = q(conn, """
        SELECT min(t) AS t_min, max(t) AS t_max FROM (
            SELECT min(event_time) t FROM session_events WHERE run_id = %(r)s
            UNION ALL SELECT max(event_time) FROM session_events WHERE run_id = %(r)s
            UNION ALL SELECT min(event_time) FROM order_lines WHERE run_id = %(r)s
            UNION ALL SELECT max(event_time) FROM order_lines WHERE run_id = %(r)s) x""", {"r": run_id})
    return df.iloc[0]["t_min"], df.iloc[0]["t_max"]


# ---------------------------------------------------------------- V1 chỉ số tổng quan
def kpis(conn, f):
    sales = q(conn, f"""
        SELECT coalesce(sum(ol.gross_revenue), 0) AS gross, coalesce(sum(ol.discount_amount), 0) AS discount,
               coalesce(sum(ol.net_revenue), 0) AS net, coalesce(sum(ol.{f.revenue_col}), 0) AS revenue,
               coalesce(sum(ol.quantity), 0) AS units, count(DISTINCT ol.order_id) AS orders
        FROM order_lines ol WHERE {line_where(f)}""", f.params()).iloc[0].to_dict()
    sess = q(conn, f"""
        SELECT count(DISTINCT se.session_id) AS sessions FROM session_events se
        WHERE {line_where(f, 'se', with_status=False)}""", f.params()).iloc[0]["sessions"]
    sales["sessions"] = int(sess)
    sales["aov"] = float(sales["revenue"]) / sales["orders"] if sales["orders"] else None
    return sales


# ---------------------------------------------------------------- V2 top sản phẩm
def top_products(conn, f, by="units", n=10):
    order = ("units DESC, revenue DESC, product_id ASC" if by == "units"
             else "revenue DESC, units DESC, product_id ASC")
    return q(conn, f"""
        SELECT product_id, max(product_name) AS product_name, max(category) AS category,
               sum(quantity) AS units, sum(ol.{f.revenue_col}) AS revenue, count(DISTINCT order_id) AS orders
        FROM order_lines ol WHERE {line_where(f)}
        GROUP BY product_id ORDER BY {order} LIMIT %(n)s""", {**f.params(), "n": n})


# ---------------------------------------------------------------- V3 xu hướng
def trend(conn, f, unit="hour"):
    """Doanh thu/sản phẩm: lấy từ sales_minute (tổng hợp theo cửa sổ của streaming) khi có thể;
    số đơn: đếm đơn khác nhau từ order_lines (không cộng được qua các cửa sổ)."""
    use_minute_table = f.measure in ("net", "gross") and list(f.order_statuses) == ["placed"]
    if use_minute_table:
        col = "net" if f.measure == "net" else "gross"
        rev = q(conn, f"""
            SELECT date_trunc('{unit}', sm.window_start) AS bucket, sum(sm.{col}) AS revenue, sum(sm.units) AS units
            FROM sales_minute sm WHERE {line_where(f, 'sm', 'window_start', with_status=False)}
            GROUP BY 1 ORDER BY 1""", f.params())
    else:
        rev = q(conn, f"""
            SELECT date_trunc('{unit}', ol.event_time) AS bucket, sum(ol.{f.revenue_col}) AS revenue,
                   sum(ol.quantity) AS units
            FROM order_lines ol WHERE {line_where(f)} GROUP BY 1 ORDER BY 1""", f.params())
    orders = q(conn, f"""
        SELECT date_trunc('{unit}', ol.event_time) AS bucket, count(DISTINCT ol.order_id) AS orders
        FROM order_lines ol WHERE {line_where(f)} GROUP BY 1 ORDER BY 1""", f.params())
    df = rev.merge(orders, on="bucket", how="outer").sort_values("bucket")
    df.attrs["source"] = "sales_minute (cửa sổ streaming)" if use_minute_table else "order_lines"
    return df.fillna(0)


# ---------------------------------------------------------------- V4 nhóm hàng
def by_category(conn, f):
    df = q(conn, f"""
        SELECT category, sum(quantity) AS units, sum(ol.{f.revenue_col}) AS revenue,
               count(DISTINCT order_id) AS orders
        FROM order_lines ol WHERE {line_where(f)} GROUP BY category ORDER BY revenue DESC""", f.params())
    total = df["revenue"].astype(float).sum()
    df["share"] = df["revenue"].astype(float) / total if total else 0.0
    return df


# ---------------------------------------------------------------- V5 phễu
def funnel(conn, f):
    """Phễu nghiêm ngặt theo PHIÊN (không trộn với số sự kiện).

    Phạm vi: các phiên có lượt xem trong khoảng thời gian (và thuộc nhóm hàng/sản phẩm nếu lọc).
    Thêm giỏ / thanh toán thành công tính theo sản phẩm thuộc bộ lọc; bắt đầu thanh toán tính theo phiên.
    """
    p = f.params()
    prod_filter = ""
    if f.categories:
        prod_filter += " AND {a}.category = ANY(%(cats)s)"
    if f.products:
        prod_filter += " AND {a}.product_id = ANY(%(prods)s)"
    df = q(conn, f"""
        WITH scope AS (
            SELECT DISTINCT se.session_id FROM session_events se
            WHERE {line_where(f, 'se', with_status=False)} AND se.event_type = 'view'
        ), flags AS (
            SELECT s.session_id,
                   bool_or(e.event_type = 'add_to_cart' {prod_filter.format(a='e')}) AS carted,
                   bool_or(e.event_type = 'checkout') AS checkout
            FROM scope s JOIN session_events e ON e.run_id = %(run_id)s AND e.session_id = s.session_id
            GROUP BY s.session_id
        ), bought AS (
            SELECT DISTINCT ol.session_id FROM order_lines ol
            WHERE ol.run_id = %(run_id)s AND ol.order_status = 'placed' {prod_filter.format(a='ol')}
              AND {PAID_EXISTS.format(a='ol')}
        )
        SELECT count(*) AS viewed,
               count(*) FILTER (WHERE carted) AS carted,
               count(*) FILTER (WHERE carted AND checkout) AS checkout,
               count(*) FILTER (WHERE carted AND checkout AND b.session_id IS NOT NULL) AS purchased
        FROM flags fl LEFT JOIN bought b ON b.session_id = fl.session_id""", p)
    row = df.iloc[0]
    steps = [("viewed", "Xem sản phẩm"), ("carted", "Thêm vào giỏ"),
             ("checkout", "Bắt đầu thanh toán"), ("purchased", "Thanh toán thành công")]
    out = []
    prev = None
    for key, label in steps:
        n = int(row[key])
        conv = (n / prev) if prev else None
        out.append({"step": key, "label": label, "sessions": n, "conversion": conv,
                    "drop": (1 - conv) if conv is not None else None})
        prev = n
    return pd.DataFrame(out)


# ---------------------------------------------------------------- V6 thanh toán
def payments(conn, f):
    w = ["p.run_id = %(run_id)s"]
    if f.t_from:
        w.append("p.event_time >= %(t_from)s")
    if f.t_to:
        w.append("p.event_time < %(t_to)s")
    if f.payment_statuses:
        w.append("p.status = ANY(%(pstat)s)")
    if f.categories or f.products:
        cond = ["ol.run_id = p.run_id", "ol.order_id = p.order_id"]
        if f.categories:
            cond.append("ol.category = ANY(%(cats)s)")
        if f.products:
            cond.append("ol.product_id = ANY(%(prods)s)")
        w.append(f"EXISTS (SELECT 1 FROM order_lines ol WHERE {' AND '.join(cond)})")
    return q(conn, f"""
        SELECT p.status, p.payment_method, count(*) AS payments,
               coalesce(sum(o.net), 0) AS amount
        FROM payments p
        LEFT JOIN (SELECT run_id, order_id, sum(net_revenue) AS net FROM order_lines
                   WHERE run_id = %(run_id)s GROUP BY run_id, order_id) o
               ON o.run_id = p.run_id AND o.order_id = p.order_id
        WHERE {' AND '.join(w)}
        GROUP BY p.status, p.payment_method ORDER BY p.status, p.payment_method""", f.params())


# ---------------------------------------------------------------- V7 luật kết hợp
def rules(conn, run_id, min_support=0.0, min_confidence=0.0, min_lift=0.0, limit=20, products_filter=None):
    w = ["run_id = %(r)s", "support >= %(s)s", "confidence >= %(c)s", "lift >= %(l)s"]
    if products_filter:
        w.append("(antecedent && %(p)s OR consequent && %(p)s)")
    return q(conn, f"""
        SELECT rule_rank, antecedent, consequent, antecedent_names, consequent_names,
               support, confidence, lift, n_baskets, min_support, min_confidence, computed_at
        FROM association_rules WHERE {' AND '.join(w)}
        ORDER BY lift DESC, confidence DESC, support DESC LIMIT %(n)s""",
             {"r": run_id, "s": min_support, "c": min_confidence, "l": min_lift, "n": limit,
              "p": list(products_filter or [])})


def rules_meta(conn, run_id):
    df = q(conn, """SELECT count(*) AS n, max(min_support) AS min_support, max(min_confidence) AS min_confidence,
                           max(n_baskets) AS n_baskets, max(computed_at) AS computed_at
                    FROM association_rules WHERE run_id = %(r)s""", {"r": run_id})
    return df.iloc[0].to_dict()


# ---------------------------------------------------------------- V8 bảng chi tiết
def product_table(conn, f):
    return q(conn, f"""
        SELECT product_id, max(product_name) AS product_name, max(category) AS category,
               sum(quantity) AS units, count(DISTINCT order_id) AS orders,
               sum(gross_revenue) AS gross, sum(discount_amount) AS discount, sum(net_revenue) AS net
        FROM order_lines ol WHERE {line_where(f)}
        GROUP BY product_id ORDER BY units DESC, net DESC, product_id""", f.params())


def order_lines_detail(conn, f, product_id=None, limit=500):
    extra = " AND ol.product_id = %(pid)s" if product_id else ""
    return q(conn, f"""
        SELECT ol.event_time, ol.order_id, ol.product_id, ol.product_name, ol.category, ol.quantity,
               ol.unit_price, ol.discount_amount, ol.net_revenue, ol.order_status,
               (SELECT string_agg(DISTINCT p.status, ',') FROM payments p
                 WHERE p.run_id = ol.run_id AND p.order_id = ol.order_id) AS payment_status
        FROM order_lines ol WHERE {line_where(f)}{extra}
        ORDER BY ol.event_time DESC LIMIT %(lim)s""", {**f.params(), "pid": product_id, "lim": limit})


# ---------------------------------------------------------------- kỹ thuật (N1, N4)
def pipeline_status(conn, run_id):
    df = q(conn, """
        SELECT max(committed_at) AS last_update, coalesce(sum(n_rows), 0) AS rows_processed,
               coalesce(sum(n_conflicts), 0) AS pg_duplicates, count(*) FILTER (WHERE n_rows > 0) AS batches
        FROM pipeline_batches WHERE run_id = %(r)s AND query_name = 'clean'""", {"r": run_id})
    s = df.iloc[0].to_dict()
    prog = q(conn, """
        SELECT max(watermark) AS watermark, coalesce(sum(dropped_by_watermark), 0) AS dropped_late,
               coalesce(sum(dropped_duplicates), 0) AS spark_duplicates
        FROM stream_progress WHERE run_id = %(r)s AND query_name = 'clean'""", {"r": run_id}).iloc[0].to_dict()
    inv = q(conn, "SELECT coalesce(sum(n), 0) AS invalid FROM invalid_counts WHERE run_id = %(r)s",
            {"r": run_id}).iloc[0]["invalid"]
    s.update(prog)
    s["invalid"] = int(inv)
    return s


def latency(conn, run_id, since_minutes=None):
    """Độ trễ đầu-cuối: từ sent_at (bộ sinh gửi) tới lúc micro-batch commit vào PostgreSQL."""
    extra = "AND b.committed_at >= now() - make_interval(mins => %(m)s)" if since_minutes else ""
    parts = " UNION ALL ".join(f"""
        SELECT extract(epoch FROM (b.committed_at - e.sent_at)) * 1000 AS ms
        FROM {t} e JOIN pipeline_batches b ON b.run_id = e.run_id AND b.query_name = 'clean'
             AND b.batch_id = e.batch_id
        WHERE e.run_id = %(r)s AND e.sent_at IS NOT NULL {extra}""" for t in ("session_events", "order_lines", "payments"))
    df = q(conn, f"""
        SELECT count(*) AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) AS p50,
               percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) AS p95, max(ms) AS max
        FROM ({parts}) x""", {"r": run_id, "m": since_minutes})
    return df.iloc[0].to_dict()


def progress_series(conn, run_id):
    return q(conn, """
        SELECT progress_ts, batch_id, num_input_rows, input_rps, processed_rps, trigger_ms, watermark,
               dropped_by_watermark, dropped_duplicates, state_rows, max_offsets_behind
        FROM stream_progress WHERE run_id = %(r)s AND query_name = 'clean' ORDER BY progress_ts""", {"r": run_id})


def invalid_by_reason(conn, run_id):
    return q(conn, """SELECT reason, sum(n) AS n FROM invalid_counts WHERE run_id = %(r)s
                      GROUP BY reason ORDER BY n DESC""", {"r": run_id})
