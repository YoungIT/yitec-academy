"""Ghi vào PostgreSQL (tầng phục vụ dashboard). Chỉ chạy trên driver."""
import io
import json
import os

import pandas as pd
import psycopg2
import psycopg2.extras

from common.config import PG_DSN

INIT_SQL = os.getenv("PG_INIT_SQL", "/opt/postgres/init.sql")

TMP_COLUMNS = [
    ("run_id", "text"), ("event_id", "text"), ("event_type", "text"),
    ("event_time", "timestamptz"), ("sent_at", "timestamptz"), ("session_id", "text"),
    ("product_id", "text"), ("product_name", "text"), ("category", "text"), ("order_id", "text"),
    ("quantity", "integer"), ("unit_price", "numeric(18,2)"), ("discount_amount", "numeric(18,2)"),
    ("gross_revenue", "numeric(18,2)"), ("net_revenue", "numeric(18,2)"),
    ("payment_method", "text"), ("status", "text"), ("window_start", "timestamptz"),
]
PG_COLUMNS = [c for c, _ in TMP_COLUMNS]


def connect():
    conn = psycopg2.connect(PG_DSN)
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
    conn.commit()
    return conn


def ensure_schema():
    with open(INIT_SQL, encoding="utf-8") as f, connect() as conn, conn.cursor() as cur:
        cur.execute(f.read())
    conn.close()


def _copy(cur, table, pdf, columns):
    pdf = pdf[columns].copy()
    for c in pdf.columns:
        if pd.api.types.is_float_dtype(pdf[c]) and c in ("quantity",):
            pdf[c] = pdf[c].astype("Int64")
    buf = io.StringIO()
    pdf.to_csv(buf, index=False, header=False, na_rep="")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv, NULL '')", buf)


def register_run(run_id, manifest):
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO runs (run_id, seed, sim_start, scenario, stream_started_at)
               VALUES (%s, %s, %s, %s, now())
               ON CONFLICT (run_id) DO UPDATE SET seed = EXCLUDED.seed, sim_start = EXCLUDED.sim_start,
                   scenario = EXCLUDED.scenario, stream_started_at = now()""",
            (run_id, manifest.get("seed"), manifest.get("sim_start"),
             json.dumps(manifest.get("scenario"), ensure_ascii=False)))
    conn.close()


def upsert_products(run_id, pdf):
    rows = [(run_id, r.product_id, r.product_name, r.category, r.brand, r.list_price)
            for r in pdf.itertuples()]
    with connect() as conn, conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """INSERT INTO products (run_id, product_id, product_name, category, brand, list_price)
               VALUES %s ON CONFLICT (run_id, product_id) DO UPDATE SET product_name = EXCLUDED.product_name,
               category = EXCLUDED.category, brand = EXCLUDED.brand, list_price = EXCLUDED.list_price""",
            rows)
    conn.close()


def batch_done(run_id, query_name, batch_id):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pipeline_batches WHERE run_id=%s AND query_name=%s AND batch_id=%s",
                    (run_id, query_name, batch_id))
        done = cur.fetchone() is not None
    conn.close()
    return done


MERGE_ORDER_LINES = """
WITH ins AS (
    INSERT INTO order_lines (run_id, event_id, order_id, session_id, product_id, product_name, category,
                             quantity, unit_price, discount_amount, gross_revenue, net_revenue,
                             order_status, event_time, window_start, sent_at, batch_id)
    SELECT run_id, event_id, order_id, session_id, product_id, product_name, category,
           quantity, unit_price, discount_amount, gross_revenue, net_revenue,
           status, event_time, window_start, sent_at, %(batch_id)s
    FROM tmp_events WHERE event_type = 'order'
    ON CONFLICT (run_id, event_id) DO NOTHING
    RETURNING run_id, window_start, product_id, category, quantity, gross_revenue,
              discount_amount, net_revenue, order_status
), agg AS (
    SELECT run_id, window_start, product_id, max(category) AS category, sum(quantity) AS units,
           sum(gross_revenue) AS gross, sum(discount_amount) AS discount, sum(net_revenue) AS net,
           count(*) AS line_count
    FROM ins WHERE order_status = 'placed'
    GROUP BY run_id, window_start, product_id
), up AS (
    INSERT INTO sales_minute AS s (run_id, window_start, product_id, category, units, gross, discount,
                                   net, line_count, updated_at)
    SELECT run_id, window_start, product_id, category, units, gross, discount, net, line_count, now()
    FROM agg
    ON CONFLICT (run_id, window_start, product_id) DO UPDATE SET
        units = s.units + EXCLUDED.units, gross = s.gross + EXCLUDED.gross,
        discount = s.discount + EXCLUDED.discount, net = s.net + EXCLUDED.net,
        line_count = s.line_count + EXCLUDED.line_count, updated_at = now()
    RETURNING 1
)
SELECT (SELECT count(*) FROM ins), (SELECT count(*) FROM up)
"""

MERGE_PAYMENTS = """
INSERT INTO payments (run_id, event_id, order_id, session_id, payment_method, status, event_time, sent_at, batch_id)
SELECT run_id, event_id, order_id, session_id, payment_method, status, event_time, sent_at, %(batch_id)s
FROM tmp_events WHERE event_type = 'payment'
ON CONFLICT (run_id, event_id) DO NOTHING
"""

MERGE_SESSION_EVENTS = """
INSERT INTO session_events (run_id, event_id, session_id, event_type, product_id, category, event_time, sent_at, batch_id)
SELECT run_id, event_id, session_id, event_type, product_id, category, event_time, sent_at, %(batch_id)s
FROM tmp_events WHERE event_type IN ('view', 'add_to_cart', 'checkout')
ON CONFLICT (run_id, event_id) DO NOTHING
"""


def merge_clean_batch(run_id, query_name, batch_id, pdf, started_at):
    """Một transaction: nạp micro-batch -> chèn bảng sự kiện -> cộng dồn sales_minute -> đánh dấu batch.

    Nếu Spark chạy lại batch sau sự cố, `pipeline_batches` cho biết batch đã xong (bỏ qua);
    nếu sự kiện bị gửi lại, ON CONFLICT DO NOTHING bỏ qua và sales_minute không bị cộng thêm.
    """
    n_rows = 0 if pdf is None else len(pdf)
    stats = {"order_lines": 0, "minute_cells": 0, "payments": 0, "session_events": 0}
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            min_t = max_t = None
            if n_rows:
                cols = ", ".join(f"{c} {t}" for c, t in TMP_COLUMNS)
                cur.execute(f"CREATE TEMP TABLE tmp_events ({cols}) ON COMMIT DROP")
                _copy(cur, "tmp_events", pdf, PG_COLUMNS)
                p = {"batch_id": batch_id}
                cur.execute(MERGE_ORDER_LINES, p)
                stats["order_lines"], stats["minute_cells"] = cur.fetchone()
                cur.execute(MERGE_PAYMENTS, p)
                stats["payments"] = cur.rowcount
                cur.execute(MERGE_SESSION_EVENTS, p)
                stats["session_events"] = cur.rowcount
                cur.execute("SELECT min(event_time), max(event_time) FROM tmp_events")
                min_t, max_t = cur.fetchone()
            inserted = stats["order_lines"] + stats["payments"] + stats["session_events"]
            cur.execute(
                """INSERT INTO pipeline_batches (run_id, query_name, batch_id, n_rows, n_order_lines, n_payments,
                       n_session_evts, n_conflicts, min_event_time, max_event_time, started_at, committed_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, clock_timestamp())""",
                (run_id, query_name, batch_id, n_rows, stats["order_lines"], stats["payments"],
                 stats["session_events"], n_rows - inserted, min_t, max_t, started_at))
    finally:
        conn.close()
    stats["rows"] = n_rows
    stats["conflicts"] = n_rows - stats["order_lines"] - stats["payments"] - stats["session_events"]
    return stats


def save_invalid_counts(run_id, batch_id, counts):
    if not counts:
        return
    with connect() as conn, conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """INSERT INTO invalid_counts (run_id, batch_id, reason, n, processed_at) VALUES %s
               ON CONFLICT (run_id, batch_id, reason) DO UPDATE SET n = EXCLUDED.n, processed_at = now()""",
            [(run_id, batch_id, reason, n) for reason, n in counts],
            template="(%s, %s, %s, %s, now())")
    conn.close()


def save_progress(run_id, p):
    """p: StreamingQueryProgress (PySpark >= 3.4)."""
    ops = p.stateOperators or []
    dropped_wm = sum(op.numRowsDroppedByWatermark or 0 for op in ops)
    dropped_dup = sum(int((op.customMetrics or {}).get("numDroppedDuplicateRows", 0) or 0) for op in ops)
    state_rows = sum(op.numRowsTotal or 0 for op in ops)
    behind = None
    for s in p.sources or []:
        m = s.metrics or {}
        if m.get("maxOffsetsBehindLatest") is not None:
            behind = max(behind or 0, int(float(m["maxOffsetsBehindLatest"])))
    wm = (p.eventTime or {}).get("watermark")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO stream_progress (run_id, query_name, batch_id, progress_ts, num_input_rows, input_rps,
                   processed_rps, trigger_ms, watermark, dropped_by_watermark, dropped_duplicates, state_rows,
                   max_offsets_behind)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (run_id, query_name, batch_id) DO UPDATE SET progress_ts = EXCLUDED.progress_ts,
                   num_input_rows = EXCLUDED.num_input_rows, input_rps = EXCLUDED.input_rps,
                   processed_rps = EXCLUDED.processed_rps, trigger_ms = EXCLUDED.trigger_ms,
                   watermark = EXCLUDED.watermark, dropped_by_watermark = EXCLUDED.dropped_by_watermark,
                   dropped_duplicates = EXCLUDED.dropped_duplicates, state_rows = EXCLUDED.state_rows,
                   max_offsets_behind = EXCLUDED.max_offsets_behind""",
            (run_id, p.name, p.batchId, p.timestamp, p.numInputRows, p.inputRowsPerSecond,
             p.processedRowsPerSecond, (p.durationMs or {}).get("triggerExecution"),
             None if not wm or wm.startswith("1970-01-01") else wm,
             dropped_wm, dropped_dup, state_rows, behind))
    conn.close()


def read_sql(sql, params=None):
    conn = connect()
    try:
        return pd.read_sql_query(sql, conn, params=params)
    finally:
        conn.close()


def replace_rules(run_id, rows):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM association_rules WHERE run_id = %s", (run_id,))
        if rows:
            psycopg2.extras.execute_values(
                cur,
                """INSERT INTO association_rules (run_id, rule_rank, antecedent, consequent, antecedent_names,
                       consequent_names, support, confidence, lift, n_baskets, min_support, min_confidence,
                       computed_at) VALUES %s""",
                rows, template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, now())")
    conn.close()
