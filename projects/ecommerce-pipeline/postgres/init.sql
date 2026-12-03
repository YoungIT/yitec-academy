-- Tầng phục vụ (serving layer) cho dashboard.
-- Spark Structured Streaming ghi vào đây sau mỗi micro-batch; dashboard chỉ đọc.
-- Mọi khóa chính chứa (run_id, event_id) => ghi lại / phát lại không nhân đôi số liệu (N2).

CREATE TABLE IF NOT EXISTS runs (
    run_id            text PRIMARY KEY,
    seed              integer,
    sim_start         timestamptz,
    scenario          jsonb,
    stream_started_at timestamptz
);

CREATE TABLE IF NOT EXISTS products (
    run_id       text,
    product_id   text,
    product_name text,
    category     text,
    brand        text,
    list_price   numeric(18,2),
    PRIMARY KEY (run_id, product_id)
);

-- Một dòng = một dòng hàng trong đơn (sự kiện order)
CREATE TABLE IF NOT EXISTS order_lines (
    run_id          text,
    event_id        text,
    order_id        text NOT NULL,
    session_id      text,
    product_id      text,
    product_name    text,
    category        text,
    quantity        integer,
    unit_price      numeric(18,2),
    discount_amount numeric(18,2),
    gross_revenue   numeric(18,2),
    net_revenue     numeric(18,2),
    order_status    text,
    event_time      timestamptz,
    window_start    timestamptz,
    sent_at         timestamptz,
    batch_id        bigint,
    PRIMARY KEY (run_id, event_id)
);
CREATE INDEX IF NOT EXISTS order_lines_time ON order_lines (run_id, event_time);
CREATE INDEX IF NOT EXISTS order_lines_order ON order_lines (run_id, order_id);
CREATE INDEX IF NOT EXISTS order_lines_session ON order_lines (run_id, session_id);

CREATE TABLE IF NOT EXISTS payments (
    run_id         text,
    event_id       text,
    order_id       text,
    session_id     text,
    payment_method text,
    status         text,
    event_time     timestamptz,
    sent_at        timestamptz,
    batch_id       bigint,
    PRIMARY KEY (run_id, event_id)
);
CREATE INDEX IF NOT EXISTS payments_order ON payments (run_id, order_id);

-- view / add_to_cart / checkout: phục vụ phễu
CREATE TABLE IF NOT EXISTS session_events (
    run_id     text,
    event_id   text,
    session_id text,
    event_type text,
    product_id text,
    category   text,
    event_time timestamptz,
    sent_at    timestamptz,
    batch_id   bigint,
    PRIMARY KEY (run_id, event_id)
);
CREATE INDEX IF NOT EXISTS session_events_session ON session_events (run_id, session_id);
CREATE INDEX IF NOT EXISTS session_events_type_time ON session_events (run_id, event_type, event_time);

-- Tổng hợp theo cửa sổ 1 phút x sản phẩm (chỉ đơn hợp lệ). Cửa sổ do Spark gán (window_start);
-- cộng dồn chỉ từ những dòng hàng THỰC SỰ được chèn mới vào order_lines => idempotent.
CREATE TABLE IF NOT EXISTS sales_minute (
    run_id       text,
    window_start timestamptz,
    product_id   text,
    category     text,
    units        bigint,
    gross        numeric(18,2),
    discount     numeric(18,2),
    net          numeric(18,2),
    line_count   bigint,
    updated_at   timestamptz,
    PRIMARY KEY (run_id, window_start, product_id)
);

-- Mỗi micro-batch đã ghi xong (cũng là dấu "đã xử lý" để bỏ qua khi Spark chạy lại batch)
CREATE TABLE IF NOT EXISTS pipeline_batches (
    run_id         text,
    query_name     text,
    batch_id       bigint,
    n_rows         bigint,
    n_order_lines  bigint,
    n_payments     bigint,
    n_session_evts bigint,
    n_conflicts    bigint,
    min_event_time timestamptz,
    max_event_time timestamptz,
    started_at     timestamptz,
    committed_at   timestamptz,
    PRIMARY KEY (run_id, query_name, batch_id)
);

-- Số đo từ StreamingQueryListener (thông lượng, watermark, lag, bản ghi bị loại)
CREATE TABLE IF NOT EXISTS stream_progress (
    run_id               text,
    query_name           text,
    batch_id             bigint,
    progress_ts          timestamptz,
    num_input_rows       bigint,
    input_rps            double precision,
    processed_rps        double precision,
    trigger_ms           bigint,
    watermark            timestamptz,
    dropped_by_watermark bigint,
    dropped_duplicates   bigint,
    state_rows           bigint,
    max_offsets_behind   bigint,
    PRIMARY KEY (run_id, query_name, batch_id)
);

CREATE TABLE IF NOT EXISTS invalid_counts (
    run_id       text,
    batch_id     bigint,
    reason       text,
    n            bigint,
    processed_at timestamptz,
    PRIMARY KEY (run_id, batch_id, reason)
);

-- Kết quả FP-Growth (F6), lưu sẵn để dashboard lọc mà không phải khai phá lại
CREATE TABLE IF NOT EXISTS association_rules (
    run_id           text,
    rule_rank        integer,
    antecedent       text[],
    consequent       text[],
    antecedent_names text,
    consequent_names text,
    support          double precision,
    confidence       double precision,
    lift             double precision,
    n_baskets        bigint,
    min_support      double precision,
    min_confidence   double precision,
    computed_at      timestamptz,
    PRIMARY KEY (run_id, rule_rank)
);
