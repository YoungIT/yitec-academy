-- Truy vấn lịch sử bằng Spark SQL (F7). Chạy: make sql RUN_ID=... [FROM=... TO=... PRODUCT=...]
-- View có sẵn:
--   events   : sự kiện sạch của lần chạy, ĐÃ loại trùng event_id, đã lọc theo [FROM, TO)
--   products : danh mục sản phẩm của lần chạy
-- Mỗi truy vấn bắt đầu bằng dòng "-- name: <tên>"; kết quả xuất ra data/outputs/<run>/sql/<tên>.csv

-- name: valid_order_lines_view
CREATE OR REPLACE TEMP VIEW valid_lines AS
SELECT * FROM events WHERE event_type = 'order' AND status = 'placed';

-- name: top_products_by_units
SELECT product_id, product_name, category,
       SUM(quantity) AS units, SUM(net_revenue) AS net_revenue, COUNT(DISTINCT order_id) AS orders
FROM valid_lines
GROUP BY product_id, product_name, category
ORDER BY units DESC, net_revenue DESC, product_id ASC
LIMIT 10;

-- name: top_products_by_revenue
SELECT product_id, product_name, category,
       SUM(net_revenue) AS net_revenue, SUM(quantity) AS units, COUNT(DISTINCT order_id) AS orders
FROM valid_lines
GROUP BY product_id, product_name, category
ORDER BY net_revenue DESC, units DESC, product_id ASC
LIMIT 10;

-- name: revenue_by_day_category
SELECT to_date(event_time) AS day, category,
       SUM(gross_revenue) AS gross_revenue, SUM(net_revenue) AS net_revenue,
       SUM(quantity) AS units, COUNT(DISTINCT order_id) AS orders
FROM valid_lines
GROUP BY to_date(event_time), category
ORDER BY day, net_revenue DESC;

-- name: revenue_by_hour
SELECT date_trunc('hour', event_time) AS hour,
       SUM(net_revenue) AS net_revenue, COUNT(DISTINCT order_id) AS orders
FROM valid_lines
GROUP BY date_trunc('hour', event_time)
ORDER BY hour;

-- name: orders_units_aov
SELECT COUNT(DISTINCT order_id) AS orders,
       SUM(quantity) AS units,
       SUM(gross_revenue) AS gross_revenue,
       SUM(discount_amount) AS discount,
       SUM(net_revenue) AS net_revenue,
       ROUND(SUM(net_revenue) / COUNT(DISTINCT order_id), 2) AS aov_net
FROM valid_lines;

-- name: orders_behind_top_product
-- Chi tiết các đơn tạo nên sản phẩm bán chạy nhất (hoặc ${product_id} nếu truyền PRODUCT=...)
WITH target AS (
  SELECT COALESCE(NULLIF('${product_id}', ''),
                  (SELECT product_id FROM valid_lines GROUP BY product_id
                   ORDER BY SUM(quantity) DESC, SUM(net_revenue) DESC, product_id LIMIT 1)) AS product_id
)
SELECT l.order_id, l.event_time, l.product_id, l.product_name, l.quantity, l.unit_price,
       l.discount_amount, l.net_revenue,
       p.status AS payment_status, p.payment_method
FROM valid_lines l
JOIN target t ON l.product_id = t.product_id
LEFT JOIN (SELECT order_id, status, payment_method FROM events WHERE event_type = 'payment') p
       ON p.order_id = l.order_id
ORDER BY l.event_time;

-- name: cancelled_orders
SELECT COUNT(DISTINCT order_id) AS cancelled_orders,
       SUM(quantity * unit_price) AS cancelled_gross_value
FROM events WHERE event_type = 'order' AND status = 'cancelled';
