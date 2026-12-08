# Khai phá dữ liệu bán hàng TMĐT và trực quan hóa chỉ số kinh doanh

Hiện thực tài liệu yêu cầu [`docs/Yeu_cau_bai_toan_phan_tich_ban_hang_ecommerce.md`](docs/Yeu_cau_bai_toan_phan_tich_ban_hang_ecommerce.md).
Hệ thống thu thập sự kiện mua sắm, xử lý bằng Spark và hiển thị dashboard có bộ lọc, cập nhật gần thời gian thực.

> Pipeline giám sát lỗi HTTP 5xx cũ (Fluent Bit, Grafana, Prometheus) được chuyển nguyên vẹn sang [`legacy/http-5xx/`](legacy/http-5xx/).

## Kiến trúc

```text
Bộ sinh dữ liệu (generator/)  ── sản phẩm, phiên, đơn hàng, thanh toán + nhiễu (trùng, muộn, sai định dạng)
        │  topic Kafka riêng cho mỗi lần chạy: ecommerce-events.<run_id>
        ▼
      Kafka
        │
        ▼
Spark Structured Streaming (spark-apps/streaming/sales_streaming.py), micro-batch 5 giây
  ├── query "clean"  : parse → chuẩn hóa → nối danh mục → kiểm tra → watermark 10 phút
  │                    → dropDuplicatesWithinWatermark(event_id)
  │                    → foreachBatch: (1) Parquet trên HDFS   (2) 1 transaction PostgreSQL
  └── query "invalid": bản ghi lỗi → vùng cách ly HDFS + đếm theo lý do
        │                                    │
        ▼                                    ▼
 Parquet trên HDFS (nguồn sự thật)   PostgreSQL (tầng phục vụ) ──► Dashboard Streamlit/Plotly
        │                                    ▲
        ▼                                    │
 Spark batch: Spark SQL (F7), báo cáo (F4/F8), FP-Growth (F6) ──┘, đối chiếu streaming ↔ batch
```

| Thành phần | Phiên bản | Vai trò |
|---|---|---|
| Kafka (Confluent 7.5) | 1 broker | Hàng đợi sự kiện; mỗi lần chạy có topic 3 partition riêng |
| Spark | **3.5.6**, Java 17, Python 3.11 | Streaming + batch + MLlib; 1 master, 2 worker (mỗi worker 3 lõi, 3 GB) |
| HDFS (Hadoop 3.2.1) | 1 NameNode + 1 DataNode | Lưu Parquet sạch, vùng cách ly, checkpoint, báo cáo |
| PostgreSQL 16 | | Tầng phục vụ dashboard (xem mục "Đồng bộ và độ trễ") |
| Streamlit 1.40 + Plotly | | Dashboard V1–V8 |

## Chạy nhanh

Yêu cầu: Docker và Docker Compose v2, khoảng 8 GB RAM trống.

```bash
make build                      # build image Spark 3.5.6, bộ sinh dữ liệu, dashboard (lần đầu mất vài phút)
make up                         # khởi động và chờ mọi dịch vụ sẵn sàng
make demo RUN_ID=demo1          # prepare + streaming + gửi ~64 nghìn sự kiện ở 200 bản ghi/giây (~5 phút)
# mở http://localhost:26501 để xem dashboard cập nhật trong lúc dữ liệu chảy vào

make rules RUN_ID=demo1         # khai phá luật kết hợp (tab "Mua cùng nhau")
make reconcile RUN_ID=demo1     # đối chiếu dashboard/streaming với Spark batch → KHỚP / CÓ SAI LỆCH
make report RUN_ID=demo1        # báo cáo CSV + JSON tại data/outputs/demo1/reports/
make sql RUN_ID=demo1           # truy vấn Spark SQL (F7) tại data/outputs/demo1/sql/
make test                       # kiểm thử E1, E3, kiểm tra dữ liệu, bộ sinh dữ liệu
```

`make help` liệt kê mọi lệnh. Các tham số thường dùng: `RUN_ID`, `SEED` (mặc định 42), `RATE` (bản ghi/giây),
`DURATION` (giây, 0 = hết kịch bản), `SIM_START` (ISO UTC).

| Giao diện | Địa chỉ |
|---|---|
| Dashboard | http://localhost:26501 |
| Control Center (`make control`) | http://localhost:26500 |
| Spark Master / ứng dụng | http://localhost:26080 · http://localhost:26040 · :26041 |
| HDFS NameNode | http://localhost:26870 |
| Kafka UI | http://localhost:26088 |
| PostgreSQL | `localhost:26432`, user/mật khẩu `ecom`/`ecom`, db `ecommerce` |

Dừng: `make down` (giữ dữ liệu). Xóa sạch mọi dữ liệu: `make clean`.

## Một "lần chạy" (run)

Mỗi lần chạy có `run_id` riêng. Mỗi lần chạy được tách biệt hoàn toàn: topic Kafka, checkpoint
(`hdfs:///checkpoints/ecommerce/<run_id>/`), phân vùng Parquet (`run_id=...`) và khóa trong PostgreSQL đều riêng.
Dashboard có ô chọn lần chạy.

1. `make prepare RUN_ID=x`: tạo danh mục 60 sản phẩm, topic Kafka và `data/runs/x/manifest.json` (seed, kịch bản, sim_start).
2. `make stream RUN_ID=x`: chạy Spark Streaming ở nền (log: `data/logs/stream-x.log`).
3. `make send RUN_ID=x RATE=200`: gửi sự kiện. Kết thúc, manifest ghi thêm số bản ghi gửi thành công, tốc độ thực,
   số bản ghi trùng/muộn/lỗi đã chèn, và **đáp án đúng** (doanh thu, số đơn, top 10) để đối chiếu.

**Thời gian mô phỏng.** `event_time` chạy độc lập với giờ thật. Sự kiện được phát theo thứ tự thời gian với tốc độ `RATE`.
Vì vậy 5 phút thật bao trùm khoảng 4 giờ mô phỏng: 90 phút bình thường → **60 phút khuyến mãi** (lưu lượng ×2,5,
giảm giá 20%) → 90 phút bình thường. Kịch bản nằm ở `generator/scenarios/default.json`.

## Control Center: tự điều khiển pipeline (http://localhost:26500)

`make control` build và chạy dịch vụ `control-center` (FastAPI + React, chỉ mở ở `127.0.0.1:26500`). Trang chính là
**bản đồ pipeline**: Bộ sinh / Nguồn DB → Kafka → Spark → HDFS + PostgreSQL. Mỗi nút đọc số liệu **thật** của dịch vụ
(nút nào không truy cập được thì hiện “không truy cập được”, phần còn lại vẫn chạy). Hạt chạy trên các cạnh có mật độ theo
tốc độ đo được trong ~30 giây gần nhất. Giao diện tự làm mới mỗi 5 giây.

Control Center chỉ **điều khiển** các lần chạy do nó tạo (tiền tố `cc-`); lần chạy khác chỉ được xem.

| Điều khiển | Làm gì |
|---|---|
| Tạo mới `cc-…` | Giống `make prepare`: danh mục sản phẩm, topic 3 partition, manifest |
| **▶ Chạy thử nhanh** (thanh trên cùng) | Bật streaming nếu chưa chạy (không khởi động hai lần), rồi gửi 500 sự kiện ở 50/giây. Nút Bộ sinh hiện “Đang gửi N/s” hoặc “Đang dừng”; “Trong Kafka” là tổng end offset thật của topic (mọi nguồn) |
| **Bộ sinh JSON** | Dùng lại `generator/` (cùng kịch bản, cùng nhiễu). Tổng số sự kiện (mặc định 500), tốc độ (mặc định 50/giây), Gửi/Dừng, gửi nhanh +1/+100. Mỗi lần gửi lấy **tiếp** các sự kiện kế tiếp (vị trí lưu ở `data/runs/<run>/control_center.json`). Dòng **Sự kiện đặc biệt**: chọn một đơn hợp lệ, bản trùng, sự kiện muộn hơn watermark, JSON hỏng hoặc sản phẩm lạ rồi bấm Gửi; bên cạnh là bộ đếm tương ứng để xem nó thay đổi |
| **JSON tùy chỉnh** | Dán hoặc tải tệp JSON lines; “Kiểm tra” dự đoán lý do lỗi theo đúng luật của `transform.py`; gửi nguyên văn vào topic |
| **Nguồn DB** | Bảng nguồn `shop_src.orders` + `order_items` (tạo tự động trong cùng PostgreSQL). “Thêm N đơn” và “Cập nhật ngẫu nhiên” (mỗi đơn đang chờ được thanh toán thành công, thanh toán lỗi hoặc hủy). **Connector polling CDC** (không phải Debezium) quét `(updated_at, order_id)` mỗi giây, đổi dòng thành sự kiện `order`/`payment` và gửi vào Kafka; hiện vị trí và độ trễ. Sự kiện CDC dùng giờ thật nên hãy dùng một lần chạy riêng |
| **Xử lý: Streaming** | Công tắc Streaming / Batch, mỗi chế độ một nút chính. Chạy/dừng `sales_streaming.py` của lần chạy (như `make stream` / `make stop-stream`) |
| **Xử lý: Batch** | Chạy `spark-apps/batch/kafka_batch_ingest.py` (như `make kafka-batch`): mặc định đọc toàn bộ topic, khoảng offset theo partition nằm trong “Tuỳ chọn”; cùng transform và cùng đường ghi HDFS/PostgreSQL với streaming. Chạy lại không nhân đôi doanh thu (`ON CONFLICT`, `sales_minute` chỉ cộng dòng mới). Batch không dùng watermark nên sự kiện muộn vẫn được tính |

Mặc định chỉ hiện thanh trên cùng, nguồn dữ liệu, xử lý, bản đồ và Kafka; các khối chi tiết còn lại thu gọn, bấm để mở.
Các khối quan sát: Kafka (mỗi partition: thanh tỉ lệ cả log gồm phần đã xoá do retention, đã xử lý, chờ, vị trí
“ghi tiếp tại” và chỗ trống phía sau; khoảng offset ghi dạng bao gồm hai đầu kèm số bản ghi; 15 offset cuối + 5 ô trống phóng to;
vị trí của Spark đọc từ checkpoint `offsets/` trên HDFS qua WebHDFS; `retention.ms` của topic; con số nào đổi giữa hai lần
làm mới thì hiện ▲/▼ kèm mức chênh; nút xem 5 bản ghi cuối mỗi partition), Spark (worker/lõi, ứng dụng, job/stage qua REST 4040+), dòng thời gian
micro-batch từ `pipeline_batches`, HDFS (tệp/dung lượng của Parquet sạch, vùng cách ly, phân vùng), PostgreSQL (số dòng
từng bảng, chỉ số dùng chính `dashboard/queries.py`), `invalid_counts` theo lý do và nhật ký thao tác.

**Bảo mật:** dịch vụ mount `/var/run/docker.sock` để chạy job Spark trong container `spark-master`, nhưng chỉ chạy các
lệnh cố định trong `control-center/backend/commands.py` (run_id được kiểm tra, offset phải là số nguyên). Quyền docker.sock
tương đương root trên máy; chỉ dùng trên máy demo, đừng mở cổng ra ngoài.

Biến môi trường khi stack chạy từ thư mục khác: `CC_DATA_DIR` (thư mục `data` mà spark-master đang mount, để dùng chung
manifest/log) và `CC_SPARK_APPS_DIR` (đường dẫn `spark-apps` bên trong container spark-master).

## Quy ước tính chỉ số (mục 4.3)

Mọi định nghĩa nằm ở **một chỗ** cho phía Spark (`spark-apps/common/schema.py`, `metrics.py`) và được lặp lại y hệt
trong SQL của dashboard (`dashboard/queries.py`). `make reconcile` kiểm chứng hai bên cho kết quả giống nhau.

| Khái niệm | Định nghĩa |
|---|---|
| Đơn hợp lệ | Sự kiện `order` có `status = 'placed'`. Đơn `cancelled` bị loại khỏi doanh thu; chọn "Đã hủy" ở bộ lọc để xem riêng |
| Thanh toán thành công | Sự kiện `payment` có `status = 'success'` |
| Doanh thu gộp | Σ `quantity × unit_price` của dòng hàng thuộc đơn hợp lệ |
| Doanh thu sau giảm giá | Doanh thu gộp − Σ `discount_amount` (**mặc định** trên dashboard) |
| Doanh thu đã thanh toán | Doanh thu sau giảm giá của đơn hợp lệ có thanh toán thành công |
| Số đơn | Số `order_id` khác nhau thuộc đơn hợp lệ |
| AOV | Doanh thu (theo thước đo đang chọn) / số đơn |
| Trùng lặp | Cùng `(run_id, event_id)` chỉ tính một lần |
| Đến muộn | Watermark = `event_time` lớn nhất đã thấy − 10 phút. Sự kiện cũ hơn watermark bị **loại** và được đếm (tab Kỹ thuật). Cửa sổ thời gian trước watermark coi như **đã chốt** |
| Xếp hạng khi bằng nhau | Theo số lượng: số lượng ↓ → doanh thu ↓ → mã sản phẩm ↑. Theo doanh thu: doanh thu ↓ → số lượng ↓ → mã ↑ |
| Phễu | Đếm **phiên**, nghiêm ngặt: Xem → Thêm giỏ → Bắt đầu thanh toán → Thanh toán thành công (đơn hợp lệ + `success`) |
| Luật kết hợp | Giỏ = đơn hợp lệ, bỏ trùng sản phẩm trong đơn, chỉ lấy đơn ≥ 2 sản phẩm. Support tính trên tập giỏ này |

Dashboard luôn ghi rõ thước đo đang dùng ở tiêu đề, nhãn trục và tooltip.

## Kiểm tra và chuẩn hóa dữ liệu (F3)

Spark đọc mọi trường dưới dạng chuỗi rồi tự ép kiểu, nhờ vậy dữ liệu "bẩn" được sửa chứ không bị mất:
`" p001 "` → `P001`, `ORDER` → `order`, `"2"` → `2`, `2026-12-01 00:01:00` → timestamp UTC.
Bản ghi không sửa được nhận lý do đầu tiên vi phạm, bị đưa vào `hdfs:///data/ecommerce/quarantine/` và được đếm trong
bảng `invalid_counts`. Các lý do: `malformed_json`, `missing_required_field`, `invalid_event_type`, `invalid_timestamp`,
`wrong_run`, `missing_product_id`, `unknown_product`, `missing_order_id`, `invalid_quantity`, `invalid_price`,
`invalid_discount`, `invalid_order_status`, `invalid_payment_status`, `missing_payment_method`.

## Đồng bộ dashboard và độ trễ (mục 7)

Dashboard **không** đọc HDFS trực tiếp mà đọc PostgreSQL:

- Sau mỗi micro-batch (trigger 5 giây), `foreachBatch` ghi Parquet lên HDFS, rồi trong **một transaction** PostgreSQL:
  chèn `order_lines` / `payments` / `session_events` (`ON CONFLICT DO NOTHING`), cộng dồn `sales_minute`
  (cửa sổ 1 phút × sản phẩm, do Spark gán `window_start`) **chỉ từ những dòng thật sự được chèn mới**, và ghi
  `pipeline_batches`. Nhờ vậy dù Spark chạy lại batch hay sự kiện bị phát lại, doanh thu không bị nhân đôi.
- Dashboard tự làm mới mỗi 10 giây (`REFRESH_SECONDS`) và hiện "Dữ liệu cập nhật lúc …".
- **Độ trễ đầu-cuối** = thời điểm commit vào PostgreSQL − `sent_at`. Dashboard (tab Kỹ thuật) và `bench/stream_report.py`
  báo cáo p50/p95. Lần chạy thử ở 500 bản ghi/giây trên máy phát triển: **p50 7,6 s, p95 11,6 s**. Tổng độ trễ đến
  khi số liệu hiện trên màn hình = độ trễ trên + tối đa 1 chu kỳ làm mới.

Mục tiêu N1 (làm mới 5–10 giây) là **mục tiêu thiết kế**. Kết quả đạt hay chưa đạt phải báo cáo theo số đo thực của
`make bench-stream` trên máy dùng để demo.

## Kiểm thử và nghiệm thu

| Mục | Cách kiểm | Lệnh |
|---|---|---|
| **E1** chỉ số đúng | Tập O1/O2/O3 tính tay: A 3 sp/300.000, C 1/200.000, B 1/50.000, tổng 550.000, 2 đơn, AOV 275.000 | `make test` (`tests/test_metrics_e1.py`) |
| **E2** dashboard | Top 10, tổng, cửa sổ 1 phút: SQL dashboard = Spark batch; bộ lọc/tooltip/trạng thái rỗng | `make reconcile`; chạy thử dashboard với 7 tổ hợp bộ lọc |
| **E3** luật kết hợp | Tập giỏ biết trước: support/confidence/lift của A⇒B, C⇒A; ngưỡng lọc đúng số luật; loại đơn 1 sản phẩm và đơn hủy | `make test` (`tests/test_rules_e3.py`) |
| **E4** tải streaming | 200/500/1000 bản ghi/giây, cùng seed, partition, tài nguyên; đo thông lượng, lag, thời gian micro-batch, p50/p95, CPU/RAM | `make bench-stream` → `data/outputs/bench/stream-*.json` |
| **E5** batch | 0,5M/1M/2M sự kiện × 1/2/4 lõi; 1 lần làm nóng + 3 lần đo; trung vị, min/max, bản ghi/giây, speedup, efficiency, shuffle, spill | `make bench-batch` → `batch_summary.csv` |
| **N2** phục hồi | `make restart-stream` (cùng checkpoint) rồi `make replay` (phát lại y hệt) → doanh thu/số đơn không đổi, `make reconcile` vẫn KHỚP | đã kiểm chứng: phát lại 63.706 bản ghi, tổng giữ nguyên |
| **N3** tái lập | Cùng seed + kịch bản + `SIM_START` → cùng chuỗi sự kiện (kể cả `event_id`) | `make test` (`tests/test_generator.py`) |
| **N4** tệp nhỏ | Streaming sinh nhiều tệp Parquet nhỏ; gộp và báo số tệp trước/sau | `make compact` (vd 100 tệp → 1 tệp) |

> **Lưu ý về E1 trong tài liệu yêu cầu:** tài liệu ghi "C đứng đầu theo doanh thu". Nhưng theo chính số liệu đó,
> A có doanh thu 300.000 > C 200.000 (đơn O3 bị hủy nên không tính). C chỉ đứng đầu nếu tính cả đơn hủy (2.200.000).
> Kiểm thử khẳng định **A dẫn đầu cả hai bảng xếp hạng** và có một test riêng minh họa trường hợp tính sai cả đơn hủy.
> Nên thống nhất lại câu này với giảng viên/nhóm.

## Kịch bản demo 3–5 phút (mục 10)

1. `make demo RUN_ID=demo1`, mở dashboard: thẻ chỉ số tổng quan (V1).
2. **Mặt hàng được mua nhiều** (V2): "Áo thun cotton basic" bán nhiều nhất; "Laptop Aero 15" doanh thu cao nhất.
3. Bấm một cột ở **Đóng góp theo nhóm hàng** (V4): mọi biểu đồ lọc theo nhóm đó. Nút ↺ để bỏ lọc.
4. Xem **Xu hướng** (V3) theo phút trong lúc dữ liệu chạy: khoảng khuyến mãi (01:30–02:30 mô phỏng) doanh thu và số đơn tăng vọt.
5. Tab **Phễu & thanh toán** (V5, V6): ô cảnh báo chỉ ra bước có tỷ lệ rời bỏ lớn nhất.
6. `make rules`, tab **Mua cùng nhau** (V7): ví dụ "các đơn chứa Vợt cầu lông Pro có 65% chứa Ống cầu lông", lift ≈ 14.
7. Tab **Chi tiết** (V8) hoặc `make reconcile` / `make sql`: đối chiếu một con số trên dashboard với Spark SQL.

## Truy vết yêu cầu

| Yêu cầu | Hiện thực |
|---|---|
| F1 sinh dữ liệu | `generator/ecom_generator.py`, `catalog.py`, `scenarios/default.json` |
| F2 Kafka | `send` (tốc độ cấu hình, đếm giao nhận thành công, tốc độ thực), `make replay` |
| F3 kiểm tra/chuẩn hóa/lưu | `spark-apps/common/transform.py`, Parquet phân vùng `run_id/event_date` |
| F4 tổng hợp | `common/metrics.py`, `batch/sales_report.py`, `sales_minute` |
| F5 dashboard | `dashboard/app.py`, `dashboard/queries.py` |
| F6 FP-Growth | `batch/association_rules.py` → bảng `association_rules` + CSV/JSON |
| F7 Spark SQL | `sql/f7_queries.sql`, `batch/run_sql.py`, `batch/reconcile.py` |
| F8 xuất kết quả | `data/outputs/<run_id>/{reports,sql,association_rules}/*.csv|json`, `reconcile.json`, `data/outputs/bench/`; nút tải CSV trên dashboard |
| V1–V8 | Tab Tổng quan (V1–V4), Phễu & thanh toán (V5–V6), Mua cùng nhau (V7), thanh bên + Chi tiết (V8) |
| N1–N4 | Tab Kỹ thuật, `scripts/stream_bench.sh`, `scripts/batch_bench.sh`, `batch/compact.py` |
| N5 dễ hiểu | Định dạng số kiểu Việt Nam, chú thích cách tính dưới mỗi biểu đồ, trạng thái phân biệt bằng nhãn + hoa văn (không chỉ màu), bảng màu đã kiểm tra mù màu, không dùng biểu đồ 2 trục |

## Cấu trúc thư mục

```text
docker-compose.yml   Makefile   .env.example
docker/spark/        image Spark 3.5.6 (Java 17, Python 3.11, Kafka connector cài sẵn)
config/              cấu hình Hadoop, spark-defaults.conf
generator/           bộ sinh dữ liệu + kịch bản
spark-apps/
  common/            config, schema + định nghĩa nghiệp vụ, transform (F3), metrics (F4), pg (ghi PostgreSQL)
  streaming/         sales_streaming.py
  batch/             sales_report, association_rules, reconcile, run_sql, compact
  bench/             batch_bench, stream_report, summarize
  sql/               f7_queries.sql
postgres/init.sql    schema tầng phục vụ
dashboard/           app.py (Streamlit), queries.py (SQL dùng chung với reconcile)
control-center/      backend/ (FastAPI) + frontend/ (React, Vite): điều khiển và quan sát pipeline
tests/               pytest: E1, E3, kiểm tra dữ liệu, phễu, bộ sinh
scripts/             wait_ready, stream_bench, batch_bench
data/                (bind mount) runs/, outputs/, logs/, bench/
legacy/http-5xx/     pipeline cũ
```

## Giới hạn đã biết

- Môi trường demo một máy: 1 broker Kafka, 1 DataNode (không có bản sao HDFS thật), Spark standalone.
- Đơn hủy được quyết định ngay lúc đặt (sự kiện `order` mang `status = cancelled`). Hệ thống không mô phỏng việc hủy hoặc hoàn tiền về sau.
- Sự kiện đến muộn quá watermark bị loại hẳn, nên một đơn có thể mất vài dòng hàng. Phần lệch này hiện ở tab Kỹ thuật
  ("Đến muộn bị loại") và trong phần so sánh với đáp án đúng của bộ sinh.
- Đơn thanh toán thất bại vẫn là "đơn hợp lệ" theo định nghĩa ở trên. Muốn chỉ tính đơn đã trả tiền thì chọn thước đo "Doanh thu đã thanh toán".
- Luật kết hợp được khai phá trên toàn kỳ của lần chạy. Bộ lọc thời gian không làm khai phá lại; bộ lọc nhóm hàng/sản phẩm
  chỉ lọc các luật chứa sản phẩm đó.
- Mỗi job streaming giữ 2 lõi Spark cho tới khi dừng (`make stop-stream RUN_ID=...`). Đừng để quá nhiều lần chạy cùng lúc.
