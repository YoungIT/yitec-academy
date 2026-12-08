# Pipeline phân tích bán hàng TMĐT — xem README.md
# Ví dụ:  make up && make demo RUN_ID=demo1 RATE=200

RUN_ID    ?= demo
SEED      ?= 42
RATE      ?= 200
DURATION  ?= 0
SIM_START ?=
CYCLE     ?=
STREAM_ARGS ?=
STREAM_CORES ?= 2
BATCH_CORES  ?= 4

DC     = docker compose
SUBMIT = $(DC) exec -T spark-master spark-submit --total-executor-cores $(BATCH_CORES)
GEN    = $(DC) run --rm -T generator

.PHONY: help build up wait down ps clean test prepare stream stop-stream restart-stream stream-logs send \
        replay demo report rules reconcile sql compact kafka-batch bench-stream bench-batch control urls

help:
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

build: ## Build các image (Spark 3.5.6, bộ sinh dữ liệu, dashboard)
	$(DC) build
	$(DC) --profile tools build generator

up: ## Khởi động toàn bộ dịch vụ và chờ sẵn sàng
	$(DC) up -d
	@./scripts/wait_ready.sh
	@$(MAKE) --no-print-directory urls

wait:
	@./scripts/wait_ready.sh

down: ## Dừng dịch vụ (giữ dữ liệu)
	$(DC) down

ps:
	$(DC) ps

clean: ## Dừng và XÓA toàn bộ dữ liệu (Kafka, HDFS, PostgreSQL, data/runs, data/outputs, data/bench)
	# Tệp trong ./data do container (root) tạo nên xóa qua container
	$(DC) run --rm -T --no-deps --entrypoint sh generator -c "rm -rf /data/runs/* /data/outputs/* /data/logs/* /data/bench"
	$(DC) down -v

test: ## Chạy kiểm thử E1, E3, kiểm tra dữ liệu, bộ sinh (pytest + Spark local)
	$(DC) exec -T -w /opt/tests spark-master python -m pytest -q -p no:cacheprovider

prepare: ## Tạo danh mục sản phẩm + manifest cho RUN_ID (SEED, SIM_START)
	$(GEN) prepare --run-id $(RUN_ID) --seed $(SEED) $(if $(SIM_START),--sim-start $(SIM_START))

stream: ## Chạy Spark Structured Streaming cho RUN_ID (nền; log ở data/logs/)
	$(DC) exec -d spark-master bash -c "spark-submit --total-executor-cores $(STREAM_CORES) \
		/opt/spark-apps/streaming/sales_streaming.py --run-id $(RUN_ID) $(STREAM_ARGS) \
		> /opt/data/logs/stream-$(RUN_ID).log 2>&1"
	@echo "Streaming $(RUN_ID) đã chạy nền. Log: data/logs/stream-$(RUN_ID).log"

stop-stream: ## Dừng streaming của RUN_ID (dừng êm, giữ checkpoint)
	-$(DC) exec -T spark-master pkill -TERM -f "^python3 /opt/spark-apps/streaming/sales_streaming.py --run-id $(RUN_ID)( |$$)"
	@./scripts/wait_stream_exit.sh $(RUN_ID)

restart-stream: stop-stream stream ## Khởi động lại streaming với cùng checkpoint (kiểm tra N2)

stream-logs:
	tail -f data/logs/stream-$(RUN_ID).log

send: ## Gửi sự kiện vào Kafka (RATE bản ghi/giây, DURATION giây; 0 = hết kịch bản)
	$(GEN) send --run-id $(RUN_ID) --rate $(RATE) --duration $(DURATION) $(if $(CYCLE),--cycle)

replay: send ## Phát lại đúng dữ liệu cũ của RUN_ID (phải không làm nhân đôi doanh thu)

demo: prepare stream send ## prepare + stream + send trong một lệnh

report: ## Báo cáo batch Spark SQL -> data/outputs/RUN_ID/reports
	$(SUBMIT) /opt/spark-apps/batch/sales_report.py --run-id $(RUN_ID) $(ARGS)

rules: ## Khai phá luật kết hợp FP-Growth (ARGS="--min-support 0.005 --min-confidence 0.05")
	$(SUBMIT) /opt/spark-apps/batch/association_rules.py --run-id $(RUN_ID) $(ARGS)

reconcile: ## Đối chiếu streaming (PostgreSQL/dashboard) với batch (HDFS)
	$(SUBMIT) /opt/spark-apps/batch/reconcile.py --run-id $(RUN_ID)

sql: ## Chạy truy vấn F7 trong spark-apps/sql/f7_queries.sql (ARGS="--from ... --to ... --product P011")
	$(SUBMIT) /opt/spark-apps/batch/run_sql.py --run-id $(RUN_ID) $(ARGS)

compact: ## Gộp tệp Parquet nhỏ của RUN_ID và báo số tệp trước/sau
	$(SUBMIT) /opt/spark-apps/batch/compact.py --run-id $(RUN_ID)

kafka-batch: ## Xử lý batch topic Kafka của RUN_ID (earliest -> latest), cùng đường ghi với streaming
	$(SUBMIT) /opt/spark-apps/batch/kafka_batch_ingest.py --run-id $(RUN_ID) $(ARGS)

bench-stream: ## Test tải streaming (RATES="200 500 1000" BENCH_DURATION=300)
	./scripts/stream_bench.sh

bench-batch: ## Benchmark batch (SIZES="500000 1000000 2000000" CORES_LIST="1 2 4")
	./scripts/batch_bench.sh

control: ## Build và chạy Control Center (cần `make up` trước) -> http://localhost:26500
	$(DC) up -d --no-deps --build control-center
	@echo "Control Center http://localhost:26500"

urls:
	@echo "Dashboard      http://localhost:26501"
	@echo "Control Center http://localhost:26500   (make control)"
	@echo "Spark Master   http://localhost:26080   (ứng dụng: http://localhost:26040, :26041)"
	@echo "HDFS NameNode  http://localhost:26870"
	@echo "Kafka UI       http://localhost:26088"
	@echo "PostgreSQL     localhost:26432 (ecom/ecom, db ecommerce)"
