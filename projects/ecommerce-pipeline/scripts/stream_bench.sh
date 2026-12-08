#!/usr/bin/env bash
# Test tải streaming (N1, N4, E4): mỗi tốc độ là một lần chạy riêng (topic + checkpoint riêng),
# cùng seed, cùng kịch bản, cùng số partition và tài nguyên. Kết quả: data/outputs/bench/stream-*.json
set -euo pipefail
RATES=${RATES:-"200 500 1000"}
BENCH_DURATION=${BENCH_DURATION:-300}
SEED=${SEED:-42}
STAMP=$(date +%m%d%H%M)
mkdir -p data/logs
for RATE in $RATES; do
  RUN="bench-r${RATE}-${STAMP}"
  echo "=== $RUN: ${RATE} bản ghi/giây trong ${BENCH_DURATION}s ==="
  make --no-print-directory prepare RUN_ID=$RUN SEED=$SEED SIM_START=2026-12-01T00:00:00Z
  make --no-print-directory stream RUN_ID=$RUN STREAM_ARGS="--idle-stop-sec 30"
  # chờ truy vấn streaming khởi tạo xong (tránh đo cả thời gian khởi động JVM vào độ trễ)
  for _ in $(seq 1 30); do
    grep -q "Đang xử lý topic" "data/logs/stream-$RUN.log" 2>/dev/null && break
    sleep 2
  done
  sleep 10
  STATS=data/logs/stats-$RUN.csv
  echo "container,cpu,mem" > "$STATS"
  ( while true; do
      docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' \
        | grep '^ecommerce-pipeline-' >> "$STATS" || true
      sleep 5
    done ) &
  SAMPLER=$!
  make --no-print-directory send RUN_ID=$RUN RATE=$RATE DURATION=$BENCH_DURATION CYCLE=1
  # streaming tự dừng sau 30 giây không có dữ liệu mới
  for _ in $(seq 1 120); do
    docker compose exec -T spark-master pgrep -f "sales_streaming.py --run-id ${RUN}( |$)" >/dev/null || break
    sleep 5
  done
  kill $SAMPLER 2>/dev/null || true
  docker compose exec -T spark-master python /opt/spark-apps/bench/stream_report.py \
    --run-id "$RUN" --docker-stats "/opt/data/logs/stats-$RUN.csv"
done
