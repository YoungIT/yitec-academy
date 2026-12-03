#!/usr/bin/env bash
# Benchmark batch (N4, E5): 3 kích thước dữ liệu x nhiều cấu hình lõi; mỗi cấu hình 1 lần làm nóng + 3 lần đo.
# Kết quả: data/outputs/bench/batch-*.json và bảng tổng hợp batch_summary.csv (speedup, efficiency).
set -euo pipefail
SIZES=${SIZES:-"500000 1000000 2000000"}
CORES_LIST=${CORES_LIST:-"1 2 4"}
PART_PER_CORE=${PART_PER_CORE:-4}
REPEAT=${REPEAT:-3}
RUN=bench-batch
make --no-print-directory prepare RUN_ID=$RUN SEED=42 SIM_START=2026-12-01T00:00:00Z
mkdir -p data/bench
for N in $SIZES; do
  FILE=data/bench/events_${N}.jsonl
  if [ ! -s "$FILE" ]; then
    echo "=== Sinh $N bản ghi -> $FILE ==="
    docker compose run --rm -T generator file --run-id $RUN --max-events "$N" --cycle --output /data/bench/events_${N}.jsonl
  fi
  for C in $CORES_LIST; do
    P=$((C * PART_PER_CORE))
    LABEL="n${N}-c${C}-p${P}"
    echo "=== $LABEL ==="
    docker compose exec -T spark-master spark-submit --total-executor-cores "$C" --executor-cores 1 \
      --executor-memory 1g /opt/spark-apps/bench/batch_bench.py \
      --input "file:///opt/data/bench/events_${N}.jsonl" --run-id $RUN --label "$LABEL" \
      --partitions "$P" --repeat "$REPEAT"
  done
done
docker compose exec -T spark-master python /opt/spark-apps/bench/summarize.py
