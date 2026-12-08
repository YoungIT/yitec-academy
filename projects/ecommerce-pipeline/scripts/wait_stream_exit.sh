#!/usr/bin/env bash
# Chờ tiến trình streaming của một RUN_ID kết thúc (tối đa 120 giây).
RUN_ID=$1
for _ in $(seq 1 60); do
  if ! docker compose exec -T spark-master pgrep -f "^python3 /opt/spark-apps/streaming/sales_streaming.py --run-id ${RUN_ID}( |$)" >/dev/null 2>&1; then
    echo "Streaming ${RUN_ID} đã dừng."; exit 0
  fi
  sleep 2
done
echo "Streaming ${RUN_ID} vẫn đang chạy sau 120 giây." >&2; exit 1
