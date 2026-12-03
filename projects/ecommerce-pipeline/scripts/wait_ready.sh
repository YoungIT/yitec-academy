#!/usr/bin/env bash
# Chờ Kafka, HDFS (thoát safe mode), PostgreSQL, Spark (>= 2 worker) và dashboard sẵn sàng.
set -u
DC="docker compose"
check() {
  local name=$1; shift
  for _ in $(seq 1 90); do
    if "$@" >/dev/null 2>&1; then echo "✓ $name"; return 0; fi
    sleep 2
  done
  echo "✗ $name chưa sẵn sàng sau 3 phút"; return 1
}
check "Kafka"        $DC exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list
check "HDFS"         bash -c "$DC exec -T namenode hdfs dfsadmin -safemode get | grep -q OFF"
check "PostgreSQL"   $DC exec -T postgres pg_isready -U ecom -d ecommerce
check "Spark (2 worker)" bash -c "$DC exec -T spark-master curl -sf localhost:8080/json/ | python3 -c 'import json,sys; sys.exit(0 if len([w for w in json.load(sys.stdin)[\"workers\"] if w[\"state\"]==\"ALIVE\"])>=2 else 1)'"
check "Dashboard"    curl -sf http://localhost:26501/_stcore/health
