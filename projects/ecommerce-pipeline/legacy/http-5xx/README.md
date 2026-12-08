# Data Pipeline Demo: HTTP Error Spike Detection

## Overview

End-to-end data pipeline for monitoring HTTP logs and detecting error spikes in real-time.

```
Python Generator → Fluent Bit → Kafka → Spark Streaming → HDFS → Spark Batch → Alerts
```

## Architecture

```
┌─────────────────┐    ┌─────────────┐    ┌───────────┐    ┌─────────────────┐
│ Data Generator  │───▶│ Fluent Bit  │───▶│  Kafka    │───▶│ Spark Streaming │
│ (Python)        │    │ (Collector) │    │ (Broker)  │    │ (Processing)    │
└─────────────────┘    └─────────────┘    └───────────┘    └────────┬────────┘
                                                                    │
                                                                    ▼
┌─────────────────┐    ┌─────────────┐    ┌───────────┐    ┌─────────────────┐
│    Grafana      │◀───│ Prometheus  │◀───│  Metrics  │◀───│      HDFS       │
│  (Dashboard)    │    │ (Monitoring)│    │           │    │  (Data Lake)    │
└─────────────────┘    └─────────────┘    └───────────┘    └────────┬────────┘
                                                                    │
                                                                    ▼
                                                           ┌─────────────────┐
                                                           │  Spark Batch    │
                                                           │ (Reports/Alerts)│
                                                           └─────────────────┘
```

## Components

| Service | Port | Description |
|---------|------|-------------|
| Kafka UI | http://localhost:28080 | Web UI for Kafka |
| HDFS NameNode | http://localhost:19870 | HDFS Web UI |
| Spark Master | http://localhost:18082 | Spark Web UI |
| Grafana | http://localhost:13000 | Dashboards (admin/admin123) |
| Prometheus | http://localhost:19090 | Metrics |
| Kafka | 19092/19093 | Message broker |
| HDFS | 19000 | HDFS RPC |

## Quick Start

### 1. Start All Services

```bash
cd demo-pipeline

# Create required directories
mkdir -p logs spark-apps spark-logs hdfs-data

# Start all containers
docker-compose up -d
```

### 2. Wait for Services to be Ready

```bash
# Check Kafka
docker exec -it kafka kafka-broker-api-versions --bootstrap-server localhost:19092

# Check HDFS
docker exec -it namenode hdfs dfs -ls /

# Check Spark
curl http://localhost:18082
```

### 3. Initialize HDFS Directories

```bash
# Submit initialization job to Spark
docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/init_hdfs.py
```

### 4. Create Kafka Topic

```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:19092 \
  --create --topic http-logs \
  --partitions 3 --replication-factor 1
```

### 5. Start Spark Streaming Jobs

```bash
# Start log streaming processor
docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 \
  /opt/spark-apps/streaming/log_streaming.py

# Start error detection (in another terminal)
docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 \
  /opt/spark-apps/streaming/error_detection.py
```

### 6. Run Batch Analytics

```bash
# Generate daily report
docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/daily_report.py --date 2024-01-15

# Run error spike detection
docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/error_spike_detection.py --date 2024-01-15
```

## HDFS Directory Structure

```
/hdfs/
├── /data/
│   ├── /raw/                    # Raw landing zone
│   │   ├── /http_logs/
│   │   ├── /events/
│   │   └── /database/
│   ├── /processed/              # Cleaned & transformed
│   │   ├── /http_logs/
│   │   │   └── /metrics/
│   └── /curated/                # Business-ready
│       ├── /reports/
│       └── /alerts/
├── /checkpoints/                # Spark checkpoints
└── /staging/                    # Temporary work area
```

## Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| KAFKA_BOOTSTRAP_SERVERS | kafka:9092 | Kafka broker address |
| KAFKA_TOPIC | http-logs | Kafka topic name |
| HDFS_PROCESSED_PATH | hdfs://namenode:9000/data/processed/http_logs | HDFS output path |
| ERROR_THRESHOLD | 0.15 | 15% error rate threshold |
| MESSAGES_PER_SECOND | 5 | Data generation rate |
| ERROR_SPIKE_PROBABILITY | 0.05 | 5% chance of spike |

### Data Generator Options

```bash
# Adjust generation rate
docker-compose up -d --scale data-generator=0

# Custom configuration
docker run -d \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  -e MESSAGES_PER_SECOND=10 \
  -e ERROR_SPIKE_PROBABILITY=0.1 \
  data-generator
```

## Monitoring

### Kafka UI (http://localhost:8080)
- View topics, partitions, messages
- Monitor consumer groups
- Check lag

### HDFS NameNode (http://localhost:9870)
- Browse HDFS filesystem
- Check storage usage
- View DataNode status

### Spark Master (http://localhost:8082)
- View running applications
- Monitor workers
- Check job status

### Grafana (http://localhost:3000)
- Dashboards for metrics
- Alert configuration
- admin / admin123

## Useful Commands

### Kafka

```bash
# List topics
docker exec -it kafka kafka-topics --bootstrap-server localhost:19092 --list

# Consume messages
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:19092 \
  --topic http-logs --from-beginning

# Describe topic
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:19092 \
  --describe --topic http-logs
```

### HDFS

```bash
# List files
docker exec -it namenode hdfs dfs -ls /data/processed/http_logs

# View file content
docker exec -it namenode hdfs dfs -cat /data/processed/http_logs/part-*.parquet

# Check disk usage
docker exec -it namenode hdfs dfs -du -h /data
```

### Spark

```bash
# List running applications
curl http://localhost:8082/api/v1/applications

# View application logs
docker logs spark-master
docker logs spark-worker-1
```

## Troubleshooting

### Kafka Connection Issues

```bash
# Check Kafka is running
docker-compose ps kafka

# Check Kafka logs
docker logs kafka

# Restart Kafka
docker-compose restart kafka
```

### HDFS Issues

```bash
# Check NameNode status
docker logs namenode

# Format NameNode (WARNING: destroys all data)
docker exec -it namenode hdfs namenode -format
```

### Spark Issues

```bash
# Check Spark Master
docker logs spark-master

# Check worker
docker logs spark-worker-1

# Restart Spark
docker-compose restart spark-master spark-worker-1 spark-worker-2
```

## Stopping the Pipeline

```bash
# Stop all services
docker-compose down

# Stop and remove volumes
docker-compose down -v

# Remove all data
rm -rf logs/* hdfs-data/* spark-logs/*
```

## Data Flow

1. **Generator** produces mock HTTP access logs (JSON)
2. **Fluent Bit** tails log files, forwards to Kafka
3. **Kafka** buffers and distributes messages
4. **Spark Streaming** reads from Kafka, processes, writes to HDFS
5. **Spark Batch** generates daily reports and analytics
6. **Alerting** triggers when error spike detected

## Sample Log Format

```json
{
  "timestamp": "2024-01-15T10:30:45.123Z",
  "method": "GET",
  "endpoint": "/api/v1/users",
  "status_code": 500,
  "response_time_ms": 1250,
  "user_ip": "192.168.1.100",
  "user_agent": "Mozilla/5.0...",
  "user_id": "user_1234",
  "session_id": "abc-123-def",
  "request_size_bytes": 256,
  "response_size_bytes": 1024,
  "server_host": "server-1.example.com",
  "is_error_spike": true
}
```

## Reports Generated

### Request Summary
- Total requests by endpoint/method
- Error rates
- Response time percentiles

### Server Health
- Per-server metrics
- Unique users/sessions
- Error distribution

### Hourly Traffic
- Traffic distribution by hour
- Peak hours identification

### Error Analysis
- Error breakdown by status code
- Affected endpoints
- Affected servers

## License

MIT
