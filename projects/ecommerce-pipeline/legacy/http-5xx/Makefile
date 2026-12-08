.PHONY: all up down logs init kafka-topics hdfs-dirs streaming batch clean

# Default target
all: up

# Start all services
up:
	docker-compose up -d
	@echo "Waiting for services to start..."
	@sleep 30
	@echo "Services started. Check status with 'docker-compose ps'"

# Stop all services
down:
	docker-compose down

# Stop and remove volumes
clean:
	docker-compose down -v
	rm -rf logs/* hdfs-data/* spark-logs/*

# View logs
logs:
	docker-compose logs -f

# Initialize HDFS directories
init-hdfs:
	docker exec -it spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/spark-apps/init_hdfs.py

# Create Kafka topic
kafka-topic:
	docker exec -it kafka kafka-topics \
		--bootstrap-server localhost:19092 \
		--create --topic http-logs \
		--partitions 3 --replication-factor 1 || true

# Start streaming - log processor
streaming-logs:
	docker exec -it spark-master spark-submit \
		--master spark://spark-master:7077 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 \
		/opt/spark-apps/streaming/log_streaming.py

# Start streaming - error detection
streaming-errors:
	docker exec -it spark-master spark-submit \
		--master spark://spark-master:7077 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 \
		/opt/spark-apps/streaming/error_detection.py

# Run daily report batch job
batch-report:
	docker exec -it spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/spark-apps/batch/daily_report.py --date $(shell date -d "yesterday" +%Y-%m-%d)

# Run error spike detection batch job
batch-spikes:
	docker exec -it spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/spark-apps/batch/error_spike_detection.py --date $(shell date -d "yesterday" +%Y-%m-%d)

# Initialize everything
init: up kafka-topic init-hdfs
	@echo "Pipeline initialized!"

# Full pipeline start
start: init
	@echo "Starting streaming jobs..."
	@docker exec -d spark-master spark-submit \
		--master spark://spark-master:7077 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 \
		/opt/spark-apps/streaming/log_streaming.py

# Check HDFS
hdfs-ls:
	docker exec -it namenode hdfs dfs -ls /

# Check Kafka
kafka-consume:
	docker exec -it kafka kafka-console-consumer \
		--bootstrap-server localhost:19092 \
		--topic http-logs --from-beginning

# View Kafka UI
kafka-ui:
	@echo "Kafka UI: http://localhost:28080"

# View HDFS UI
hdfs-ui:
	@echo "HDFS NameNode UI: http://localhost:19870"

# View Spark UI
spark-ui:
	@echo "Spark Master UI: http://localhost:18082"

# View Grafana
grafana-ui:
	@echo "Grafana UI: http://localhost:13000 (admin/admin123)"
