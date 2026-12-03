#!/bin/bash

# Data Pipeline Quick Start Script
# Usage: ./start.sh [command]

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

print_header() {
    echo -e "${GREEN}============================================================${NC}"
    echo -e "${GREEN}$1${NC}"
    echo -e "${GREEN}============================================================${NC}"
}

print_status() {
    echo -e "${YELLOW}>>> $1${NC}"
}

print_error() {
    echo -e "${RED}ERROR: $1${NC}"
}

wait_for_service() {
    local service=$1
    local port=$2
    local max_attempts=30
    local attempt=1
    
    print_status "Waiting for $service to be ready..."
    
    while [ $attempt -le $max_attempts ]; do
        if docker exec $service curl -s http://localhost:$port > /dev/null 2>&1; then
            echo -e "${GREEN}$service is ready!${NC}"
            return 0
        fi
        echo -n "."
        sleep 2
        attempt=$((attempt + 1))
    done
    
    print_error "$service did not become ready in time"
    return 1
}

start_services() {
    print_header "Starting Data Pipeline Services"
    
    # Create directories
    print_status "Creating directories..."
    mkdir -p logs hdfs-data spark-logs
    
    # Start Docker Compose
    print_status "Starting Docker containers..."
    docker-compose up -d
    
    echo ""
    print_status "Waiting for services to initialize (this may take a minute)..."
    sleep 30
    
    # Check services
    print_status "Checking service health..."
    
    # Check Kafka
    if docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:19092 > /dev/null 2>&1; then
        echo -e "${GREEN}✓ Kafka is running${NC}"
    else
        echo -e "${YELLOW}⚠ Kafka is starting...${NC}"
    fi
    
    # Check HDFS
    if docker exec namenode curl -s http://localhost:19870 > /dev/null 2>&1; then
        echo -e "${GREEN}✓ HDFS NameNode is running${NC}"
    else
        echo -e "${YELLOW}⚠ HDFS NameNode is starting...${NC}"
    fi
    
    # Check Spark
    if curl -s http://localhost:18082 > /dev/null 2>&1; then
        echo -e "${GREEN}✓ Spark Master is running${NC}"
    else
        echo -e "${YELLOW}⚠ Spark Master is starting...${NC}"
    fi
    
    echo ""
    print_header "Services Started"
    echo ""
    echo "Web UIs:"
    echo "  - Kafka UI:      http://localhost:28080"
    echo "  - HDFS NameNode: http://localhost:19870"
    echo "  - Spark Master:  http://localhost:18082"
    echo "  - Grafana:       http://localhost:13000 (admin/admin123)"
    echo "  - Prometheus:    http://localhost:19090"
    echo ""
    echo "Next steps:"
    echo "  1. Run: ./start.sh init    # Initialize HDFS and Kafka topic"
    echo "  2. Run: ./start.sh streaming # Start Spark streaming jobs"
}

stop_services() {
    print_header "Stopping Data Pipeline Services"
    docker-compose down
    echo -e "${GREEN}All services stopped${NC}"
}

init_pipeline() {
    print_header "Initializing Pipeline"
    
    # Create Kafka topic
    print_status "Creating Kafka topic..."
    docker exec kafka kafka-topics \
        --bootstrap-server localhost:19092 \
        --create --topic http-logs \
        --partitions 3 --replication-factor 1 2>/dev/null || echo "Topic already exists"
    
    # Initialize HDFS
    print_status "Initializing HDFS directories..."
    docker exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark-apps/init_hdfs.py
    
    echo ""
    print_header "Pipeline Initialized"
    echo ""
    echo "Ready to start streaming jobs!"
    echo "Run: ./start.sh streaming"
}

start_streaming() {
    print_header "Starting Spark Streaming Jobs"
    
    print_status "Starting log streaming processor..."
    docker exec -d spark-master spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2,org.apache.hadoop:hadoop-aws:3.3.2 \
        /opt/spark-apps/streaming/log_streaming.py
    
    print_status "Starting error detection..."
    docker exec -d spark-master spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 \
        /opt/spark-apps/streaming/error_detection.py
    
    echo ""
    print_header "Streaming Jobs Started"
    echo ""
    echo "Check Spark UI for job status: http://localhost:18082"
}

run_batch() {
    local date=${1:-$(date -d "yesterday" +%Y-%m-%d 2>/dev/null || date -v-1d +%Y-%m-%d)}
    
    print_header "Running Batch Analytics for $date"
    
    print_status "Generating daily report..."
    docker exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark-apps/batch/daily_report.py --date $date
    
    print_status "Running error spike detection..."
    docker exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark-apps/batch/error_spike_detection.py --date $date
    
    echo ""
    print_header "Batch Jobs Completed"
}

show_logs() {
    docker-compose logs -f
}

clean_all() {
    print_header "Cleaning Up"
    
    print_status "Stopping containers..."
    docker-compose down -v
    
    print_status "Removing data directories..."
    rm -rf logs/* hdfs-data/* spark-logs/*
    
    echo -e "${GREEN}Cleanup completed${NC}"
}

show_status() {
    print_header "Pipeline Status"
    
    echo ""
    echo "Containers:"
    docker-compose ps
    
    echo ""
    echo "Kafka Topics:"
    docker exec kafka kafka-topics --bootstrap-server localhost:19092 --list 2>/dev/null || echo "Kafka not ready"
    
    echo ""
    echo "HDFS Directories:"
    docker exec namenode hdfs dfs -ls /data 2>/dev/null || echo "HDFS not ready"
}

# Main
case "$1" in
    start)
        start_services
        ;;
    stop)
        stop_services
        ;;
    init)
        init_pipeline
        ;;
    streaming)
        start_streaming
        ;;
    batch)
        run_batch "$2"
        ;;
    logs)
        show_logs
        ;;
    clean)
        clean_all
        ;;
    status)
        show_status
        ;;
    *)
        echo "Usage: $0 {start|stop|init|streaming|batch|logs|clean|status}"
        echo ""
        echo "Commands:"
        echo "  start     - Start all services"
        echo "  stop      - Stop all services"
        echo "  init      - Initialize HDFS and Kafka"
        echo "  streaming - Start Spark streaming jobs"
        echo "  batch     - Run batch analytics (optional: YYYY-MM-DD)"
        echo "  logs      - Show container logs"
        echo "  clean     - Stop services and remove all data"
        echo "  status    - Show pipeline status"
        ;;
esac
