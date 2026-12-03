"""Cấu hình chung, đọc từ biến môi trường (xem .env.example)."""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_PREFIX = os.getenv("KAFKA_TOPIC_PREFIX", "ecommerce-events")

HDFS_ROOT = os.getenv("HDFS_ROOT", "hdfs://namenode:9000")
HDFS_BASE = f"{HDFS_ROOT}/data/ecommerce"
CHECKPOINT_BASE = f"{HDFS_ROOT}/checkpoints/ecommerce"

# Thư mục dùng chung giữa các container (bind mount ./data)
DATA_DIR = os.getenv("DATA_DIR", "/opt/data")

PG_DSN = os.getenv("PG_DSN", "host=postgres port=5432 dbname=ecommerce user=ecom password=ecom")

WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "10 minutes")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "5 seconds")


def topic_for(run_id):
    return f"{KAFKA_TOPIC_PREFIX}.{run_id}"


class Paths:
    """Đường dẫn HDFS. Mỗi lần chạy có checkpoint và phân vùng dữ liệu riêng (mục 7)."""

    clean_events = f"{HDFS_BASE}/clean/events"          # partitionBy run_id, event_date
    quarantine = f"{HDFS_BASE}/quarantine/events"       # partitionBy run_id
    products = f"{HDFS_BASE}/dim/products"              # partitionBy run_id
    reports = f"{HDFS_BASE}/reports"
    rules = f"{HDFS_BASE}/association_rules"
    bench = f"{HDFS_BASE}/bench"

    @staticmethod
    def checkpoint(run_id, query):
        return f"{CHECKPOINT_BASE}/{run_id}/{query}"


def run_dir(run_id):
    return os.path.join(DATA_DIR, "runs", run_id)


def output_dir(run_id, *parts):
    path = os.path.join(DATA_DIR, "outputs", run_id, *parts)
    os.makedirs(path, exist_ok=True)
    return path
