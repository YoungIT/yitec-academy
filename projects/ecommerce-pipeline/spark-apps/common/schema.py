"""Schema sự kiện và các định nghĩa nghiệp vụ DÙNG CHUNG cho streaming, batch, kiểm thử.

Mọi quy ước tính chỉ số (mục 4.3) được định nghĩa tại đây một lần duy nhất:
  * Đơn hợp lệ           : sự kiện `order` có status = 'placed'  (đơn 'cancelled' bị loại).
  * Thanh toán thành công: sự kiện `payment` có status = 'success'.
  * Doanh thu gộp        : quantity * unit_price của dòng hàng thuộc đơn hợp lệ.
  * Doanh thu sau giảm giá: doanh thu gộp - discount_amount.
  * Doanh thu đã thanh toán: doanh thu sau giảm giá của đơn hợp lệ có thanh toán thành công.
  * Trùng lặp           : cùng (run_id, event_id) chỉ tính một lần.
"""
from pyspark.sql.types import (DateType, DecimalType, IntegerType, LongType, StringType,
                               StructField, StructType, TimestampType)

# Đọc MỌI trường dưới dạng chuỗi rồi tự ép kiểu => bắt được dữ liệu "bẩn" thay vì mất trắng.
RAW_FIELDS = ["event_id", "run_id", "event_type", "event_time", "sent_at", "session_id",
              "product_id", "order_id", "quantity", "unit_price", "discount_amount",
              "payment_method", "status"]
RAW_SCHEMA = StructType([StructField(f, StringType(), True) for f in RAW_FIELDS])

MONEY = DecimalType(18, 2)

EVENT_TYPES = ["view", "add_to_cart", "checkout", "order", "payment"]
SESSION_EVENT_TYPES = ["view", "add_to_cart", "checkout"]
PRODUCT_EVENT_TYPES = ["view", "add_to_cart", "order"]
ORDER_STATUSES = ["placed", "cancelled"]
PAYMENT_STATUSES = ["success", "failed"]

VALID_ORDER_STATUS = "placed"
PAYMENT_SUCCESS = "success"

FUNNEL_STEPS = [
    ("viewed", "Xem sản phẩm"),
    ("carted", "Thêm vào giỏ"),
    ("checkout", "Bắt đầu thanh toán"),
    ("purchased", "Thanh toán thành công"),
]

PRODUCT_SCHEMA = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("list_price", MONEY, True),
])

# Cột của bảng sự kiện sạch (Parquet trên HDFS)
CLEAN_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", TimestampType()),
    StructField("sent_at", TimestampType()),
    StructField("session_id", StringType()),
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("order_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", MONEY),
    StructField("discount_amount", MONEY),
    StructField("gross_revenue", MONEY),
    StructField("net_revenue", MONEY),
    StructField("payment_method", StringType()),
    StructField("status", StringType()),
    StructField("window_start", TimestampType()),
    StructField("event_date", DateType()),
    StructField("kafka_partition", IntegerType()),
    StructField("kafka_offset", LongType()),
])
CLEAN_COLUMNS = [f.name for f in CLEAN_SCHEMA.fields]
