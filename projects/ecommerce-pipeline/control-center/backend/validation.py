"""Kiểm tra trước bản ghi JSON tùy chỉnh, theo ĐÚNG thứ tự lý do của spark-apps/common/transform.py.

Hằng số dưới đây chép từ spark-apps/common/schema.py và transform.py (không import được vì cần pyspark);
tests/test_control_center.py so khớp chúng và chạy cùng tập bản ghi qua Spark để bảo đảm không lệch.
Chỉ dự đoán lý do không hợp lệ; trùng lặp và đến muộn là trạng thái của Spark nên không đoán ở đây.
"""
import datetime as dt
import json
from decimal import Decimal, InvalidOperation

RAW_FIELDS = ["event_id", "run_id", "event_type", "event_time", "sent_at", "session_id",
              "product_id", "order_id", "quantity", "unit_price", "discount_amount",
              "payment_method", "status"]
EVENT_TYPES = ["view", "add_to_cart", "checkout", "order", "payment"]
PRODUCT_EVENT_TYPES = ["view", "add_to_cart", "order"]
ORDER_STATUSES = ["placed", "cancelled"]
PAYMENT_STATUSES = ["success", "failed"]
INVALID_REASONS = [
    "malformed_json", "missing_required_field", "invalid_event_type", "invalid_timestamp",
    "wrong_run", "missing_product_id", "unknown_product", "missing_order_id",
    "invalid_quantity", "invalid_price", "invalid_discount", "invalid_order_status",
    "invalid_payment_status", "missing_payment_method",
]


def _str(v):
    """Giống from_json với kiểu chuỗi: số/bool giữ nguyên dạng chữ, rồi trim, rỗng -> None."""
    if v is None:
        return None
    s = v if isinstance(v, str) else json.dumps(v)
    s = s.strip(" ")
    return s or None


def _float(s):
    try:
        return float(s)
    except (TypeError, ValueError):
        return None


def _money(s):
    try:
        d = Decimal(s)
        return d if d.is_finite() and abs(d) < Decimal(10) ** 16 else None
    except (TypeError, InvalidOperation):
        return None


def _ts(s):
    try:
        return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None


def invalid_reason(line, run_id, product_ids):
    """Trả về lý do đầu tiên vi phạm (như Spark gán) hoặc None nếu hợp lệ."""
    try:
        d = json.loads(line)
    except ValueError:
        return "malformed_json"
    if not isinstance(d, dict):
        return "malformed_json"
    f = {k: _str(d.get(k)) for k in RAW_FIELDS}
    if all(v is None for v in f.values()):
        return "malformed_json"
    et = f["event_type"].lower() if f["event_type"] else None
    pid = f["product_id"].upper() if f["product_id"] else None
    qd = _float(f["quantity"])
    price = _money(f["unit_price"])
    disc = _money(f["discount_amount"]) if f["discount_amount"] is not None else Decimal(0)
    status = f["status"].lower() if f["status"] else None
    needs_qty = et in ("add_to_cart", "order")
    checks = [
        ("missing_required_field", any(f[k] is None for k in
                                       ("event_id", "run_id", "event_type", "event_time", "session_id"))),
        ("invalid_event_type", et not in EVENT_TYPES),
        ("invalid_timestamp", _ts(f["event_time"]) is None),
        ("wrong_run", f["run_id"] != run_id),
        ("missing_product_id", et in PRODUCT_EVENT_TYPES and pid is None),
        ("unknown_product", et in PRODUCT_EVENT_TYPES and pid not in product_ids),
        ("missing_order_id", et in ("order", "payment") and f["order_id"] is None),
        ("invalid_quantity", needs_qty and (qd is None or qd <= 0 or qd != int(qd))),
        ("invalid_price", needs_qty and (price is None or price < 0)),
        ("invalid_discount", et == "order" and (
            disc is None or disc < 0 or (qd is not None and price is not None and disc > Decimal(qd) * price))),
        ("invalid_order_status", et == "order" and status not in ORDER_STATUSES),
        ("invalid_payment_status", et == "payment" and status not in PAYMENT_STATUSES),
        ("missing_payment_method", et == "payment" and f["payment_method"] is None),
    ]
    for name, bad in checks:
        if bad:
            return name
    return None


def check_lines(text, run_id, product_ids, max_lines=5000):
    """Mỗi dòng không rỗng = một bản ghi. Trả về [{line_no, raw, reason}]."""
    out = []
    for i, raw in enumerate(text.splitlines(), 1):
        if not raw.strip():
            continue
        out.append({"line_no": i, "raw": raw, "reason": invalid_reason(raw, run_id, product_ids)})
        if len(out) > max_lines:
            raise ValueError(f"Tối đa {max_lines} dòng mỗi lần gửi")
    return out
