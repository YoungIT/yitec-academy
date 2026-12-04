"""Order guard: consumer group 'order-guard'.

Checks each order with two simple rules per customer and produces a hit to order-alerts.
Start a second copy in another terminal: the group splits the 3 partitions between them.
"""
import json, os
from collections import defaultdict, deque
from datetime import datetime
from confluent_kafka import Consumer, Producer
from stdin_stop import stop_on_stdin

os.system("")  # turn on ANSI colours in the Windows console
RED, GREY, RESET = "\033[1;31m", "\033[90m", "\033[0m"

BIG_ORDER = 5000     # USD
VELOCITY_LIMIT = 5   # more than 5 orders ...
WINDOW_S = 60        # ... within 60 seconds

recent = defaultdict(deque)  # customer_id -> times of their orders in the last 60 s


def check(order):
    customer, t = order["customer_id"], datetime.fromisoformat(order["ts"])
    hits = []
    if order["total"] >= BIG_ORDER:
        hits.append(("big_order", f"{order['qty']} x {order['product']} = {order['total']:,.2f} USD"))
    window = recent[customer]
    window.append(t)
    while (t - window[0]).total_seconds() > WINDOW_S:
        window.popleft()
    if len(window) > VELOCITY_LIMIT:
        hits.append(("velocity", f"{len(window)} orders in {WINDOW_S}s"))
        window.clear()  # alert once per burst
    return hits


def on_assign(consumer, partitions):
    print(f"*** assigned partitions {[p.partition for p in partitions]} ***")


def on_revoke(consumer, partitions):
    print(f"*** revoked partitions {[p.partition for p in partitions]} ***")


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-guard",
    "auto.offset.reset": "earliest",  # a brand-new group starts at the oldest retained event
    "session.timeout.ms": 6000,       # a killed guard's partitions move on after 6 s, not 45 s
})
consumer.subscribe(["orders"], on_assign=on_assign, on_revoke=on_revoke)
alerts = Producer({"bootstrap.servers": "localhost:9092"})
print("order-guard running, Ctrl+C to stop")
stop_on_stdin()

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        order = json.loads(msg.value())
        hits = check(order)
        if not hits:
            print(f"{GREY}p{msg.partition()} off {msg.offset():<5} {order['customer_id']}  ok{RESET}")
        for rule, detail in hits:
            alert = {"customer_id": order["customer_id"], "rule": rule, "detail": detail, "order_id": order["order_id"], "ts": order["ts"]}
            alerts.produce("order-alerts", key=order["customer_id"], value=json.dumps(alert))
            print(f"{RED}ALERT p{msg.partition()} off {msg.offset()} {order['customer_id']}  {rule}: {detail}{RESET}")
        alerts.poll(0)
except KeyboardInterrupt:
    pass
finally:
    alerts.flush()
    consumer.close()  # leave the group cleanly, so the other guard takes over at once
