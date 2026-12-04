"""Notifier: consumer group 'notifier'. Turns each order alert into an email to the customer."""
import json, os
from confluent_kafka import Consumer
from stdin_stop import stop_on_stdin

os.system("")  # turn on ANSI colours in the Windows console
BOLD, RESET = "\033[1;33m", "\033[0m"

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "notifier",
    "auto.offset.reset": "earliest",
    "session.timeout.ms": 6000,
})
consumer.subscribe(["order-alerts"])
print("notifier running, Ctrl+C to stop")
stop_on_stdin()

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        a = json.loads(msg.value())
        print(f"{BOLD}Email to {a['customer_id']}: your order {a['order_id']} is on hold for a quick review ({a['rule']}: {a['detail']}){RESET}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
