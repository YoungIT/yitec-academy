"""Fraud detector: consumer group 'fraud-detector'.

Checks each card transaction with three simple rules and produces a hit to fraud-alerts.
Start a second copy in another terminal: the group splits the 3 partitions between them.
"""
import json, os
from collections import defaultdict, deque
from datetime import datetime
from confluent_kafka import Consumer, Producer
from stdin_stop import stop_on_stdin

os.system("")  # turn on ANSI colours in the Windows console
RED, GREY, RESET = "\033[1;31m", "\033[90m", "\033[0m"

LARGE_AMOUNT = 5000     # USD
VELOCITY_LIMIT = 5      # more than 5 transactions ...
WINDOW_S = 60           # ... within 60 seconds
TRAVEL_WINDOW_S = 3600  # two countries within an hour

recent = defaultdict(deque)  # card_id -> times of its transactions in the last 60 s
last_seen = {}               # card_id -> (country, time) of its previous transaction


def check(txn):
    card, t = txn["card_id"], datetime.fromisoformat(txn["ts"])
    hits = []
    if txn["amount"] >= LARGE_AMOUNT:
        hits.append(("large_amount", f"{txn['amount']:,.2f} {txn['currency']} at {txn['merchant']}"))
    window = recent[card]
    window.append(t)
    while (t - window[0]).total_seconds() > WINDOW_S:
        window.popleft()
    if len(window) > VELOCITY_LIMIT:
        hits.append(("velocity", f"{len(window)} transactions in {WINDOW_S}s"))
        window.clear()  # alert once per burst
    prev = last_seen.get(card)
    if prev and prev[0] != txn["country"] and (t - prev[1]).total_seconds() < TRAVEL_WINDOW_S:
        hits.append(("impossible_travel", f"{prev[0]} -> {txn['country']} in {(t - prev[1]).total_seconds():.0f}s"))
    last_seen[card] = (txn["country"], t)
    return hits


def on_assign(consumer, partitions):
    print(f"*** assigned partitions {[p.partition for p in partitions]} ***")


def on_revoke(consumer, partitions):
    print(f"*** revoked partitions {[p.partition for p in partitions]} ***")


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "fraud-detector",
    "auto.offset.reset": "earliest",  # a brand-new group starts at the oldest retained event
    "session.timeout.ms": 6000,       # a killed detector's partitions move on after 6 s, not 45 s
})
consumer.subscribe(["card-transactions"], on_assign=on_assign, on_revoke=on_revoke)
alerts = Producer({"bootstrap.servers": "localhost:9092"})
print("fraud-detector running, Ctrl+C to stop")
stop_on_stdin()

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        txn = json.loads(msg.value())
        hits = check(txn)
        if not hits:
            print(f"{GREY}p{msg.partition()} off {msg.offset():<5} {txn['card_id']}  ok{RESET}")
        for rule, detail in hits:
            alert = {"card_id": txn["card_id"], "rule": rule, "detail": detail, "txn_id": txn["txn_id"], "ts": txn["ts"]}
            alerts.produce("fraud-alerts", key=txn["card_id"], value=json.dumps(alert))
            print(f"{RED}FRAUD p{msg.partition()} off {msg.offset()} {txn['card_id']}  {rule}: {detail}{RESET}")
        alerts.poll(0)
except KeyboardInterrupt:
    pass
finally:
    alerts.flush()
    consumer.close()  # leave the group cleanly, so the other detector takes over at once
