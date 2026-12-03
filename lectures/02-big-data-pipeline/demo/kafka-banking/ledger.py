"""Ledger: consumer group 'ledger'. Reads the same card-transactions as the fraud detector.

Keeps spend per card in memory and prints a table every 10 seconds.
  python ledger.py                    resume from the group's committed offsets
  python ledger.py --from-beginning   replay every retained event and rebuild the balances
"""
import argparse, json, time
from collections import defaultdict
from confluent_kafka import Consumer, OFFSET_BEGINNING
from stdin_stop import stop_on_stdin

parser = argparse.ArgumentParser()
parser.add_argument("--from-beginning", action="store_true")
from_beginning = parser.parse_args().from_beginning

spend = defaultdict(float)  # card_id -> total spent
count = defaultdict(int)    # card_id -> number of transactions
events = 0


def on_assign(consumer, partitions):
    print(f"*** assigned partitions {[p.partition for p in partitions]} ***")
    if from_beginning:
        for p in partitions:
            p.offset = OFFSET_BEGINNING  # rewind: Kafka kept the events after they were read
        consumer.assign(partitions)


def print_table():
    print(f"\nLEDGER  events read: {events}   cards: {len(spend)}   total spend: {sum(spend.values()):,.2f} USD")
    print("card        txns      spend USD")
    for card in sorted(spend, key=spend.get, reverse=True)[:8]:
        print(f"{card}  {count[card]:>5}  {spend[card]:>13,.2f}")


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "ledger",
    "auto.offset.reset": "earliest",
    "session.timeout.ms": 6000,
})
consumer.subscribe(["card-transactions"], on_assign=on_assign)
print("ledger running" + (" (replaying from the beginning)" if from_beginning else "") + ", Ctrl+C to stop")
stop_on_stdin()

next_print = time.time() + 10
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error():
            txn = json.loads(msg.value())
            spend[txn["card_id"]] += txn["amount"]
            count[txn["card_id"]] += 1
            events += 1
        if time.time() >= next_print:
            print_table()
            next_print = time.time() + 10
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
