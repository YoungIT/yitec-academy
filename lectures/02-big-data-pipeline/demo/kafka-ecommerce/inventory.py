"""Inventory: consumer group 'inventory'. Reads the same orders as the order guard.

Stock is derived from the order events: fixed starting stock minus every unit ordered.
Prints LOW STOCK / SOLD OUT as they happen and a stock table every 10 seconds.
  python inventory.py                    resume from the group's committed offsets
  python inventory.py --from-beginning   replay every retained order and rebuild stock from scratch
"""
import argparse, json, os, time
from collections import defaultdict
from confluent_kafka import Consumer, OFFSET_BEGINNING
from stdin_stop import stop_on_stdin

os.system("")  # turn on ANSI colours in the Windows console
RED, RESET = "\033[1;31m", "\033[0m"

START_STOCK = {
    "Wireless Earbuds": 400, "Running Shoes": 400, "Coffee Grinder": 400, "Desk Lamp": 400,
    "Backpack": 400, "Office Chair": 200, "Water Bottle": 400, "Limited Sneakers": 20,
}
LOW = 5  # warn when stock falls to 5 or fewer

parser = argparse.ArgumentParser()
parser.add_argument("--from-beginning", action="store_true")
from_beginning = parser.parse_args().from_beginning

sold = defaultdict(int)  # product -> units ordered
events = 0


def stock(product):
    return max(START_STOCK[product] - sold[product], 0)


def on_assign(consumer, partitions):
    print(f"*** assigned partitions {[p.partition for p in partitions]} ***")
    if from_beginning:
        for p in partitions:
            p.offset = OFFSET_BEGINNING  # rewind: Kafka kept the events after they were read
        consumer.assign(partitions)


def print_table():
    print(f"\nINVENTORY  orders read: {events}   units sold: {sum(sold.values())}")
    print("product            sold  stock")
    for product in START_STOCK:
        print(f"{product:<16} {sold[product]:>6} {stock(product):>6}")


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "inventory",
    "auto.offset.reset": "earliest",
    "session.timeout.ms": 6000,
})
consumer.subscribe(["orders"], on_assign=on_assign)
print("inventory running" + (" (replaying from the beginning)" if from_beginning else "") + ", Ctrl+C to stop")
stop_on_stdin()

next_print = time.time() + 10
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error():
            order = json.loads(msg.value())
            product, before = order["product"], stock(order["product"])
            sold[product] += order["qty"]
            events += 1
            after = stock(product)
            if after == 0 < before:
                print(f"{RED}SOLD OUT {product}  (p{msg.partition()} off {msg.offset()}){RESET}")
            elif after <= LOW < before:
                print(f"{RED}LOW STOCK {product}: {after} left{RESET}")
        if time.time() >= next_print:
            print_table()
            next_print = time.time() + 10
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
