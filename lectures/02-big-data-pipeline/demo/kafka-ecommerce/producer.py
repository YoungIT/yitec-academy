"""Storefront (web and app): send synthetic orders to the orders topic.

  python producer.py                         normal traffic, about one order per second
  python producer.py --scenario flash-sale   35 orders from many customers in ~3 s, mostly Limited Sneakers
  python producer.py --scenario bot          cust-0042 orders Limited Sneakers 8 times in ~2 s
  python producer.py --scenario big          one very large order: 40 Office Chairs for cust-0003
"""
import argparse, json, random, time, uuid
from datetime import datetime, timezone
from confluent_kafka import Producer
from stdin_stop import stop_on_stdin

CATALOG = {  # product -> price in USD
    "Wireless Earbuds": 59.00, "Running Shoes": 89.00, "Coffee Grinder": 45.00, "Desk Lamp": 29.00,
    "Backpack": 49.00, "Office Chair": 189.00, "Water Bottle": 19.00, "Limited Sneakers": 249.00,
}
EVERYDAY = [p for p in CATALOG if p != "Limited Sneakers"]  # the limited item sells only in a sale
COUNTRIES = ["VN", "SG", "JP", "DE", "US"]
CUSTOMERS = [f"cust-{n:04d}" for n in range(1, 21)]

producer = Producer({"bootstrap.servers": "localhost:9092"})


def report(err, msg):
    """Called once Kafka has stored the event: show which partition it landed in."""
    if err:
        print("FAILED:", err)
        return
    o = json.loads(msg.value())
    print(f"p{msg.partition()} off {msg.offset()} {o['customer_id']}  {o['qty']} x {o['product']}  {o['total']:,.2f} USD")


def send(customer, product, qty=1):
    order = {
        "order_id": "o-" + uuid.uuid4().hex[:8],
        "customer_id": customer,
        "product": product,
        "qty": qty,
        "total": round(CATALOG[product] * qty, 2),
        "country": COUNTRIES[int(customer[5:]) % len(COUNTRIES)],
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }
    # The key decides the partition: every order of one customer goes to the same partition, in order.
    producer.produce("orders", key=customer, value=json.dumps(order), on_delivery=report)
    producer.poll(0)  # run delivery callbacks


def normal_traffic():
    while True:
        customers = CUSTOMERS[:]
        random.shuffle(customers)  # each customer once per round, so normal traffic never looks like a bot
        for customer in customers:
            send(customer, random.choice(EVERYDAY), random.choice([1, 1, 1, 2, 3]))
            time.sleep(1)


parser = argparse.ArgumentParser()
parser.add_argument("--scenario", choices=["flash-sale", "bot", "big"])
scenario = parser.parse_args().scenario
stop_on_stdin()

try:
    if scenario == "flash-sale":
        products = ["Limited Sneakers"] * 25 + random.choices(EVERYDAY, k=10)
        random.shuffle(products)
        for customer, product in zip(random.sample(range(100, 1000), len(products)), products):
            send(f"cust-{customer:04d}", product)
            time.sleep(0.1)
    elif scenario == "bot":
        for _ in range(8):
            send("cust-0042", "Limited Sneakers")
            time.sleep(0.25)
    elif scenario == "big":
        send("cust-0003", "Office Chair", 40)
    else:
        normal_traffic()
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
