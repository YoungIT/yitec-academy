"""Card terminals: send synthetic card transactions to the card-transactions topic.

  python producer.py                    normal traffic, about one transaction per second
  python producer.py --scenario burst   many swipes on card-0007 within seconds
  python producer.py --scenario travel  card-0011 used in two countries seconds apart
  python producer.py --scenario big     one very large amount on card-0003
"""
import argparse, json, random, time, uuid
from datetime import datetime, timezone
from confluent_kafka import Producer
from stdin_stop import stop_on_stdin

CARDS = [f"card-{n:04d}" for n in range(1, 21)]
HOME = {card: ["VN", "SG", "JP", "DE", "US"][i % 5] for i, card in enumerate(CARDS)}
MERCHANTS = ["Corner Coffee", "City Grocery", "Metro Transit", "Book Nook", "Fuel Stop", "Online Store", "Pharmacy Plus", "Cinema 9"]

producer = Producer({"bootstrap.servers": "localhost:9092"})


def report(err, msg):
    """Called once Kafka has stored the event: show which partition it landed in."""
    if err:
        print("FAILED:", err)
        return
    t = json.loads(msg.value())
    print(f"p{msg.partition()} off {msg.offset():<5} {t['card_id']}  {t['country']}  {t['amount']:>9,.2f} {t['currency']}  {t['merchant']}")


def send(card, amount, merchant=None, country=None):
    txn = {
        "txn_id": "t-" + uuid.uuid4().hex[:8],
        "card_id": card,
        "amount": round(amount, 2),
        "currency": "USD",
        "merchant": merchant or random.choice(MERCHANTS),
        "country": country or HOME[card],
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }
    # The key decides the partition: every event of one card goes to the same partition, in order.
    producer.produce("card-transactions", key=card, value=json.dumps(txn), on_delivery=report)
    producer.poll(0)  # run delivery callbacks


def normal_traffic():
    while True:
        cards = CARDS[:]
        random.shuffle(cards)  # each card once per round, so normal traffic never looks like a burst
        for card in cards:
            send(card, random.uniform(3, 300))
            time.sleep(1)


parser = argparse.ArgumentParser()
parser.add_argument("--scenario", choices=["burst", "travel", "big"])
scenario = parser.parse_args().scenario
stop_on_stdin()

try:
    if scenario == "burst":
        for _ in range(8):
            send("card-0007", random.uniform(1, 20), merchant="Online Store")
            time.sleep(0.3)
    elif scenario == "travel":
        send("card-0011", 45.00, merchant="City Grocery", country="VN")
        time.sleep(2)
        send("card-0011", 820.00, merchant="Airport Duty Free", country="BR")
    elif scenario == "big":
        send("card-0003", 9850.00, merchant="Jewellery Store")
    else:
        normal_traffic()
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
