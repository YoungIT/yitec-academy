# Kafka in e-commerce: orders in real time

A live demo for lecture 02. An online shop's storefront produces orders to Kafka; three independent
services read them: an order guard, inventory, and (via `order-alerts`) a customer notifier.
All data is synthetic: the shop, products and prices are made up, and customers are tokens such as `cust-0042`.
It is a minimal version of the Kafka hop in the sales pipeline (`projects/ecommerce-pipeline`), small enough to
run on a laptop during the talk, and it shows real consumer groups, which the pipeline's Spark queries do not use.

Ports and names: Kafka on 9092 and the UI on 8080, which the sales pipeline does not use (it maps Kafka to
26093 and its UI to 26088), so no port was changed. The compose project is `kafka-ecommerce-demo` and the
containers are `kafka-demo` and `kafka-demo-ui`, so they never clash with the pipeline's stack or with
`legacy/http-5xx`, whose containers are named `kafka` and `kafka-ui`.

## Run it from the slides

With Docker Desktop running, run `pnpm dev` in `lectures/02-big-data-pipeline`, go to slide 19 ("Live demo")
and click **Start demo**. The first start creates `.venv` and installs the requirements (about a minute).
The buttons run the steps of the run sheet below and show each script's output on the slide; the speaker
note (press N) says what to point out. **Stop demo** stops the scripts and runs `docker compose down`.
This works only under `pnpm dev` (`vite-demo-plugin.js` runs the scripts); the published deck shows a
pointer to this README instead. The terminal run sheet below is the fallback.

```
producer.py ──► orders (3 partitions, key = customer_id) ──► order_guard.py  (group order-guard) ──► order-alerts ──► notifier.py
                                                         └─► inventory.py    (group inventory)
```

| Script | What it does |
| --- | --- |
| `create_topics.py` | Creates `orders` (3 partitions) and `order-alerts` (1 partition) |
| `producer.py` | Storefront: normal traffic, 1 order per second from 20 customers; `--scenario flash-sale / bot / big` injects a spike or a suspicious order and exits |
| `order_guard.py` | Rules per customer: order total ≥ 5,000 USD; more than 5 orders in 60 s |
| `inventory.py` | Stock per product (Limited Sneakers start at 20), LOW STOCK / SOLD OUT lines, table every 10 s; `--from-beginning` replays the topic |
| `notifier.py` | One "your order is on hold for a quick review" email per alert |

## Setup (once, before the talk)

Needs Docker Desktop (running) and Python 3.10+. In PowerShell, from this folder:

```powershell
docker compose up -d                      # Kafka 4.4 (KRaft, no ZooKeeper) on localhost:9092, UI on http://localhost:8080
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python create_topics.py     # wait ~10 s after "up" the first time
```

All commands below call `.venv\Scripts\python` directly, so no venv activation is needed.

## Presenter run sheet

Open five PowerShell windows in this folder (Windows Terminal split panes work well) and the UI at
http://localhost:8080 (Consumers page).

1. **Terminal 1, order guard:** `.venv\Scripts\python order_guard.py`
   Point out `*** assigned partitions [0, 1, 2] ***`: one guard owns all 3 partitions.
2. **Terminal 2, inventory:** `.venv\Scripts\python inventory.py`
3. **Terminal 3, notifier:** `.venv\Scripts\python notifier.py`
4. **Terminal 4, storefront:** `.venv\Scripts\python producer.py`
   Each line shows partition and offset: `p1 off 3 cust-0007  2 x Running Shoes  178.00 USD`.
   **Per-key ordering:** a given customer always lands on the same partition, with rising offsets.
   **Many independent readers:** the guard prints every order, and the inventory table counts the same orders.
5. **Terminal 5, scenarios** (one at a time, pause after each):
   - `.venv\Scripts\python producer.py --scenario flash-sale`: 35 orders from 35 customers in about 3 s,
     25 of them Limited Sneakers. Kafka absorbs the spike; terminal 2 prints `LOW STOCK Limited Sneakers: 5 left`,
     then `SOLD OUT Limited Sneakers`.
   - `.venv\Scripts\python producer.py --scenario bot`: cust-0042 orders the sneakers 8 times in about 2 s.
     Terminal 1 prints `ALERT ... cust-0042  velocity: 6 orders in 60s`; terminal 3 prints the email.
     Works because all of one customer's orders are on one partition, so one guard sees them all.
   - `.venv\Scripts\python producer.py --scenario big`: 40 Office Chairs for cust-0003, 7,560 USD. `big_order`.
6. **Scaling:** in terminal 5 run a second `.venv\Scripts\python order_guard.py`.
   Both guards print revoked/assigned lines and split the partitions, e.g. `[2]` and `[0, 1]`.
   Press **Ctrl+C** in one of them: within a few seconds the other one owns `[0, 1, 2]` again.
   Rule of thumb: at most as many busy consumers in a group as partitions (3 here).
7. **A service is down; are orders lost?** Ctrl+C every guard, run
   `.venv\Scripts\python producer.py --scenario big`, wait a little, then restart `order_guard.py`.
   It resumes from its committed offset and raises the alert late: nothing was lost, Kafka buffered it.
   The same holds for inventory: Ctrl+C it, run a flash sale, restart it, and SOLD OUT arrives late.
8. **Replay:** Ctrl+C inventory and start it again with `.venv\Scripts\python inventory.py`. It resumes
   from its offset, but its in-memory stock starts again from the fixed levels. Ctrl+C again and run
   `.venv\Scripts\python inventory.py --from-beginning`: it rereads every retained order and rebuilds
   stock from scratch. Stock is derived from the event history; reading never deleted anything, and
   retention (7 days by default) decides that. The UI's Consumers page shows each group's offsets and lag.

Talking point: the guard keeps its per-customer state in memory, so after a rebalance or restart the new
owner starts with an empty history for those customers, and a few orders after the last committed offset may
be processed twice (at-least-once). Real systems keep this state in a state store and deduplicate by `order_id`.

### Tear down

Ctrl+C in every terminal, then `docker compose down`. The broker keeps no volume, so the next
`docker compose up -d` starts empty: run `create_topics.py` again.

## Troubleshooting

- **`Connect to ipv4#127.0.0.1:9092 failed` or nothing happens:** Docker Desktop is not running or Kafka is
  still starting. Check `docker compose ps` and `docker logs kafka-demo` for `Kafka Server started`. Port 9092
  must be free (another local Kafka?).
- **A consumer prints no `assigned partitions` line for up to ~6 s:** a previous copy of it in the same group
  was killed (window closed) instead of stopped with Ctrl+C. The group waits for the dead member's session
  to time out. Wait, or always stop scripts with Ctrl+C.
- **Colours show as `[1;31m`:** use Windows Terminal or a recent PowerShell window; the text is still readable.
