# Kafka in banking: real-time card fraud detection

A live demo for lecture 02. Card terminals produce transactions to Kafka; three independent
services read them: a fraud detector, a ledger, and (via `fraud-alerts`) a customer notifier.
All data is synthetic: cards are tokens such as `card-0007`.

## Run it from the slides

With Docker Desktop running, run `pnpm dev` in `lectures/02-big-data-pipeline`, go to slide 20 ("Live demo")
and click **Start demo**. The first start creates `.venv` and installs the requirements (about a minute).
The buttons run the steps of the run sheet below and show each script's output on the slide; the speaker
note (press N) says what to point out. **Stop demo** stops the scripts and runs `docker compose down`.
This works only under `pnpm dev` (`vite-demo-plugin.js` runs the scripts); the published deck shows a
pointer to this README instead. The terminal run sheet below is the fallback.

```
producer.py ──► card-transactions (3 partitions, key = card_id) ──► fraud_detector.py  (group fraud-detector) ──► fraud-alerts ──► notifier.py
                                                                └─► ledger.py          (group ledger)
```

| Script | What it does |
| --- | --- |
| `create_topics.py` | Creates `card-transactions` (3 partitions) and `fraud-alerts` (1 partition) |
| `producer.py` | Normal traffic, 1 transaction per second for 20 cards; `--scenario burst / travel / big` injects fraud and exits |
| `fraud_detector.py` | Rules per card: amount ≥ 5,000 USD; more than 5 transactions in 60 s; two countries within an hour |
| `ledger.py` | Spend per card, table every 10 s; `--from-beginning` replays the topic |
| `notifier.py` | One "did you make this purchase?" message per alert |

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

1. **Terminal 1, fraud detector:** `.venv\Scripts\python fraud_detector.py`
   Point out `*** assigned partitions [0, 1, 2] ***`: one detector owns all 3 partitions.
2. **Terminal 2, ledger:** `.venv\Scripts\python ledger.py`
3. **Terminal 3, notifier:** `.venv\Scripts\python notifier.py`
4. **Terminal 4, card terminals:** `.venv\Scripts\python producer.py`
   Each line shows partition and offset: `p1 off 3  card-0007  SG  151.46 USD  Book Nook`.
   **Per-key ordering:** a given card always lands on the same partition, with rising offsets.
   **Many independent readers:** the detector prints every event, and the ledger table counts the same events.
5. **Terminal 5, inject fraud** (one at a time, pause after each):
   - `.venv\Scripts\python producer.py --scenario burst`: 8 swipes on card-0007 in about 2 s.
     Terminal 1 prints `FRAUD ... card-0007  velocity: 6 transactions in 60s`; terminal 3 prints the SMS.
   - `.venv\Scripts\python producer.py --scenario travel`: card-0011 in VN, then BR 2 s later.
     `impossible_travel: VN -> BR in 2s`. Works only because both events are on one partition, in order.
   - `.venv\Scripts\python producer.py --scenario big`: 9,850 USD on card-0003. `large_amount`.
6. **Scaling:** in terminal 5 run a second `.venv\Scripts\python fraud_detector.py`.
   Both detectors print revoked/assigned lines and split the partitions, e.g. `[2]` and `[0, 1]`.
   Press **Ctrl+C** in one of them: within a few seconds the other one owns `[0, 1, 2]` again.
   Rule of thumb: at most as many busy consumers in a group as partitions (3 here).
7. **The fraud service is down; are transactions lost?** Ctrl+C every detector, run
   `.venv\Scripts\python producer.py --scenario big`, wait a little, then restart `fraud_detector.py`.
   It resumes from its committed offset and raises the alert late: nothing was lost, Kafka buffered it.
8. **Replay:** Ctrl+C the ledger and start it again with `.venv\Scripts\python ledger.py`. It resumes
   from its offset, but its in-memory totals start from zero. Ctrl+C again and run
   `.venv\Scripts\python ledger.py --from-beginning`: it rereads every retained event and rebuilds the
   full balances. Reading never deleted anything; retention (7 days by default) decides that.
   The UI's Consumers page shows each group's offsets and lag.

Talking point: the detector keeps its per-card state in memory, so after a rebalance or restart the new
owner starts with an empty history for those cards, and a few events after the last committed offset may
be processed twice (at-least-once). Real systems keep this state in a state store and deduplicate alerts.

### Tear down

Ctrl+C in every terminal, then `docker compose down`. The broker keeps no volume, so the next
`docker compose up -d` starts empty: run `create_topics.py` again.

## Troubleshooting

- **`Connect to ipv4#127.0.0.1:9092 failed` or nothing happens:** Docker Desktop is not running or Kafka is
  still starting. Check `docker compose ps` and `docker logs kafka` for `Kafka Server started`. Port 9092
  must be free (another local Kafka?).
- **A consumer prints no `assigned partitions` line for up to ~6 s:** a previous copy of it in the same group
  was killed (window closed) instead of stopped with Ctrl+C. The group waits for the dead member's session
  to time out. Wait, or always stop scripts with Ctrl+C.
- **Colours show as `[1;31m`:** use Windows Terminal or a recent PowerShell window; the text is still readable.
