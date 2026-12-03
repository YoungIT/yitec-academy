"""Create the two topics: card-transactions (3 partitions) and fraud-alerts (1 partition)."""
from confluent_kafka.admin import AdminClient, NewTopic

admin = AdminClient({"bootstrap.servers": "localhost:9092"})
topics = [
    NewTopic("card-transactions", num_partitions=3, replication_factor=1),
    NewTopic("fraud-alerts", num_partitions=1, replication_factor=1),
]
for name, future in admin.create_topics(topics).items():
    try:
        future.result()
        print(f"created {name}")
    except Exception as e:
        print(f"{name}: {e.args[0].str()}")  # e.g. "Topic 'fraud-alerts' already exists."

for name, meta in admin.list_topics(timeout=10).topics.items():
    if not name.startswith("_"):
        print(f"  {name}: {len(meta.partitions)} partition(s)")
