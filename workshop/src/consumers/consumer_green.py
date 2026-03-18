import json
from kafka import KafkaConsumer

server = "localhost:9092"
topic_name = "green-trips"

print("starting consumer...")

consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=[server],
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    consumer_timeout_ms=10000,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

count_gt_5 = 0
total = 0

for message in consumer:
    total += 1
    trip_distance = message.value.get("trip_distance")
    if trip_distance is not None and float(trip_distance) > 5.0:
        count_gt_5 += 1

consumer.close()

print(f"total messages: {total}")
print(f"trip_distance > 5: {count_gt_5}")
print("done")