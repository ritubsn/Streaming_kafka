import json
from time import time

import pandas as pd
from kafka import KafkaProducer

TOPIC = "green-trips"
SERVER = "localhost:9092"

file = "../green_tripdata_2025-10.parquet"

cols = [
    "lpep_pickup_datetime",
    "lpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "tip_amount",
    "total_amount",
]

# read parquet
df = pd.read_parquet(file)[cols]

# convert datetime columns to strings
df["lpep_pickup_datetime"] = df["lpep_pickup_datetime"].astype(str)
df["lpep_dropoff_datetime"] = df["lpep_dropoff_datetime"].astype(str)

# FIX: convert NaN -> None so JSON becomes valid
df = df.astype(object).where(pd.notnull(df), None)

producer = KafkaProducer(
    bootstrap_servers=[SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

t0 = time()

for row in df.to_dict(orient="records"):
    producer.send(TOPIC, value=row)

producer.flush()

t1 = time()

print(f"took {(t1 - t0):.2f} seconds")