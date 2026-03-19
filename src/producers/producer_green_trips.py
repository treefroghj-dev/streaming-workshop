import pandas as pd
from kafka import KafkaProducer
from models import green_taxi_ride_from_row as ride_from_row, ride_serializer
from time import time

parquet_file_path = "/workspaces/streaming-workshop/green_tripdata_2025-10.parquet"
columns = ['lpep_pickup_datetime', 'lpep_dropoff_datetime', 'PULocationID', 'DOLocationID', 'passenger_count', 'trip_distance', 'tip_amount','total_amount']
df = pd.read_parquet(parquet_file_path, columns=columns).fillna({'passenger_count': 0})

server = 'localhost:9092'
topic_name = "green_trips"

producer = KafkaProducer(
    bootstrap_servers=[server],
    value_serializer=ride_serializer
)

t0 = time()

for _, row in df.iterrows():
    ride = ride_from_row(row)
    producer.send(topic_name, value=ride)

producer.flush()

t1 = time()
print(f'took {(t1 - t0):.2f} seconds')