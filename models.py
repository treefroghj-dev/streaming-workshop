
from dataclasses import dataclass
import dataclasses
import json

@dataclass
class Ride:
    PULocationID: int
    DOLocationID: int
    trip_distance: float
    total_amount: float
    tpep_pickup_datetime: int  # epoch milliseconds

def ride_from_row(row) -> Ride:
    return Ride(
        PULocationID=row['PULocationID'],
        DOLocationID=row['DOLocationID'],
        trip_distance=row['trip_distance'],
        total_amount=row['total_amount'],
        tpep_pickup_datetime=int(row['tpep_pickup_datetime'].timestamp() * 1000)
    )

def ride_serializer(ride):
    json_str = dataclasses.asdict(ride)
    json_dict = json.dumps(json_str).encode('utf-8')
    return json_dict

def ride_deserializer(data):
    json_str = data.decode('utf-8')
    json_dict = json.loads(json_str)
    return Ride(**json_dict)
