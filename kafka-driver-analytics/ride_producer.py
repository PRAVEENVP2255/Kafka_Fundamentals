import csv
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

with open('rides.csv', 'r') as file:
    csv_reader = csv.DictReader(file)

    for row in csv_reader:
        ride_id = row['ride_id']

        producer.send(
            'ride.events',
            key=ride_id,
            value=row
        )

        print(f"Sent Ride: {ride_id}")

producer.flush()
producer.close()

print("\nAll ride events published successfully.")