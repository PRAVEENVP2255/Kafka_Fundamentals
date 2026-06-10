from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    'ride.events',
    bootstrap_servers='localhost:9092',
    group_id='ride-filter-group',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Completed Ride Filter Started...\n")

for message in consumer:
    ride = message.value

    if ride['status'] == 'COMPLETED':
        producer.send(
            'ride.completed',
            value=ride
        )

        print(
            f"Completed Ride Forwarded: "
            f"{ride['ride_id']} "
            f"Driver: {ride['driver_id']}"
        )

        producer.flush()