from kafka import KafkaConsumer, KafkaProducer
import json

FARE_PER_RIDE = 5

driver_stats = {}

consumer = KafkaConsumer(
    'ride.completed',
    bootstrap_servers='localhost:9092',
    group_id='earnings-group',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Driver Earnings Consumer Started...\n")

for message in consumer:
    ride = message.value

    driver_id = ride['driver_id']

    if driver_id not in driver_stats:
        driver_stats[driver_id] = {
            'completed_rides': 0,
            'earnings': 0
        }

    driver_stats[driver_id]['completed_rides'] += 1
    driver_stats[driver_id]['earnings'] += FARE_PER_RIDE

    earnings_record = {
        'driver_id': driver_id,
        'completed_rides': driver_stats[driver_id]['completed_rides'],
        'earnings': driver_stats[driver_id]['earnings']
    }

    producer.send(
        'driver.earnings',
        value=earnings_record
    )

    producer.flush()

    print(
        f"Driver {driver_id} | "
        f"Rides: {earnings_record['completed_rides']} | "
        f"Earnings: ${earnings_record['earnings']}"
    )