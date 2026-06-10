from kafka import KafkaConsumer
import json

driver_stats = {}

consumer = KafkaConsumer(
    'driver.earnings',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    consumer_timeout_ms=5000,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Reading earnings records...\n")

for message in consumer:
    record = message.value

    driver_id = record['driver_id']

    driver_stats[driver_id] = {
        'completed_rides': record['completed_rides'],
        'earnings': record['earnings']
    }

consumer.close()

print("Records loaded:", len(driver_stats))

sorted_drivers = sorted(
    driver_stats.items(),
    key=lambda x: x[1]['completed_rides'],
    reverse=True
)

print("\nTop 5 Drivers\n")

for rank, (driver_id, stats) in enumerate(sorted_drivers[:5], start=1):
    print(
        f"{rank}. {driver_id} | "
        f"Completed Rides: {stats['completed_rides']} | "
        f"Earnings: ${stats['earnings']}"
    )