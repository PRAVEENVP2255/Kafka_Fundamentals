import csv
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

with open('orders.csv', 'r') as file:
    csv_reader = csv.DictReader(file)

    for row in csv_reader:
        order_id = row['order_id']

        producer.send(
            'ecommerce.orders',
            key=order_id,
            value=row
        )

        print(f"Sent: {row}")

producer.flush()
producer.close()

print("All messages sent successfully.")