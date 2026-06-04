from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'ecommerce.orders',
    bootstrap_servers='localhost:9092',
    group_id='order-analytics-rebalance',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Consumer started...")

for message in consumer:
    order = message.value

    print(
        f"Partition: {message.partition}, "
        f"Offset: {message.offset}, "
        f"Order: {order['order_id']}"
    )