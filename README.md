# Apache Kafka Projects

This repository contains Apache Kafka projects developed using Python and Docker to demonstrate real-time event streaming, consumer groups, partition rebalancing, event filtering, and event-driven processing.

## Technologies Used

- Apache Kafka
- Python
- kafka-python
- Docker

---

# Project 1: E-Commerce Event Processing

A Kafka-based order processing system demonstrating core Kafka concepts.

## Features

- Producer & Consumer
- Consumer Groups
- Partition Rebalancing
- Poison Message Handling
- Dead Letter Topic (DLT) Design

## Topic

```text
ecommerce.orders
```

## Workflow

```text
orders.csv
    ↓
producer.py
    ↓
ecommerce.orders
    ↓
consumer.py
```

## Screenshots

### Topic Description
![Topic Description](Screenshots/topic_description1.png)

### Producer Output
![Producer Output](Screenshots/producer_output1.png)

### Consumer Output
![Consumer Output](Screenshots/consumer_output1.png)

### Partition Rebalancing

Consumer Instance 1:
![Partition Rebalancing](Screenshots/partion_rebalance2.png)

Consumer Instance 2:
![Partition Rebalancing](Screenshots/partiton_rebalance1.png)

### Poison Message Handling
![Poison](Screenshots/poison.png)

---

# Project 2: Ride Sharing Event Pipeline

A Kafka-based ride-sharing system that processes ride events and generates driver analytics.

## Features

- Ride Event Producer
- Completed Ride Filtering
- Driver Earnings Calculation
- Top Drivers Reporting

## Topics

```text
ride.events
ride.completed
driver.earnings
```

## Architecture
![Architecture](Screenshots/Architecture.png)

## Workflow

```text
rides.csv
    ↓
ride_producer.py
    ↓
ride.events
    ↓
completed_filter.py
    ↓
ride.completed
    ↓
earnings_consumer.py
    ↓
driver.earnings
    ↓
top_drivers.py
```

## Screenshots
### Ride Producer
![Ride Producer](Screenshots/ride_producer.png)

### Completed Ride Filter
![Ride Filter](Screenshots/ride_consumer.png)

### Driver Earnings Calculation
![Driver Earnings](Screenshots/earnings_consumer.png)

### Top Drivers Report
![Top Drivers](Screenshots/top_drivers.png)

## Learning Outcomes

- Kafka Producers & Consumers
- Event Filtering
- Stream Processing
- Real-Time Analytics
- Kafka Topics & Partitions
- Event-Driven Architecture
- Data Aggregation
- Analytics Pipeline Design

# Author

Praveen V Pillai