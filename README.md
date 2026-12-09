# Distributed Systems Lab — Week 11 & 12

## Project Overview

This project demonstrates distributed systems concepts using Spring Boot, Apache Kafka, PostgreSQL, and Resilience4j.

## Technologies

- Java and Spring Boot
- Apache Kafka
- PostgreSQL
- Docker Compose
- Resilience4j

## Setup Instructions

### 1. Start infrastructure

From the project root, run:

```bash
docker compose up -d
```

### 2. Create the Kafka topic

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic orders --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

If the topic already exists, continue to the next step.

### 3. Start payment-service

Open a terminal in the `payment-service` folder and run:

```bash
.\mvnw spring-boot:run
```

### 4. Start order-service

Open another terminal in the `order-service` folder and run:

```bash
.\mvnw spring-boot:run
```

## Main Endpoints

| Method | Endpoint | Description |
|---|---|---|
| POST | `/events/send` | Send Kafka events |
| POST | `/events/one` | Send one event |
| POST | `/checkout` | Process a checkout and call payment-service |

## Configuration

The application supports the following settings in `application.yml`:

- `crash-before-ack`: Simulates a crash before acknowledging a Kafka message.
- `idempotent`: Enables duplicate-message protection.
- `random-delay-ms`: Adds a random processing delay.
- `payment.connect-timeout-ms`: Configures the connection timeout.
- `payment.read-timeout-ms`: Configures the response timeout.

## Resilience Features

- Kafka message ordering and partitioning
- At-least-once message delivery
- Idempotent message processing
- Payment request timeouts
- Automatic retries
- Circuit breaker with fallback handling