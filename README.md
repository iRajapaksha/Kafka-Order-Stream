# Kafka Order Stream
A Kafka-based real-time streaming system built using Spring Boot, implementing Avro serialization, running average aggregation, retry logic, and Dead Letter Queue (DLQ) handling with structured logging.

---
## Features
| Feature                       | Description                                             |
| ----------------------------- | ------------------------------------------------------- |
| **Kafka Producer & Consumer** | Sends and receives order messages                       |
| **Avro Serialization**        | Validates schema via Schema Registry                    |
| **Kafka Streams**             | Real-time running average calculation of product prices |
| **Retry Logic**               | Automatically retries failed message processing         |
| **Dead Letter Queue (DLQ)**   | Moves permanently failed messages                       |
| **Custom DLQ Logging**        | Writes failed orders to `logs/failed-orders.log`        |

---

## Order Message Schema (order.avsc)
```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.kafka_order_stream.avro",
  "fields": [
    { "name": "orderId", "type": "string" },
    { "name": "product", "type": "string" },
    { "name": "price", "type": "float" }
  ]
}
``` 
---
## Project Structure
```
kafka-order-stream/
├─ src/
│  ├─ main/java/com/kafka_order_stream/
│  │  ├─ kafka/              # Streams, producer, consumer
│  │  ├─ config/             # Kafka & Streams configuration
│  │  └─ avro/               # Generated Avro model
│  └─ resources/
│     ├─ avro/order.avsc
│     ├─ application.yml
│     └─ logback-spring.xml
├─ logs/
│  └─ failed-orders.log      # Generated at runtime
├─ docker-compose.yml
├─ pom.xml
└─ README.md
```
---
## Prerequisites

Ensure these are installed:
- Java 17+
- Maven 3.8+
- Docker & Docker Compose

---
## Setup & Run

### 1. Clone the Repository
```bash
git clone https://github.com/iRajapaksha/Kafka-Order-Stream.git
cd Kafka-Order-Stream
```
### 2. Start Kafka & Schema Registry
```bash
docker-compose up -d
```
- Schema Registry → http://localhost:8081
- Kafka → localhost:9092

### 3. Build the Project
```bash
mvn clean install
mvn clean package -DskipTests
mvn spring-boot:run
```
---

## Test the System

### 1. Send Valid Order (Expect Success & Aggregation Update)
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"1001","product":"Item1","price":45.5}'
```
Expected log output:
```
Consumed Order: {"orderId":"1001","product":"Item1","price":45.5}
Aggregated Avg - Item1 = 45.5
```
### 2. Send Invalid Order (Expect Failure → Retry → DLQ)
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"1005","product":"Item1","price":-10.0}'
```
Expected:
- Retries 3 times
- Sent to order-DLT
- Logged into logs/failed-orders.log

### 3. View Aggregation Results
Console logs
```agsl
Aggregated Avg - Item1 = 45.5
```
Kafka topic
```agsl
kafka-console-consumer --bootstrap-server localhost:9092 
  --topic order-aggregated --from-beginning --property print.key=true

```
Sample output:
```
Item1  54.32
Item2  60.51
```

### 4. DLQ Handling
DLQ Topic Consumer
```bash
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic order-DLT --from-beginning --property print.key=true
```
Expected output:
```
2025-11-21 21:12:45 INFO  FAILED_ORDER_LOGGER - [DLQ] Failed Topic: order-topic | OrderId: 1005 | Product: Item1 | Price: -10.0 | Error: Invalid price
```
---
## Retry Logic 
| Stage | Action                        |
| ----- | ----------------------------- |
| 1     | Message consumed              |
| 2     | If `price < 0` → exception    |
| 3     | Retry 3 times                 |
| 4     | If still failed → sent to DLQ |
| 5     | Logged to `failed-orders.log` |
---

### Troubleshooting
| Issue                    | Fix                                                |
| ------------------------ | -------------------------------------------------- |
| Schema not found         | Check `schema.registry.url` in `application.yml`   |
| Topics missing           | Create via Kafka CLI                               |
| Aggregation not updating | Ensure grouping key uses `product`                 |
| No DLQ logs              | Verify `@DltHandler` logger & `logback-spring.xml` |
---
## Author
**Ishara Rajapaksha**

Final Year Computer Engineering Undergraduate

University of Ruhuna

