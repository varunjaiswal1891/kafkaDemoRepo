# Kafka Spring Boot Producer-Consumer Demo

Separate Producer and Consumer applications for Apache Kafka, deployable and testable independently on your local machine.

**Features:**
- **Message demo** – Simple producer-consumer with `message-topic`
- **Log aggregation** – Multiple services publish logs to Kafka; one consumer writes to file + DB

## Project Structure

```
Kafka/
├── producer/          # Kafka Producer app (port 8080)
│   └── src/main/...
│       ├── controller/MessageController, LogController
│       ├── service/MessageProducerService, LogProducerService
│       └── model/Message, LogEntry
├── consumer/          # Kafka Consumer app (port 8081)
│   └── src/main/...
│       ├── consumer/MessageConsumer, LogConsumer
│       ├── service/LogWriterService (file + H2 DB)
│       └── entity/LogEntity, repository/LogRepository
├── docker-compose.yml
└── README.md
```

## Prerequisites

- Java 17+
- Maven 3.6+
- Docker or Podman (for Kafka)

## Quick Start

### 1. Start Kafka

**Docker:**
```bash
docker-compose up -d
```

**Podman** (use one of these, depending on your setup):
```bash
podman compose up -d
# or, if using podman-compose (pip install podman-compose):
podman-compose up -d
```

To verify containers are running:
```bash
# Docker
docker-compose ps

# Podman
podman compose ps
# or
podman-compose ps
```

### 2. Run Consumer (Terminal 1)

```bash
cd consumer
mvn spring-boot:run
```

Consumer listens on **port 8081** and consumes from `message-topic`.

### 3. Run Producer (Terminal 2)

```bash
cd producer
mvn spring-boot:run
```

Producer runs on **port 8080** and exposes REST API to send messages.

### 4. Send a Test Message

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"content": "Hello Kafka!", "sender": "demo-user"}'
```

### 5. Verify

Check the **Consumer terminal** logs. You should see:
```
>>> MessageConsumer ready - listening on topic 'message-topic' <<<
...
>>> RECEIVED message: id=..., content='Hello Kafka!', sender='demo-user', timestamp=...
```

**If you don't see the received message:**
1. Ensure **Consumer** is started **before** sending (start order: Kafka → Consumer → Producer → curl)
2. Reset consumer group: stop all, run `podman-compose down -v` (or `docker-compose down -v`), then `podman-compose up -d`, restart Consumer and Producer
3. Check Producer logs for `Sent message [...] with offset [...]` to confirm each message was published
4. If only the first message appears: reset Kafka and consumer group (step 2), then try again

## Deploy Independently

Each app can be built and run separately:

| App      | Build                    | Run                         | Port |
|----------|--------------------------|-----------------------------|------|
| Producer | `cd producer && mvn package` | `java -jar target/kafka-producer-1.0.0-SNAPSHOT.jar` | 8080 |
| Consumer | `cd consumer && mvn package` | `java -jar target/kafka-consumer-1.0.0-SNAPSHOT.jar` | 8081 |

**Order:** Start Kafka first, then Consumer, then Producer.

### Stop Kafka (when done)

**Docker:**
```bash
docker-compose down
```

**Podman:**
```bash
podman compose down
# or
podman-compose down
```

## Configuration

| Property | Default | Description |
|----------|---------|-------------|
| `spring.kafka.bootstrap-servers` | `localhost:9092` | Override with `KAFKA_BOOTSTRAP_SERVERS` env var |

## API (Producer)

### Message demo
- **POST** `/api/messages` – Send message to Kafka
  - Body: `{"content": "string", "sender": "string"}`

### Log aggregation (multiple services)
- **POST** `/api/logs` – Publish log from any service (user-service, order-service, payment-service, etc.)
  - Body: `{"serviceName": "string", "level": "INFO|WARN|ERROR", "message": "string"}`
  - Consumer writes to `logs/aggregated.log` and H2 database

**Example – simulate multiple services publishing logs:**
```bash
# user-service
curl -X POST http://localhost:8080/api/logs -H "Content-Type: application/json" \
  -d '{"serviceName": "user-service", "level": "INFO", "message": "User login successful"}'

# order-service
curl -X POST http://localhost:8080/api/logs -H "Content-Type: application/json" \
  -d '{"serviceName": "order-service", "level": "INFO", "message": "Order created"}'

# payment-service
curl -X POST http://localhost:8080/api/logs -H "Content-Type: application/json" \
  -d '{"serviceName": "payment-service", "level": "WARN", "message": "Payment retry attempted"}'
```

**Consumer output:** Logs written to `consumer/logs/aggregated.log` and H2 DB (`./data/logsdb.mv.db`).

**If only some services' logs appear:** Reset Kafka and consumer group: `podman-compose down -v` (or `docker-compose down -v`), then `podman-compose up -d`, restart Consumer and Producer.
