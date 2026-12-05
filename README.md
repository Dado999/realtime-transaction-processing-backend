<div align="center">

# ⚡ Real-Time Transaction Processing: Backend

**Streams bank transactions through Apache Kafka, processes them with Kafka Streams, and pushes live results to a dashboard over Server-Sent Events.**

_Bachelor's thesis, Faculty of Electrical Engineering, University of Banja Luka_

![Java](https://img.shields.io/badge/Java_21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot_3.4-6DB33F?logo=springboot&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)

<img src="docs/screenshots/dashboard.png" alt="Live dashboard fed by this backend" width="850">

<sub>The live dashboard after 10,000 transactions. Frontend: <a href="https://github.com/Dado999/realtime-transaction-processing-frontend">realtime-transaction-processing-frontend</a></sub>

</div>

## 🧭 What it does

The system simulates a stream of bank transactions from four regions and analyses it **in real time**:

1. **Generate:** `POST /transactions/generate` produces N random transactions (amount, origin region, creation timestamp) and publishes them to the `Transaction` Kafka topic (100 partitions). An optional delay throttles the rate.
2. **Process:** a **Kafka Streams** topology consumes the topic, keeps a running **total** and **average** amount, and measures each transaction's **end-to-end latency** (from creation until it's processed).
3. **Publish:** the results go to the `ProcessedTransaction` topic.
4. **Push:** a `@KafkaListener` forwards every processed event to connected browsers over **Server-Sent Events** (`GET /transactions/sse`).
5. **Visualise:** the Angular dashboard draws totals, averages, latency and the per-region split as they arrive.

## 🏗️ Architecture

```mermaid
flowchart LR
    UI[Angular dashboard] -- "POST /transactions/generate" --> G[Transaction generator<br/>Spring Boot]
    G -- KafkaTemplate --> T1[(Topic: Transaction<br/>100 partitions)]
    T1 --> KS[Kafka Streams topology<br/>running sum, average, latency]
    KS --> T2[(Topic: ProcessedTransaction)]
    T2 --> L["@KafkaListener"]
    L -- "SSE /transactions/sse" --> UI
    G -. JPA .-> DB[(PostgreSQL<br/>banking schema)]
```

- **Spring Boot 3.4** REST API with a generic `BaseController` / `BaseService` CRUD layer and ModelMapper DTOs.
- **Kafka Streams** (`@EnableKafkaStreams`) with custom JSON Serdes for transaction and processed-transaction events.
- **Server-Sent Events** (`SseEmitter`) fan out live results to any number of dashboards.
- **PostgreSQL** banking domain model (banks, accounts, account types, users, workers, transactions, transaction statuses and an audit log), mapped with Spring Data JPA.

## 🔌 API

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/transactions/generate` | Generate and stream transactions: `{ "transactionNumber": 10000, "duration": 0 }` (`duration` × 10 ms delay between messages) |
| `GET` | `/transactions/sse` | Server-Sent Events stream of processed transactions |
| `GET/POST/PUT/DELETE` | `/transactions[/{id}]` | CRUD for stored transactions |
| `POST` | `/settings/set-limit` | Update the default generation settings |

## 🚀 Running it

Requires **JDK 21**, **Maven** and **Docker**.

```bash
# 1. Kafka (KRaft, no ZooKeeper) and PostgreSQL with the schema preloaded
docker compose up -d

# 2. Backend on http://localhost:8079
mvn spring-boot:run

# 3. Start the frontend (see the frontend repo) and open http://localhost:4200
```

If port 5432 is already taken by a local PostgreSQL, run `POSTGRES_PORT=5433 docker compose up -d` and start the backend with
`mvn spring-boot:run -Dspring-boot.run.arguments=--spring.datasource.url=jdbc:postgresql://localhost:5433/diplomski`.

Try it without the UI:

```bash
curl -N http://localhost:8079/transactions/sse &
curl -X POST http://localhost:8079/transactions/generate -H "Content-Type: application/json" -d '{"transactionNumber":1000,"duration":0}'
```

## 📁 Project layout

```
src/main/java/com/etf/
├── topology/Topology.java          Kafka Streams processing
├── config/                         Kafka producer/consumer and topic setup
├── serdes/                         JSON Serdes for stream records
├── services/                       generator, SSE fan-out, CRUD services
├── controllers/                    REST and SSE endpoints
├── base/                           generic CRUD controller and service
├── entities/                       JPA entities and DTOs
└── repositories/                   Spring Data repositories
schemaCreation.sql                  PostgreSQL schema
docker-compose.yml                  Kafka and PostgreSQL for local development
```
