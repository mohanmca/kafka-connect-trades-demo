# Kafka Connect Trades Demo Plan

## Architecture

This project delivers a Kafka Connect demo with:

- A custom source connector: `com.example.kafkaconnect.source.TradeSourceConnector`
- A custom sink connector: `com.example.kafkaconnect.sink.H2TradeSinkConnector`
- Two sink-side SMTs:
  - `com.example.kafkaconnect.transforms.PreservePayloadJson`
  - `com.example.kafkaconnect.transforms.ProjectTradeColumns`
- An H2 relational database target
- A Docker deployment that runs Kafka, Kafka Connect, H2, and connector registration
- A local JVM runner that exercises the same source task, SMT chain, and sink task against a local Kafka broker process and embedded H2

## Components

- `TradeSourceConnector` / `TradeSourceTask`
  - Generates JSON-like schemaless trade payloads
  - Publishes them to the `trade-events` topic
- `PreservePayloadJson`
  - Serializes the original record value into a `payload_json` field
- `ProjectTradeColumns`
  - Projects only `trade_id`, `account_id`, `timestamp`, and the preserved `payload_json`
- `H2TradeSinkConnector` / `H2TradeSinkTask`
  - Consumes transformed sink records
  - Writes the extracted columns and full payload JSON into H2
- `LocalDemoRunner`
  - Starts a local Kafka broker process
  - Creates the topic
  - Initializes H2 with `db/init.sql`
  - Runs the source task, Kafka hop, SMT chain, and sink task end to end

## Data Flow

1. `TradeSourceTask` emits schemaless trade maps.
2. Kafka Connect serializes those values as JSON.
3. The records land on Kafka topic `trade-events`.
4. The sink connector reads the topic.
5. `PreservePayloadJson` copies the full original payload into `payload_json`.
6. `ProjectTradeColumns` strips the record down to:
   - `trade_id`
   - `account_id`
   - `timestamp`
   - `payload_json`
7. `H2TradeSinkTask` persists that shape into the `trades` table.

## Topic

- Topic name: `trade-events`
- Partitions: `1` in local runner and Docker demo

## Database Schema

The sink table lives in H2 and is created by [`db/init.sql`](/Users/mohannarayanaswamy/git/kafka_connecrt/db/init.sql):

- `trade_id VARCHAR(64) PRIMARY KEY`
- `account_id VARCHAR(64) NOT NULL`
- `"timestamp" VARCHAR(64) NOT NULL`
- `payload_json CLOB NOT NULL`

## Connector Configuration

Source connector config:
- [`connectors/source-connector.json`](/Users/mohannarayanaswamy/git/kafka_connecrt/connectors/source-connector.json)
- Uses the custom source connector class
- Emits 5 records per poll by default

Sink connector config:
- [`connectors/sink-connector.json`](/Users/mohannarayanaswamy/git/kafka_connecrt/connectors/sink-connector.json)
- Uses the custom sink connector class
- Targets H2 table `trades`
- Applies the SMT chain `preservePayload,projectColumns`

## SMT Design

### SMT 1: Preserve full payload

Transform:
- `com.example.kafkaconnect.transforms.PreservePayloadJson`

Why:
- The sink must retain the entire business payload in one database column.
- Built-in field-extraction transforms do not serialize the full original schemaless value into a dedicated JSON column.

Effect:
- Adds `payload_json` while keeping the original fields temporarily available for the next transform.

Intermediate record shape:

```json
{
  "trade_id": "12345",
  "symbol": "AAPL",
  "price": 150.25,
  "quantity": 100,
  "timestamp": "2024-06-01T12:00:00Z",
  "message_type": "trade_data",
  "id": "12345",
  "account_id": "67890",
  "trade_time": "2024-06-01T12:00:00Z",
  "payload_json": "{\"trade_id\":\"12345\",\"symbol\":\"AAPL\",\"price\":150.25,\"quantity\":100,\"timestamp\":\"2024-06-01T12:00:00Z\",\"message_type\":\"trade_data\",\"id\":\"12345\",\"account_id\":\"67890\",\"trade_time\":\"2024-06-01T12:00:00Z\"}"
}
```

### SMT 2: Project only required sink columns

Transform:
- `com.example.kafkaconnect.transforms.ProjectTradeColumns`

Why:
- The sink table should only expose `trade_id`, `account_id`, and `timestamp` as extracted columns.
- All other business fields should stay inside `payload_json`.

Final record shape before sink write:

```json
{
  "trade_id": "12345",
  "account_id": "67890",
  "timestamp": "2024-06-01T12:00:00Z",
  "payload_json": "{\"trade_id\":\"12345\",\"symbol\":\"AAPL\",\"price\":150.25,\"quantity\":100,\"timestamp\":\"2024-06-01T12:00:00Z\",\"message_type\":\"trade_data\",\"id\":\"12345\",\"account_id\":\"67890\",\"trade_time\":\"2024-06-01T12:00:00Z\"}"
}
```

## Runtime Modes

### Docker mode

[`docker-compose.yml`](/Users/mohannarayanaswamy/git/kafka_connecrt/docker-compose.yml) starts:

- Kafka
- Kafka Connect
- H2
- Connector registration bootstrap

The Connect image builds the plugin from [`docker/connect/Dockerfile`](/Users/mohannarayanaswamy/git/kafka_connecrt/docker/connect/Dockerfile).

### Local JVM mode

Two local options are supported:

1. Verified path:
   - `mvn -q -Dmaven.repo.local=.m2/repository compile exec:java`
   - or `java -jar target/kafka-connect-trades-demo-1.0.0-runner.jar`
   - This runs the same source task, Kafka hop, SMT chain, and sink task locally.

2. Manual worker path:
   - [`config/connect-distributed.properties`](/Users/mohannarayanaswamy/git/kafka_connecrt/config/connect-distributed.properties)
   - Use this with `org.apache.kafka.connect.cli.ConnectDistributed` if you want a full local Connect worker outside Docker.

## Step-by-Step Setup

1. Build the project with Maven.
2. Choose Docker mode or local JVM mode.
3. For Docker:
   - run `docker compose up --build`
   - let `connect-init` register the source and sink connector configs
4. For local JVM:
   - run `mvn -q -Dmaven.repo.local=.m2/repository compile exec:java`
   - inspect the generated H2 database and broker log under `build/local-runtime/<timestamp>/`
