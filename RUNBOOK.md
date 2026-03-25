# Runbook

## Setup Instructions

### Build

```bash
mvn -Dmaven.repo.local=.m2/repository package
```

Build outputs:

- Thin plugin jar:
  - `target/kafka-connect-trades-demo-1.0.0.jar`
- Local runner jar:
  - `target/kafka-connect-trades-demo-1.0.0-runner.jar`
- Connect plugin directory:
  - `target/connect-plugin/`

### Start Docker environment

```bash
docker compose up --build
```

This starts Kafka, Kafka Connect, H2, and automatically registers:

- `trade-source`
- `trade-sink`

### Run locally without Docker

Verified local path:

```bash
mvn -q -Dmaven.repo.local=.m2/repository compile exec:java
```

Alternative Java command after packaging:

```bash
java -jar target/kafka-connect-trades-demo-1.0.0-runner.jar
```

This local mode:

- starts a local Kafka broker process
- creates topic `trade-events`
- initializes H2 from [`db/init.sql`](/Users/mohannarayanaswamy/git/kafka_connecrt/db/init.sql)
- writes 10 transformed records into H2
- prints the persisted rows and broker log path

Optional full local Connect worker command:

```bash
mvn -Dmaven.repo.local=.m2/repository exec:java \
  -Dexec.mainClass=org.apache.kafka.connect.cli.ConnectDistributed \
  -Dexec.args="config/connect-distributed.properties"
```

Use that mode only when you already have local Kafka and H2 endpoints available and want a real standalone worker process rather than the verified in-process harness.

## Operational Commands

### Start connectors

Docker mode registers them automatically. To register or re-register manually:

```bash
curl -X PUT http://localhost:8083/connectors/trade-source/config \
  -H "Content-Type: application/json" \
  --data @connectors/source-connector.json
```

```bash
curl -X PUT http://localhost:8083/connectors/trade-sink/config \
  -H "Content-Type: application/json" \
  --data @connectors/sink-connector.json
```

### Stop connectors

```bash
curl -X DELETE http://localhost:8083/connectors/trade-source
```

```bash
curl -X DELETE http://localhost:8083/connectors/trade-sink
```

### Restart connectors

```bash
curl -X POST http://localhost:8083/connectors/trade-source/restart
```

```bash
curl -X POST http://localhost:8083/connectors/trade-sink/restart
```

## Debugging

### View Kafka Connect logs

```bash
docker compose logs -f connect
```

### Inspect connector status

```bash
curl http://localhost:8083/connectors/trade-source/status
```

```bash
curl http://localhost:8083/connectors/trade-sink/status
```

### Validate topic messages

If Kafka is running in Docker:

```bash
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic trade-events \
  --from-beginning
```

### Query H2 database

Docker mode:

```bash
docker compose exec h2 java -cp /opt/h2/h2.jar org.h2.tools.Shell \
  -url jdbc:h2:tcp://localhost:1521//opt/h2-data/trades \
  -user sa \
  -sql 'SELECT trade_id, account_id, "timestamp", payload_json FROM trades'
```

Local JVM mode:

```bash
java -cp .m2/repository/com/h2database/h2/2.2.224/h2-2.2.224.jar org.h2.tools.Shell \
  -url jdbc:h2:file:./build/local-runtime/<timestamp>/h2/trades \
  -user sa \
  -sql 'SELECT trade_id, account_id, "timestamp", payload_json FROM trades'
```

### Inspect SMT behavior

The SMT chain is configured in [`connectors/sink-connector.json`](/Users/mohannarayanaswamy/git/kafka_connecrt/connectors/sink-connector.json):

- `PreservePayloadJson` creates `payload_json`
- `ProjectTradeColumns` trims the record down to the allowed extracted fields plus `payload_json`

For local JVM verification, the runner prints the final persisted rows, which confirms the projected columns and preserved payload.

### Check broker logs in local mode

The local runner prints a broker log file path under:

- `build/local-runtime/<timestamp>/broker.log`

## Verification

### Verify messages are being produced

Use the console consumer command above and confirm JSON trade messages appear on `trade-events`.

### Verify SMT extraction is working

Query H2 and confirm the table contains:

- `trade_id`
- `account_id`
- `"timestamp"`

with the expected values populated from the Kafka record.

### Verify full payload is being persisted

Confirm `payload_json` contains business fields that are not mapped into separate columns, such as:

- `symbol`
- `price`
- `quantity`
- `message_type`
- `trade_time`

### Verify local execution

The verified local command is:

```bash
mvn -q -Dmaven.repo.local=.m2/repository compile exec:java
```

Expected outcome:

- 10 rows inserted into H2
- printed records showing extracted fields plus `payload_json`
- broker log path emitted at the end
