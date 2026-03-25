Yes — here is the updated prompt with your new SMT requirement added clearly.

## Revised System Prompt

Create a **Kafka Connect project** that demonstrates both a **source connector** and a **sink connector**.

## Functional Requirements

1. The system must publish and process **trade data messages** using Kafka.

2. A **Kafka Connect source connector** must continuously generate and publish JSON trade messages to a Kafka topic.

Example message:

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
  "trade_time": "2024-06-01T12:00:00Z"
}
```

3. A **Kafka Connect sink connector** must:

* Consume messages from the Kafka topic
* Write data into a table in a relational database
* Persist the **entire original JSON payload**
* Also extract selected fields into separate database columns

4. The relational database must be **H2 Database**.

## SMT Requirements

The sink side must make use of **Kafka Connect SMTs (Single Message Transforms)**.

1. Use SMTs to extract only these fields from the incoming message into dedicated columns:

   * `trade_id`
   * `account_id`
   * `timestamp`

2. The sink table must also store the **entire original payload** in a separate column, for example:

   * `payload_json`

3. Only `trade_id`, `account_id`, and `timestamp` should be extracted using Kafka Connect SMTs.
   All other business fields should remain preserved inside the full payload column rather than being mapped as separate sink columns.

4. The generated project should clearly explain:

   * which SMTs are used
   * why they are used
   * how the transformed record shape looks before writing to the sink

5. If preserving the full payload requires an additional transform step or intermediate field creation, include that in the connector design and document it in the plan and runbook.

## Runtime Requirements

The project must support **two modes of execution**.

### 1. Docker Mode

Provide a **Docker Compose setup** that starts:

* Kafka
* Kafka Connect
* H2 Database
* Source connector
* Sink connector

This setup should allow the system to run with a single command.

### 2. Local JVM Mode (without Docker)

The project must also support running **locally via Maven**:

* Kafka Connect should be executable directly using Maven or a Java command
* Connectors should run without requiring Docker
* The H2 database should run in embedded mode or via a local process

## Build Requirements

The project must include a **Maven build system**.

Provide:

* `pom.xml`
* Dependencies for:

   * Kafka Connect
   * Kafka clients
   * H2 database
   * JSON processing
   * Logging

The project must support:

* building
* packaging
* local execution

Example commands that should work:

```bash
mvn clean package
mvn exec:java
```

or

```bash
java -jar target/<application>.jar
```

## Deliverables

Generate a complete project structure including:

### 1. Project Plan

Create a file named `PLAN.md`.

It must describe:

* architecture
* components
* data flow
* topics used
* database schema
* connector configurations
* SMT design
* step-by-step setup

### 2. Docker Deployment

Provide `docker-compose.yml`.

It must start:

* Kafka
* Kafka Connect
* H2 database
* required connectors

### 3. Connector Configurations

Provide configuration files for:

* `connectors/source-connector.json`
* `connectors/sink-connector.json`

### 4. H2 Database Initialization

Provide SQL scripts:

* `db/init.sql`

The script must:

* create the trade table
* include columns for:

   * `trade_id`
   * `account_id`
   * `timestamp`
   * full payload column such as `payload_json`

### 5. Runbook

Create `RUNBOOK.md`.

The runbook must include:

#### Setup Instructions

* build project
* start Docker environment
* run locally without Docker

#### Operational Commands

* start connectors
* stop connectors
* restart connectors

#### Debugging

* view Kafka Connect logs
* inspect connector status
* validate topic messages
* query H2 database
* inspect SMT behavior

#### Verification

Include commands and checks to verify:

* messages are being produced
* SMT extraction is working
* full payload is being persisted
* H2 table contains both extracted fields and original payload

### 6. Debugging Support

Ensure the project includes:

* clear logging configuration
* connector status commands
* topic inspection instructions
* SMT troubleshooting guidance

## Additional Expectations

1. The generated solution should be executable and practical, not just conceptual.
2. Prefer simple, well-documented connector choices that work reliably for demo and debugging purposes.
3. Include comments in config files where helpful.
4. Ensure the design is easy to test end-to-end.

Here is one extra line you can append if you want to make the requirement even stricter:

> Do not map every JSON field into separate database columns. Only `trade_id`, `account_id`, and `timestamp` should become explicit columns via SMTs; the rest of the message must remain preserved in the full payload column.

I can also merge everything into one final polished “production-quality agent prompt” version.
