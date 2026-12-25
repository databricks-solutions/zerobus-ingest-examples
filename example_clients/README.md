# Example Clients

Reusable reference implementations of Zerobus Ingest clients. Each example client demonstrates how to connect a specific protocol or data source to Zerobus, providing a foundation users can take and build upon.

## What belongs here

An example client is a **focused, minimal integration** between a data source or protocol and Zerobus Ingest. Unlike demos, these are not full end-to-end showcases — they are building blocks that handle the ingestion side and leave downstream consumption to the user.

### Expected structure

Each example client lives in its own directory under `example_clients/` and should try follow this layout:

```
example_clients/<client_name>/
├── README.md                  # Overview, setup, configuration, usage, protocol details
├── config.example.toml        # Example configuration (never commit real credentials)
├── requirements.txt           # Dependencies (or go.mod, package.json, etc.)
├── src/                       # Client source code
│   ├── client.py              # Core client implementation
│   └── ...
├── scripts/                   # Helper scripts (table setup, auth bootstrap, etc.)
└── tests/                     # Tests or validation scripts
```

### Guidelines

- **Minimal and focused**: Each client should do one thing well — bridge a specific protocol or source to Zerobus. Avoid bundling visualization, analysis, or app code.
- **Language flexibility**: Clients can be written in any language appropriate for the protocol (Python, Go, Java, etc.). Include clear dependency and build instructions.
- **Configuration**: Provide an example config file with placeholder values. Document every configuration option in the README. Never commit real credentials or endpoints.
- **Authentication examples**: Show how to authenticate with both Zerobus (OAuth/service principal) and the upstream data source. Reference the Databricks docs for service principal setup.
- **Error handling and resilience**: Demonstrate production-ready patterns — retries with backoff, graceful shutdown, connection recovery. These are templates users will build on.
- **Schema documentation**: Document the schema of data being sent to Zerobus, including field names, types, and any conventions.
- **README structure**: Each client README should include:
  - Overview of the protocol/source and why you'd use this client
  - Prerequisites (dependencies, accounts, access)
  - Configuration reference
  - Quick start / usage instructions
  - Schema of ingested data
  - How to extend or customize

### Example Client vs. Demo

If your contribution is a **complete, narrative-driven showcase** with data generation, ingestion, visualization, and analysis (e.g., a marine telemetry race simulation), it belongs in [`demos/`](../demos/) instead. Example clients are composable building blocks; demos are end-to-end stories.

## Clients in this repo

| Client | Protocol / Source | Language | Description |
|--------|-------------------|----------|-------------|
| [`salesforce_zerobus`](salesforce_zerobus/) | Salesforce Pub/Sub API | Python, Go | Subscribes to Salesforce Change Data Capture events and forwards to Zerobus |
| [`github_zerobus_sdp_ocsf`](github_zerobus_sdp_ocsf/) | GitHub Events API | Spark - Python, SQL | Zerobus + SDP integration and Cyber Lakehouse OCSF Medallion Architecture |
| [`syslog-ng-zerobus`](syslog-ng-zerobus/) | syslog (Unix socket / OTLP) | Python, syslog-ng config | Forwards syslog-ng log streams to a Delta table via OTLP/gRPC with automatic OAuth2 token management |
| [`opcua_zerobus`](opcua_zerobus/) | OPC UA | Python | Streams OPC UA telemetry to Zerobus with simple (direct) and advanced (RabbitMQ-buffered) architectures |
| [`unified_ot_zerobus`](unified_ot_zerobus/) | OPC UA, MQTT, Modbus | Python | Multi-protocol OT/IoT bridge with normalization, backpressure, and optional Web UI; forwards to Zerobus ([upstream](https://github.com/pravinva/unified-ot-zerobus-connector)) |
| [`sparkplug_zerobus`](sparkplug_zerobus/) | Sparkplug B (MQTT) | Python | One row per Sparkplug message (Tahu JSON); primary host with store and forward, confirmed writes, write-ahead log, NBIRTH procedure call, optional Web UI ([upstream](https://github.com/nickconnors/sparkplug-zerobus-connector)) |
| [`debezium_zerobus`](debezium_zerobus/) | SQL Server CDC via Debezium Server | SQL, Docker Compose, Bash | Streams database change events straight into Delta tables through the `databricks-zerobus` sink, with no message broker in between |
| [`vector_zerobus`](vector_zerobus/) | Logs, metrics and traces via Vector | Python (FastAPI, OpenTelemetry), Vector config (YAML, VRL), Docker Compose | A dice-roll app sends OpenTelemetry logs, metrics and traces to Vector, which writes each signal to its own Delta table through Vector's native `databricks_zerobus` sink, with a dead-letter route for bad events |
| [`filament_zerobus`](filament_zerobus/) | PostgreSQL (full snapshots and CDC) via Filament | Docker Compose, SQL, Bash | Replicates PostgreSQL tables into Delta tables with Filament's native `databrickszerobus` sink, running Filament's server, control plane and `-libc` worker with PostgreSQL and NATS JetStream |
| [`telegraf_zerobus`](telegraf_zerobus/) | Host and app metrics via Telegraf | Python (FastAPI), Telegraf config (TOML) | A dice-roll app sends metrics through Telegraf's OpenTelemetry output to Zerobus Ingest's OTLP metrics endpoint, which writes them to a Delta table, with no message bus in between |
| [`mqtt_node_red_zerobus`](mqtt_node_red_zerobus/) | MQTT 5 (Node-RED `mqtt out` node) | Node-RED flow (JSON), SQL, Bash | Publishes JSON records from a Node-RED flow to a Delta table through the Zerobus Ingest MQTT 5 endpoint, with OAuth token refresh and a required rescue column for records that don't match the table |
| [`kafka_java_zerobus`](kafka_java_zerobus/) | Kafka protocol (Zerobus Kafka-compatible endpoint) | Java (Maven) | A reusable SASL/OAUTHBEARER login callback handler for Zerobus table-scoped tokens, with a plain `KafkaProducer` and a Log4j 2 Kafka appender example |
| [`logstash_kafka_zerobus`](logstash_kafka_zerobus/) | Kafka protocol via Logstash `kafka` output | Logstash config | Writes Logstash events to a Delta table with the stock Kafka output plugin plus the Zerobus login callback handler jar |
| [`zerobus_mock_server`](zerobus_mock_server/) | Test double for Zerobus Ingest | Python (FastAPI, gRPC), Java, TypeScript, Go, Rust, C++, .NET, Docker Compose | Mock server of the REST and gRPC ingest APIs (JSON, protobuf, Arrow Flight, Avro) with in-memory tables and a read-back API for integration tests, plus mock SDK libraries for unit tests, sharing eleven deterministic failure scenarios |
| [`mqtt_mqttjs_zerobus`](mqtt_mqttjs_zerobus/) | MQTT 5 via MQTT.js | JavaScript (Node.js) | A dice-roll simulator publishes JSON records over MQTT 5 to Delta tables through the Zerobus Ingest MQTT endpoint, with a new OAuth token on every connection |
| [`mqtt_paho_python_zerobus`](mqtt_paho_python_zerobus/) | MQTT v5 via Eclipse Paho | Python | A dice-roll publisher sends JSON records over MQTT to the Zerobus Ingest MQTT endpoint, reconnecting with a fresh OAuth token and tracking PUBACKs |
| [`mqtt_paho_java_zerobus`](mqtt_paho_java_zerobus/) | MQTT v5 (Eclipse Paho Java) | Java | Publishes JSON sensor readings from a Java simulator over MQTT v5 to a Delta table through the Zerobus Ingest MQTT endpoint, with a required rescue column for records that don't match the table |
| [`logstash_zerobus`](logstash_zerobus/) | Logstash events (output plugin) | Ruby, Logstash config | Writes Logstash events to one Delta table through the Zerobus Ingest REST API with a table-scoped OAuth token, with a rescue column for records that do not match the table |
| [`langchain_openinference_zerobus`](langchain_openinference_zerobus/) | LangChain and LangGraph agent traces via OpenInference | Python, Collector config | A LangChain agent instrumented with Arize's OpenInference instrumentor sends its traces through the OpenTelemetry Collector's `oauth2client` extension to a Zerobus Ingest spans table, with no token code in the agent |
| [`kafka_connect_zerobus`](kafka_connect_zerobus/) | Kafka topics via Kafka Connect | Java (Kafka Connect sink), Docker Compose, SQL | A sink connector that writes Kafka records to Delta tables through Zerobus Ingest (JSON or Arrow), with routing, auto-create, additive schema evolution, a dead-letter table and at-least-once delivery |
| [`litellm_zerobus`](litellm_zerobus/) | LLM Gateway request logs via LiteLLM | Python (FastAPI), LiteLLM config (YAML), Docker Compose | A dice-roll app calls the LiteLLM Gateway, whose built-in `zerobus` callback logs each request, success or failure, to a Delta table through Zerobus Ingest |
| [`openlit_zerobus`](openlit_zerobus/) | OpenLIT (LangChain auto-instrumentation) | Python, OpenTelemetry Collector config (YAML) | Traces and metrics from an LLM app go through the Collector's `oauth2client` extension to two Delta tables; offline fake chat model |
| [`google_adk_zerobus`](google_adk_zerobus/) | Google ADK agent traces (built-in OpenTelemetry) | Python, OpenTelemetry Collector config | A Google ADK agent with a fake model sends its built-in OpenTelemetry spans through the OpenTelemetry Collector's `oauth2client` extension to a Zerobus Ingest spans table |
| [`llamaindex_zerobus`](llamaindex_zerobus/) | LlamaIndex (RAG query engine, OpenTelemetry) | Python, OpenTelemetry Collector config (YAML) | Query-engine spans go through the Collector's `oauth2client` extension to one Delta table; MockLLM and MockEmbedding, no keys |

## Planned Clients

| Client | Protocol / Source | Language | Description |
|--------|-------------------|----------|-------------|
| `mqtt_client` | MQTT | TBD | Bridges MQTT broker messages to Zerobus Ingest |
