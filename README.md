# Zerobus Ingest Examples


Welcome to the world of streamlined ingestion!
In this repo, you will find examples and demos of Zerobus Ingest, a push-based API that streamlines streaming ingestion into the Lakehouse.

* Learn more [here](https://docs.databricks.com/aws/en/ingestion/zerobus-overview)
* This repository is not for Zerobus Ingest SDKs, view the SDKs [here](https://github.com/databricks/zerobus-sdk)

## Repository Structure

| Folder | Description |
|--------|-------------|
| [`demos/`](./demos/) | Fully encapsulated, end-to-end examples that showcase Zerobus Ingest in action. Each demo highlights a particular pattern or industry use case and includes everything needed to deploy and run independently. |
| [`example_clients/`](./example_clients/) | Reusable reference implementations of Zerobus Ingest clients. Each example client demonstrates how to connect a specific protocol or data source to Zerobus, providing a foundation users can take and build upon. |
| [`observability/`](./observability/) | Databricks Asset Bundles for monitoring and observability. Deploy dashboards and alerting tools that surface Zerobus Ingest health and throughput data from system tables. |

## Demos
* [Data Drifter Regatta](./demos/data_drifter/) - Real-time sailboat race tracking with marine telemetry (SDK/gRPC + REST API)

## Example Clients
* [Salesforce Zerobus](./example_clients/salesforce_zerobus/) - Stream Salesforce CDC events to Delta tables via the Pub/Sub API (Python & Go)
* [GitHub Zerobus SDP OCSF](./example_clients/github_zerobus_sdp_ocsf/) - Push GitHub public events via Zerobus + SDP integration following Cyber Lakehouse OCSF Medallion Architecture blueprint
* [syslog-ng Zerobus](./example_clients/syslog-ng-zerobus/) - Forward syslog-ng log streams to a Delta table via OTLP/gRPC with automatic OAuth2 token management
* [OPC UA Zerobus](./example_clients/opcua_zerobus/) - Stream OPC UA telemetry to Delta tables with simple (direct) and advanced (RabbitMQ-buffered) architectures
* [Unified OT Zerobus](./example_clients/unified_ot_zerobus/) - Multi-protocol OT/IoT connector (OPC UA, MQTT, Modbus) with optional Web UI and Zerobus routing ([upstream source](https://github.com/pravinva/unified-ot-zerobus-connector))
* [Sparkplug B Zerobus](./example_clients/sparkplug_zerobus/) - Write every Sparkplug B message (e.g. Ignition MQTT Transmission) to a Delta table as Tahu JSON, as the edges' primary host (store and forward) or a plain subscriber, with confirmed writes and a write-ahead log ([upstream source](https://github.com/nickconnors/sparkplug-zerobus-connector))
* [Debezium Zerobus](./example_clients/debezium_zerobus/) - Replicate SQL Server change data capture into Delta tables using Debezium Server's native Zerobus sink, with no Kafka or Connect cluster
* [Vector Zerobus](./example_clients/vector_zerobus/) - Send an app's OpenTelemetry logs, metrics and traces through Vector into Delta tables with its native `databricks_zerobus` sink, with no message bus in between
* [Filament Zerobus](./example_clients/filament_zerobus/) - Replicate PostgreSQL tables into Delta tables with Filament's native Zerobus sink, as full copies and as CDC change history, from one Docker Compose stack
* [Telegraf Zerobus](./example_clients/telegraf_zerobus/) - Send Telegraf host metrics and an app's dice-roll metrics to Delta tables through its OpenTelemetry output and Zerobus Ingest's OTLP endpoint, with no message bus in between
* [Node-RED MQTT Zerobus](./example_clients/mqtt_node_red_zerobus/) - Publish JSON records from a Node-RED flow to a Delta table through the Zerobus Ingest MQTT 5 endpoint, with a required rescue column for records that don't match the table and no message bus in between
* [GenAI Agent Zerobus](./example_clients/genai_agent_zerobus/) - Ship a Python GenAI agent's OpenTelemetry traces, logs, and metrics into Delta tables via Zerobus, then view them as agentic traces in MLflow (LangChain example + drop-in exporter)
* [Zerobus Mock Server](./example_clients/zerobus_mock_server/) - A local test double for Zerobus Ingest: a mock server (REST and gRPC; JSON, protobuf, Arrow Flight and Avro) for integration tests, and in-process mock libraries for Python, Java, TypeScript, Go, Rust, C++ and .NET unit tests, sharing eleven deterministic failure scenarios
* [MQTT.js Zerobus](./example_clients/mqtt_mqttjs_zerobus/) - Publish a Node.js app's JSON records with MQTT.js to Delta tables through the Zerobus Ingest MQTT endpoint, with a new OAuth token on every connection
* [Paho MQTT Zerobus](./example_clients/mqtt_paho_python_zerobus/) - Publish JSON records from a long-running Python Paho MQTT client to a Delta table through the Zerobus Ingest MQTT endpoint, with a new token on each reconnect and PUBACK tracking (Python)
* [Eclipse Paho Java Zerobus](./example_clients/mqtt_paho_java_zerobus/) - Publish JSON sensor readings over MQTT v5 from a Java app to a Delta table through the Zerobus Ingest MQTT endpoint, with a required rescue column for records that don't match the table
* [Logstash Zerobus](./example_clients/logstash_zerobus/) - Write Logstash events to a Delta table through a Zerobus output plugin that gets a table-scoped OAuth token, with a rescue column for records that do not match the table
* [LangChain OpenInference Zerobus](./example_clients/langchain_openinference_zerobus/) - Send a LangChain or LangGraph agent's OpenInference traces into a Delta table through the OpenTelemetry Collector and Zerobus Ingest, with no token code in the agent
* [Kafka Connect Zerobus](./example_clients/kafka_connect_zerobus/) - A Kafka Connect sink connector that writes topics to Delta tables through Zerobus Ingest: typed or envelope tables, topic regex and fan-out, auto-created tables, additive schema evolution, a dead-letter table, and at-least-once delivery
* [Kafka Java clients](./example_clients/kafka_java_zerobus/) - Write to a Delta table from any JVM Kafka client (plain producer, Log4j 2 Kafka appender) through the Kafka-compatible endpoint, using one reusable SASL/OAUTHBEARER login callback handler and configuration only
* [Logstash Kafka output](./example_clients/logstash_kafka_zerobus/) - Send Logstash events to a Delta table with the stock `kafka` output plugin and the same login callback handler, with no custom plugin
* [LiteLLM Zerobus](./example_clients/litellm_zerobus/) - Log every LiteLLM Gateway request (model, status, tokens, cost, caller, prompt and response) to a Delta table with LiteLLM's built-in `zerobus` callback, with no collector or message bus in between
* [OpenLIT Zerobus](./example_clients/openlit_zerobus/) - Send OpenLIT traces and metrics from a LangChain app to Delta tables through the OpenTelemetry Collector, which gets and refreshes the OAuth token
* [Google ADK Zerobus](./example_clients/google_adk_zerobus/) - Send a Google Agent Development Kit (ADK) agent's built-in OpenTelemetry traces into a Delta table through the OpenTelemetry Collector and Zerobus Ingest, with no token code in the agent
* [LlamaIndex Zerobus](./example_clients/llamaindex_zerobus/) - Send LlamaIndex query-engine spans to Delta tables via Zerobus, through the OpenTelemetry Collector (which gets and refreshes the OAuth token); runs offline with mock models

*Coming soon* - MQTT and more.

## Observability
* [Zerobus Ingest Monitoring Dashboard](./observability/zerobus_ingest_monitoring_dashboard/) - AI/BI dashboard deployed as a DAB that surfaces stream health, ingest throughput, error rates, and protocol distribution from `system.lakeflow` system tables

## How to get help

Databricks support doesn't cover this content. For questions or bugs, please open a GitHub issue and the team will help on a best effort basis.


## License

&copy; 2025 Databricks, Inc. All rights reserved. The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).  All included or referenced third party libraries are subject to the licenses set forth below.

| library                                | description             | license    | source                                              |
|----------------------------------------|-------------------------|------------|-----------------------------------------------------|
