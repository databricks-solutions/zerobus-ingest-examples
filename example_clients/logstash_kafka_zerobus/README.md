# Logstash Kafka output to Zerobus Ingest

Send Logstash events to a Delta table through the Zerobus Ingest Kafka-compatible endpoint, using the stock `kafka` output plugin and **configuration only**. The one extra piece is a small jar, `zerobus-kafka-oauth-handler`, from [`kafka_java_zerobus`](../kafka_java_zerobus/). It fetches the table-scoped OAuth token that Zerobus requires, which Kafka's built-in OAuth handler can't request.

If you would rather not use the Kafka protocol, [`logstash_zerobus`](../logstash_zerobus/) is a custom Logstash output that calls the Zerobus REST API instead.

## Prerequisites

- Logstash with `logstash-integration-kafka` **11.6.1 or later**. 11.6.0 added `sasl_login_callback_handler_class`; 11.6.1 added `sasl_iam_jar_paths`, which this example uses to load the handler jar.
- The handler jar. From `../kafka_java_zerobus`, run `mvn -pl oauth-handler package` (JDK 17+) and copy `oauth-handler/target/zerobus-kafka-oauth-handler-1.0.0.jar` to the Logstash host.
- A Databricks workspace with Zerobus Ingest enabled, a service principal (client ID and secret), and a Unity Catalog table. The service principal needs `USE CATALOG`, `USE SCHEMA`, `SELECT`, and `MODIFY` on the table's catalog, schema, and table.
- The Kafka endpoint, `<workspace-id>.zerobus.<region>.cloud.databricks.com:9092` on AWS. Azure and GCP hostnames differ; see the [Zerobus Kafka docs](https://docs.databricks.com/ingestion/zerobus-kafka).

## Configuration

`pipeline.example.conf` is a complete pipeline. Set these environment variables (or use the Logstash keystore) instead of putting values in the file:

| Variable | Description |
|---|---|
| `ZEROBUS_ENDPOINT` | Kafka bootstrap server, `host:9092` |
| `ZEROBUS_WORKSPACE_URL` | Workspace URL, for example `https://dbc-a1b2c3d4-e5f6.cloud.databricks.com` |
| `ZEROBUS_WORKSPACE_ID` | Numeric workspace ID |
| `ZEROBUS_CLIENT_ID`, `ZEROBUS_CLIENT_SECRET` | Service principal credentials. The handler reads `ZEROBUS_CLIENT_SECRET` itself, so the secret isn't in the pipeline config. Logstash must run with it set |
| `ZEROBUS_TABLE` | `catalog.schema.table`; also the Kafka topic. For several tables, set `tables` in the JAAS string to a comma-separated list |

Points that matter:

- **`acks => "1"` is required.** The plugin has no `enable.idempotence` option, and Kafka turns idempotence on implicitly when `acks` is `all`. Zerobus doesn't support idempotent producers, so `acks => "all"` breaks. Zerobus treats any nonzero `acks` as a durable acknowledgment, so `1` loses nothing.
- **`compression_type => "none"`** is required; the endpoint rejects compressed batches.
- **`codec => json`** sends each event as a UTF-8 JSON object. Zerobus ingests only the record value, and the JSON must match the table schema. Logstash adds `@timestamp`, `@version`, `host`, and `event` fields to events, and Zerobus rejects fields the table doesn't have. The sample pipeline drops them with a `mutate` filter. Keep them instead by adding matching columns.
- Keys and headers are ignored by Zerobus.

## Table schema

`sql/create_table.sql` creates the table for the sample pipeline:

```sql
CREATE TABLE IF NOT EXISTS main.default.air_quality (
  device_name STRING,
  temp INT,
  humidity INT
);
```

## Quick start

1. Create the table and grant the service principal the privileges above.
2. Build the handler jar and set the paths in `sasl_iam_jar_paths`.
3. Export the environment variables, then run `bin/logstash -f pipeline.example.conf`.
4. Query the table to see the five generated rows.

## How the handler jar gets on the classpath

The `kafka` output calls `require` on every path in `sasl_iam_jar_paths` while it builds the producer properties (`set_sasl_config` in `lib/logstash/plugin_mixins/kafka/common.rb`), before the producer is created. The option is documented for AWS MSK IAM jars, which use the same mechanism with a custom login or client callback handler, so a custom `sasl_login_callback_handler_class` loaded this way follows the documented pattern. Sources: [`common.rb`](https://github.com/logstash-plugins/logstash-integration-kafka/blob/main/lib/logstash/plugin_mixins/kafka/common.rb) and the plugin [CHANGELOG](https://github.com/logstash-plugins/logstash-integration-kafka/blob/main/CHANGELOG.md) (11.6.1).

**Not yet run against a live Logstash.** The handler itself is tested with a real Kafka producer; loading it through `sasl_iam_jar_paths` follows the documented MSK IAM pattern. If the handler class isn't found at startup, check the jar path first.

## Troubleshooting

- `ClassNotFoundException` for the handler: check the jar path and that Logstash can read it.
- `UnsupportedVersionException` / idempotence errors: `acks` is not `"1"`.
- `TOPIC_AUTHORIZATION_FAILED`: the table in `topic_id` isn't covered by `tables` in the JAAS string, or the service principal lacks table privileges.
- `Missing JAAS option 'clientSecret'`: Logstash isn't running with `ZEROBUS_CLIENT_SECRET` set.
- Records rejected: the JSON doesn't match the table schema (extra Logstash fields are the usual cause).

## Customize

Change `input` and add `filter` blocks freely; only the `output.kafka` block is Zerobus-specific. To cover more tables, list them in `tables` and use a conditional or `topic_id => "%{[@metadata][table]}"`.
