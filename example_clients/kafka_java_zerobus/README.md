# Kafka Java clients to Zerobus Ingest

Write to a Delta table from any JVM Kafka client, with configuration only, using the Zerobus Ingest Kafka-compatible endpoint. Zerobus requires an OAuth token scoped to specific tables, and requests it with `resource` and `authorization_details` form fields. Kafka's stock `OAuthBearerLoginCallbackHandler` can't send those, so this folder provides one small reusable login callback handler, `ZerobusOAuthLoginCallbackHandler`, plus two examples that use it.

| Module | What it is |
|---|---|
| [`oauth-handler`](oauth-handler/) | The handler jar. Depends only on the JDK and `kafka-clients` (provided), so it drops into any classpath |
| [`producer`](producer/) | A plain `KafkaProducer` that sends JSON records |
| [`log4j2`](log4j2/) | A Log4j 2 `Kafka` appender that writes application logs to a table |

For Logstash, see [`logstash_kafka_zerobus`](../logstash_kafka_zerobus/). For a Kafka Connect sink that uses the Zerobus SDK instead, see [`kafka_connect_zerobus`](../kafka_connect_zerobus/).

## Prerequisites

- JDK 17+ and Maven 3.8+.
- A Databricks workspace with Zerobus Ingest enabled, the workspace URL and ID, and the Kafka endpoint `<workspace-id>.zerobus.<region>.cloud.databricks.com:9092` (AWS; Azure and GCP hostnames differ, see the [Zerobus Kafka docs](https://docs.databricks.com/ingestion/zerobus-kafka)).
- A service principal (client ID and secret) with `USE CATALOG`, `USE SCHEMA`, `SELECT`, and `MODIFY` on each target table's catalog, schema, and table.
- Existing Unity Catalog tables. The Kafka topic is the full table name, `catalog.schema.table`.

## Build

```bash
mvn verify
```

This runs the unit tests and produces `oauth-handler/target/zerobus-kafka-oauth-handler-1.0.0.jar`, `producer/target/producer.jar`, and `log4j2/target/log4j2.jar` (the last two are runnable fat jars).

The handler compiles against `kafka-clients` 4.1.1 but uses only the long-stable `AuthenticateCallbackHandler` and `OAuthBearerTokenCallback` APIs, so it also works with Kafka clients 3.x.

## Config for any Kafka Java client

Add the handler jar to the classpath, set `ZEROBUS_CLIENT_SECRET` in the client's environment, and set these client properties:

```properties
bootstrap.servers=<workspace-id>.zerobus.<region>.cloud.databricks.com:9092
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.login.callback.handler.class=com.databricks.zerobus.kafka.ZerobusOAuthLoginCallbackHandler
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  clientId="<client-id>" \
  workspaceUrl="https://<workspace-host>" workspaceId="<workspace-id>" \
  tables="<catalog>.<schema>.<table>";

# Required by Zerobus
enable.idempotence=false
compression.type=none
acks=all
```

JAAS options:

| Option | Description |
|---|---|
| `clientId` | Service principal client ID |
| `clientSecret` | Optional. Service principal secret. When omitted, the handler reads the `ZEROBUS_CLIENT_SECRET` environment variable, which keeps the secret out of client configs that tools may log |
| `workspaceUrl` | Workspace URL; the token comes from `<workspaceUrl>/oidc/v1/token` |
| `workspaceId` | Numeric workspace ID, used in the token `resource` |
| `tables` | Comma-separated `catalog.schema.table` list that one token will cover. Produce only to these topics |

Endpoint behavior to know about:

- Only the record **value** is ingested: a UTF-8 JSON object matching the table schema. Keys and headers are ignored.
- `enable.idempotence` must be `false` (the endpoint doesn't support `InitProducerId`). Any nonzero `acks` is a durable acknowledgment.
- Compression isn't supported.
- Connections last about 15 minutes and can't re-authenticate in place; the client reconnects and the handler fetches a fresh token.
- The handler needs no `org.apache.kafka.sasl.oauthbearer.allowed.urls` setting. That property only guards Kafka's built-in HTTP token retriever, which this handler replaces with its own `java.net.http.HttpClient`.

## Producer example

Table:

```sql
CREATE TABLE main.default.air_quality (
  device_name STRING,
  temp INT,
  humidity INT
);
```

Run:

```bash
export ZEROBUS_ENDPOINT=<workspace-id>.zerobus.<region>.cloud.databricks.com:9092
export ZEROBUS_WORKSPACE_URL=https://<workspace-host>
export ZEROBUS_WORKSPACE_ID=<workspace-id>
export ZEROBUS_CLIENT_ID=<client-id>
export ZEROBUS_CLIENT_SECRET=<client-secret>
export ZEROBUS_TABLE=main.default.air_quality
java -jar producer/target/producer.jar
```

It sends five JSON records and blocks on each future, so success means every record was durably acknowledged.

## Log4j 2 example

Table:

```sql
CREATE TABLE main.default.app_logs (
  `timestamp` STRING,
  level STRING,
  logger STRING,
  thread STRING,
  message STRING,
  exception STRING
);
```

`timestamp` is an ISO-8601 string; cast it downstream. `log4j2.xml` uses a `Kafka` appender with `JsonTemplateLayout`, and `ZerobusLogTemplate.json` produces exactly the columns above (`exception` is omitted when empty). Run with the same environment variables, with `ZEROBUS_TABLE=main.default.app_logs`:

```bash
java -jar log4j2/target/log4j2.jar
```

Notes:

- `org.apache.kafka` loggers are routed to the console with `additivity="false"`. Without it, the Kafka client's own logs would flow into the Kafka appender and recurse.
- `syncSend="false"` keeps logging calls off the network path. Set `syncSend="true"` if you need to know each event was acknowledged.
- The appender is planned for removal in Log4j 3. The same handler config works for any replacement that wraps a Kafka producer.
- Log4j prints the appender's properties, including `sasl.jaas.config`, in its "Unable to write to Kafka" error. That's why `log4j2.xml` leaves `clientSecret` out and the handler reads `ZEROBUS_CLIENT_SECRET` instead.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Errors mentioning `InitProducerId` or idempotence | Set `enable.idempotence=false` |
| Batches rejected | Set `compression.type=none` |
| `TOPIC_AUTHORIZATION_FAILED` | The topic isn't listed in `tables`, or the service principal lacks `USE CATALOG`, `USE SCHEMA`, `SELECT`, `MODIFY` |
| `Zerobus token request ... failed: HTTP 4xx` | The message includes the response body. Check client ID and secret, `workspaceUrl`, and `workspaceId` |
| Records not appearing | The JSON must match the table schema; extra or mistyped fields are rejected |
| `Missing required JAAS option` | A JAAS option is absent or blank (for the secret, also check `ZEROBUS_CLIENT_SECRET`) |

## Tests

`mvn verify` runs JUnit tests against a local mock token endpoint. They check the Basic auth header, every form field including `authorization_details` for several tables, token lifetime, the failure path, option validation, the secret's environment fallback, and that a real `KafkaProducer` loads the class by name and calls the endpoint. They don't contact Databricks, so a run against a real workspace is the final check.
