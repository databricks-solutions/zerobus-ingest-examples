# Zerobus Ingest exporter for the OpenTelemetry Collector

This example is a prototype OpenTelemetry Collector exporter, `zerobus`, that writes traces, logs, and metrics into Unity Catalog Delta tables through Zerobus Ingest. It ships with a minimal Collector distribution, `otelcol-zerobus`, built with the OpenTelemetry Collector Builder (OCB). The exporter writes one row per span, log record, and metric data point into the three OpenTelemetry tables that Databricks documents, over the Zerobus pure-Go SDK's gRPC streams.

## Overview

You configure one `zerobus` exporter with one service principal and one table per signal. For each table, the exporter gets an OAuth token scoped to that table and caches it. The SDK asks for the token when it opens or recovers a stream, and the exporter gets a new one when the cached token is within 5 minutes of expiry or after an authentication error. It maps each OpenTelemetry record to a row of the documented table schema and writes it as a protobuf record over a stream. An export succeeds only after Zerobus confirms that the batch is durable.

Use this example to try the exporter, build it into your own Collector distribution, or review it as a starting point for a component proposal to OpenTelemetry Collector Contrib. The component's stability is `development`: its configuration and behavior can change.

The folder holds:

- `zerobusexporter/`: the exporter, a Go module in Collector Contrib's component layout, with its own [README](zerobusexporter/README.md).
- `builder-config.yaml`: the OCB manifest for `otelcol-zerobus`, with the OpenTelemetry Protocol (OTLP) receiver, the batch processor, and the `zerobus` and `debug` exporters.
- `Dockerfile`: builds `otelcol-zerobus` and runs it on a distroless base image, with both base images pinned by digest.
- `config.example.yaml` and `.env.example`: the Collector configuration and its variables, placeholders only.
- `sql/create_tables.sql`: the three tables and their grants.
- `scripts/send_test_data.sh`: sends one span, one log record, and three metric data points over OTLP/HTTP.
- `DESIGN.md`: the design, written as a component proposal, and `CONTRIBUTING-UPSTREAM.md`: the steps and the open gaps for proposing it to OpenTelemetry Collector Contrib.

## Prerequisites

- A Databricks workspace in a region that supports Zerobus Ingest. To find the workspace URL and the Zerobus Ingest endpoint, see [Get your workspace URL and Zerobus Ingest endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint). The host formats differ by cloud. The placeholders in this folder show the AWS format.
- A Unity Catalog catalog and schema where you can create tables, and a SQL warehouse or notebook to run `sql/create_tables.sql`.
- A service principal with a client ID and an OAuth secret. The client ID is the value the workspace UI shows as the service principal's **Application ID** ([Step 1: Create an OAuth secret](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m#create-secret)). The OAuth secret needs the `all-apis` scope ([Scoped OAuth secrets](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m#scoped-oauth)). The service principal needs `USE CATALOG`, `USE SCHEMA`, and `MODIFY` and `SELECT` on each table. `ALL PRIVILEGES` isn't enough ([Create a service principal and grant permissions](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#create-a-service-principal-and-grant-permissions)).
- Docker on a Linux host. The Quick start runs the Collector with host networking, so its OTLP receiver listens on `127.0.0.1` of the host. The image build downloads Go modules from `proxy.golang.org` unless you set another proxy.
- `bash`, `curl`, `date`, and `od` for `scripts/send_test_data.sh`.
- Go 1.27.5 only if you build or test the module outside Docker ([How to extend](#how-to-extend)).

## Configuration reference

`config.example.yaml` reads these variables with `${env:...}`. Copy `.env.example` to `.env` and set them:

| Variable | Value |
| :---- | :---- |
| `ZEROBUS_SERVER_ENDPOINT` | The Zerobus Ingest endpoint with `https://`, for example `https://<workspace-id>.zerobus.<region>.cloud.databricks.com` |
| `DATABRICKS_WORKSPACE_URL` | The workspace URL, for example `https://<databricks-instance>.cloud.databricks.com`. The exporter gets tokens from `<workspace-url>/oidc/v1/token` |
| `DATABRICKS_CLIENT_ID` | The service principal's client ID |
| `DATABRICKS_CLIENT_SECRET` | The service principal's OAuth secret |
| `ZEROBUS_SPANS_TABLE` | The spans table, `<catalog>.<schema>.<prefix>_otel_spans` |
| `ZEROBUS_LOGS_TABLE` | The logs table, `<catalog>.<schema>.<prefix>_otel_logs` |
| `ZEROBUS_METRICS_TABLE` | The metrics table, `<catalog>.<schema>.<prefix>_otel_metrics` |

`config.example.yaml` has:

- One `otlp` receiver, with gRPC on `127.0.0.1:4317` and HTTP on `127.0.0.1:4318`.
- One `batch` processor.
- One `zerobus` exporter with the endpoint, the workspace URL, the service principal's client ID and OAuth secret, and one table per signal.
- A traces, a logs, and a metrics pipeline, each from `otlp` through `batch` to `zerobus`.

Every other exporter key (stream options, `timeout`, `sending_queue`, and `retry_on_failure`) keeps its default. The [exporter README](zerobusexporter/README.md#configuration) lists every key with its default.

## Quick start

1. Clone the repository and go to this folder:

   ```bash
   git clone https://github.com/databricks-solutions/zerobus-ingest-examples
   cd zerobus-ingest-examples/example_clients/otel_zerobus_exporter
   ```

2. Create the tables. In `sql/create_tables.sql`, replace `<catalog>.<schema>.<prefix>` with your catalog, schema, and table name prefix, and `<service-principal-uuid>` with the service principal's client ID. Then run the statements in a SQL editor or notebook. The `CREATE TABLE` statements are the ones on [Create target tables in Unity Catalog](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#create-target-tables-in-unity-catalog). Zerobus Ingest doesn't create tables, so create them before you start the Collector.

3. Create `.env` from the template, then set each variable from the [Configuration reference](#configuration-reference):

   ```bash
   cp .env.example .env
   ```

4. Build the image. The build runs OCB and takes a few minutes:

   ```bash
   docker build --network host -t otelcol-zerobus:0.1.0 .
   docker run --rm otelcol-zerobus:0.1.0 --version
   ```

   The second command prints `otelcol-zerobus version 0.1.0`. To download Go modules through another module proxy, add `--build-arg GOPROXY=<go-module-proxy-url>` to `docker build`.

5. Start the Collector:

   ```bash
   docker run -d --name otelcol-zerobus --network host --env-file .env otelcol-zerobus:0.1.0
   docker logs otelcol-zerobus 2>&1 | grep 'Everything is ready'
   ```

   The log line `Everything is ready. Begin running and processing data.` means that the receiver is listening on `127.0.0.1:4317` and `127.0.0.1:4318`. If `grep` prints nothing, wait a few seconds and run `docker logs` again.

   The log also has one `Pipeline has both a batch processor and an exporter with batching enabled` warning per pipeline. It is expected: `config.example.yaml` keeps the `batch` processor, and the exporter's sending queue batches too. To batch only in the exporter, remove `batch` from the pipelines.

6. Send test data. Pick a service name, such as `zerobus-quickstart`, and pass it to the script:

   ```bash
   scripts/send_test_data.sh <service-name>
   ```

   The script sends one span, one log record, and three metric data points (a gauge, a sum, and a histogram). It prints one line per signal, and each line ends with `{"partialSuccess":{}} HTTP 200`.

7. Check the exporter's own metrics. The Collector serves them on `localhost:8888`:

   ```bash
   curl -s http://localhost:8888/metrics | grep -E '^otelcol_exporter_(sent|send_failed)_|^otelcol_exporter_zerobus_'
   ```

   Expect `otelcol_exporter_sent_spans` 1, `otelcol_exporter_sent_log_records` 1, and `otelcol_exporter_sent_metric_points` 3, each with the `exporter="zerobus"` label. These counters include records that the exporter didn't send because they break a documented rejection rule. `otelcol_exporter_zerobus_rejected_items` counts those records, by signal and reason. It shows up only after the exporter rejects a record.

8. Query the tables. Rows can take a minute or two to appear:

   ```sql
   SELECT 'spans' AS signal, count(*) AS row_count FROM <catalog>.<schema>.<prefix>_otel_spans WHERE service_name = '<service-name>'
   UNION ALL
   SELECT 'logs', count(*) FROM <catalog>.<schema>.<prefix>_otel_logs WHERE service_name = '<service-name>'
   UNION ALL
   SELECT 'metrics', count(*) FROM <catalog>.<schema>.<prefix>_otel_metrics WHERE service_name = '<service-name>';
   ```

   The result is 1 span, 1 log, and 3 metrics rows. To see one row of each metric type:

   ```sql
   SELECT name, metric_type, unit, record_id FROM <catalog>.<schema>.<prefix>_otel_metrics WHERE service_name = '<service-name>' ORDER BY name;
   ```

   It returns `quickstart.latency` (`histogram`), `quickstart.requests` (`sum`), and `quickstart.temperature` (`gauge`), each with a `NULL` `record_id` ([Schema](#schema)).

9. Stop the Collector. It flushes its streams before it exits:

   ```bash
   docker stop otelcol-zerobus
   docker rm otelcol-zerobus
   ```

## Schema

The exporter writes the documented OpenTelemetry v2 tables: the data definition language (DDL) statements are on [Create target tables in Unity Catalog](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#create-target-tables-in-unity-catalog), and the column rules are on the [OpenTelemetry table reference](https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference). `sql/create_tables.sql` holds the same three `CREATE TABLE` statements.

| Table | One row per | Main columns |
| :---- | :---- | :---- |
| `<prefix>_otel_spans` | Span | `time`, `date`, `service_name`, `trace_id`, `span_id`, `parent_span_id`, `name`, `kind`, `start_time_unix_nano`, `end_time_unix_nano`, `attributes`, `events`, `links`, `status`, `resource`, `instrumentation_scope` |
| `<prefix>_otel_logs` | Log record | `time`, `date`, `service_name`, `trace_id`, `span_id`, `time_unix_nano`, `observed_time_unix_nano`, `severity_number`, `severity_text`, `body`, `attributes`, `resource`, `instrumentation_scope` |
| `<prefix>_otel_metrics` | Metric data point | `time`, `date`, `service_name`, `name`, `description`, `unit`, `metric_type`, and one of `gauge`, `sum`, `histogram`, `exponential_histogram`, or `summary` |

How the exporter fills the columns:

- `time` is the span's start time, or the log record's or data point's time. A log record without a time uses its observed time.
- `service_name` comes from the `service.name` resource attribute.
- Attributes and log bodies are `VARIANT` values, sent as JSON.
- Empty strings, empty attribute maps, zero observed times, zero start times on data points, and `STATUS_CODE_UNSET` are `NULL`. Empty arrays, such as `events` and `links`, stay empty arrays.
- `record_id` is `NULL`. The table reference describes it as a system-generated ID, and the exporter doesn't generate one.
- Records that break a [documented rejection rule](https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#rejected-records), such as a span without a valid `trace_id`, aren't sent. The rest of the batch is sent, and `otelcol_exporter_zerobus_rejected_items` counts each rejected record.

`DESIGN.md` section 6 gives the full mapping, and the golden files in `zerobusexporter/internal/rowmap/testdata/` show one row per rule.

## How to extend

- **One or two signals:** remove the pipelines and the `traces`, `logs`, or `metrics` table keys that you don't need. The exporter needs a table only for each signal in a pipeline.
- **Another Collector distribution:** add the module to your own OCB manifest, as `builder-config.yaml` does with `path: ./zerobusexporter`. To build `otelcol-zerobus` without Docker, with Go 1.27.5:

  ```bash
  go install go.opentelemetry.io/collector/cmd/builder@v0.166.0
  export PATH="$PATH:$(go env GOPATH)/bin"
  builder --config=builder-config.yaml
  ./_build/otelcol-zerobus --version
  ```

  The binary takes the same `--config` flag as the image, and reads the same variables from the [Configuration reference](#configuration-reference).
- **Throughput and retries:** tune `sending_queue`, `retry_on_failure`, `timeout`, and the `stream` options. The [exporter README](zerobusexporter/README.md#configuration) lists them.
- **Tests:** the module has unit tests, golden row-mapping tests, and an in-process fake Zerobus server that the real SDK connects to:

  ```bash
  cd zerobusexporter
  go vet ./...
  go test ./...
  ```

- **Another table schema version:** the table descriptors are in `zerobusexporter/internal/proto`, and the row mapping is in `zerobusexporter/internal/rowmap`. A test keeps the descriptors in step with the documented DDL.

## Troubleshooting

| Symptom | Cause | Fix |
| :---- | :---- | :---- |
| The Collector logs `code = NotFound desc = Failed to open the table. Table not found.` and the batch is dropped | The table in `.env` doesn't exist, or its name is wrong | Create the table with `sql/create_tables.sql`, and check the three-part name in `.env` |
| The Collector logs `Records not sent: they break a documented rejection rule of the OpenTelemetry tables` | Some records in a batch break a [documented rejection rule](https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#rejected-records) | The other records in the batch are sent. `otelcol_exporter_zerobus_rejected_items` shows the reason |
| `docker run` exits with `invalid configuration` and `endpoint must start with https://` | `ZEROBUS_SERVER_ENDPOINT` lacks `https://` | Set the full URL, as in `.env.example` |
