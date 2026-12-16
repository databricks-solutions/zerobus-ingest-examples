# Apache Burr to Zerobus Ingest: application traces over OTLP

This example sends the OpenTelemetry traces of a Python [Apache Burr](https://github.com/apache/burr) application straight to a Unity Catalog Delta table through Zerobus Ingest's OTLP endpoint. Burr's `OpenTelemetryBridge` hook records each application run as spans, and the OpenTelemetry Python OTLP/HTTP exporter sends them to Zerobus Ingest. A small token class in the app gets a table-scoped OAuth token from the workspace and refreshes it before it expires.

You don't need to run a message bus or a Collector between the app and the lakehouse.

```
┌─────────────────────────────┐
│ Burr dice-roll application  │  OpenTelemetryBridge hook
│ spans: run, roll_dice,      │  one trace per application run
│ pick_number, record_result  │
└──────────────┬──────────────┘
               │  OpenTelemetry Python SDK: BatchSpanProcessor
               v
┌─────────────────────────────┐
│ OTLP/HTTP exporter          │  ZerobusTokenAuth on its requests.Session:
│ (protobuf)                  │  Authorization: Bearer <table-scoped token>
└──────────────┬──────────────┘
               │  HTTPS :443  /v1/traces
               │  header: x-databricks-zerobus-table-name
               v
┌─────────────────────────────┐
│ Zerobus Ingest              │  writes to <prefix>_otel_spans
│ Delta table in Unity Catalog│
└─────────────────────────────┘
```

## Overview

[Apache Burr](https://burr.apache.org/docs/concepts/additional-visibility/#logging-to-opentelemetry) builds applications as state machines of plain Python actions. Its `OpenTelemetryBridge` is a lifecycle hook: add it to an `ApplicationBuilder` with `.with_hooks(OpenTelemetryBridge())`, and Burr writes spans to the global OpenTelemetry tracer provider. In `apache-burr` 0.43.0, each application run is one trace. Its root span takes the name of the method that the app called (`run` in this example), and the trace has a span for each action and for each `__tracer` block in an action.

The app in this example rolls a die. Each run calls two actions: `roll_dice`, which opens a `pick_number` span with `__tracer` and logs the `sides` and `roll` attributes on it, and `record_result`. So each run writes four spans.

`src/zerobus_tracing.py` sets up the tracing. It's the same module as on the Databricks docs page for Apache Burr:

- `ZerobusTokenAuth`, a `requests.auth.AuthBase` class, gets a token from `<workspace-url>/oidc/v1/token` with the service principal's client ID and OAuth secret. The token request names the table in `authorization_details`, as on the [Configure OpenTelemetry (OTLP) clients](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure) page. The class reuses the token until 5 minutes before it expires, or for `TOKEN_CACHE_SECONDS`, whichever is shorter, and then requests a new one. When Zerobus Ingest rejects the token with HTTP `401`, the class drops it, and the next export requests a new one.
- `SizeLimitedSpanExporter`, a subclass of `OTLPSpanExporter`, sends each batch to `/v1/traces` on the Zerobus Ingest endpoint with the `x-databricks-zerobus-table-name` header, through a `requests.Session` that uses the token class. Zerobus Ingest accepts messages of up to 10 MB ([Record size](https://docs.databricks.com/aws/en/ingestion/zerobus-quotas#record-size)), so the exporter splits a batch in half until each request is 10,000,000 bytes or less.
- A `TracerProvider` with a `BatchSpanProcessor` is set as the global tracer provider. On `SIGTERM`, the module's handler exits with status `143`, and the tracer provider exports the spans that it still holds as the process exits.

Apache Burr and OpenTelemetry Python don't request Zerobus Ingest tokens, so the token class is code that you add to your app and maintain. To keep token code out of the app, send the spans through an OpenTelemetry Collector instead: the Configure OpenTelemetry (OTLP) clients page recommends a Collector with the `oauth2client` extension for long-running and production workloads, and the [LangChain OpenInference example](../langchain_openinference_zerobus/) shows that route.

## Prerequisites

- A Databricks workspace in a region that supports Zerobus Ingest, with Unity Catalog, and a SQL warehouse to run the table statements.
- Databricks Runtime 17.3 or above to create and query the table, because the table definition turns on variant shredding.
- Python 3.10 or above, with `pip`. This example was tested with Python 3.12.
- A service principal with an OAuth secret and the Workspace access entitlement. The token class requests the `zerobus` scope, so the secret needs `all-apis` access, which is the default, or a scope list that includes `zerobus`. See [Scoped OAuth secrets](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m#scoped-oauth).
- Grants for the service principal: `USE CATALOG` on the catalog, `USE SCHEMA` on the schema, and `MODIFY` and `SELECT` on the spans table, granted explicitly. `ALL PRIVILEGES` isn't enough.
- Network access from the app host to your workspace URL and your Zerobus Ingest endpoint on port `443`.

The pinned packages are in `requirements.txt`: `apache-burr` 0.43.0 with its `opentelemetry` and `tracking-client` extras, `opentelemetry-api`, `opentelemetry-sdk` and `opentelemetry-exporter-otlp-proto-http` 1.46.1, `requests` 2.34.2 and `pydantic` 2.14.4. The package name is `apache-burr`. Releases under the `burr` name stop at 0.42.0.

## Configuration reference

Copy `config.example.env` to `config.env` and fill it in. Load it into the shell that runs the app, and don't commit it. The module reads these variables when the app imports it:

| Variable | Value |
| --- | --- |
| `DATABRICKS_WORKSPACE_URL` | Your workspace URL, including `https://`, as in `https://<workspace-url>`. The token class gets its token from this host. |
| `DATABRICKS_CLIENT_ID` | The service principal's client ID. |
| `DATABRICKS_CLIENT_SECRET` | The service principal's OAuth secret. |
| `ZEROBUS_WORKSPACE_ID` | Your workspace ID, `<workspace-id>`. It's part of the token's `resource` value. |
| `ZEROBUS_SERVER_ENDPOINT` | The Zerobus Ingest endpoint for your workspace, including `https://`. See the formats after this table. |
| `ZEROBUS_TABLE` | The full name of the spans table, `<catalog>.<schema>.<prefix>_otel_spans`. |
| `OTEL_SERVICE_NAME` | Optional. The value of the `service_name` column. The module uses `burr-app` when it isn't set, and `config.example.env` sets `burr-dice`. |
| `TOKEN_CACHE_SECONDS` | Optional. The longest time, in seconds, that the token class reuses a token. The default is `3000`. |

The Zerobus Ingest endpoint has this format on each cloud:

- AWS: `https://<workspace-id>.zerobus.<region>.cloud.databricks.com`
- Azure: `https://<workspace-id>.zerobus.<region>.azuredatabricks.net`
- Google Cloud: `https://<workspace-id>.zerobus.<region>.gcp.databricks.com`

To find your workspace URL, workspace ID, and endpoint, see [Get your workspace URL and Zerobus Ingest endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint).

`src/app.py` takes two options: `--runs`, the number of application runs (default `10`), and `--interval`, the seconds between runs (default `1`).

## Quick start

Run these steps from this folder.

1. **Create the table and grant access.** Replace `<catalog>.<schema>.<prefix>` in `create_table.sql` with your catalog, schema, and table prefix, and run it in a SQL warehouse. Then grant the service principal access. Replace `<service-principal-uuid>` with its client ID:

   ```sql
   GRANT USE CATALOG ON CATALOG <catalog> TO `<service-principal-uuid>`;
   GRANT USE SCHEMA ON SCHEMA <catalog>.<schema> TO `<service-principal-uuid>`;
   GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_spans TO `<service-principal-uuid>`;
   ```

2. **Install the dependencies** in a virtual environment:

   ```bash
   python3.12 -m venv .venv && . .venv/bin/activate
   pip install -r requirements.txt
   ```

3. **Run the offline tests.** They start a local fake token and OTLP endpoint on `127.0.0.1`, so they need no workspace and no network:

   ```bash
   python -m unittest discover -s tests -v
   ```

4. **Load the configuration.** Copy `config.example.env` to `config.env`, fill in your values, and load it:

   ```bash
   cp config.example.env config.env
   set -a; . ./config.env; set +a
   ```

5. **Run the app.** Each run sends one trace of four spans:

   ```bash
   python src/app.py --runs 20 --interval 1
   ```

   The app logs `token request: HTTP 200, expires in 3600 s, reused for 3000 s` when it gets a token, and `run 1 of 20: You rolled a 4` for each run. It doesn't log the token. When the loop ends, or when the process gets `SIGTERM`, the app exports the spans still in the batch before it exits.

6. **Query the table** in a SQL warehouse:

   ```sql
   SELECT service_name, name, count(*) AS spans, count(DISTINCT trace_id) AS traces
   FROM <catalog>.<schema>.<prefix>_otel_spans
   GROUP BY service_name, name
   ORDER BY service_name, name;
   ```

   For 20 runs, you see four rows for `burr-dice`: `pick_number`, `record_result`, `roll_dice` and `run`, each with 20 spans and 20 traces.

## Schema

The table `<prefix>_otel_spans` comes from `create_table.sql`, which is the spans table from the Configure OpenTelemetry (OTLP) clients page. Zerobus Ingest doesn't create the table, so create it first. You don't configure a mapping: the OTLP schema sets the columns. There's one row per span. The columns that this example fills:

| Column | Value from this example |
| --- | --- |
| `name` | The span name: `run` (the root span, named after the method the app called), `roll_dice` and `record_result` (the actions), and `pick_number` (the `__tracer` block). |
| `kind` | `SPAN_KIND_INTERNAL` for every span. |
| `trace_id`, `span_id`, `parent_span_id` | One trace per application run. The `run` span has no parent, and the other three spans are in its trace. |
| `attributes` | A `VARIANT`. On `pick_number`, the attributes that the action logs with `__tracer.log_attributes`, for example `{"roll":5,"sides":6}`. Read one with `variant_get(attributes, '$.roll', 'INT')`. |
| `status` | `STATUS_CODE_OK` when the action succeeds. |
| `service_name` | The `OTEL_SERVICE_NAME` value, `burr-dice` in `config.example.env`. |
| `resource` | The resource attributes: `service.name`, `service.instance.id`, and the OpenTelemetry SDK's name, language and version. |
| `instrumentation_scope` | `burr.integrations.opentelemetry`, the tracer that Burr's bridge uses. |
| `record_id`, `time`, `date` | A unique ID per row, the span's start time, and the date of `time`. |

By default in `opentelemetry-sdk` 1.46.1, a span keeps up to 128 attributes, and it doesn't shorten their values. For the full column list and types, see [`create_table.sql`](create_table.sql) and the [OpenTelemetry table reference](https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference).

## Limitations

- **A forced stop loses the spans in the open batch.** If the process ends before the tracer provider exports, for example on `SIGKILL`, it loses the spans that the tracer provider still holds in memory. By default in `opentelemetry-sdk` 1.46.1, `BatchSpanProcessor` holds finished spans for up to 5 seconds, or until 512 spans are waiting, before it exports them. Stop the app with `SIGTERM` instead.
- **A stop on `SIGTERM` waits for the app's threads.** The module's `SIGTERM` handler doesn't stop the threads that an app starts. Python waits for each non-daemon thread to end before the process exits, and a `SIGKILL` during that wait loses the open batch. At exit, in `opentelemetry-sdk` 1.46.1, the tracer provider waits up to 30 seconds for its last export.
- **The exporter doesn't report spans that Zerobus Ingest rejects.** When Zerobus Ingest rejects some of the spans in a batch, it returns HTTP `200` with an OTLP partial-success response, and it writes the other spans. The exporter in `opentelemetry-exporter-otlp-proto-http` 1.46.1 treats every HTTP status from `200` to `399` as success and doesn't read that response, so it logs nothing. In testing, Zerobus Ingest rejected a span with a start time of `0` ("Span start_time_unix_nano is missing."). None of the spans that Burr created were rejected.
- **A retried batch can write the same span more than one time.** The exporter retries a batch after a connection error or an HTTP `429`, `502`, `503`, or `504` response. In 1.46.1, it makes at most 6 attempts within the export timeout, 10 seconds by default, and then logs an error and drops the batch.
- **The token code is part of your app.** The `ZerobusTokenAuth` class is example code. If a token request fails, the exporter logs the error and doesn't send that batch, and the next export requests a token. A token request times out after 5 seconds. The exporter then tries one more time and drops the batch when its 10-second export timeout passes. A batch that gets HTTP `401` from Zerobus Ingest is dropped too, and the next export requests a new token.
- **A span larger than 10,000,000 bytes is dropped.** The exporter can't split a batch of one span. It drops the span, logs `Dropping span batch: serialized size <n> bytes exceeds max_request_size 10000000 bytes.` at the `WARNING` level, and sends the other spans.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `from burr.integrations.opentelemetry import OpenTelemetryBridge` fails with `ModuleNotFoundError: No module named 'pydantic'` | Burr is installed with only the `opentelemetry` extra. The bridge imports Burr's tracking client, which needs the `tracking-client` extra. | Install the dependencies from `requirements.txt`. |
| `import zerobus_tracing` fails with `KeyError` and a variable name, such as `KeyError: 'ZEROBUS_TABLE'` | The variable isn't set in the app's environment. | Load `config.env` as in step 4 of the quick start, in the shell that runs the app. |
| The log shows `Failed to export spans batch code: None, reason: token request failed: HTTP 401` with `invalid_authorization_details` | The token request names the table from `ZEROBUS_TABLE`. Either that table doesn't exist, or the service principal lacks the grants. | Check that `ZEROBUS_TABLE` matches the table that you created exactly, then apply the grants from step 1 of the quick start to the service principal's client ID. |
| A `GRANT` statement fails with `PRINCIPAL_DOES_NOT_EXIST` and `Could not find principal with name` | The statement names the service principal by its display name instead of its client ID. | Use the client ID, as in step 1 of the quick start. |
| The log shows `Failed to export spans batch due to timeout, max retries or shutdown.` | The token request or the export didn't finish within the exporter's 10-second export timeout, for example because the app can't reach the workspace URL or the Zerobus Ingest endpoint. | Check `DATABRICKS_WORKSPACE_URL`, `ZEROBUS_SERVER_ENDPOINT` and the network access in the prerequisites. |
| The log shows `Dropping span batch: serialized size <n> bytes exceeds max_request_size 10000000 bytes.` | One span is larger than 10,000,000 bytes, for example because an action logs a large attribute value. | Log a smaller value on that span, such as a summary of the data or a reference to it. |

## How to extend

- **Trace your own Burr application.** Copy `src/zerobus_tracing.py` into your app's folder, import it in your entry file, in the main thread, before you build the application, and add `.with_hooks(OpenTelemetryBridge())` to each `ApplicationBuilder` chain. Your actions need no other change. To add spans and attributes inside an action, declare `__tracer` as an input, as `roll_dice` does. See [Tracing](https://burr.apache.org/docs/concepts/additional-visibility/#tracing) in the Burr documentation.
- **Your own signal handling.** If your app already handles `SIGTERM`, delete the module's `signal.signal` line. In your own handler, stop your app's work, and then exit with a status other than `0`, such as `143`. The tracer provider exports the spans that it still holds as the process exits.
- **Serve the application.** To run Burr in a web server, such as FastAPI, import `zerobus_tracing` once when the server starts, build the Burr application in the request handler, and call `zerobus_tracing.provider.shutdown()` when the server stops. Pin the framework's version in `requirements.txt` first.
- **Name the service.** Set `OTEL_SERVICE_NAME` for each app or environment, so you can filter on the `service_name` column. To add other resource attributes, add them to the `Resource.create()` call in the module.
- **Shorter token reuse.** Set `TOKEN_CACHE_SECONDS` to request tokens more often. The token class never reuses a token later than 5 minutes before it expires.
- **No token code in the app.** Send the spans to an OpenTelemetry Collector on the same host instead, and let its `oauth2client` extension get and refresh the token. Then the app's exporter needs no token class and no session. The [LangChain OpenInference example](../langchain_openinference_zerobus/) shows that Collector setup.

## File reference

| File | Purpose |
| --- | --- |
| `src/zerobus_tracing.py` | The token class, the size-limited OTLP/HTTP exporter, the global tracer provider and the `SIGTERM` handler. The same module as on the Databricks docs page. |
| `src/app.py` | The Burr dice-roll application with `OpenTelemetryBridge`, run in a loop. |
| `tests/test_offline.py` | Offline tests for the token request, the export headers, the spans, the token refresh, the new token after a `401`, and the batch split. |
| `config.example.env` | The app's environment variables, with placeholders. |
| `create_table.sql` | The spans table definition. |
| `requirements.txt` | Pinned dependencies. |
