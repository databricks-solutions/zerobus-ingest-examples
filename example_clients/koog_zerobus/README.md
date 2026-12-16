# Koog agent traces into Delta with Zerobus Ingest

This example sends the OpenTelemetry traces of a [Koog](https://github.com/JetBrains/koog) agent app to a Unity Catalog Delta table through the OTLP endpoint of [Zerobus Ingest](https://docs.databricks.com/ingestion/zerobus-overview). The app's own OpenTelemetry Java span exporter sends the spans, and the app gets and refreshes the OAuth token with the Zerobus Java SDK. There is no Collector and no message bus between the agent and the lakehouse.

```
┌──────────────────────────────┐
│ Koog agent (JVM)             │  one agent per run: model call, roll_die tool call
│ OpenTelemetry feature        │  spans: invoke_agent, strategy, node, chat, execute_tool
└──────────────┬───────────────┘
               │  WaitingSpanExporter -> one shared OtlpHttpSpanExporter
               │  header supplier: ZerobusTokenCache (ZerobusSdk.getToken)
               │  OTLP/HTTP :443  /v1/traces
               v
┌──────────────────────────────┐
│ Zerobus Ingest               │  writes to <prefix>_otel_spans
│ Delta table in Unity Catalog │
└──────────────────────────────┘
```

## Overview

Koog's OpenTelemetry feature records a span for each agent run, strategy, node, model call, and tool call. You install the feature on each agent and give it a span exporter. On the JVM, the feature accepts an OpenTelemetry Java `SpanExporter`.

The app builds one `OtlpHttpSpanExporter` and shares it with every agent. For each export request, the exporter calls a header supplier that returns the `authorization` header with the OAuth token and the `x-databricks-zerobus-table-name` header. The header supplier reads the token from `ZerobusTokenCache`, which gets a token scoped to the table from `ZerobusSdk.getToken` in the Zerobus Java SDK and replaces it 5 minutes before it expires. Tokens from `getToken` in Zerobus Java SDK 1.10.0 expire one hour after they're fetched.

Each agent gets the shared exporter through `WaitingSpanExporter`. The wrapper waits up to 30 seconds for each export to finish and ignores the agent's shutdown, so closing an agent doesn't cancel an export in flight. `ZerobusTokenCache` gets the first token when the app starts and later tokens on its own thread, so an export never waits for a token request. When Zerobus Ingest rejects an export with HTTP status code `401` or `403`, the wrapper asks the cache for a new token. Without it, no spans land, and nothing logs an error. See [Limitations](#limitations).

The agent has one tool, `roll_die`, and calls a model through Koog's OpenAI client, so it works with an OpenAI-compatible Chat Completions endpoint. You set the endpoint, the API key, and the model ID in the configuration.

To keep token handling out of the app, send the spans through an OpenTelemetry Collector instead, as in the [LangChain OpenInference example](../langchain_openinference_zerobus/). The [Configure OpenTelemetry (OTLP) clients](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure) page recommends the Collector for long-running and production workloads.

## Prerequisites

- A workspace in a region that supports Zerobus Ingest, with Unity Catalog, and a SQL warehouse to run the table statement and the query.
- A Databricks Runtime version with variant shredding support, to create the table. The table definition's properties marked `optional` turn on variant shredding. See [Variant shredding](https://docs.databricks.com/aws/en/tables/features/variant-shredding) for the minimum version.
- A service principal with the Workspace access entitlement and an OAuth secret that has `all-apis` access, which is the default. `ZerobusSdk.getToken` in Zerobus Java SDK 1.10.0 requests each token with the `all-apis` scope. Grant the service principal `USE CATALOG` on the catalog, `USE SCHEMA` on the schema, and `MODIFY` and `SELECT` on the spans table. `ALL PRIVILEGES` isn't enough. See [Configure OpenTelemetry (OTLP) clients](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure).
- JDK 17 or above and Maven 3.9. Koog 1.4.0 needs JDK 17 or above and Kotlin 2.3.10 or above (see the [Koog README](https://github.com/JetBrains/koog/tree/1.4.0#requirements)); the `pom.xml` pins Kotlin 2.3.10. This example was built and run with JDK 21 (Eclipse Temurin) and Maven 3.9.16.
- A host platform that the Zerobus Java SDK includes a built-in library for. See [Supported Platforms](https://github.com/databricks/zerobus-sdk/tree/231027dd32af1605ad1fd5c4f7e9e5837559d054/java#supported-platforms) in the SDK's README.
- An OpenAI-compatible Chat Completions endpoint, an API key for it, and a model that supports tool calls.
- Network access from the app host to your Zerobus Ingest endpoint and your workspace URL on port `443`, and to the model endpoint.

The `pom.xml` pins every version: Koog `koog-agents-jvm` 1.4.0, OpenTelemetry Java 1.68.0 (the `opentelemetry-bom` import and `opentelemetry-exporter-otlp`), Zerobus Java SDK `zerobus-ingest-sdk` 1.10.0, and Logback 1.5.38 as the logging backend for the token cache's log lines. Koog 1.4.0 imports the OpenTelemetry 1.61.0 BOM, so the `pom.xml` imports the 1.68.0 BOM instead. Through Koog, Maven also resolves `jackson-core` and `jackson-databind` 2.21.3, `httpclient5` 5.5.1, and `httpcore5` and `httpcore5-h2` 5.3.6, which have published security advisories, so the `pom.xml` sets them to `jackson-core` and `jackson-databind` 2.21.7, `httpclient5` 5.6.3, and `httpcore5` and `httpcore5-h2` 5.4.3.

## Configuration reference

Copy `config.example.env` to `config.env`, fill in every value, and load it into the shell that runs the app. Don't commit `config.env`.

| Variable | Value |
| --- | --- |
| `ZEROBUS_SERVER_ENDPOINT` | The Zerobus Ingest endpoint for your workspace, including `https://`. |
| `DATABRICKS_WORKSPACE_URL` | Your workspace URL, `https://<workspace-url>`. The Zerobus Java SDK gets the token from this host. |
| `ZEROBUS_WORKSPACE_ID` | Your workspace ID, `<workspace-id>`. |
| `ZEROBUS_TABLE` | The full name of the table that `create_table.sql` creates, `<catalog>.<schema>.<prefix>_otel_spans`. |
| `DATABRICKS_CLIENT_ID` | The service principal's client ID. |
| `DATABRICKS_CLIENT_SECRET` | The service principal's OAuth secret. |
| `MODEL_BASE_URL` | The base URL of the OpenAI-compatible endpoint, without the `/v1/chat/completions` path, which Koog's OpenAI client adds. |
| `MODEL_API_KEY` | The API key for the model endpoint. |
| `MODEL_ID` | The model ID that the endpoint serves. The model must support tool calls. |

The Zerobus Ingest endpoint has this format for each cloud:

- AWS: `https://<workspace-id>.zerobus.<region>.cloud.databricks.com`
- Azure: `https://<workspace-id>.zerobus.<region>.azuredatabricks.net`
- GCP: `https://<workspace-id>.zerobus.<region>.gcp.databricks.com`

To find your workspace URL, workspace ID, and endpoint, see [Get your workspace URL and Zerobus Ingest endpoint](https://docs.databricks.com/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint).

The app takes two command-line options: `--runs`, the number of agent runs (default `5`), and `--interval`, the seconds between runs (default `2`).

## Quick start

1. **Create the table and grant access.** Replace `<catalog>.<schema>.<prefix>` in `create_table.sql` with your table name, and run it in a SQL warehouse. Then grant the service principal access. Replace `<service-principal-uuid>` with its client ID:

   ```sql
   GRANT USE CATALOG ON CATALOG <catalog> TO `<service-principal-uuid>`;
   GRANT USE SCHEMA ON SCHEMA <catalog>.<schema> TO `<service-principal-uuid>`;
   GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_spans TO `<service-principal-uuid>`;
   ```

2. **Fill in the configuration** and load it into your shell:

   ```bash
   cp config.example.env config.env
   # edit config.env
   set -a; . ./config.env; set +a
   ```

3. **Build the app.** Maven writes the app's JAR file to `target/` and its dependencies to `target/lib/`:

   ```bash
   mvn -B package
   ```

4. **Run the agent:**

   ```bash
   java -cp "target/koog-zerobus-0.0.1.jar:target/lib/*" com.example.koog.MainKt --runs 5 --interval 2
   ```

   The app logs `Fetched a Zerobus Ingest token` with the token's expiry time when it gets its first token, and prints one line for each run with the model's answer:

   ```
   ... INFO  c.e.k.ZerobusTokenCache - Fetched a Zerobus Ingest token; expires at <time>, refresh after <time>
   run 1 of 5: <the model's answer>
   ```

5. **Query the table** in a SQL warehouse:

   ```sql
   SELECT name, kind, count(*) AS spans
   FROM <catalog>.<schema>.<prefix>_otel_spans
   GROUP BY ALL
   ORDER BY spans DESC;
   ```

   Each agent run adds a `create_agent` and an `invoke_agent` span, whose names end with the agent's ID, and a `strategy single_run` span. It also adds a `node` span for each node, a `chat <model-id>` span for each model call, and an `execute_tool roll_die` span for each tool call.

## Schema

The table `<prefix>_otel_spans` has one row per span. Its definition in `create_table.sql` is the spans table from [Configure OpenTelemetry (OTLP) clients](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure). Zerobus Ingest doesn't create the table, so create it first. The OTLP schema fixes the columns, so you don't configure a mapping. The columns that this example fills:

| Column | Value from this example |
| --- | --- |
| `service_name` | `koog-zerobus`, from `setServiceInfo` in `Main.kt`. |
| `name`, `kind` | The span name, such as `invoke_agent <agent-id>`, `node nodeCallLLM`, `chat <model-id>` or `execute_tool roll_die`, and the OpenTelemetry span kind: `SPAN_KIND_CLIENT` for the agent and model-call spans, `SPAN_KIND_INTERNAL` for the others. |
| `trace_id`, `span_id`, `parent_span_id` | One trace for each agent run. |
| `attributes` | A `VARIANT` with the `gen_ai.*` attributes, such as `gen_ai.operation.name`, `gen_ai.provider.name`, `gen_ai.request.model` and `gen_ai.tool.name`. Read one with `variant_get(attributes, '$["gen_ai.operation.name"]', 'STRING')`. |
| `resource` | The resource attributes, such as `service.name`. |
| `time`, `start_time_unix_nano`, `end_time_unix_nano`, `status` | The span's times and status. |

By default, Koog writes `HIDDEN:non-empty` in place of message, tool-argument, and tool-result content, so prompts and answers don't reach the table.

## Limitations

- **The app must wait for each export.** Koog passes spans to an OpenTelemetry Java exporter through a bridge that returns before the export request finishes. With `setShutdownOnAgentClose(true)`, closing an agent shuts its exporter down, and the exporter cancels any request still in flight. With an exporter for each agent and no wrapper, no spans land, and nothing logs an error. Keep the one shared exporter behind `WaitingSpanExporter`.
- **A process that stops during an agent run loses that run's spans.** Koog keeps an agent run's spans in memory until it exports them, and the app doesn't export at shutdown. After `SIGTERM` (for example, from `docker stop`) or `SIGKILL`, the spans of the run in progress are lost, and nothing logs the loss. The spans of agents that closed before the stop are already exported. To lose no spans, stop the app between agent runs.
- **A failed token request drops spans only when no valid token is cached.** If a token request fails, the app logs `Zerobus Ingest token request failed; trying again in 30 seconds`, and exports keep using the cached token until it expires. With no unexpired token, for example after the first token request fails, the app logs `No valid Zerobus Ingest token; this export's spans are dropped`, and the exporter doesn't send those spans again. Fix the cause in the error message before the cached token expires.
- **A slow export request can lose the last agent run's spans.** Closing an agent waits at most 5 seconds for its export (opentelemetry-kotlin 0.3.0, which Koog 1.4.0 uses), and the export request goes on for at most 10 seconds (OpenTelemetry Java 1.68.0's default export timeout). If the app closes the exporter before the request finishes, the export drops its spans, and nothing logs the loss. To keep the last run's spans, the app waits 10 seconds after the last agent closes, before it closes the exporter. Keep that wait if you change the cleanup in `Main.kt`.
- **A token that Zerobus Ingest rejects stays in use for up to 30 seconds.** After an export gets HTTP status code `401` or `403`, the cache requests a new token no sooner than 30 seconds after its last token request; the rejected exports' spans are dropped. If a new token doesn't fix the cause, such as a missing grant, the cache requests a token at most every 30 seconds. `WaitingSpanExporter` reads the status code from `FailedExportException`, which OpenTelemetry Java 1.68.0 marks as internal, so check it again when you change the OpenTelemetry Java version.
- **Large attributes can get a whole export request rejected.** Each export request repeats the resource attributes for every span in it. A request that's larger than the Zerobus Ingest maximum message size (`HTTP status code 400` and `decoded message length too large` in the app log), or larger than the OpenTelemetry Java exporter's 64 MiB limit (`Request body size … exceeded limit of 67108864 bytes`), is rejected, and none of its spans land. Later requests still land. Keep large values out of resource and span attributes.

## How to extend

- **Use another model provider.** `koog-agents-jvm` 1.4.0 also brings Koog's Anthropic, Ollama and Bedrock clients. Replace the `OpenAILLMClient` in `MultiLLMPromptExecutor` and the `LLModel` in `Main.kt` with that provider's client and model. See the [Koog README](https://github.com/JetBrains/koog/tree/1.4.0) for the supported providers. The OpenTelemetry setup stays the same.
- **Add tools.** Add a tool class like `RollDieTool` and register it in the agent's `ToolRegistry`. Each tool call adds an `execute_tool <tool name>` span.
- **Use your own agents.** Create every agent with the same `install(OpenTelemetry)` block and the same shared `exporter`. Don't build an exporter for each agent. Koog agents are single-use, so create a new agent for each run.
- **Add resource attributes.** Call `addResourceAttributes(mapOf(...))` in the `install(OpenTelemetry)` block to add attributes, such as a deployment name, to the `resource` column. Keep them small: each export request repeats them for every span.
- **Change the refresh margin.** `ZerobusTokenCache` takes `refreshBefore`, 5 minutes by default: the time before a token's expiry when the cache gets a new one, and `retryAfter`, 30 seconds by default: the wait after a failed or rejected token request.
- **Add logs or metrics.** Zerobus Ingest also has OTLP endpoints for logs and metrics, each with its own table. Create those tables from the [Configure OpenTelemetry (OTLP) clients](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure) page, and give each exporter a token cache scoped to its own table.

## File reference

| File | Purpose |
| --- | --- |
| `src/main/kotlin/com/example/koog/Main.kt` | The shared exporter, the model client, and the loop that creates one agent for each run. |
| `src/main/kotlin/com/example/koog/ZerobusTokenCache.kt` | Caches the table-scoped token from `ZerobusSdk.getToken` and gets a new one before it expires. |
| `src/main/kotlin/com/example/koog/WaitingSpanExporter.kt` | Passes the shared exporter to each agent and waits for each export. |
| `src/main/kotlin/com/example/koog/RollDieTool.kt` | The agent's `roll_die` tool. |
| `src/main/resources/logback.xml` | Log levels: `INFO` for the app, `WARN` for the libraries. |
| `create_table.sql` | The spans table definition. |
| `config.example.env` | The environment variables, with placeholders. |
| `pom.xml` | The pinned dependencies and the build. |
