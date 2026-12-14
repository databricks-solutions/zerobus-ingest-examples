# Pipecat to Zerobus Ingest: a bot's traces in a Delta table over OTLP

This example sends the OpenTelemetry traces of a [Pipecat](https://github.com/pipecat-ai/pipecat) 1.18.0 bot to a Unity Catalog Delta table through [Zerobus Ingest](https://docs.databricks.com/ingestion/zerobus-overview)'s OTLP endpoint. Pipecat's `setup_tracing()` takes an OpenTelemetry exporter. The bot passes it OpenTelemetry Python's OTLP/HTTP exporter, which sends the spans straight to Zerobus Ingest. You don't need to run a Collector or a message bus between the bot and the lakehouse.

The bot is a text-only dice game: each user message asks the LLM for a roll. It talks to any LLM that has an OpenAI-compatible chat completions API, through Pipecat's `OpenAILLMService`. You fill in the LLM's base URL, API key and model name.

```
┌──────────────────────────────────┐
│ Pipecat bot (text only)          │  PipelineWorker(enable_tracing=True)
│ user → LLM → TextBotOutput → …   │  spans: conversation, turn, llm
└────────────────┬─────────────────┘
                 │  OTLP/HTTP (protobuf) to /v1/traces, port 443
                 │  Authorization: Bearer <table-scoped token>  (ZerobusTokenAuth)
                 │  x-databricks-zerobus-table-name: <catalog>.<schema>.<prefix>_otel_spans
                 v
┌──────────────────────────────────┐
│ Zerobus Ingest                   │  writes to <prefix>_otel_spans
│ Delta table in Unity Catalog     │
└──────────────────────────────────┘
```

## Overview

With `enable_tracing=True`, Pipecat's `PipelineWorker` records a `conversation` span for each run of the pipeline and a `turn` span for each turn. Each model call adds an `llm` span. `setup_tracing()` sends the spans to the exporter in batches, after each span ends.

Neither Pipecat nor the OTLP/HTTP exporter gets an OAuth token, so the bot has a small token class, `ZerobusTokenAuth` in `src/zerobus_auth.py`. It requests a token for the service principal with the client credentials grant, scoped by `authorization_details` to `USE CATALOG`, `USE SCHEMA`, and `SELECT` and `MODIFY` on the spans table. The class is set as the `auth` of the `requests.Session` that the exporter sends through, so it runs before every export and sets the `Authorization` header. It reuses a token for 50 minutes, or until 5 minutes before it expires if that's sooner, and then requests another one. It doesn't log or print the token.

A pipeline with no output transport, like this text bot, has nothing that sends the bot-speaking frames that end a turn. The `TextBotOutput` processor marks the start and end of each LLM response as bot speech, so each user message becomes its own turn.

Files:

- `src/bot.py`: the tracing setup and the bot. It sets up tracing first, then builds the pipeline `user aggregator → OpenAILLMService → TextBotOutput → ReplyPrinter → assistant aggregator`, sends `--turns` user messages, and shuts down the tracer provider before it exits.
- `src/zerobus_auth.py`: the token class.
- `src/text_bot_output.py`: the processor that marks bot speech for turn tracking.
- `create_table.sql`: the spans table, from the [Zerobus Ingest OpenTelemetry configuration](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure) page.
- `config.example.env`: the environment variables, with placeholders only.
- `requirements.txt`: the pinned packages.
- `tests/test_zerobus_auth.py`: offline tests for the token class. They mock the token endpoint and need no workspace or network.

### Limitations

- **A process that stops without a shutdown loses its open spans.** The exporter sends a span only after it ends. If the bot's process ends without warning, for example on `SIGKILL`, the turn in progress and the `conversation` span never end, so they aren't exported. Stop the bot with `SIGINT` (Ctrl+C) or `SIGTERM`: the runner stops the pipeline, and the bot then shuts down the tracer provider, which exports the spans still in the batch.
- **A rejected span is dropped without an error.** If Zerobus Ingest rejects some spans in an export, it accepts the others and reports the rejected count in an OTLP partial-success response with HTTP 200. The OTLP/HTTP exporter in OpenTelemetry Python 1.46.1 doesn't read partial-success responses, so it reports the export as successful. To check for gaps, count the spans in the table.
- **The token class is code that you maintain.** For long-running and production workloads, Databricks recommends sending the spans through an OpenTelemetry Collector with the `oauth2client` extension, which gets the token and refreshes it before it expires. See [OpenTelemetry Collector with automatic token refresh](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#collector-example). The [LangChain OpenInference example](../langchain_openinference_zerobus/) uses that route.

## Prerequisites

- Python 3.11 or above, which the [`pipecat-ai` 1.18.0 package](https://pypi.org/project/pipecat-ai/1.18.0/) requires, with `pip` and `venv`. The example was tested with Python 3.12.
- A Databricks workspace in a region that supports Zerobus Ingest, with Unity Catalog, and a SQL warehouse to run the table statements. Creating and querying the table needs a Databricks Runtime version that supports variant shredding, because the table definition turns it on.
- A service principal with the Workspace access entitlement and an OAuth secret whose scopes allow `zerobus`, the scope that the token class requests. A secret with `all-apis` access, the default, allows it. Grant it `USE CATALOG` on the catalog, `USE SCHEMA` on the schema, and `MODIFY` and `SELECT` on the spans table. `ALL PRIVILEGES` isn't enough.
- An LLM with an OpenAI-compatible chat completions API, and its base URL, API key and model name.
- Network access from the bot's host to your Zerobus Ingest endpoint and your workspace URL on port `443`.

## Configuration reference

Copy `config.example.env` to `config.env`, fill it in, and load it into the shell that runs the bot. Don't commit `config.env`.

| Variable | Value |
| --- | --- |
| `DATABRICKS_WORKSPACE_URL` | Your workspace URL, including `https://`, as in `https://<workspace-url>`. The token class gets its token from this host. |
| `DATABRICKS_CLIENT_ID` | The service principal's client ID. |
| `DATABRICKS_CLIENT_SECRET` | The service principal's OAuth secret. |
| `ZEROBUS_WORKSPACE_ID` | Your workspace ID, `<workspace-id>`. It goes in the token's `resource` value. |
| `ZEROBUS_SERVER_ENDPOINT` | The Zerobus Ingest endpoint for your workspace, including `https://`. The exporter adds `/v1/traces`. |
| `ZEROBUS_TABLE` | The full name of the spans table, `<catalog>.<schema>.<prefix>_otel_spans`. It goes in the `x-databricks-zerobus-table-name` header and in the token's `authorization_details`. |
| `OTEL_SERVICE_NAME` | Optional. The value of the `service_name` column. Defaults to `pipecat-zerobus`. |
| `TOKEN_CACHE_SECONDS` | Optional. The longest time, in seconds, that the token class reuses a token. Defaults to `3000`. |
| `LLM_BASE_URL` | The base URL of the LLM's OpenAI-compatible API, such as `https://<llm-host>/v1`. Leave it empty to use the OpenAI API. |
| `LLM_API_KEY` | The LLM's API key. |
| `LLM_MODEL` | The model name to send in each chat completions request. |

The Zerobus Ingest endpoint has this format on each cloud:

- AWS: `https://<workspace-id>.zerobus.<region>.cloud.databricks.com`
- Azure: `https://<workspace-id>.zerobus.<region>.azuredatabricks.net`
- GCP: `https://<workspace-id>.zerobus.<region>.gcp.databricks.com`

To find your workspace URL, workspace ID and endpoint, see [Get your workspace URL and Zerobus Ingest endpoint](https://docs.databricks.com/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint).

`src/bot.py` takes these options:

| Option | Default | Meaning |
| --- | --- | --- |
| `--turns` | `5` | The number of user messages. Each one is a turn. |
| `--pause` | `1` | Seconds to wait after each reply before the next user message. |
| `--conversation-id` | A UUID | The `conversation.id` attribute of the `conversation` span. |

## Quick start

1. **Create the table and grant access.** Replace `<catalog>.<schema>.<prefix>` in `create_table.sql` with your catalog, schema and table prefix, then run it in a SQL warehouse. Then grant the service principal access. Replace `<service-principal-uuid>` with its client ID:

   ```sql
   GRANT USE CATALOG ON CATALOG <catalog> TO `<service-principal-uuid>`;
   GRANT USE SCHEMA ON SCHEMA <catalog>.<schema> TO `<service-principal-uuid>`;
   GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_spans TO `<service-principal-uuid>`;
   ```

2. **Install the packages** in a virtual environment, from the example folder. The versions are pinned in `requirements.txt`.

   ```bash
   python3 -m venv .venv
   . .venv/bin/activate
   pip install -r requirements.txt
   ```

3. **Run the offline tests.** They don't need a workspace or a network connection.

   ```bash
   python -m unittest discover -s tests -v
   ```

4. **Set the variables.** Copy `config.example.env` to `config.env`, fill it in as in the [Configuration reference](#configuration-reference), and load it:

   ```bash
   cp config.example.env config.env
   # edit config.env
   set -a; . ./config.env; set +a
   ```

5. **Run the bot.** It sends five user messages, prints each reply, ends the conversation, and exports the last spans before it exits:

   ```bash
   python src/bot.py --turns 5
   ```

   The output has a `user:` and a `bot:` line for each turn. To stop the bot early, press Ctrl+C or send it `SIGTERM`. It still exports the spans of the turns so far, and the turn in progress has `turn.was_interrupted` set to `true`.

6. **Query the table** in a SQL warehouse. It counts the spans and traces for each service name and span name:

   ```sql
   SELECT service_name, name, count(*) AS spans, count(DISTINCT trace_id) AS traces
   FROM <catalog>.<schema>.<prefix>_otel_spans
   GROUP BY ALL
   ORDER BY service_name, name;
   ```

   A run with `--turns 5` adds one trace with 11 spans: one `conversation`, five `turn` and five `llm` spans.

## Schema

The table `<prefix>_otel_spans` has one row per span. `create_table.sql` is the spans table from the Zerobus Ingest OpenTelemetry configuration page: `time`, `service_name`, `trace_id`, `span_id`, `parent_span_id`, `name`, `kind`, `start_time_unix_nano`, `end_time_unix_nano`, `status`, `events`, `links`, and the `resource` and `instrumentation_scope` structs. Create the table before you run the bot, as in [Quick start](#quick-start). The `attributes` column is a `VARIANT`. For the full column list, see the [OpenTelemetry table reference](https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference).

Each conversation is one trace. The `conversation` span is the trace's root, and the `turn` and `llm` spans are under it. The spans this bot writes, with the attributes in Pipecat 1.18.0:

| `name` | One per | Attributes |
| --- | --- | --- |
| `conversation` | Run of the pipeline | `conversation.id`, `conversation.type` |
| `turn` | User message and reply | `conversation.id`, `turn.number`, `turn.type`, `turn.duration_seconds`, `turn.was_interrupted` |
| `llm` | Model call | `gen_ai.operation.name`, `gen_ai.provider.name`, `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, and the prompt and response text in `input` and `output` |

The `kind` column is `SPAN_KIND_INTERNAL` for these spans. To read an attribute, use `variant_get`, for example:

```sql
SELECT variant_get(attributes, '$["turn.number"]', 'INT') AS turn_number,
       variant_get(attributes, '$["turn.duration_seconds"]', 'DOUBLE') AS seconds
FROM <catalog>.<schema>.<prefix>_otel_spans
WHERE name = 'turn'
ORDER BY time DESC
LIMIT 10;
```

## How to extend

- **A voice bot.** A pipeline with an output transport sends the bot-speaking frames itself, so it doesn't need `TextBotOutput` or the scripted `converse()` driver. Keep the tracing setup at the top of `src/bot.py` and `enable_tracing=True` on the `PipelineWorker`.
- **Another LLM service.** Replace `OpenAILLMService` with the Pipecat service for your model. If it needs a `pipecat-ai` extra, keep `tracing` and add the extra, as in `pipecat-ai[tracing,<your-extras>]==1.18.0`.
- **Your own conversation input.** Replace `converse()` with your input. Queue each user message between a `UserStartedSpeakingFrame` and a `UserStoppedSpeakingFrame`, as `converse()` does.
- **Your own span attributes.** `PipelineWorker` takes `additional_span_attributes`, a dictionary that Pipecat adds to the `conversation` span, for example `{"app.version": "1.0"}`.
- **Prompts and responses.** In Pipecat 1.18.0, each `llm` span holds the prompt and the response text, so the table holds the conversation text. Grant `SELECT` on the table only to the people who may read it.
- **Long-running and production bots.** Send the spans to an OpenTelemetry Collector on the same host instead, and let its `oauth2client` extension get and refresh the token. Then the bot needs no token class or secret. See [Limitations](#limitations).

## File reference

| File | Purpose |
| --- | --- |
| `src/bot.py` | Tracing setup, the text-only pipeline, and the scripted conversation. |
| `src/zerobus_auth.py` | The token class that puts a table-scoped OAuth token on each export. |
| `src/text_bot_output.py` | Marks bot speech, so each user message is its own turn. |
| `tests/test_zerobus_auth.py` | Offline tests for the token class. |
| `create_table.sql` | The spans table definition. |
| `config.example.env` | The environment variables, with placeholders. |
| `requirements.txt` | Pinned dependencies. |
