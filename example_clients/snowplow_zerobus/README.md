# Snowplow to Zerobus Ingest

`snowplow_zerobus` forwards [Snowplow](https://docs.snowplow.io/) enriched events to a Unity Catalog Delta table through Zerobus Ingest. It reads enriched events (TSV), converts each one to JSON with the [Snowplow Python Analytics SDK](https://github.com/snowplow/snowplow-python-analytics-sdk), and writes them with the [Zerobus Python SDK](https://github.com/databricks/zerobus-sdk/tree/main/python).

## Overview

This example reads enriched events through Snowplow's documented [custom streaming](https://docs.snowplow.io/docs/destinations/custom-streaming/) route, as a small custom consumer. The Zerobus Python SDK gets the table-scoped OAuth token with the service principal's client credentials and refreshes it, and it retries and reconnects on transient failures, so the forwarder has no token, retry or backoff code of its own:

```
Snowplow pipeline or Snowplow Micro ──enriched TSV──▶ snowplow_zerobus ──Zerobus Python SDK stream──▶ Zerobus Ingest ──▶ Delta table
```

What it does:

- Reads enriched events line by line from stdin or a file. With `follow`, it keeps reading the file as it grows, as `tail -f` does.
- Keeps the atomic fields that match the table's columns. It writes `*_tstamp` fields as epoch microseconds for `TIMESTAMP` columns, and `se_value` as a number.
- Puts every context into one `contexts` object and the self-describing event into one `unstruct_event` object. Each is sent as a JSON string for a `VARIANT` column.
- Opens one SDK stream to the table and keeps it open. Every `flush_interval_seconds`, or when `batch_size` records are waiting, it queues the batch on the stream and calls `flush()`, which returns once every record of the batch is acknowledged.
- Delivers at least once. With a file input, the checkpoint file holds the byte offset after the last line that was written or set aside. It moves only after `flush()` returns, so a restart resumes there and sends any batch that was in flight again.
- Sets bad records aside and keeps going. A line the Snowplow Python Analytics SDK can't read (for example, the wrong number of fields) goes to the dead-letter file. When Zerobus Ingest refuses a record, the stream closes and the records the server didn't acknowledge stay with the stream (`get_unacked_records()`), the refused one first. The forwarder puts that record in the dead-letter file, opens a new stream, and sends the records after it again. With `on_bad_record` set to `fail`, the forwarder stops instead.

Tested with Snowplow Micro 4.7.0, the Snowplow Python tracker 1.1.0, the Zerobus Python SDK 1.12.0 and Python 3.12, against a Databricks workspace.

## Prerequisites

- Python 3.9 to 3.14, the range the Zerobus Python SDK supports (tested with 3.12), and pip with access to PyPI or a mirror.
- A Databricks workspace with Zerobus Ingest, its workspace URL, and its Zerobus Ingest endpoint. See [Get your workspace URL and Zerobus Ingest endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint).
- A service principal with an OAuth secret, and SQL access to create the table and grant privileges. See [Create a service principal and grant permissions](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#service-principal).
- A source of Snowplow enriched events. For a local test, [Snowplow Micro](https://docs.snowplow.io/docs/testing/snowplow-micro/local/) with `--output-tsv` and Docker. In production, the enriched stream (Kinesis, Pub/Sub or Kafka), piped to the forwarder or read by your own consumer (see [How to extend](#how-to-extend)).
- Snowplow Micro and Snowbridge are under the [Snowplow Limited Use License](https://docs.snowplow.io/limited-use-license-1.1). Check its terms for your use. This example uses the Snowplow Python Analytics SDK (Apache-2.0) and no Snowplow Limited Use code.

## Quick start

1. Create the table, tag its rescue column, and grant the service principal access. Run `sql/create_table.sql` in Databricks SQL after you replace `<catalog>`, `<schema>` and `<service-principal-application-id>`. The tag goes on the `rescue` column, not on the table. In the tested run, the rescue column kept a bad value about 14 minutes after the tag was set.

2. Install the forwarder's dependencies:

   ```bash
   pip install -r requirements.txt
   ```

3. Start Snowplow Micro and save its enriched output to a file:

   ```bash
   docker run -p 127.0.0.1:9090:9090 snowplow/snowplow-micro:4.7.0 --output-tsv > enriched.tsv
   ```

   Micro validates self-describing events and contexts against Iglu Central (its schemas are in the [snowplow/iglu-central](https://github.com/snowplow/iglu-central) repository). If Micro can't reach it, mount the schemas you use at `/config/iglu-client-embedded` (for example, `-v "$PWD/iglu:/config/iglu-client-embedded:ro"`, with files under `iglu/schemas/<vendor>/<name>/jsonschema/<version>`). The folder must be readable by the container user.

4. Copy `config.example.json` to `config.json` and fill in your values. Set the credentials as environment variables:

   ```bash
   export DATABRICKS_CLIENT_ID=<client-id>
   export DATABRICKS_CLIENT_SECRET=<oauth-secret>
   ```

5. Start the forwarder:

   ```bash
   python -m snowplow_zerobus --config config.json
   ```

   It logs `snowplow_zerobus 0.2.0: ./enriched.tsv -> <catalog>.<schema>.snowplow_events`. When it stops, it logs a summary, for example `lines read 260, records written 260 in 9 batches, unreadable events 0, records refused 0`. The forwarder logs to stderr. The Zerobus Python SDK writes its own log lines to stdout; set `RUST_LOG` to change their level, for example `RUST_LOG=warn`.

6. Send events to Micro at `http://localhost:9090` with any Snowplow tracker, then query the table:

   ```sql
   SELECT event, count(*) AS events, count(DISTINCT event_id) AS ids
   FROM <catalog>.<schema>.snowplow_events
   GROUP BY event;
   ```

To read from stdin instead, set `"input": "-"` and remove `checkpoint_path`. For example: `<your consumer> | python -m snowplow_zerobus --config config.json`. Stdin has no checkpoint, so a restart doesn't know what was sent.

## Configuration reference

The config file is JSON. String values can name environment variables as `${NAME}`. Command-line flags with the same names (`--input`, `--follow`, `--checkpoint-path`, `--dead-letter-path`, `--batch-size`, `--flush-interval-seconds`, `--max-idle-seconds`, `--on-bad-record`, `--extra-fields`) override the file.

| Key | Default | Meaning |
|---|---|---|
| `workspace_url` | required | Workspace URL, for example `https://<workspace-url>`. The SDK gets the OAuth token from it. |
| `zerobus_endpoint` | required | Zerobus Ingest endpoint, for example `https://<workspace-id>.zerobus.<region>.cloud.databricks.com`. |
| `table` | required | Target table, `catalog.schema.table`. |
| `input` | `-` | Enriched TSV file, or `-` for stdin. |
| `follow` | `false` | Keep reading the file as it grows. |
| `max_idle_seconds` | none | With `follow`, stop after this many seconds with no new lines. |
| `checkpoint_path` | none | File that stores the read offset of a file input. Needs a file input. |
| `dead_letter_path` | none | JSON Lines file for records set aside: `{"reason": "unreadable" or "refused", "error": …, "line": <the TSV line>}`. Without it, set-aside records are only logged. |
| `batch_size` | `200` | Records per batch: one `flush()` on the stream, then one checkpoint save. |
| `flush_interval_seconds` | `1.0` | Longest wait before a partial batch is sent. |
| `on_bad_record` | `dead-letter` | `dead-letter` sets bad records aside and goes on. `fail` stops with exit code 1. |
| `extra_fields` | `drop` | `drop` sends only the fields in `columns`. `send` sends every atomic field, for a table whose rescue column keeps the ones it has no column for. |
| `columns` | the list in [Schema](#schema) | Atomic fields to send. Use the SDK's field names. |
| `contexts_column` | `contexts` | Column for the contexts object. Set to `null` to leave contexts out. |
| `unstruct_column` | `unstruct_event` | Column for the self-describing event. Set to `null` to leave it out. |

Credentials: `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` environment variables only. The forwarder passes them to the SDK and never logs them.

Exit codes: `0` when the input ends, `max_idle_seconds` passes or the process gets SIGTERM or SIGINT (each flushes first). `1` when the stream can't open (for example a wrong table, endpoint or credentials), Zerobus Ingest keeps failing after the SDK's own retries, or a bad record stops a `fail` run. `2` for a configuration error.

## Schema

`sql/create_table.sql` creates a table with the default columns:

| Column | Type | From |
|---|---|---|
| `event_id`, `app_id`, `platform`, `event`, `event_vendor`, `event_name`, `event_version` | `STRING` | Atomic fields |
| `collector_tstamp`, `dvce_created_tstamp`, `derived_tstamp`, `etl_tstamp` | `TIMESTAMP` | Atomic timestamps, sent as epoch microseconds |
| `user_id`, `domain_userid`, `network_userid`, `domain_sessionid` | `STRING` | Atomic fields |
| `domain_sessionidx` | `INT` | Atomic field |
| `page_url`, `page_title`, `page_referrer`, `useragent`, `v_tracker` | `STRING` | Atomic fields |
| `se_category`, `se_action`, `se_label`, `se_property` | `STRING` | Structured event fields |
| `se_value` | `DOUBLE` | Structured event value |
| `contexts` | `VARIANT` | Every `contexts_<vendor>_<name>_<model>` key from the SDK, in one object |
| `unstruct_event` | `VARIANT` | The `unstruct_event_<vendor>_<name>_<model>` key from the SDK |
| `rescue` | `VARIANT` | Fields the table can't take, kept by Zerobus Ingest when the column has the `zerobus-rescue` tag |

Query the `VARIANT` columns by path, for example:

```sql
SELECT unstruct_event:unstruct_event_com_snowplowanalytics_snowplow_link_click_1.targetUrl::string AS target_url,
       contexts:contexts_com_snowplowanalytics_snowplow_web_page_1[0].id::string AS page_view_id
FROM <catalog>.<schema>.snowplow_events
WHERE event_name = 'link_click';
```

Without a rescue column, Zerobus Ingest refuses a record whose fields don't match the table. In the tested run, an `se_value` of `not-a-number` for the `DOUBLE` column was refused (`Invalid argument: Record decoder/encoder error: invalid float literal`, error code 4044), and the SDK closed the stream. The forwarder set that record aside, opened a new stream, and wrote the other records of the batch. With the tagged rescue column, the same record landed: `se_value` was null, and `rescue` held `{"se_value":"not-a-number"}`.

## How to extend

- **More columns.** Add the column to the table and its SDK field name to `columns`, for example `geo_country STRING` and `"geo_country"`. Field names are in `snowplow_analytics_sdk.event_transformer.ENRICHED_EVENT_FIELD_TYPES`.
- **One column per context or event type.** Change `EventMapper.to_record` in `snowplow_zerobus/mapper.py` to write chosen `contexts_*` or `unstruct_event_*` keys to their own `VARIANT` columns.
- **Read the enriched stream directly.** Write a source that yields `(line, offset)` pairs, as `FileLines` does in `snowplow_zerobus/forwarder.py`, from a Kinesis, Pub/Sub or Kafka consumer. Commit the consumer's position where `Forwarder.flush` saves the checkpoint, after `flush()` on the stream returns, so delivery stays at least once.
- **Another table per event type.** Run one forwarder per table, each with its own `columns`. Or extend `Forwarder` to route records by `event_name`, with one SDK stream per table.

## Tests

```bash
pip install -r requirements-test.txt
pytest tests/unit
```

The unit tests (28) cover the mapper, the forwarder's batching, checkpoint and bad-record handling against an in-process fake of the SDK stream, and the command line's exit codes. They don't call Zerobus Ingest. `tests/data/enriched_sample.tsv` holds six enriched events from Snowplow Micro 4.7.0, with the IP address changed to a documentation address.
