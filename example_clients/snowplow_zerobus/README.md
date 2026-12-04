# Snowplow to Zerobus Ingest

`snowplow_zerobus` forwards [Snowplow](https://docs.snowplow.io/) enriched events to a Unity Catalog Delta table through Zerobus Ingest. It reads enriched events (TSV), converts each one to JSON with the [Snowplow Python Analytics SDK](https://github.com/snowplow/snowplow-python-analytics-sdk), and writes them with the Zerobus Ingest REST API.

## Overview

Zerobus Ingest needs an OAuth token scoped to one table: the client-credentials request includes `resource` and `authorization_details`. This example requests that token itself and reads enriched events through Snowplow's documented [custom streaming](https://docs.snowplow.io/docs/destinations/custom-streaming/) route, as a small custom consumer:

```
Snowplow pipeline or Snowplow Micro ──enriched TSV──▶ snowplow_zerobus ──REST insert──▶ Zerobus Ingest ──▶ Delta table
```

What it does:

- Reads enriched events line by line from stdin or a file. With `follow`, it keeps reading the file as it grows, as `tail -f` does.
- Keeps the atomic fields that match the table's columns. It writes `*_tstamp` fields as epoch microseconds for `TIMESTAMP` columns, and `se_value` as a number.
- Puts every context into one `contexts` object and the self-describing event into one `unstruct_event` object. Each is sent as a JSON string for a `VARIANT` column.
- Gets a table-scoped OAuth token with the service principal's client credentials, refreshes it before it expires, and gets a new one after an HTTP 401.
- Sends JSON arrays of up to `batch_size` records, at least once every `flush_interval_seconds`. It retries HTTP 408, 429, 500, 502, 503 and 504 answers with backoff.
- Delivers at least once. With a file input, the checkpoint file holds the byte offset after the last line that was written or set aside. It moves only after a batch is accepted, so a restart resumes there and sends any batch that was in flight again.
- Sets bad records aside and keeps going. A line the SDK can't read (for example, the wrong number of fields) goes to the dead-letter file. If Zerobus Ingest refuses a batch with HTTP 400 (the status seen in the tested run), the batch is split in halves until the refused record is alone. That record goes to the dead-letter file, and the rest are written. With `on_bad_record` set to `fail`, the forwarder stops instead.

Tested with Snowplow Micro 4.7.0, the Snowplow Python tracker 1.1.0 and Python 3.12, against a Databricks workspace and the Zerobus Ingest mock server in this repository.

## Prerequisites

- Python 3.9 or above (tested with 3.12), and pip with access to PyPI or a mirror.
- A Databricks workspace with Zerobus Ingest, its workspace URL and workspace ID, and its Zerobus Ingest endpoint. See [Get your workspace URL and Zerobus Ingest endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint).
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

   It logs `snowplow_zerobus 0.1.0: ./enriched.tsv -> <catalog>.<schema>.snowplow_events`. When it stops, it logs a summary, for example `lines read 600, records written 600 in 17 batches, unreadable events 0, records refused 0`.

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
| `workspace_url` | required | Workspace URL, for example `https://<workspace-url>`. The token request goes to `<workspace_url>/oidc/v1/token`. |
| `workspace_id` | required | Workspace ID, used in the token's `resource`. |
| `zerobus_endpoint` | required | Zerobus Ingest endpoint, for example `https://<workspace-id>.zerobus.<region>.cloud.databricks.com`. |
| `table` | required | Target table, `catalog.schema.table`. |
| `input` | `-` | Enriched TSV file, or `-` for stdin. |
| `follow` | `false` | Keep reading the file as it grows. |
| `max_idle_seconds` | none | With `follow`, stop after this many seconds with no new lines. |
| `checkpoint_path` | none | File that stores the read offset of a file input. Needs a file input. |
| `dead_letter_path` | none | JSON Lines file for records set aside: `{"reason": "unreadable" or "refused", "error": …, "line": <the TSV line>}`. Without it, set-aside records are only logged. |
| `batch_size` | `200` | Records per REST insert. |
| `flush_interval_seconds` | `1.0` | Longest wait before a partial batch is sent. |
| `max_retries` | `5` | Retries for each token request and insert (HTTP 408, 429, 500, 502, 503, 504 and network errors), with exponential backoff from 1 s, at most 30 s. |
| `request_timeout_seconds` | `60` | Timeout for each HTTP request. |
| `on_bad_record` | `dead-letter` | `dead-letter` sets bad records aside and goes on. `fail` stops with exit code 1. |
| `extra_fields` | `drop` | `drop` sends only the fields in `columns`. `send` sends every atomic field, for a table whose rescue column keeps the ones it has no column for. |
| `columns` | the list in [Schema](#schema) | Atomic fields to send. Use the SDK's field names. |
| `contexts_column` | `contexts` | Column for the contexts object. Set to `null` to leave contexts out. |
| `unstruct_column` | `unstruct_event` | Column for the self-describing event. Set to `null` to leave it out. |

Credentials: `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` environment variables only. The forwarder never logs the secret or a token.

Exit codes: `0` when the input ends, `max_idle_seconds` passes or the process gets SIGTERM or SIGINT (each flushes first). `1` when Zerobus Ingest keeps failing after retries, the token request is refused, the table isn't found, or a bad record stops a `fail` run. `2` for a configuration error.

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

Without a rescue column, Zerobus Ingest refuses a record whose fields don't match the table. In the tested run, an `se_value` of `not-a-number` for the `DOUBLE` column was refused with HTTP 400 (`Record decoder/encoder error: invalid float literal`, error code 4044). The forwarder set that record aside and wrote the other records of the batch. With the tagged rescue column, the same record landed: `se_value` was null, and `rescue` held `{"se_value":"not-a-number"}`.

## How to extend

- **More columns.** Add the column to the table and its SDK field name to `columns`, for example `geo_country STRING` and `"geo_country"`. Field names are in `snowplow_analytics_sdk.event_transformer.ENRICHED_EVENT_FIELD_TYPES`.
- **One column per context or event type.** Change `EventMapper.to_record` in `snowplow_zerobus/mapper.py` to write chosen `contexts_*` or `unstruct_event_*` keys to their own `VARIANT` columns.
- **Read the enriched stream directly.** Write a source that yields `(line, offset)` pairs, as `FileLines` does in `snowplow_zerobus/forwarder.py`, from a Kinesis, Pub/Sub or Kafka consumer. Commit the consumer's position where `Forwarder.flush` saves the checkpoint, so delivery stays at least once.
- **Another table per event type.** Run one forwarder per table, each with its own `columns`. Or extend `Forwarder` to route records by `event_name`. The REST client keeps one token per table.

## Tests

```bash
pip install -r requirements-test.txt
pytest tests/unit
```

The unit tests (38) cover the mapper, the forwarder's batching, checkpoint and bad-record handling, and the REST client. `tests/data/enriched_sample.tsv` holds six enriched events from Snowplow Micro 4.7.0, with the IP address changed to a documentation address.

The integration tests (9) run the forwarder against the [Zerobus Ingest mock server](../zerobus_mock_server/), a test double, not the real service. Build its image as its README says, then start it with `tests/integration/mock_config.yaml` (REST on port 19243), then:

```bash
docker run -d --name zerobus-mock --network host --user "$(id -u):$(id -g)" --entrypoint python \
  -v "$PWD/mock-config:/config" -w /config zerobus-mock-server -m zerobus_mock_server --config /config/config.yaml
ZEROBUS_MOCK_URL=https://localhost:19243 REQUESTS_CA_BUNDLE=$PWD/mock-config/data/tls/ca.pem pytest tests/integration
```

`mock-config/config.yaml` is a copy of `tests/integration/mock_config.yaml`. They cover a clean run, a restart that resumes from the checkpoint with no duplicates, HTTP 503 retried, HTTP 503 outlasting the retries (exit 1, checkpoint kept, the restart sends the rest), a refused token, an expired token, a refused record and an unreadable line set aside, a missing table, and missing credentials.
