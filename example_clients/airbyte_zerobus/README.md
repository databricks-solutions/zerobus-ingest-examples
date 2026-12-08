# Airbyte destination for Zerobus Ingest

## Overview

`destination-zerobus` is an Airbyte destination connector, built with the [Airbyte Python CDK](https://github.com/airbytehq/airbyte-python-cdk) and the [Zerobus Python SDK](https://github.com/databricks/zerobus-sdk/tree/main/python), that writes the records of an Airbyte sync into Delta tables through Zerobus Ingest. Use it to send the output of any Airbyte source into Unity Catalog tables without staging files.

How it works:

- Each stream writes to its own table, `<catalog>.<schema>.<table_prefix><stream name>`, over its own Zerobus Python SDK stream. Zerobus Ingest doesn't create tables, so create them first.
- The SDK gets the OAuth token for each table with the service principal's client ID and OAuth secret and refreshes it. On transient failures it retries and reconnects by itself. With `databricks-zerobus-ingest-sdk` 1.12.0 defaults, that's up to 4 recovery attempts, each after a 2-second base delay plus up to 2 seconds of jitter (a longer server retry delay replaces it) (see the SDK's [Configuration](https://github.com/databricks/zerobus-sdk/tree/main/python#configuration) section). The connector has no token or retry code of its own.
- When a state message arrives, the destination calls the SDK's `flush()`, which returns once every record sent so far is acknowledged, and only then returns the state message to Airbyte.
- One record that doesn't fit the table closes the SDK stream. With `on_bad_record: skip` (the default), the destination logs and drops that record, opens a new stream, and sends the records that came after it again. With `fail`, the sync stops.
- Append is the only sync mode. Delivery is at least once: after a failed or stopped sync, Airbyte resends records from the last returned state, so a table can hold duplicates. `_airbyte_raw_id` and the source's primary key help you find them.

The connector is an example, not an Airbyte-maintained connector.

## Prerequisites

- Docker, to build and run the connector image and an Airbyte source image.
- Python 3.10 to 3.13 to run the tests or the connector without Docker.
- A Databricks workspace with Zerobus Ingest, its workspace URL and its Zerobus Ingest endpoint. See [Get your workspace URL and Zerobus Ingest endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint).
- A service principal with a client ID and an OAuth secret.
- Privileges for the service principal: `USE CATALOG` on the catalog, `USE SCHEMA` on the schema, and `SELECT` and `MODIFY` on each target table. Grant them as described in [Configure authentication](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#service-principal) after you create the tables.
- SQL access to create the target tables.

## Configuration reference

Copy `config.example.json` to `config/config.json` and fill it in. The file holds no secret: the destination reads the client ID and the OAuth secret from the environment variables `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`, which `docker run -e` passes in, as in [Quick start](#quick-start). A value in the config file wins over the environment variable.

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `workspace_url` | yes | | `https://<workspace-url>`. The SDK gets its OAuth token from this workspace. |
| `zerobus_endpoint` | yes | | `https://<workspace-id>.zerobus.<region>.cloud.databricks.com` (AWS host shown). |
| `client_id` | yes | | Client ID of the service principal. Without it in the config, the destination reads `DATABRICKS_CLIENT_ID`. |
| `client_secret` | yes | | OAuth secret of the service principal. Without it in the config, the destination reads `DATABRICKS_CLIENT_SECRET`, so the secret doesn't have to be in a file. Marked `airbyte_secret`, so Airbyte masks it in logs, and masked the same way when it comes from the environment. |
| `catalog`, `schema` | yes | | Where the target tables are. |
| `table_prefix` | no | `""` | Table name = prefix + stream name. |
| `on_bad_record` | no | `skip` | `skip` logs each record that Zerobus Ingest refuses, drops it, and goes on. `fail` stops the sync at the first refused record. |
| `check_table` | no | | A table in the catalog and schema (name only) that the connection check opens a stream to. Without it, `check` only reads the config. |

## Quick start

1. Create the target tables and tag the rescue columns. `sql/create_tables.sql` has the statements for the Sample Data (Faker) source's three streams. Replace the placeholders and run it in the SQL editor. Then give the service principal the privileges listed in [Prerequisites](#prerequisites).

2. Build the image:

   ```bash
   docker build -t destination-zerobus:0.2.0 .
   ```

   The `Dockerfile` installs the Python packages from `https://pypi.org/simple`, at the exact versions in `constraints.txt` (the versions the image was tested with). If your Docker builds can't reach it, pass another package index with `--build-arg PIP_INDEX_URL=<index-url>`, and add `--network host` if containers on Docker's default bridge network can't resolve host names. The tested image was built with both flags, on a machine that reaches only an internal package mirror.

3. Put the service principal's client ID and OAuth secret in environment variables, then check the connection:

   ```bash
   export DATABRICKS_CLIENT_ID=<service-principal-client-id>
   read -rs DATABRICKS_CLIENT_SECRET && export DATABRICKS_CLIENT_SECRET   # paste the OAuth secret, then press Enter
   docker run --rm -e DATABRICKS_CLIENT_ID -e DATABRICKS_CLIENT_SECRET -v "$(pwd)/config:/config:ro" destination-zerobus:0.2.0 check --config /config/config.json
   ```

   `-e NAME` without a value copies the variable from your shell, so the secret isn't in the command line or in a file.

   With `check_table` set, a working setup prints `"status":"SUCCEEDED"` with `Opened a Zerobus Ingest stream to <catalog>.<schema>.<table>`.

4. Run a sync from the Sample Data (Faker) source into the destination:

   ```bash
   docker run --rm -v "$(pwd)/sample_files:/data:ro" airbyte/source-faker:7.2.3 \
     read --config /data/faker_config.json --catalog /data/configured_catalog.json \
   | docker run -i --rm -e DATABRICKS_CLIENT_ID -e DATABRICKS_CLIENT_SECRET -v "$(pwd)/config:/config:ro" -v "$(pwd)/sample_files:/data:ro" destination-zerobus:0.2.0 \
     write --config /config/config.json --catalog /data/configured_catalog.json
   ```

   The destination prints the state messages it confirms and a summary line such as `Zerobus Ingest: 2100 records written, 0 refused and skipped`. The SDK's own log lines go to stderr. Set `RUST_LOG` (for example `-e RUST_LOG=debug`) to change their level.

5. Query the rows:

   ```sql
   SELECT count(*) FROM <catalog>.<schema>.airbyte_users;
   ```

To add the connector to an Airbyte deployment, push the image to a registry your deployment can pull from and add it as a custom destination connector, as described in [Uploading Docker-based custom connectors](https://docs.airbyte.com/platform/operator-guides/using-custom-connectors).

### Tests

```bash
python3.12 -m venv .venv
.venv/bin/pip install -c constraints.txt airbyte-cdk==7.49.0 databricks-zerobus-ingest-sdk==1.12.0 pytest==9.2.0
.venv/bin/python -m pytest unit_tests
```

The unit tests replace the SDK with an in-process fake, so they need no workspace. They cover the config, the record mapping, flushing before each state message, both `on_bad_record` modes, and the connection check.

`constraints.txt` pins `nltk` 3.9.4 and `wcmatch` 10.0 because `airbyte-cdk` 7.49.0 pins them exactly. Both have open security advisories, fixed in nltk 3.10.0 and wcmatch 11.2. The connector imports neither at runtime, and the pins go when an `airbyte-cdk` release moves them.

## Schema

The destination sends each record's fields as they come from the source, as JSON, plus two metadata columns: `_airbyte_raw_id` (`STRING`, a UUID per record) and `_airbyte_emitted_at` (`BIGINT`, epoch milliseconds). Objects and arrays, such as `users.address`, arrive as JSON text for `STRING` columns. Columns must match by name and type. Zerobus Ingest refuses records with fields the table doesn't have, unless the table has a rescue column.

- **Rescue column (recommended):** add a `rescue VARIANT` column and put the `zerobus-rescue` tag on that column (`ALTER TABLE … ALTER COLUMN rescue SET TAGS ('zerobus-rescue')`), as `sql/create_tables.sql` does. A record with an extra field or a value of the wrong type then lands, and the unmatched part is kept in `rescue`, for example `{"unknown_field":"x"}` or `{"age":"not-a-number"}`. See [Rescue column](https://docs.databricks.com/aws/en/ingestion/zerobus-rescue-column).
- **Without a rescue column:** a refused record closes the SDK stream. With `on_bad_record: skip`, the destination logs the record's error, drops the record, and writes the rest. With `on_bad_record: fail`, the sync fails, and Airbyte resends from the last state on the next attempt.
- **Types:** date-time values arrive as strings, so the sample tables use `STRING` for them.

## How to extend

- **Another source:** run its `discover` command, write a configured catalog with `destination_sync_mode: append`, and create one table per stream whose columns match the stream's fields.
- **Table names:** `ZerobusWriter.ingest` in `destination_zerobus/destination.py` builds the table name from `table_prefix` and the stream name. Change it to map streams to names of your own.
- **Typed columns:** convert values in `to_row` before they are sent, for example to match `TIMESTAMP` columns.
- **SDK options:** `ZerobusWriter._open` creates each stream. Pass the SDK's `StreamConfigurationOptions` there to change recovery or flush timeouts, or a protobuf descriptor in `TableProperties` to send Protocol Buffers instead of JSON. See the [Zerobus Python SDK](https://github.com/databricks/zerobus-sdk/tree/main/python) README.
