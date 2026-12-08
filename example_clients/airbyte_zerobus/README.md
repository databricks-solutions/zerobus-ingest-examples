# Airbyte destination for Zerobus Ingest

## Overview

`destination-zerobus` is an Airbyte destination connector, built with the [Airbyte Python CDK](https://github.com/airbytehq/airbyte-python-cdk), that writes the records of an Airbyte sync into Delta tables through the Zerobus Ingest REST API. Use it to send the output of any Airbyte source into Unity Catalog tables without staging files.

How it works:

- Each stream writes to its own table, `<catalog>.<schema>.<table_prefix><stream name>`. Zerobus Ingest doesn't create tables, so create them first.
- The destination gets a short-lived OAuth token per table with the service principal's client ID and OAuth secret. The token request carries `authorization_details` for that one table, as the [Zerobus Ingest REST API](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest) requires. Tokens are cached and fetched again 5 minutes before they expire, and once after an HTTP 401.
- Records are buffered per stream and sent as a JSON array in one `POST /zerobus/v1/tables/<table>/insert` request per chunk of `batch_size` records.
- When a state message arrives, the destination first sends every buffered record and only then returns the state message to Airbyte. A state message that comes back means every record before it was accepted with HTTP 200 or, with `on_bad_record: skip`, refused by Zerobus Ingest and logged.
- HTTP 408, 429, 500, 502, 503, and 504 answers and network errors are retried with exponential backoff (1, 2, 4 … seconds, at most 30), up to `max_retries`.
- Append is the only sync mode. Delivery is at least once: after a failed or stopped sync, Airbyte resends records from the last returned state, so a table can hold duplicates. `_airbyte_raw_id` and the source's primary key help you find them.

The connector is an example, not an Airbyte-maintained connector.

## Prerequisites

- Docker, to build and run the connector image and an Airbyte source image.
- Python 3.10 to 3.13 to run the tests or the connector without Docker.
- A Databricks workspace with Zerobus Ingest, its workspace URL, workspace ID and Zerobus Ingest endpoint. See [Get your workspace URL and Zerobus Ingest endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint).
- A service principal with a client ID and an OAuth secret.
- Privileges for the service principal: `USE CATALOG` on the catalog, `USE SCHEMA` on the schema, and `SELECT` and `MODIFY` on each target table. Grant them as described in [Configure authentication](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#service-principal) after you create the tables.
- SQL access to create the target tables.

## Configuration reference

Copy `config.example.json` to `config/config.json` and fill it in. The file holds no secret: the destination reads the client ID and the OAuth secret from environment variables that `docker run -e` passes in, as in [Quick start](#quick-start). A value in the config file wins over the environment variable.

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `workspace_url` | yes | | `https://<workspace-url>`. The token request goes to `<workspace-url>/oidc/v1/token`. |
| `workspace_id` | yes | | Numeric workspace ID, used in the token audience `api://databricks/workspaces/<workspace-id>/zerobusDirectWriteApi`. |
| `zerobus_endpoint` | yes | | `https://<workspace-id>.zerobus.<region>.cloud.databricks.com` (AWS host shown). |
| `client_id` | yes | | Client ID of the service principal. Without it in the config, the destination reads `ZEROBUS_CLIENT_ID`, then `DATABRICKS_CLIENT_ID`. |
| `client_secret` | yes | | OAuth secret of the service principal. Without it in the config, the destination reads `ZEROBUS_CLIENT_SECRET`, then `DATABRICKS_CLIENT_SECRET`, so the secret doesn't have to be in a file. Marked `airbyte_secret`, so Airbyte masks it in logs, and masked the same way when it comes from the environment. |
| `catalog`, `schema` | yes | | Where the target tables are. |
| `table_prefix` | no | `""` | Table name = prefix + stream name. |
| `batch_size` | no | `500` | Records per insert request (1 to 10000). |
| `nested_values` | no | `json_string` | `json_string` sends objects and arrays as JSON text for `STRING` columns. `as_is` sends them unchanged. |
| `include_airbyte_metadata` | no | `true` | Adds `_airbyte_raw_id` (`STRING`, a UUID per record) and `_airbyte_emitted_at` (`BIGINT`, epoch milliseconds). |
| `on_bad_record` | no | `fail` | `fail` stops the sync at the first refused chunk. `skip` splits the chunk to find the refused records, writes the others, and logs each refused record. |
| `max_retries` | no | `5` | Retries for transient errors. |
| `request_timeout_seconds` | no | `60` | Timeout for each HTTP request. |
| `check_table` | no | | Table name (without catalog and schema) for the connection check to get a token for. Without it, `check` only proves the client credentials. |

## Quick start

1. Create the target tables and tag the rescue columns. `sql/create_tables.sql` has the statements for the Sample Data (Faker) source's three streams. Replace the placeholders and run it in the SQL editor. Then give the service principal the privileges listed in [Prerequisites](#prerequisites).

2. Build the image:

   ```bash
   docker build -t destination-zerobus:0.1.1 .
   ```

   The `Dockerfile` installs the Python packages from `https://pypi.org/simple`, at the exact versions in `constraints.txt` (the versions the image was tested with). If your Docker builds can't reach it, pass another package index with `--build-arg PIP_INDEX_URL=<index-url>`, and add `--network host` if containers on Docker's default bridge network can't resolve host names. The tested image was built with both flags, on a machine that reaches only an internal package mirror.

3. Put the service principal's client ID and OAuth secret in environment variables, then check the connection:

   ```bash
   export DATABRICKS_CLIENT_ID=<service-principal-client-id>
   read -rs DATABRICKS_CLIENT_SECRET && export DATABRICKS_CLIENT_SECRET   # paste the OAuth secret, then press Enter
   docker run --rm -e DATABRICKS_CLIENT_ID -e DATABRICKS_CLIENT_SECRET -v "$(pwd)/config:/config:ro" destination-zerobus:0.1.1 check --config /config/config.json
   ```

   `-e NAME` without a value copies the variable from your shell, so the secret isn't in the command line or in a file.

   With `check_table` set, a working setup prints `"status":"SUCCEEDED"` with `Got a Zerobus Ingest token scoped to <catalog>.<schema>.<table>`.

4. Run a sync from the Sample Data (Faker) source into the destination:

   ```bash
   docker run --rm -v "$(pwd)/sample_files:/data:ro" airbyte/source-faker:7.2.3 \
     read --config /data/faker_config.json --catalog /data/configured_catalog.json \
   | docker run -i --rm -e DATABRICKS_CLIENT_ID -e DATABRICKS_CLIENT_SECRET -v "$(pwd)/config:/config:ro" -v "$(pwd)/sample_files:/data:ro" destination-zerobus:0.1.1 \
     write --config /config/config.json --catalog /data/configured_catalog.json
   ```

   The destination prints the state messages it confirms and a summary line such as `Zerobus Ingest: 2100 records written, 0 refused and skipped, 19 insert requests, 0 retries`.

5. Query the rows:

   ```sql
   SELECT count(*) FROM <catalog>.<schema>.airbyte_users;
   ```

To add the connector to an Airbyte deployment, push the image to a registry your deployment can pull from and add it as a custom destination connector, as described in [Uploading Docker-based custom connectors](https://docs.airbyte.com/platform/operator-guides/using-custom-connectors).

### Tests

```bash
python3.12 -m venv .venv
.venv/bin/pip install -c constraints.txt airbyte-cdk==7.49.0 requests==2.34.2 pytest==9.2.0
.venv/bin/python -m pytest unit_tests
```

The integration tests run the connector's `write` command against the [Zerobus Ingest mock server](../zerobus_mock_server/) (a test double, not the real service). Start the mock with `integration_tests/mock_config.yaml` as its config (REST on port 19143), then run:

```bash
ZEROBUS_MOCK_URL=https://localhost:19143 REQUESTS_CA_BUNDLE=<mock-cert-dir>/ca.pem .venv/bin/python -m pytest integration_tests
```

They cover a clean write, an expired token, a refused token, transient and lasting HTTP 503 answers, a missing table, and a bad record in both `on_bad_record` modes.

## Schema

The destination sends each record's fields as they come from the source, plus the two metadata columns. Columns must match by name and type. Zerobus Ingest refuses records with fields the table doesn't have, unless the table has a rescue column.

- **Rescue column (recommended):** add a `rescue VARIANT` column and put the `zerobus-rescue` tag on that column (`ALTER TABLE … ALTER COLUMN rescue SET TAGS ('zerobus-rescue')`), as `sql/create_tables.sql` does. A record with an extra field or a value of the wrong type then lands, and the unmatched part is kept in `rescue`, for example `{"unknown_field":"x"}` or `{"age":"not-a-number"}`. See [Rescue column](https://docs.databricks.com/aws/en/ingestion/zerobus-rescue-column).
- **Without a rescue column:** a refused record fails the sync (`on_bad_record: fail`), and Airbyte resends from the last state on the next attempt. With `on_bad_record: skip`, the refused records are logged and dropped.
- **Types:** date-time values arrive as strings, so the sample tables use `STRING` for them. Objects such as `users.address` arrive as JSON text with `nested_values: json_string`.

## How to extend

- **Another source:** run its `discover` command, write a configured catalog with `destination_sync_mode: append`, and create one table per stream whose columns match the stream's fields.
- **Table names:** `ZerobusConfig.table_for` in `destination_zerobus/destination.py` maps a stream to a table. Change it to map streams to names of your own.
- **Another transport:** `destination_zerobus/client.py` holds the REST calls. The Zerobus Ingest SDKs (gRPC) and the Kafka-compatible API are the other interfaces. See [Choose an interface](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#choose-an-interface).
- **Typed columns:** convert values in `to_row` before they are sent, for example to match `TIMESTAMP` columns.
