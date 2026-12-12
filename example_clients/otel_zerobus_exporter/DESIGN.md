# Design: Zerobus Ingest exporter (`zerobusexporter`) for the OpenTelemetry Collector

Status: proposal for review, written in the shape of an
[opentelemetry-collector-contrib component donation issue][contrib-template].
Component type `zerobus`, class `exporter`, stability `development` for traces, logs, and metrics.
Facts dated 2026-12-08. Versions are pinned to OpenTelemetry Collector [v0.166.0][core-release] /
[contrib v0.166.0][contrib-release] and the Zerobus pure-Go SDK [`purego/v0.1.0`][sdk-purego-release].
Links into the SDK source point at the commits those tags name: `0808c55` for `purego/v0.1.0`
and `ac976a2` for `go/v1.8.0`.

## 1. Summary

`zerobusexporter` writes OpenTelemetry traces, logs, and metrics from the Collector into Unity Catalog
Delta tables through Zerobus Ingest, using the Zerobus pure-Go SDK's persistent gRPC streams.
It writes one row per span, log record, and metric data point into the three OpenTelemetry tables
that Databricks documents ([data definition language (DDL)][otel-tables], [table reference][table-ref]).
It handles OAuth itself: you give it one service principal and three table names. It fetches and
caches a token scoped to each table with its own token provider, which it passes to the SDK's public
`CreateStreamWithProvider`, and the SDK decides when to ask for a token (section 7).

Before building it, the component has to be judged against the documented route: the stock `otlp`
exporter plus the `oauth2client` extension, pointed at the Zerobus Ingest OpenTelemetry Protocol (OTLP) endpoint. That route
works and is Generally Available ([release stages][zb-stages]). Section 3 compares the two plainly.

## 2. Problem and who it is for

Zerobus Ingest is a Databricks service that writes records pushed by clients straight into Unity
Catalog Delta tables ([concepts][zb-concepts]). It has an OTLP endpoint over gRPC and HTTP/protobuf
that maps OTLP into three fixed table schemas ([overview][otel-overview], [table reference][table-ref]).

A Collector user sends to it as follows ([Collector configuration][otel-collector-cfg]):

- one `otlp` (or `otlphttp`) exporter per signal, because each request can target only one table,
  set by the `x-databricks-zerobus-table-name` header ([limitations][otel-limits], [headers][otel-headers]);
- one `oauth2client` extension per signal, each with the token URL, `scopes: ['zerobus']`, a
  `resource` parameter built from the workspace ID, and a hand-written `authorization_details` JSON
  string that names the catalog, schema, and table ([Collector configuration][otel-collector-cfg]).

So three signals take six components and three JSON strings that must stay in step with the table
names. Databricks OAuth tokens expire after one hour ([automatic token refresh][otel-collector-cfg]),
so refresh has to be right too.

Who it is for:

- **Platform and observability teams on Databricks:** teams that run a Collector gateway or agent and
  want their telemetry queryable in Unity Catalog, with one exporter block per pipeline.
- **Collector distribution builders:** builders who want a single component that reports Databricks-specific
  errors (missing grants, wrong table schema) clearly, rather than generic gRPC errors from `otlp`.
- **High-volume senders:** senders for whom persistent streams with durability acknowledgments fit
  better than unary OTLP requests (section 3).

It is not for applications that send OTLP directly from an SDK without a Collector. They keep using
the OTLP endpoint.

## 3. Native exporter or `otlp` + `oauth2client`?

The short answer: for transport alone, `otlp` + `oauth2client` is enough for most users, and it is
the documented path. A native exporter earns its place through configuration, auth, durability
confirmation, and stream throughput. It pays for that by carrying a client-side copy of the table
mapping that the OTLP endpoint does on the server. This section lists both sides so a sponsor can judge.

| Topic | `otlp` + `oauth2client` to the OTLP endpoint | `zerobusexporter` (pure-Go SDK streams) |
|---|---|---|
| Release stage on the Databricks side | OTLP interface: Generally Available ([release stages][zb-stages]) | gRPC SDK interface and Protocol Buffers format: Generally Available ([release stages][zb-stages]). The pure-Go SDK itself is `v0.1.0` ([release][sdk-purego-release]) |
| Components per three signals | 3 exporters + 3 extensions ([config][otel-collector-cfg]) | 1 exporter with a `traces`, `logs`, and `metrics` table each |
| Token scoping | You write `authorization_details` JSON per table ([config][otel-collector-cfg]) | The exporter's token provider builds the same per-table `unity_catalog_privileges` request from the table name as the SDK does ([`oauth.go`][sdk-purego-oauth], section 7) |
| Token refresh | `oauth2client` refreshes before expiry ([config][otel-collector-cfg]) | The exporter's own token provider, passed to the SDK's public `CreateStreamWithProvider` ([`sdk.go`][sdk-purego-sdk]), caches the token and mints a new one when it is within 5 minutes of expiry. The SDK decides when to ask: on stream creation and recovery ([recovery][zb-recovery]), and after an authentication rejection (section 7) |
| pdata to row mapping | Done by the server, documented in the [table reference][table-ref] | Done by the exporter: it must reproduce the [table reference][table-ref] (section 6) |
| Bad records | Partial success: valid records land, the response counts rejected ones ([partial success][otel-partial]) | The exporter applies the documented [rejection rules][table-ref-rejected] before sending and reports the count (section 7) |
| Durability confirmation | Not stated on the OTLP pages (open question Q2) | An acknowledged offset means the record is durable ([offsets][zb-ack]) |
| Rate limits | Default OTLP quota of 10,000 requests per second ([limitations][otel-limits]) | 100 MB/s and 100,000 records/s per stream, as many streams as needed ([quotas][zb-quotas]) |
| VARIANT columns | Written by the server (shredding behavior not stated, open question Q4) | Sent as JSON strings and written unshredded ([supported data types][zb-types]) |
| Maintenance cost upstream | None: existing components | A schema mapping to keep in step with the table schema version (`otel.schemaVersion` `v2` in the [DDL][otel-tables]) |

When `otlp` + `oauth2client` is the better choice: a small number of pipelines, request rates well
under the OTLP quota, and a team that is happy with six components per Collector. Nothing in this
design takes that route away.

When the native exporter is the better choice: many Collectors to configure, high-volume gateways,
or a need for confirmed durability per batch.

Upstream reviewers are likely to ask this question, because the issue form asks for
"components covering similar use cases" ([issue form][contrib-template]). The answer in section 13
lists `otlpexporter`, `otlphttpexporter`, `otelarrowexporter`, and `oauth2clientauthextension`.

## 4. Transport options and the pick

### Option A: Zerobus SDK streams with protobuf records into the OpenTelemetry tables (picked)

The exporter converts pdata to flat rows and writes them as protobuf records over a Zerobus
SDK stream per table.

There are two Go SDKs in [databricks/zerobus-sdk][sdk-repo]:

- `go/` ([`go/v1.8.0`][sdk-go]) wraps the Rust SDK through cgo and links a prebuilt static library.
  It needs CGO enabled and a C compiler ([Go SDK README][sdk-go]).
- `purego/` ([`purego/v0.1.0`][sdk-purego]) speaks gRPC directly, needs no cgo and no native
  libraries, and requires Go 1.25 and above ([go.mod][sdk-purego-gomod]).

Contrib builds its distribution with `CGO_ENABLED=0` ([contrib Makefile][contrib-makefile]), and the
OpenTelemetry Collector Builder (OCB) disables cgo by default ([OCB README][ocb]). The cgo SDK can't ship in contrib, so
the pick is the pure-Go SDK.

What the pure-Go SDK gives the exporter ([`purego/v0.1.0`][sdk-purego], [options][sdk-purego-options], [stream][sdk-purego-stream]):

- `New(zerobusEndpoint, workspaceURL)`, and `CreateStream(ctx, table, clientID, clientSecret, WithProto(descriptor))`.
- `IngestRecordsOffsetContext(ctx, records)`, which queues one batch and blocks only on back-pressure.
- `WaitForOffsetContext`, `FlushContext`, and `WithAckCallback` for durability.
- Automatic recovery, which reconnects and replays unacknowledged records. Defaults are 4 retries,
  a 15 s timeout per open, and a 2 s backoff.
- `MaxInflight` and `MaxBufferedPayloadBytes` limits that apply back-pressure, a 60 s lack-of-ack
  timeout, and a 5 minute flush timeout.
- `Retryable(err)`, which classifies errors as transient or permanent.

### Option B: OTLP to the Zerobus Ingest OTLP endpoint

The exporter would wrap the OTLP gRPC client with built-in Databricks token minting, and the
server would do the mapping. This route keeps the documented server mapping and partial success
([partial success][otel-partial]). But it is the same transport that `otlp` + `oauth2client` already
provides, so as a contrib component it would add little beyond configuration convenience. It stays
the fallback if option A's mapping can't match the server's rows (open questions Q1 and Q3).

### Option C: OTLP Arrow (OpenTelemetry Arrow Protocol)

The [otel-arrow][otel-arrow] project defines the OpenTelemetry Arrow Protocol (OTAP), which streams telemetry as Arrow record batches
over gRPC. Contrib's [`otelarrowexporter`][otelarrow-exp] speaks it. The Zerobus Arrow page covers
Apache Arrow Flight `DoPut` through the SDKs, which is a different API ([Arrow Flight][zb-arrow-flight]).

OTAP for Zerobus Ingest is not documented on docs.databricks.com as of 2026-12-08, so it is not
compared here. If Databricks documents it, `otelarrowexporter` plus `oauth2client` would be one more
existing-component path, and section 3 would gain a column.

### The pick and why

Option A, with the pure-Go SDK:

- It is the only option that adds something `otlp` can't: durability acknowledgments per batch,
  persistent streams outside the OTLP request quota, and one exporter with per-table auth built in.
- It builds with `CGO_ENABLED=0`, so it fits contrib and the Collector Builder's default.
- Its cost, the client-side mapping, is contained in one internal package and tested row for row
  against what the OTLP endpoint writes (section 11).

## 5. Configuration

```yaml
exporters:
  zerobus:
    # Zerobus Ingest server endpoint and workspace URL, as on
    # "Get your workspace URL and Zerobus Ingest endpoint".
    endpoint: https://<workspace-id>.zerobus.<region>.cloud.databricks.com
    workspace_url: https://<databricks-instance>.cloud.databricks.com
    auth:
      client_id: ${env:DATABRICKS_CLIENT_ID}
      client_secret: ${env:DATABRICKS_CLIENT_SECRET}   # configopaque.String
    traces:
      table: <catalog>.<schema>.<prefix>_otel_spans
    logs:
      table: <catalog>.<schema>.<prefix>_otel_logs
    metrics:
      table: <catalog>.<schema>.<prefix>_otel_metrics
    stream:                       # passed to the SDK; omitted values keep SDK defaults
      max_inflight: 0
      max_buffered_bytes: 0
      recovery_retries: 4
      recovery_timeout: 15s
      recovery_backoff: 2s
      lack_of_ack_timeout: 60s
    timeout: 30s                  # exporterhelper TimeoutConfig
    sending_queue:                # exporterhelper QueueBatchConfig
      enabled: true
      num_consumers: 10
      queue_size: 1000
      batch:
        flush_timeout: 200ms
        min_size: 8192
        max_size: 50000
        sizer: items
    retry_on_failure:             # configretry.BackOffConfig
      enabled: true
      initial_interval: 5s
      max_interval: 30s
      max_elapsed_time: 300s
```

| Key | Required | Default | Notes |
|---|---|---|---|
| `endpoint` | yes | none | Format per cloud in [Get your workspace URL and Zerobus Ingest endpoint][zb-endpoint] |
| `workspace_url` | yes | none | Used for the OAuth token URL `/oidc/v1/token` ([SDK auth][sdk-go-auth]) |
| `auth.client_id`, `auth.client_secret` | yes | none | Service principal with OAuth machine-to-machine (M2M) authentication. Grants: `USE CATALOG`, `USE SCHEMA`, and `MODIFY, SELECT` on each table. `ALL PRIVILEGES` is not enough ([grants][otel-grants]) |
| `traces.table`, `logs.table`, `metrics.table` | at least one, for each signal in a pipeline | none | Three-part name. The table must exist with the documented schema ([tables][otel-tables]) |
| `stream.*` | no | SDK defaults | Map to `WithMaxInflight`, `WithMaxBufferedPayloadBytes`, `WithRecoveryRetries`, `WithRecoveryTimeout`, `WithRecoveryBackoff`, `WithLackOfAckTimeout` ([options][sdk-purego-options]) |
| `timeout` | no | `30s` | Wait per export, including the durability ack. Higher than exporterhelper's 5 s default because a first export can include a token mint and a stream open (15 s SDK open timeout) |
| `sending_queue` | no | exporterhelper defaults, with batching on | [exporterhelper][exporterhelper] keys. `max_size` keeps one batch under the SDK's 100,000-records-per-call cap (`DefaultMaxBatchRecords` in the SDK's [stream core][sdk-purego-core]) |
| `retry_on_failure` | no | exporterhelper defaults | [exporterhelper][exporterhelper] keys |

`Validate()` rejects a missing endpoint or workspace URL, an endpoint without `https://`, a table
name that isn't three dot-separated parts, an empty client ID or secret, and `sending_queue.batch.max_size`
above 100,000.

Left out of the first version on purpose:

- **External identity provider federation:** Databricks documents it for Zerobus Ingest with the
  Python SDK 1.10.0 and above and the Rust SDK 2.11.0 and above
  ([external identity provider federation][zb-federation]). Neither Go SDK release lists it: not the
  pure-Go SDK `v0.1.0` ([release notes][sdk-purego-release]) and not the cgo SDK `v1.8.0`
  ([Go SDK README][sdk-go]).
- **Profiles:** there is no documented profiles table ([overview][otel-overview]).
- **Table creation:** Zerobus Ingest doesn't create or change tables ([limitations][otel-limits]),
  so the exporter doesn't either. The README gives the DDL.

## 6. Mapping pdata to the OpenTelemetry tables

The target is the documented v2 schema: the DDL on [Create target tables][otel-tables] and the rules in
the [table reference][table-ref]. One `ptrace.Span`, `plog.LogRecord`, or metric data point becomes
one row. The mapping lives in `internal/rowmap`, with one file per signal and golden tests (section 11).

### Denormalization

Every row carries the following ([denormalization][table-ref-denorm]):

- `resource` (attributes as VARIANT, `dropped_attributes_count`) and `resource_schema_url`;
- `instrumentation_scope` (name, version, attributes, `dropped_attributes_count`) and
  `span_schema_url` / `log_schema_url` / `metric_schema_url`.

### Derived columns

The exporter derives these columns ([table schema][table-ref-schema]):

- `time` is microseconds from the Unix epoch. It comes from `start_time_unix_nano` for spans and
  `time_unix_nano` for logs and metrics, falling back to `observed_time_unix_nano` for a log without
  `time_unix_nano`.
- `date` is derived from `time`.
- `service_name` comes from `resource.attributes["service.name"]`.
- `record_id` is "a system-generated ID for unique identification and time-ordered sorting". Its
  format isn't documented, so the exporter's value is open question Q1.

### Protobuf types

The column types map to protobuf as follows ([supported data types][zb-types]):

- `TIMESTAMP` is `int64` microseconds and `DATE` is `int32` days since the epoch.
- `ARRAY` is `repeated` and `STRUCT` is a nested message.
- `VARIANT` is a JSON-encoded string.

### Attribute values and log bodies

Attribute values and log bodies are encoded as follows ([attribute values][table-ref-attrs]):

- An `AnyValue` becomes JSON: string, boolean, integer, double, array, or object.
- `NaN` and the infinities become the strings `"NaN"`, `"Infinity"`, and `"-Infinity"`.
- Bytes become lowercase hex.
- For a duplicate key, the last value wins.

### IDs

IDs are encoded as follows ([ID encoding][table-ref-ids]):

- `trace_id` becomes a 32-character lowercase hex string, and `span_id` and `parent_span_id` become
  16-character ones.
- An invalid or missing `parent_span_id` becomes `NULL`. So does an invalid or missing ID on a log record.
- Span link and exemplar IDs are copied without validation.

### Enums

Enums are encoded as follows ([enum encoding][table-ref-enums]):

- `kind`, `status.code`, and `severity_number` hold the OTLP names (`SPAN_KIND_SERVER`,
  `STATUS_CODE_OK`, `SEVERITY_NUMBER_INFO`). An undefined value is stored as its number.
  `STATUS_CODE_UNSET` is stored as `NULL`, as the OTLP endpoint stores it.
- `aggregation_temporality` is `DELTA` or `CUMULATIVE`.

### Empty values

Empty values are `NULL`, matching the rows the OTLP endpoint writes for the same data (checked with the
differential test in section 11): an empty string (for example `trace_state`, `event_name`, `unit`, or a schema
URL), an empty attribute map, and a zero `observed_time_unix_nano` on a log or `start_time_unix_nano` on a
metric data point. An empty array (`events`, `links`, `exemplars`) stays an empty array.

### Metrics

Metric data points map as follows ([metric data points][table-ref-metrics], [numeric precision][table-ref-numeric]):

- There is one row per data point. Name, description, unit, and metadata repeat on each row.
- `metric_type` names the one non-null struct: `gauge`, `sum`, `histogram`,
  `exponential_histogram`, or `summary`.
- `as_int` values become `DOUBLE`, which is exact only up to 2^53.
- Unsigned fields are stored in signed columns and wrap above the signed maximum.

### Descriptors

The exporter ships its own `.proto` files for the three tables, compiled into the
binary. It doesn't fetch them from Unity Catalog at startup, because the SDK's Unity Catalog schema
conversion rejects nullable `ARRAY` and `MAP` columns ([pure-Go SDK README][sdk-purego]), and the
documented DDL declares nullable arrays such as `events`, `links`, and `bucket_counts`
([tables][otel-tables]). Open question Q3 covers whether the service accepts these descriptors
for the OpenTelemetry tables.

## 7. Runtime behavior

### Export path

For each batch that exporterhelper hands to `pushTraces`, `pushLogs`, or `pushMetrics`:

1. Map the batch to rows (section 6), applying the documented [rejection rules][table-ref-rejected]:
   - a span with a missing or invalid `trace_id` or `span_id`, or no `start_time_unix_nano`;
   - a metric data point that fails the documented checks.

   Rejected items aren't sent. The exporter doesn't reject logs for their content.
2. Split the rows into chunks under the SDK's per-call limits: 100,000 records
   (`DefaultMaxBatchRecords`), and a payload just under the 10 MiB service limit
   ([record size][zb-record-size]). The SDK sets both in its [stream core][sdk-purego-core], next to
   its 5-minute flush and 60-second lack-of-ack defaults.
3. Call `IngestRecordsOffsetContext(ctx, chunk)` for each chunk, then `WaitForOffsetContext(ctx, last)`.
   One wait per batch follows the SDK's guidance to queue first and wait one time, not per record
   ([pure-Go SDK README][sdk-purego]).
4. Return `nil` after the last offset is acknowledged.

### Partial failure

- **Some items rejected:** the valid rows are sent. The exporter logs the rejected count and the
  first reason at warn level, and counts them in a component metric. This mirrors the OTLP
  endpoint's partial success, where valid records land and rejected ones are counted
  ([partial success][otel-partial]).
- **All items rejected:** the exporter returns `consumererror.NewPermanent`, the same way the
  endpoint returns `INVALID_ARGUMENT` ([partial success][otel-partial], [consumererror][consumererror]).
- **Server rejects a record:** whether one record that the service rejects fails the whole stream
  is open question Q5. The exporter builds rows from a fixed descriptor, so a schema mismatch
  surfaces at startup (Q3), not per record.

### Retries

The SDK owns the connection and exporterhelper owns the data:

- The SDK reconnects and replays unacknowledged records on transient failures ([recovery][zb-recovery]).
- If the stream fails terminally, or the wait passes `timeout`, the exporter closes that stream and
  returns the error. The next export opens a fresh stream, and exporterhelper retries the batch
  under `retry_on_failure` ([exporterhelper][exporterhelper]).
- Errors that `Retryable(err)` marks permanent are wrapped in `consumererror.NewPermanent`, so they
  aren't retried. Examples: `UNAUTHENTICATED` after a refresh, `PERMISSION_DENIED`, `NOT_FOUND`,
  `INVALID_ARGUMENT` ([error codes][zb-errors]).
- `UNAUTHENTICATED` gets one refresh first. The error codes page says to refresh or provide a valid
  token and retry ([error codes][zb-errors]). The SDK refreshes credentials when the service
  rejects authentication ([`headers.go` line 161][sdk-purego-auth-reject]), and its transport treats
  `UNAUTHENTICATED` as non-retryable ([`headers.go` line 179][sdk-purego-terminal]). So the
  exporter makes it permanent only after that refresh has failed.

The exporter doesn't replay with `GetUnackedBatches`, because exporterhelper still holds the batch.

Zerobus Ingest provides at-least-once delivery when the protocol provides a durability
acknowledgment and the client retries records that aren't acknowledged
([delivery guarantees][zb-delivery]). The exporter meets both conditions:

- On an SDK stream, confirming a record's offset means the record is durable ([offsets][zb-ack]).
  The exporter returns success only after the last offset of the batch is confirmed.
- Records that aren't acknowledged are retried. The SDK replays them when it recovers a stream,
  and exporterhelper retries the whole batch after a terminal failure or a timeout.

So the exporter provides at-least-once delivery. A retry after a lost acknowledgment can write a row twice, and the
recovery page describes how to deduplicate downstream ([recovery][zb-recovery]).

### Token refresh

The token is a table-scoped OAuth token from the client-credentials flow. The SDK's own provider reads at
most 4,096 bytes of the token response (`maxTokenResponseBytes` in the SDK's
[`oauth.go`][sdk-purego-oauth]), and token responses can be longer: in testing they were about 4.7 KB, and
the SDK then failed every stream open with `parse token response: unexpected EOF`. So the exporter opens
streams with `CreateStreamWithProvider` and its own `HeadersProvider` ([`sdk.go`][sdk-purego-sdk]):

- It sends the same token request as the SDK (client credentials, scope `all-apis`, the
  `zerobusDirectWriteApi` resource, and the table's Unity Catalog privileges as `authorization_details`),
  and reads up to 1 MiB of the response.
- It caches the token per exporter and re-mints 5 minutes before expiry, or at half the lifetime for short
  tokens, as the SDK's cache does ([`token_cache.go`][sdk-purego-token]).
- The SDK still decides when to ask: on stream creation and recovery ([recovery][zb-recovery]), and after an
  authentication rejection, when it calls `Invalidate` first.
- A `4xx` from the token endpoint is returned as `UNAUTHENTICATED`. A `5xx`, a `429`, or a network error is
  transient.

Databricks OAuth tokens expire after one hour ([automatic token refresh][otel-collector-cfg]). The provider
can go after the SDK reads longer token responses.
The test plan runs past two token lifetimes (section 11).

### Back-pressure

There are three layers:

1. The SDK blocks `IngestRecordsOffsetContext` when `MaxInflight` or `MaxBufferedPayloadBytes` is
   reached, bounded by the export context ([options][sdk-purego-options]).
2. A blocked export holds an exporterhelper consumer, so the sending queue fills.
3. With `block_on_overflow: false`, exporterhelper's default, a full queue refuses new data back to
   the receiver ([exporterhelper][exporterhelper]).

Each layer pushes back on the one before it instead of dropping data.

### Start and shutdown

- `Start`:
  1. Validate the config.
  2. Create the SDK with `WithApplicationName("otelcol-zerobusexporter/<version>")` so requests are
     identifiable ([options][sdk-purego-options]).
  3. Open one stream per configured table. The open is asynchronous by default, so `Start` doesn't
     block on the network, and a failure surfaces on the first export ([stream open][sdk-purego]).
- `Shutdown(ctx)`: exporterhelper drains its queue first. Then, for each stream, the exporter calls
  `FlushContext(ctx)` and `Close()`, and finally `SDK.Close()`. Everything is bounded by `ctx`, so a
  stuck stream can't hold shutdown past the Collector's grace period.

### Concurrency

There is one stream per table, shared by exporterhelper's `num_consumers` goroutines. If the
stream turns out not to be safe for concurrent ingest (open question Q6), the fallback is a small
pool of streams per table. Opening more streams is the documented way to scale
([quotas][zb-quotas]).

## 8. Telemetry of the exporter itself

exporterhelper provides the standard exporter metrics: sent, failed, and enqueue-failed items, and
queue size ([CONTRIBUTING][contrib-recommendations]). `metadata.yaml` adds:

- `otelcol_exporter_zerobus_rejected_items` (by signal and reason);
- `otelcol_exporter_zerobus_stream_recoveries` (by signal).

exporterhelper's sent counters (`otelcol_exporter_sent_spans`, `otelcol_exporter_sent_log_records`, and
`otelcol_exporter_sent_metric_points`) include items that the exporter rejected on the client side, because
the export of the rest of the batch succeeds. `otelcol_exporter_zerobus_rejected_items` is the one to watch
for records that didn't reach the table.

The exporter doesn't log the client secret or a token. The secret is a `configopaque.String`.

## 9. Stability, code owners, and sponsor

- **Stability:** `development` for traces, logs, and metrics, as contrib requires for a new component
  ([new components][contrib-new], [stability levels][stability]). It moves to `alpha` only after it has
  had use outside contrib and meets the alpha criteria.
- **Distributions:** none at first. It would join `contrib` only in the last donation pull request (PR)
  ([new components][contrib-new]).
- **Code owners:** three or more OpenTelemetry members, one of them an approver or maintainer in
  contrib ([issue form][contrib-template]). To be named by the submitter. None are named in this
  document.
- **Sponsor:** an approver or maintainer from a different company than the submitter
  ([new components][contrib-new]). None is named: finding one is the main gap before an upstream issue.
- **Where it lives first:** contrib asks components to start outside the repository, published as a
  Go module and listed in the [OpenTelemetry registry][registry] ([new components][contrib-new]).
  The prototype lives in an examples repository first and is built with the Collector Builder.

## 10. Licensing

- The code in this repository, including this component, is under the repository's license
  ([LICENSE.md][repo-license]).
- opentelemetry-collector-contrib is Apache-2.0 ([license][contrib-license]) and requires it for a
  donated component, with the Apache-2.0 header on each file ([new components][contrib-new]). Relicensing
  the component is the owner's decision before a donation.
- The Zerobus SDK is Apache-2.0 ([license][sdk-license]).
- The pure-Go SDK `v0.1.0` requires only `google.golang.org/grpc` and `google.golang.org/protobuf`
  directly ([go.mod][sdk-purego-gomod]), both Apache-2.0 or BSD-style.
- No cgo, no prebuilt native libraries, no vendored binaries.

## 11. Testing plan

- **Unit tests:**
  - config: `Validate`, defaults, and `testdata/config.yaml` with every key;
  - factory: the generated lifecycle tests from `mdatagen` ([mdatagen][mdatagen]);
  - row mapping: one golden case per documented rule in section 6, including NaN, bytes, duplicate
    keys, invalid IDs, undefined enums, `as_int` above 2^53, and every rejection rule.

  Target: 80% coverage, the contrib bar ([new components][contrib-new]).
- **Fake server:** an in-process gRPC server for the Zerobus stream protocol, driven by the SDK.
  It covers ack, delayed ack, a stream drop mid-batch, `UNAUTHENTICATED`, `PERMISSION_DENIED`, and
  back-pressure. It checks that a terminal failure is retried by exporterhelper and that `Shutdown`
  flushes.
- **Differential test against the OTLP endpoint:** send the same `telemetrygen` data one time through
  `otlp` + `oauth2client` and one time through `zerobusexporter`, into two sets of tables. Then compare
  the rows column by column, with `record_id` handled per Q1. This is the check that the client-side
  mapping matches the server's.
- **End to end in a Databricks workspace:**
  - rows land in all three tables and are read back with SQL;
  - restart the Collector mid-stream;
  - send a bad span (no `trace_id`) and a bad data point;
  - run past two token lifetimes (more than 2 hours);
  - revoke a grant to check that the error is permanent.
- **Build checks:** an OCB build of a minimal distribution, plus `go vet`, `go test -race`, and
  `govulncheck` with no reachable advisory that lacks a fixed version ([govulncheck][govulncheck]).
  Plus contrib's `make checkdoc checkmetadata checkapi goporto` list before a donation PR
  ([new components][contrib-new]).

## 12. Open questions

- **Q1 `record_id`:** the format the OTLP endpoint generates isn't documented ([table schema][table-ref-schema]).
  Should the exporter generate a time-ordered ID (for example a UUIDv7), leave it `NULL`, or is there a
  documented format to follow?
- **Q2 OTLP durability:** does a successful OTLP `Export` response mean the records are durable, as an
  SDK acknowledgment does ([offsets][zb-ack])? If so, section 3's durability row narrows.
- **Q3 Descriptors and the OpenTelemetry tables:** does an SDK stream with the exporter's static descriptor write
  into tables created with `'otel.schemaVersion' = 'v2'` exactly as the OTLP endpoint does? The build
  confirms this first. If not, option B becomes the pick.
- **Q4 VARIANT shredding:** SDK VARIANT writes are unshredded ([supported data types][zb-types]). Do
  OTLP-endpoint writes differ, and does it matter for the optional variant-shredding table properties
  in the [DDL][otel-tables]?
- **Q5 One bad record:** if the service rejects one record on an SDK stream, does the stream fail?
  The exporter's client-side checks make this rare, but the behavior decides whether one batch can
  hold up others.
- **Q6 Concurrency:** is `Stream.IngestRecordsOffsetContext` safe for concurrent callers in `purego/v0.1.0`?
  Its docs don't say ([stream][sdk-purego-stream]).
- **Q7 SDK version:** Pin `purego` `v0.1.0` ([release][sdk-purego-release]). Move to a later tagged
  release when one exists?
- **Q8 OTLP Arrow:** OTAP for Zerobus Ingest is not documented on docs.databricks.com as of
  2026-12-08, so it is not compared here (section 4, option C). If it is documented later, does
  `otelarrowexporter` plus `oauth2client` cover the throughput case well enough to change the pick?
- **Q9 Upstream fit:** contrib may prefer that a vendor exporter stays in the vendor's own repository and
  in the registry ([new components][contrib-new]). Is a contrib donation the goal, or a registry entry?

## 13. Issue form answers (a starting point for the donation issue)

These are short answers for each field of the [component donation form][contrib-template], as a
starting point only. The submitter writes the final text: contrib's [AGENTS.md][contrib-agents]
asks that pull request descriptions be written by the person submitting them, that the
"I, a human, wrote this pull request description myself" box be checked by that person, and that
comments on issues and pull requests not be AI-generated.

- **Building and distributing outside this repository:** yes. The component is built and published
  outside contrib first (section 9).
- **Existing component implementation:** the examples repository URL, after it is published.
- **Components covering similar use cases:**
  - [`otlpexporter`][otlp-exp] with [`oauth2clientauthextension`][oauth2client];
  - `otlphttpexporter` with the same extension;
  - [`otelarrowexporter`][otelarrow-exp].
- **Purpose and use cases:** sections 2 and 3.
- **Example configuration:** section 5.
- **Telemetry data types supported:** traces, logs, and metrics.
- **Code owners and sponsor:** section 9, to be filled in by the submitter.
- **Additional context:** the cgo constraint and the pure-Go SDK (section 4), and the open questions
  (section 12).

<!-- Links -->
[otel-overview]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/
[otel-partial]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/#partial-success
[otel-limits]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/#limitations
[otel-tables]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#create-target-tables-in-unity-catalog
[otel-grants]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#create-a-service-principal-and-grant-permissions
[otel-headers]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#required-headers
[otel-collector-cfg]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#opentelemetry-collector-with-automatic-token-refresh
[table-ref]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference
[table-ref-schema]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#table-schema
[table-ref-numeric]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#numeric-precision-and-signed-types
[table-ref-denorm]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#denormalization
[table-ref-metrics]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#metric-data-points
[table-ref-attrs]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#attribute-values
[table-ref-ids]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#id-encoding
[table-ref-enums]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#enum-encoding
[table-ref-rejected]: https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference#rejected-records
[zb-concepts]: https://docs.databricks.com/aws/en/ingestion/zerobus-concepts
[zb-types]: https://docs.databricks.com/aws/en/ingestion/zerobus-concepts#supported-data-types
[zb-endpoint]: https://docs.databricks.com/aws/en/ingestion/zerobus-ingest#get-your-workspace-url-and-zerobus-ingest-endpoint
[zb-quotas]: https://docs.databricks.com/aws/en/ingestion/zerobus-quotas#quotas
[zb-delivery]: https://docs.databricks.com/aws/en/ingestion/zerobus-quotas#delivery-guarantees
[zb-record-size]: https://docs.databricks.com/aws/en/ingestion/zerobus-quotas#record-size
[zb-ack]: https://docs.databricks.com/aws/en/ingestion/zerobus-message-blocking#what-is-an-offset
[zb-recovery]: https://docs.databricks.com/aws/en/ingestion/zerobus-recovery
[zb-errors]: https://docs.databricks.com/aws/en/ingestion/zerobus-errors#error-codes
[zb-stages]: https://docs.databricks.com/aws/en/ingestion/zerobus-release-stages
[zb-federation]: https://docs.databricks.com/aws/en/ingestion/zerobus-features#external-identity-provider-federation
[zb-arrow-flight]: https://docs.databricks.com/aws/en/ingestion/zerobus-arrow-flight
[sdk-repo]: https://github.com/databricks/zerobus-sdk
[sdk-license]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/LICENSE
[sdk-go]: https://github.com/databricks/zerobus-sdk/tree/ac976a205e7d22b434c79108840eeb3df8bb6849/go
[sdk-go-auth]: https://github.com/databricks/zerobus-sdk/tree/ac976a205e7d22b434c79108840eeb3df8bb6849/go#authentication-flow
[sdk-purego]: https://github.com/databricks/zerobus-sdk/tree/0808c554751589fd644fefcd8f64c42a6191de1b/purego
[sdk-purego-release]: https://github.com/databricks/zerobus-sdk/releases/tag/purego/v0.1.0
[sdk-purego-gomod]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/go.mod
[sdk-purego-options]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/zerobus/options.go
[sdk-purego-stream]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/zerobus/stream.go
[sdk-purego-token]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/internal/auth/token_cache.go
[sdk-purego-oauth]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/internal/auth/oauth.go
[sdk-purego-sdk]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/zerobus/sdk.go
[sdk-purego-core]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/internal/stream/core.go
[sdk-purego-auth-reject]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/internal/transport/headers.go#L161
[sdk-purego-terminal]: https://github.com/databricks/zerobus-sdk/blob/0808c554751589fd644fefcd8f64c42a6191de1b/purego/internal/transport/headers.go#L179
[core-release]: https://github.com/open-telemetry/opentelemetry-collector/releases/tag/v0.166.0
[contrib-release]: https://github.com/open-telemetry/opentelemetry-collector-contrib/releases/tag/v0.166.0
[contrib-new]: https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/docs/new-components.md
[contrib-license]: https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/LICENSE
[repo-license]: https://github.com/databricks-solutions/zerobus-ingest-examples/blob/main/LICENSE.md
[contrib-recommendations]: https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/CONTRIBUTING.md#general-recommendations
[contrib-agents]: https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/AGENTS.md
[contrib-template]: https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/.github/ISSUE_TEMPLATE/new_component.yaml
[contrib-makefile]: https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.166.0/Makefile
[otelarrow-exp]: https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.166.0/exporter/otelarrowexporter
[oauth2client]: https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.166.0/extension/oauth2clientauthextension
[otlp-exp]: https://github.com/open-telemetry/opentelemetry-collector/tree/v0.166.0/exporter/otlpexporter
[exporterhelper]: https://github.com/open-telemetry/opentelemetry-collector/tree/v0.166.0/exporter/exporterhelper
[consumererror]: https://pkg.go.dev/go.opentelemetry.io/collector/consumer/consumererror
[stability]: https://github.com/open-telemetry/opentelemetry-collector/blob/main/docs/component-stability.md
[ocb]: https://github.com/open-telemetry/opentelemetry-collector/tree/v0.166.0/cmd/builder
[mdatagen]: https://github.com/open-telemetry/opentelemetry-collector/tree/v0.166.0/cmd/mdatagen
[registry]: https://opentelemetry.io/ecosystem/registry/
[otel-arrow]: https://github.com/open-telemetry/otel-arrow
[govulncheck]: https://pkg.go.dev/golang.org/x/vuln/cmd/govulncheck
