"""Unit tests with an in-process fake of the Zerobus Python SDK (no network).

The fake follows the SDK behavior the testing-zone run showed: a refused record closes the stream with a
NonRetriableException ("Invalid argument: … Error Code: 4044"), the records before it are acknowledged, and
the refused record and everything queued after it stay in get_unacked_records().
"""

import json

import pytest
from airbyte_cdk.models import (
    AirbyteMessage,
    AirbyteRecordMessage,
    AirbyteStateMessage,
    AirbyteStateType,
    AirbyteStream,
    AirbyteStreamState,
    ConfiguredAirbyteCatalog,
    ConfiguredAirbyteStream,
    DestinationSyncMode,
    Status,
    StreamDescriptor,
    SyncMode,
    Type,
)
from airbyte_cdk.utils.traced_exception import AirbyteTracedException
from zerobus.sdk.shared import NonRetriableException, ZerobusException

from destination_zerobus import destination as dest_mod
from destination_zerobus.destination import DestinationZerobus, ZerobusWriter, to_row

CONFIG = {
    "workspace_url": "https://ws.example.com",
    "zerobus_endpoint": "https://1234.zerobus.us-west-2.cloud.databricks.com",
    "client_id": "client-id",
    "client_secret": "client-secret",
    "catalog": "main",
    "schema": "airbyte",
    "table_prefix": "faker_",
}
REFUSED = "Invalid argument: Record decoder/encoder error: unrecognized field name 'unknown_field'. Error Code: 4044"


class FakeStream:
    def __init__(self, sdk, table):
        self.sdk, self.table = sdk, table
        self.queue, self.failed, self.closed = [], None, False

    def ingest_record_offset(self, record):
        if self.failed:
            raise NonRetriableException(f"Stream is closed: {self.failed}")
        if self.sdk.fail_ingest_after is not None and len(self.queue) >= self.sdk.fail_ingest_after:
            self.flush()  # the server answers in the background; the next enqueue sees the closed stream
        self.queue.append(json.loads(record) if isinstance(record, str) else dict(record))
        return len(self.queue) - 1

    def flush(self):
        if self.failed:
            raise NonRetriableException(self.failed)
        for i, row in enumerate(self.queue):
            if "unknown_field" in row:
                self.sdk.rows.setdefault(self.table, []).extend(self.queue[:i])
                self.queue, self.failed = self.queue[i:], REFUSED
                raise NonRetriableException(REFUSED)
        self.sdk.rows.setdefault(self.table, []).extend(self.queue)
        self.sdk.flushes += 1
        self.queue = []

    def get_unacked_records(self):
        if not self.failed:
            raise ZerobusException("stream is still active")
        return iter([json.dumps(r).encode("utf-8") for r in self.queue])

    def close(self):
        if not self.failed:
            self.flush()
        self.closed = True


class FakeSdk:
    instances = []

    def __init__(self, host, unity_catalog_url):
        self.host, self.unity_catalog_url = host, unity_catalog_url
        self.rows, self.streams, self.flushes = {}, [], 0
        self.fail_ingest_after = None
        FakeSdk.instances.append(self)

    def create_stream(self, client_id, client_secret, table_properties):
        self.credentials = (client_id, client_secret)
        stream = FakeStream(self, table_properties.table_name)
        self.streams.append(stream)
        return stream


@pytest.fixture
def sdk(monkeypatch):
    FakeSdk.instances = []
    monkeypatch.setattr(dest_mod, "ZerobusSdk", FakeSdk)
    yield lambda: FakeSdk.instances[-1]


def catalog(*names, mode=DestinationSyncMode.append):
    return ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(name=n, json_schema={}, supported_sync_modes=[SyncMode.incremental]),
                sync_mode=SyncMode.incremental,
                destination_sync_mode=mode,
            )
            for n in names
        ]
    )


def record(stream, data, emitted_at=1700000000000):
    return AirbyteMessage(type=Type.RECORD, record=AirbyteRecordMessage(stream=stream, data=data, emitted_at=emitted_at))


def state(stream, value):
    return AirbyteMessage(
        type=Type.STATE,
        state=AirbyteStateMessage(
            type=AirbyteStateType.STREAM,
            stream=AirbyteStreamState(stream_descriptor=StreamDescriptor(name=stream), stream_state={"cursor": value}),
        ),
    )


def ids(fake, table="main.airbyte.faker_users"):
    return [r["id"] for r in fake.rows.get(table, [])]


def test_to_row_json_text_and_metadata():
    row = to_row({"id": 1, "address": {"city": "Oslo"}, "tags": [1, 2]}, 1700000000123)
    assert row["address"] == '{"city":"Oslo"}' and row["tags"] == "[1,2]"
    assert row["_airbyte_emitted_at"] == 1700000000123 and len(row["_airbyte_raw_id"]) == 36


def test_credentials_from_environment(monkeypatch, sdk):
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "env-id")
    monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "env-secret")
    cfg = {k: v for k, v in CONFIG.items() if k not in ("client_id", "client_secret")}
    writer = ZerobusWriter(cfg)
    assert (writer.client_id, writer.client_secret) == ("env-id", "env-secret")
    assert ZerobusWriter(CONFIG).client_id == "client-id"  # a config value wins


def test_missing_secret_is_a_config_error(monkeypatch, sdk):
    monkeypatch.delenv("DATABRICKS_CLIENT_SECRET", raising=False)
    with pytest.raises(ValueError, match="client_secret is missing"):
        ZerobusWriter({k: v for k, v in CONFIG.items() if k != "client_secret"})


def test_sdk_gets_endpoint_and_workspace_url(sdk):
    ZerobusWriter(CONFIG)
    assert (sdk().host, sdk().unity_catalog_url) == (CONFIG["zerobus_endpoint"], CONFIG["workspace_url"])


def test_write_flushes_before_each_state(sdk):
    messages = [record("users", {"id": 1}), record("users", {"id": 2}), state("users", 2), record("users", {"id": 3})]
    out = DestinationZerobus().write(CONFIG, catalog("users"), iter(messages))
    first = next(out)
    assert first.type == Type.STATE and ids(sdk()) == [1, 2]  # acknowledged before the state came back
    assert list(out) == [] and ids(sdk()) == [1, 2, 3]
    assert all(s.closed for s in sdk().streams)


def test_one_stream_per_airbyte_stream_and_unknown_streams_ignored(sdk):
    messages = [record("users", {"id": 1}), record("products", {"id": 7}), record("other", {"id": 9})]
    list(DestinationZerobus().write(CONFIG, catalog("users", "products"), iter(messages)))
    assert sorted(s.table for s in sdk().streams) == ["main.airbyte.faker_products", "main.airbyte.faker_users"]
    assert ids(sdk(), "main.airbyte.faker_products") == [7]


def test_append_only(sdk):
    with pytest.raises(ValueError, match="Append"):
        list(DestinationZerobus().write(CONFIG, catalog("users", mode=DestinationSyncMode.overwrite), iter([])))


def test_skip_is_the_default_and_drops_only_the_refused_record(sdk, caplog):
    bad = {"id": 2, "unknown_field": "x"}
    messages = [record("users", {"id": 1}), record("users", bad), record("users", {"id": 3}), state("users", 3)]
    out = list(DestinationZerobus().write(CONFIG, catalog("users"), iter(messages)))
    assert [m.type for m in out] == [Type.STATE]
    assert ids(sdk()) == [1, 3] and len(sdk().streams) == 2
    assert "refused a record for stream users, skipped it" in caplog.text
    assert "1 records written" not in caplog.text and "2 records written, 1 refused and skipped" in caplog.text


def test_skip_when_the_closed_stream_shows_at_the_next_ingest(sdk):
    writer = ZerobusWriter(CONFIG)
    writer.sdk.fail_ingest_after = 2
    for row in [{"id": 1}, {"id": 2, "unknown_field": "x"}, {"id": 3}, {"id": 4}]:
        writer.ingest("users", row)
    writer.flush()
    assert ids(writer.sdk) == [1, 3, 4] and (writer.sent, writer.skipped) == (3, 1)


def test_skip_when_the_refused_record_is_the_last_one(sdk):
    writer = ZerobusWriter(CONFIG)
    writer.ingest("users", {"id": 1})
    writer.ingest("users", {"id": 2, "unknown_field": "x"})
    writer.flush()
    assert ids(writer.sdk) == [1] and writer.skipped == 1


def test_fail_mode_stops_and_holds_back_the_state(sdk):
    cfg = dict(CONFIG, on_bad_record="fail")
    messages = [record("users", {"id": 1}), state("users", 1), record("users", {"id": 2, "unknown_field": "x"}), state("users", 2)]
    out = DestinationZerobus().write(cfg, catalog("users"), iter(messages))
    assert next(out).state.stream.stream_state == {"cursor": 1}
    with pytest.raises(AirbyteTracedException, match="4044") as raised:
        next(out)
    assert raised.value.failure_type.value == "config_error"
    assert ids(sdk()) == [1]


def test_other_errors_are_not_skipped(sdk):
    writer = ZerobusWriter(CONFIG)
    writer.ingest("users", {"id": 1})
    writer.streams["users"].failed = "Permission denied on table"
    with pytest.raises(NonRetriableException, match="Permission denied"):
        writer.flush()


def test_check_opens_a_stream_to_check_table(sdk):
    status = DestinationZerobus().check(None, dict(CONFIG, check_table="faker_users"))
    assert status.status == Status.SUCCEEDED and "main.airbyte.faker_users" in status.message
    assert sdk().streams[0].table == "main.airbyte.faker_users" and sdk().streams[0].closed


def test_check_without_check_table_reads_the_config_only(sdk):
    status = DestinationZerobus().check(None, CONFIG)
    assert status.status == Status.SUCCEEDED and sdk().streams == []


def test_check_reports_sdk_errors(sdk, monkeypatch):
    monkeypatch.setattr(FakeSdk, "create_stream", lambda *a: (_ for _ in ()).throw(NonRetriableException("Table not found")))
    status = DestinationZerobus().check(None, dict(CONFIG, check_table="nope"))
    assert status.status == Status.FAILED and "Table not found" in status.message
