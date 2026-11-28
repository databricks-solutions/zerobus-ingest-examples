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

from destination_zerobus import destination as dest_mod
from destination_zerobus.client import ZerobusRejected
from destination_zerobus.destination import DestinationZerobus, ZerobusConfig, to_row

CONFIG = {
    "workspace_url": "https://ws.example.com",
    "workspace_id": "test-workspace-id",
    "zerobus_endpoint": "https://test-workspace-id.zerobus.us-west-2.cloud.databricks.com",
    "client_id": "client-id",
    "client_secret": "client-secret",
    "catalog": "main",
    "schema": "airbyte",
    "table_prefix": "faker_",
    "batch_size": 3,
}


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


class FakeClient:
    def __init__(self, reject=lambda row: False):
        self.inserts = []
        self.reject = reject
        self.requests_sent = 0
        self.retries = 0
        self.events = []

    def insert(self, table, rows):
        self.requests_sent += 1
        if any(self.reject(r) for r in rows):
            raise ZerobusRejected("insert refused: HTTP 400 bad", status=400)
        self.inserts.append((table, list(rows)))
        self.events.append(("insert", table, len(rows)))

    def insert_isolating(self, table, rows, offset=0):
        from destination_zerobus.client import RejectedRecord

        bad = [RejectedRecord(i, 400, "HTTP 400 bad") for i, r in enumerate(rows) if self.reject(r)]
        good = [r for r in rows if not self.reject(r)]
        if good:
            self.insert(table, good)
        return bad

    def fetch_table_token(self, table):
        self.events.append(("token", table))

    def check_credentials(self):
        self.events.append(("credentials",))


@pytest.fixture
def fake(monkeypatch):
    client = FakeClient()
    monkeypatch.setattr(dest_mod, "_client", lambda cfg: client)
    return client


def run_write(config, cat, messages, fake_client):
    out = []
    for m in DestinationZerobus().write(config, cat, iter(messages)):
        fake_client.events.append(("state", m.state.stream.stream_state.cursor if hasattr(m.state.stream.stream_state, "cursor") else None))
        out.append(m)
    return out


def test_state_is_emitted_only_after_preceding_records_are_written(fake):
    msgs = [record("users", {"id": 1}), record("users", {"id": 2}), state("users", 2), record("users", {"id": 3}), state("users", 3)]
    out = run_write(CONFIG, catalog("users"), msgs, fake)
    assert [m.type for m in out] == [Type.STATE, Type.STATE]
    kinds = [e[0] for e in fake.events]
    assert kinds == ["insert", "state", "insert", "state"]
    assert fake.inserts[0][0] == "main.airbyte.faker_users"
    assert [r["id"] for r in fake.inserts[0][1]] == [1, 2]


def test_batch_size_triggers_a_flush_and_the_tail_is_flushed_at_the_end(fake):
    msgs = [record("users", {"id": i}) for i in range(7)]
    out = run_write(CONFIG, catalog("users"), msgs, fake)
    assert out == []
    assert [len(rows) for _, rows in fake.inserts] == [3, 3, 1]


def test_each_stream_goes_to_its_own_table(fake):
    msgs = [record("users", {"id": 1}), record("products", {"id": 9}), state("users", 1)]
    run_write(CONFIG, catalog("users", "products"), msgs, fake)
    assert sorted(t for t, _ in fake.inserts) == ["main.airbyte.faker_products", "main.airbyte.faker_users"]


def test_records_for_unknown_streams_are_skipped(fake):
    run_write(CONFIG, catalog("users"), [record("other", {"id": 1}), record("users", {"id": 2})], fake)
    assert [t for t, _ in fake.inserts] == ["main.airbyte.faker_users"]


def test_overwrite_mode_is_refused(fake):
    with pytest.raises(AirbyteTracedException):
        list(DestinationZerobus().write(CONFIG, catalog("users", mode=DestinationSyncMode.overwrite), iter([])))


def test_fail_mode_raises_and_holds_back_later_state(fake):
    fake.reject = lambda r: r.get("bad")
    msgs = [record("users", {"id": 1}), state("users", 1), record("users", {"id": 2, "bad": True}), state("users", 2)]
    out = []
    with pytest.raises(AirbyteTracedException) as info:
        for m in DestinationZerobus().write(CONFIG, catalog("users"), iter(msgs)):
            out.append(m)
    assert len(out) == 1  # only the state after the good record
    assert "faker_users" in info.value.message


def test_skip_mode_writes_the_good_records_and_goes_on(fake):
    fake.reject = lambda r: r.get("bad")
    cfg = dict(CONFIG, on_bad_record="skip")
    msgs = [record("users", {"id": 1}), record("users", {"id": 2, "bad": True}), record("users", {"id": 3}), state("users", 3)]
    out = list(DestinationZerobus().write(cfg, catalog("users"), iter(msgs)))
    assert len(out) == 1
    assert [r["id"] for _, rows in fake.inserts for r in rows] == [1, 3]


def test_to_row_json_strings_and_metadata():
    cfg = ZerobusConfig.from_mapping(CONFIG)
    msg = AirbyteRecordMessage(stream="users", data={"id": 1, "address": {"city": "X"}, "tags": [1, 2]}, emitted_at=1700000000123)
    row = to_row(msg, cfg)
    assert row["address"] == '{"city":"X"}'
    assert row["tags"] == "[1,2]"
    assert row["_airbyte_emitted_at"] == 1700000000123
    assert len(row["_airbyte_raw_id"]) == 36


def test_to_row_as_is_without_metadata():
    cfg = ZerobusConfig.from_mapping(dict(CONFIG, nested_values="as_is", include_airbyte_metadata=False))
    msg = AirbyteRecordMessage(stream="users", data={"id": 1, "address": {"city": "X"}}, emitted_at=1)
    assert to_row(msg, cfg) == {"id": 1, "address": {"city": "X"}}


@pytest.mark.parametrize(
    "change",
    [{"workspace_url": "ws.example.com"}, {"batch_size": 0}, {"nested_values": "flat"}, {"on_bad_record": "drop"}],
)
def test_bad_config_values(change):
    with pytest.raises(ValueError):
        ZerobusConfig.from_mapping(dict(CONFIG, **change))


def test_check_with_and_without_check_table(fake):
    status = DestinationZerobus().check(None, dict(CONFIG, check_table="users"))
    assert status.status == Status.SUCCEEDED
    assert fake.events[-1] == ("token", "main.airbyte.faker_users")
    status = DestinationZerobus().check(None, CONFIG)
    assert status.status == Status.SUCCEEDED
    assert fake.events[-1] == ("credentials",)


def test_check_reports_a_bad_config():
    status = DestinationZerobus().check(None, dict(CONFIG, workspace_url="nope"))
    assert status.status == Status.FAILED
    assert "client-secret" not in status.message


def test_spec_lists_append_only_and_masks_the_secret():
    spec = DestinationZerobus().spec(None)
    assert [m.value for m in spec.supported_destination_sync_modes] == ["append"]
    assert spec.connectionSpecification["properties"]["client_secret"]["airbyte_secret"] is True


ENV_NAMES = ("ZEROBUS_CLIENT_ID", "DATABRICKS_CLIENT_ID", "ZEROBUS_CLIENT_SECRET", "DATABRICKS_CLIENT_SECRET")


@pytest.fixture
def clean_env(monkeypatch):
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def without(*keys):
    return {k: v for k, v in CONFIG.items() if k not in keys}


def test_secret_comes_from_zerobus_client_secret_when_the_config_has_none(clean_env):
    clean_env.setenv("ZEROBUS_CLIENT_SECRET", "env-secret")
    clean_env.setenv("DATABRICKS_CLIENT_SECRET", "other-env-secret")
    assert ZerobusConfig.from_mapping(without("client_secret")).client_secret == "env-secret"


def test_secret_falls_back_to_databricks_client_secret(clean_env):
    clean_env.setenv("DATABRICKS_CLIENT_SECRET", "env-secret")
    assert ZerobusConfig.from_mapping(without("client_secret")).client_secret == "env-secret"


def test_config_secret_wins_over_the_environment(clean_env):
    clean_env.setenv("ZEROBUS_CLIENT_SECRET", "env-secret")
    clean_env.setenv("DATABRICKS_CLIENT_SECRET", "other-env-secret")
    assert ZerobusConfig.from_mapping(CONFIG).client_secret == "client-secret"


def test_client_id_from_config_or_environment(clean_env):
    clean_env.setenv("DATABRICKS_CLIENT_ID", "env-client-id")
    assert ZerobusConfig.from_mapping(without("client_id")).client_id == "env-client-id"
    assert ZerobusConfig.from_mapping(CONFIG).client_id == "client-id"
    clean_env.setenv("ZEROBUS_CLIENT_ID", "zb-client-id")
    assert ZerobusConfig.from_mapping(without("client_id")).client_id == "zb-client-id"


def test_missing_secret_everywhere_is_a_config_error(clean_env):
    with pytest.raises(ValueError, match="ZEROBUS_CLIENT_SECRET or DATABRICKS_CLIENT_SECRET"):
        ZerobusConfig.from_mapping(without("client_secret"))
    status = DestinationZerobus().check(None, without("client_secret"))
    assert status.status == Status.FAILED


def test_env_secret_is_masked_in_logs(clean_env):
    from airbyte_cdk.utils.airbyte_secrets_utils import filter_secrets

    clean_env.setenv("ZEROBUS_CLIENT_SECRET", "env-secret-value-123")
    ZerobusConfig.from_mapping(without("client_secret"))
    assert "env-secret-value-123" not in filter_secrets("token request with env-secret-value-123")


def test_spec_does_not_require_the_client_id_or_secret_in_the_config():
    spec = DestinationZerobus().spec(None).connectionSpecification
    assert "client_secret" not in spec["required"] and "client_id" not in spec["required"]
    assert spec["properties"]["client_secret"]["airbyte_secret"] is True
