import json

import pytest
import requests

from destination_zerobus.client import ZerobusError, ZerobusRejected, ZerobusRestClient


class FakeResponse:
    def __init__(self, status, body=None, text=""):
        self.status_code = status
        self._body = body
        self.text = text or (json.dumps(body) if body is not None else "")

    def json(self):
        return self._body


class FakeSession:
    """Answers token and insert calls from queues; records every call."""

    def __init__(self, inserts=None, tokens=None, judge=None):
        self.inserts = list(inserts or [])
        self.tokens = list(tokens or [])
        self.judge = judge
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if url.endswith("/oidc/v1/token"):
            item = self.tokens.pop(0) if self.tokens else FakeResponse(200, {"access_token": f"tok{len(self.calls)}", "expires_in": 3600})
        elif self.judge:
            item = self.judge(json.loads(kwargs["data"].decode()))
        else:
            item = self.inserts.pop(0) if self.inserts else FakeResponse(200, {})
        if isinstance(item, Exception):
            raise item
        return item

    def token_calls(self):
        return [c for c in self.calls if c[0].endswith("/oidc/v1/token")]

    def insert_calls(self):
        return [c for c in self.calls if "/insert" in c[0]]


def make(session, clock=lambda: 0.0, **kw):
    sleeps = []
    client = ZerobusRestClient(
        "https://ws.example.com/",
        "test-workspace-id",
        "https://test-workspace-id.zerobus.us-west-2.cloud.databricks.com",
        "client-id",
        "client-secret",
        session=session,
        sleep=sleeps.append,
        clock=clock,
        **kw,
    )
    return client, sleeps


TABLE = "main.airbyte.users"


def test_token_request_is_table_scoped():
    session = FakeSession()
    client, _ = make(session)
    client.insert(TABLE, [{"id": 1}])
    url, kwargs = session.token_calls()[0]
    assert url == "https://ws.example.com/oidc/v1/token"
    assert kwargs["auth"] == ("client-id", "client-secret")
    data = kwargs["data"]
    assert data["grant_type"] == "client_credentials"
    assert data["scope"] == "all-apis"
    assert data["resource"] == "api://databricks/workspaces/test-workspace-id/zerobusDirectWriteApi"
    details = json.loads(data["authorization_details"])
    assert [d["object_type"] for d in details] == ["CATALOG", "SCHEMA", "TABLE"]
    assert details[0]["object_full_path"] == "main"
    assert details[1]["object_full_path"] == "main.airbyte"
    assert details[2] == {
        "type": "unity_catalog_privileges",
        "privileges": ["SELECT", "MODIFY"],
        "object_type": "TABLE",
        "object_full_path": TABLE,
        "operations": ["zerobuswrite"],
    }


def test_insert_posts_a_json_array_with_bearer_token():
    session = FakeSession()
    client, _ = make(session)
    client.insert(TABLE, [{"id": 1}, {"id": 2}])
    url, kwargs = session.insert_calls()[0]
    assert url == "https://test-workspace-id.zerobus.us-west-2.cloud.databricks.com/zerobus/v1/tables/main.airbyte.users/insert"
    assert kwargs["headers"]["Content-Type"] == "application/json"
    assert kwargs["headers"]["Authorization"].startswith("Bearer ")
    assert json.loads(kwargs["data"].decode()) == [{"id": 1}, {"id": 2}]


def test_token_is_cached_per_table_and_refreshed_before_expiry():
    now = [0.0]
    session = FakeSession()
    client, _ = make(session, clock=lambda: now[0])
    client.insert(TABLE, [{"id": 1}])
    client.insert(TABLE, [{"id": 2}])
    assert len(session.token_calls()) == 1
    client.insert("main.airbyte.products", [{"id": 3}])
    assert len(session.token_calls()) == 2  # one token per table
    now[0] = 3600 - 299  # inside the 300 s refresh margin
    client.insert(TABLE, [{"id": 4}])
    assert len(session.token_calls()) == 3


def test_401_gets_a_new_token_once():
    session = FakeSession(inserts=[FakeResponse(401, text="expired"), FakeResponse(200, {})])
    client, _ = make(session)
    client.insert(TABLE, [{"id": 1}])
    assert len(session.token_calls()) == 2
    assert len(session.insert_calls()) == 2


def test_401_twice_is_a_config_error():
    session = FakeSession(inserts=[FakeResponse(401, text="no"), FakeResponse(401, text="no")])
    client, _ = make(session)
    with pytest.raises(ZerobusError) as info:
        client.insert(TABLE, [{"id": 1}])
    assert info.value.status == 401 and info.value.config_error


@pytest.mark.parametrize("status", [429, 500, 503])
def test_retryable_status_is_retried_with_backoff(status):
    session = FakeSession(inserts=[FakeResponse(status), FakeResponse(status), FakeResponse(200, {})])
    client, sleeps = make(session)
    client.insert(TABLE, [{"id": 1}])
    assert sleeps == [1.0, 2.0]
    assert client.retries == 2


def test_network_error_is_retried():
    session = FakeSession(inserts=[requests.ConnectionError("reset"), FakeResponse(200, {})])
    client, sleeps = make(session)
    client.insert(TABLE, [{"id": 1}])
    assert sleeps == [1.0]


def test_retries_run_out():
    session = FakeSession(inserts=[FakeResponse(503)] * 3)
    client, sleeps = make(session, max_retries=2)
    with pytest.raises(ZerobusError) as info:
        client.insert(TABLE, [{"id": 1}])
    assert info.value.status == 503 and not info.value.config_error
    assert len(sleeps) == 2


def test_400_is_rejected_not_retried():
    session = FakeSession(inserts=[FakeResponse(400, text="unrecognized field name 'x'")])
    client, sleeps = make(session)
    with pytest.raises(ZerobusRejected):
        client.insert(TABLE, [{"x": 1}])
    assert sleeps == []


def test_404_is_a_config_error():
    session = FakeSession(inserts=[FakeResponse(404, text="table not found")])
    client, _ = make(session)
    with pytest.raises(ZerobusError) as info:
        client.insert(TABLE, [{"id": 1}])
    assert info.value.config_error and not isinstance(info.value, ZerobusRejected)


def test_token_refused_is_a_config_error_and_secret_not_in_message():
    session = FakeSession(tokens=[FakeResponse(401, {"error": "invalid_client"})])
    client, _ = make(session)
    with pytest.raises(ZerobusError) as info:
        client.insert(TABLE, [{"id": 1}])
    assert info.value.config_error
    assert "client-secret" not in str(info.value)


def test_isolating_finds_the_bad_records_and_writes_the_rest():
    written = []

    def judge(rows):
        if any(r.get("bad") for r in rows):
            return FakeResponse(400, text="invalid digit found in string")
        written.extend(rows)
        return FakeResponse(200, {})

    session = FakeSession(judge=judge)
    client, _ = make(session)
    rows = [{"i": i, "bad": i in (2, 5)} for i in range(8)]
    rejected = client.insert_isolating(TABLE, rows)
    assert [r.index for r in rejected] == [2, 5]
    assert sorted(r["i"] for r in written) == [0, 1, 3, 4, 6, 7]
    assert all(r.status == 400 for r in rejected)


def test_bad_table_name():
    client, _ = make(FakeSession())
    with pytest.raises(ZerobusError):
        client.insert("only.two", [{"id": 1}])
