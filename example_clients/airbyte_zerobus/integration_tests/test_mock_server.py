"""Failure tests against the Zerobus Ingest mock server (a test double, not the real service).

Start the mock first (see README, Tests), then:
  ZEROBUS_MOCK_URL=https://localhost:19143 REQUESTS_CA_BUNDLE=<cert-dir>/ca.pem pytest integration_tests
Each test runs the destination's `write` command the way the Airbyte platform does: config and
catalog files, Airbyte messages on stdin, state messages and logs on stdout.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import requests

MOCK = os.environ.get("ZEROBUS_MOCK_URL", "https://localhost:19143")
TABLE = "main.airbyte_test.events"
MAIN = Path(__file__).resolve().parent.parent / "main.py"

pytestmark = pytest.mark.skipif(not os.environ.get("REQUESTS_CA_BUNDLE"), reason="needs the mock server and REQUESTS_CA_BUNDLE")


def control(method, path, **body):
    response = requests.request(method, f"{MOCK}{path}", json=body or None, timeout=10)
    response.raise_for_status()
    return response.json() if response.content else {}


def rows(destination="table"):
    return [r["values"] for r in control("GET", f"/_mock/tables/{TABLE}/rows?destination={destination}&limit=10000")["rows"]]


@pytest.fixture(autouse=True)
def reset():
    control("DELETE", "/_mock/scenario")
    control("POST", "/_mock/reset", tables=[TABLE], schema=True)
    yield
    control("DELETE", "/_mock/scenario")


def config(tmp_path, **extra):
    cfg = {
        "workspace_url": MOCK,
        "workspace_id": "test-workspace-id",
        "zerobus_endpoint": MOCK,
        "client_id": "test-client",
        "client_secret": "test-secret-value",
        "catalog": "main",
        "schema": "airbyte_test",
        "batch_size": 4,
        "max_retries": 2,
        "request_timeout_seconds": 10,
    }
    cfg.update(extra)
    path = tmp_path / "config.json"
    path.write_text(json.dumps(cfg))
    return path


def catalog(tmp_path, stream="events"):
    path = tmp_path / "catalog.json"
    path.write_text(
        json.dumps(
            {
                "streams": [
                    {
                        "stream": {"name": stream, "json_schema": {}, "supported_sync_modes": ["incremental"]},
                        "sync_mode": "incremental",
                        "destination_sync_mode": "append",
                    }
                ]
            }
        )
    )
    return path


def rec(i, **data):
    return {"type": "RECORD", "record": {"stream": "events", "data": {"id": i, "name": f"n{i}", **data}, "emitted_at": 1700000000000 + i}}


def state(n):
    return {"type": "STATE", "state": {"type": "STREAM", "stream": {"stream_descriptor": {"name": "events"}, "stream_state": {"cursor": n}}}}


def run(cmd, tmp_path, messages=(), **cfg):
    args = [sys.executable, str(MAIN), cmd, "--config", str(config(tmp_path, **cfg))]
    if cmd == "write":
        args += ["--catalog", str(catalog(tmp_path))]
    proc = subprocess.run(args, input="\n".join(json.dumps(m) for m in messages) + "\n", capture_output=True, text=True, timeout=120)
    out = [json.loads(line) for line in proc.stdout.splitlines() if line.startswith("{")]
    return proc, out


def states(out):
    return [m["state"]["stream"]["stream_state"]["cursor"] for m in out if m["type"] == "STATE"]


def traces(out):
    return [m["trace"]["error"] for m in out if m["type"] == "TRACE" and m["trace"].get("error")]


def logs(out):
    return " ".join(m["log"]["message"] for m in out if m["type"] == "LOG")


def test_clean_write_returns_every_state_after_its_rows(tmp_path):
    msgs = [rec(i) for i in range(6)] + [state(6)] + [rec(i) for i in range(6, 10)] + [state(10)]
    proc, out = run("write", tmp_path, msgs)
    assert proc.returncode == 0, proc.stderr
    assert states(out) == [6, 10]
    got = sorted(r["id"] for r in rows())
    assert got == list(range(10))
    assert "test-secret-value" not in proc.stdout + proc.stderr


def test_check_passes_and_auth_failure_fails_check(tmp_path):
    proc, out = run("check", tmp_path, check_table="events")
    assert out[-1]["connectionStatus"]["status"] == "SUCCEEDED", out
    control("POST", "/_mock/fail-next", scenario="auth-failure", count=1)
    proc, out = run("check", tmp_path, check_table="events")
    assert out[-1]["connectionStatus"]["status"] == "FAILED"
    assert "test-secret-value" not in json.dumps(out)


def test_auth_failure_at_write_is_a_config_error(tmp_path):
    control("POST", "/_mock/fail-next", scenario="auth-failure", count=1)
    proc, out = run("write", tmp_path, [rec(1), state(1)])
    assert proc.returncode != 0
    assert states(out) == []
    assert traces(out) and traces(out)[0]["failure_type"] == "config_error"


def test_transient_503_is_retried_without_loss(tmp_path):
    control("POST", "/_mock/fail-next", scenario="server-unavailable", count=2, after=1)
    msgs = [rec(i) for i in range(8)] + [state(8)]
    proc, out = run("write", tmp_path, msgs)
    assert proc.returncode == 0, proc.stderr
    assert states(out) == [8]
    assert "insert HTTP 503; retry 1/2" in logs(out)
    cov = control("GET", f"/_mock/tables/{TABLE}/coverage?expected=8&key=id")
    assert cov["missing"] == 0 and cov["duplicate_rows"] == 0


def test_503_outlasting_retries_fails_and_holds_back_state(tmp_path):
    msgs = [rec(0), rec(1), state(2), rec(2), rec(3), state(4)]
    # The token call and the first insert pass; every call after them is refused with 503.
    control("POST", "/_mock/fail-next", scenario="server-unavailable", count=10, after=2)
    proc, out = run("write", tmp_path, msgs, max_retries=1)
    assert proc.returncode != 0
    assert states(out) == [2]  # the first chunk landed; the second never did
    assert traces(out)[0]["failure_type"] == "system_error"
    assert sorted(r["id"] for r in rows()) == [0, 1]


def test_expired_token_is_refreshed(tmp_path):
    proc, out = run("write", tmp_path, [rec(0), state(1)])
    assert proc.returncode == 0
    control("POST", "/_mock/expire-token", count=1)
    proc, out = run("write", tmp_path, [rec(1), rec(2), state(3)])
    assert proc.returncode == 0, proc.stderr
    assert "getting a new token" in logs(out)
    assert sorted(r["id"] for r in rows()) == [0, 1, 2]


def test_bad_record_fail_mode_stops_the_sync(tmp_path):
    msgs = [rec(0), state(1), rec(1), rec(2, unknown_field="x"), rec(3), state(4)]
    proc, out = run("write", tmp_path, msgs)
    assert proc.returncode != 0
    assert states(out) == [1]
    err = traces(out)[0]
    assert err["failure_type"] == "config_error"
    assert "main.airbyte_test.events" in err["message"]


def test_bad_record_skip_mode_writes_the_rest(tmp_path):
    msgs = [rec(0), rec(1), rec(2, unknown_field="x"), rec(3), rec(4), state(5)]
    proc, out = run("write", tmp_path, msgs, on_bad_record="skip")
    assert proc.returncode == 0, proc.stderr
    assert states(out) == [5]
    assert sorted(r["id"] for r in rows()) == [0, 1, 3, 4]
    assert "refused record" in logs(out)


def test_missing_table_is_a_config_error(tmp_path):
    proc, out = run("write", tmp_path, [rec(0), state(1)], table_prefix="missing_")
    assert proc.returncode != 0
    assert traces(out)[0]["failure_type"] == "config_error"
