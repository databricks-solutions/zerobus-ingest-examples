"""Failure tests against the Zerobus Ingest mock server (a test double, not the real service).

Start the mock first (see README, Tests), then:
  ZEROBUS_MOCK_URL=https://localhost:19243 REQUESTS_CA_BUNDLE=<cert-dir>/ca.pem pytest tests/integration
Each test runs the forwarder the way a user does: `python -m snowplow_zerobus --config …`
over a file of Snowplow enriched events.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import requests

MOCK = os.environ.get("ZEROBUS_MOCK_URL", "https://localhost:19243")
TABLE = "main.snowplow_test.events"
ROOT = Path(__file__).resolve().parent.parent.parent
LINES = (ROOT / "tests" / "data" / "enriched_sample.tsv").read_text(encoding="utf-8").splitlines(keepends=True)
SECRET = "test-secret-value"

pytestmark = pytest.mark.skipif(not os.environ.get("REQUESTS_CA_BUNDLE"), reason="needs the mock server and REQUESTS_CA_BUNDLE")


def control(method, path, **body):
    response = requests.request(method, f"{MOCK}{path}", json=body or None, timeout=10)
    response.raise_for_status()
    return response.json() if response.content else {}


def rows():
    return [r["values"] for r in control("GET", f"/_mock/tables/{TABLE}/rows?destination=table&limit=10000")["rows"]]


@pytest.fixture(autouse=True)
def reset():
    control("DELETE", "/_mock/scenario")
    control("POST", "/_mock/reset", tables=[TABLE], schema=True)
    yield
    control("DELETE", "/_mock/scenario")


def numbered(n):
    """n distinct events: the sample lines with event_id (field 7) made unique."""
    out = []
    for i in range(n):
        fields = LINES[i % len(LINES)].rstrip("\n").split("\t")
        fields[6] = f"00000000-0000-4000-8000-{i:012d}"
        out.append("\t".join(fields) + "\n")
    return out


def with_field(line, index, value):
    fields = line.rstrip("\n").split("\t")
    fields[index] = value
    return "\t".join(fields) + "\n"


def run(tmp_path, lines, **cfg):
    src = tmp_path / "enriched.tsv"
    if lines is not None:
        src.write_text("".join(lines), encoding="utf-8")
    config = {
        "workspace_url": MOCK,
        "workspace_id": "test-workspace-id",
        "zerobus_endpoint": MOCK,
        "table": TABLE,
        "input": str(src),
        "checkpoint_path": str(tmp_path / "checkpoint.json"),
        "dead_letter_path": str(tmp_path / "dead-letter.jsonl"),
        "batch_size": 4,
        "max_retries": 2,
        "request_timeout_seconds": 10,
    }
    config.update(cfg)
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config))
    env = dict(os.environ, DATABRICKS_CLIENT_ID="test-client", DATABRICKS_CLIENT_SECRET=SECRET)
    proc = subprocess.run(
        [sys.executable, "-m", "snowplow_zerobus", "--config", str(path)], cwd=ROOT, env=env, capture_output=True, text=True, timeout=120
    )
    assert SECRET not in proc.stdout + proc.stderr
    return proc


def dead_letters(tmp_path):
    path = tmp_path / "dead-letter.jsonl"
    return [json.loads(x) for x in path.read_text().splitlines()] if path.exists() else []


def test_clean_run_writes_every_event(tmp_path):
    proc = run(tmp_path, numbered(10))
    assert proc.returncode == 0, proc.stderr
    got = rows()
    assert sorted(r["event_id"] for r in got) == [f"00000000-0000-4000-8000-{i:012d}" for i in range(10)]
    unstruct = [r for r in got if r["event"] == "unstruct"]
    assert unstruct and "link_click" in unstruct[0]["unstruct_event"]
    assert "records written 10 in 3 batches" in proc.stderr


def test_restart_resumes_from_the_checkpoint(tmp_path):
    lines = numbered(12)
    proc = run(tmp_path, lines[:6])
    assert proc.returncode == 0, proc.stderr
    with (tmp_path / "enriched.tsv").open("a", encoding="utf-8") as fh:
        fh.writelines(lines[6:])
    proc = run(tmp_path, None)
    assert proc.returncode == 0, proc.stderr
    assert "resuming" in proc.stderr
    cov = control("GET", f"/_mock/tables/{TABLE}/coverage?expected=12&key=event_id")
    assert len(rows()) == 12 and cov["duplicate_rows"] == 0


def test_transient_503_is_retried_without_loss(tmp_path):
    control("POST", "/_mock/fail-next", scenario="server-unavailable", count=2, after=1)
    proc = run(tmp_path, numbered(8))
    assert proc.returncode == 0, proc.stderr
    assert "insert HTTP 503; retry 1/2" in proc.stderr
    assert len(rows()) == 8


def test_503_outlasting_retries_stops_and_keeps_the_checkpoint(tmp_path):
    # The token call and the first insert pass; the second insert and its one retry get 503.
    control("POST", "/_mock/fail-next", scenario="server-unavailable", count=2, after=2)
    proc = run(tmp_path, numbered(8), max_retries=1)
    assert proc.returncode == 1
    assert len(rows()) == 4
    first_four = len("".join(numbered(8)[:4]).encode("utf-8"))
    assert json.loads((tmp_path / "checkpoint.json").read_text())["offset"] == first_four
    proc = run(tmp_path, None)  # the injected failures are used up: the restart sends the rest
    assert proc.returncode == 0, proc.stderr
    assert len(rows()) == 8


def test_auth_failure_stops_with_exit_1(tmp_path):
    control("POST", "/_mock/fail-next", scenario="auth-failure", count=1)
    proc = run(tmp_path, numbered(2))
    assert proc.returncode == 1
    assert "token request refused" in proc.stderr
    assert rows() == []


def test_expired_token_is_refreshed(tmp_path):
    lines = numbered(6)
    run(tmp_path, lines[:2], batch_size=1)
    control("POST", "/_mock/expire-token", count=1)
    proc = run(tmp_path, lines, batch_size=10)
    assert proc.returncode == 0, proc.stderr
    assert len(rows()) == 6


def test_refused_record_is_set_aside_and_the_rest_written(tmp_path):
    lines = numbered(6)
    struct = next(i for i, line in enumerate(lines) if line.split("\t")[5] == "struct")
    lines[struct] = with_field(lines[struct], 57, "not-a-number")  # se_value into a DOUBLE column
    lines.insert(3, "not\tan\tenriched\tevent\n")
    proc = run(tmp_path, lines)
    assert proc.returncode == 0, proc.stderr
    assert len(rows()) == 5
    reasons = sorted(d["reason"] for d in dead_letters(tmp_path))
    assert reasons == ["refused", "unreadable"]


def test_missing_table_stops_with_exit_1(tmp_path):
    proc = run(tmp_path, numbered(2), table="main.snowplow_test.missing")
    assert proc.returncode == 1
    assert rows() == []


def test_config_without_credentials_is_exit_2(tmp_path):
    path = tmp_path / "config.json"
    path.write_text(json.dumps({"workspace_url": MOCK, "workspace_id": "x", "zerobus_endpoint": MOCK, "table": TABLE}))
    env = {k: v for k, v in os.environ.items() if not k.startswith("DATABRICKS_")}
    proc = subprocess.run([sys.executable, "-m", "snowplow_zerobus", "--config", str(path)], cwd=ROOT, env=env, capture_output=True, text=True)
    assert proc.returncode == 2 and "DATABRICKS_CLIENT_SECRET" in proc.stderr
