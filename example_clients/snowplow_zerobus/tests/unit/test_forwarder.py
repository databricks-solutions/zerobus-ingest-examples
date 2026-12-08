"""Forwarder and CLI tests with an in-process fake of the Zerobus Python SDK stream (no network).

The fake follows the SDK behavior seen against a workspace: a refused record closes the stream with a
NonRetriableException ("Invalid argument: … Error Code: 4044"), the records before it are acknowledged,
and the refused record and everything queued after it stay in get_unacked_records().
"""

import json
import threading
from pathlib import Path

import pytest
from zerobus.sdk.shared import NonRetriableException, ZerobusException

from snowplow_zerobus import cli
from snowplow_zerobus.forwarder import Checkpoint, FileLines, Forwarder
from snowplow_zerobus.mapper import BadEvent, EventMapper

SAMPLE = Path(__file__).resolve().parent.parent / "data" / "enriched_sample.tsv"
LINES = SAMPLE.read_text(encoding="utf-8").splitlines(keepends=True)
REFUSED = "Invalid argument: Record decoder/encoder error: invalid float literal. Error Code: 4044"


class FakeStream:
    def __init__(self, sdk):
        self.sdk, self.queue, self.failed, self.closed = sdk, [], None, False

    def ingest_record_offset(self, record):
        if self.failed:
            raise NonRetriableException(f"Stream is closed: {self.failed}")
        self.queue.append(json.loads(record))
        return len(self.queue) - 1

    def flush(self):
        if self.failed:
            raise NonRetriableException(self.failed)
        if self.sdk.error:
            raise ZerobusException(self.sdk.error)
        for i, row in enumerate(self.queue):
            if self.sdk.refuse(row):
                self.sdk.rows.extend(self.queue[:i])
                self.queue, self.failed = self.queue[i:], REFUSED
                raise NonRetriableException(REFUSED)
        if self.queue:
            self.sdk.rows.extend(self.queue)
            self.sdk.flushes.append(len(self.queue))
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
    def __init__(self, refuse=None, error=None, open_error=None):
        self.refuse = refuse or (lambda row: False)
        self.error, self.open_error = error, open_error
        self.rows, self.flushes, self.streams = [], [], []

    def open_stream(self):
        if self.open_error:
            raise NonRetriableException(self.open_error)
        self.streams.append(FakeStream(self))
        return self.streams[-1]


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def lines_of(*items):
    return [(line, 0) for line in items]


def forwarder(sdk, **kwargs):
    return Forwarder(sdk.open_stream, EventMapper(), **kwargs)


def test_batches_by_size_and_final_flush():
    sdk = FakeSdk()
    stats = forwarder(sdk, batch_size=4, flush_interval_seconds=60).run(lines_of(*LINES))
    assert sdk.flushes == [4, 2] and len(sdk.rows) == 6
    assert stats.records_written == 6 and stats.batches == 2 and stats.lines == 6
    assert len(sdk.streams) == 1 and sdk.streams[0].closed


def test_flushes_on_time_when_quiet():
    sdk, clock = FakeSdk(), Clock()
    fw = forwarder(sdk, batch_size=100, flush_interval_seconds=1.0, clock=clock)

    def source():
        yield LINES[0], 0
        clock.now = 0.5
        yield None
        assert sdk.flushes == []
        clock.now = 1.5
        yield None
        assert sdk.flushes == [1]

    fw.run(source())


def test_unreadable_line_is_set_aside_and_the_rest_written(tmp_path):
    dead = tmp_path / "dead.jsonl"
    sdk = FakeSdk()
    stats = forwarder(sdk, batch_size=10, dead_letter_path=str(dead)).run(lines_of(LINES[0], "only\tthree\tfields\n", LINES[1]))
    assert stats.bad_events == 1 and stats.records_written == 2
    entry = json.loads(dead.read_text().strip())
    assert entry["reason"] == "unreadable" and "Expected 131 fields" in entry["error"]
    assert entry["line"] == "only\tthree\tfields"


def test_refused_records_are_set_aside_and_the_rest_resent(tmp_path):
    dead = tmp_path / "dead.jsonl"
    sdk = FakeSdk(refuse=lambda row: row.get("event") == "struct")
    stats = forwarder(sdk, batch_size=10, dead_letter_path=str(dead)).run(lines_of(*LINES))
    assert stats.rejected_records == 2 and stats.records_written == 4
    assert [r["event"] for r in sdk.rows].count("struct") == 0 and len(sdk.rows) == 4
    assert len({r["event_id"] for r in sdk.rows}) == 4  # nothing written twice
    entries = [json.loads(x) for x in dead.read_text().splitlines()]
    assert [e["reason"] for e in entries] == ["refused", "refused"]
    assert all(e["line"].split("\t")[5] == "struct" and "4044" in e["error"] for e in entries)
    assert len(sdk.streams) == 3  # one new stream after each refusal


def test_refusal_seen_while_queueing_resends_the_records_not_yet_queued():
    sdk = FakeSdk(refuse=lambda row: row.get("event") == "struct")
    fw = forwarder(sdk, batch_size=100)
    fw.stream = sdk.open_stream()
    fw.stream.failed = REFUSED  # the server closed the stream after the first queued record
    fw.stream.queue = [{"event_id": "x", "event": "struct"}]
    batch = [(json.dumps(fw.mapper.to_record(line)), line) for line in LINES[:3]]
    rest = fw._drop_refused(NonRetriableException(REFUSED), batch, queued=1)
    assert rest == batch[1:] and fw.stats.rejected_records == 1 and fw.stream is None


def test_fail_mode_stops_on_unreadable_line():
    with pytest.raises(BadEvent):
        forwarder(FakeSdk(), on_bad_record="fail").run(lines_of("x\n"))


def test_fail_mode_stops_on_refused_record():
    sdk = FakeSdk(refuse=lambda row: row.get("event") == "struct")
    fw = forwarder(sdk, on_bad_record="fail")
    with pytest.raises(NonRetriableException, match="4044"):
        fw.run(lines_of(*LINES))
    assert fw.stats.rejected_records == 1 and fw.stats.records_written == len(sdk.rows)


def test_other_errors_are_raised_not_set_aside(tmp_path):
    dead = tmp_path / "dead.jsonl"
    with pytest.raises(ZerobusException, match="unavailable"):
        forwarder(FakeSdk(error="unavailable after recovery retries"), dead_letter_path=str(dead)).run(lines_of(*LINES))
    assert not dead.exists()


def test_blank_lines_are_skipped():
    sdk = FakeSdk()
    stats = forwarder(sdk).run(lines_of("\n", LINES[0], "  \n"))
    assert stats.skipped_blank == 2 and stats.records_written == 1


def write_file(path, lines):
    path.write_text("".join(lines), encoding="utf-8")


def test_checkpoint_moves_after_each_acknowledged_batch_and_resumes(tmp_path):
    src, cp = tmp_path / "enriched.tsv", tmp_path / "cp.json"
    write_file(src, LINES[:4])
    forwarder(FakeSdk(), batch_size=2, checkpoint=Checkpoint(str(cp))).run(FileLines(str(src)))
    assert json.loads(cp.read_text())["offset"] == src.stat().st_size
    with src.open("a", encoding="utf-8") as fh:
        fh.writelines(LINES[4:])
    checkpoint, sdk2 = Checkpoint(str(cp)), FakeSdk()
    forwarder(sdk2, batch_size=10, checkpoint=checkpoint).run(FileLines(str(src), checkpoint.offset))
    assert len(sdk2.rows) == 2  # only the two new lines


def test_checkpoint_does_not_move_when_a_batch_fails(tmp_path):
    src, cp = tmp_path / "enriched.tsv", tmp_path / "cp.json"
    write_file(src, LINES)
    sdk = FakeSdk()
    fw = forwarder(sdk, batch_size=3, checkpoint=Checkpoint(str(cp)))
    original_flush = FakeStream.flush

    def flush_then_fail(stream):
        if sdk.flushes:
            raise ZerobusException("unavailable after recovery retries")
        original_flush(stream)

    FakeStream.flush = flush_then_fail
    try:
        with pytest.raises(ZerobusException):
            fw.run(FileLines(str(src)))
    finally:
        FakeStream.flush = original_flush
    assert json.loads(cp.read_text())["offset"] == len("".join(LINES[:3]).encode("utf-8"))


def test_follow_waits_for_a_line_to_be_finished(tmp_path):
    src = tmp_path / "enriched.tsv"
    src.write_text(LINES[0][:50], encoding="utf-8")  # half a line, as a writer mid-write leaves it
    stop = threading.Event()
    reader = iter(FileLines(str(src), follow=True, poll_seconds=0.01, stop=stop))
    assert next(reader) is None
    with src.open("a", encoding="utf-8") as fh:
        fh.write(LINES[0][50:])
    item = next(item for item in reader if item is not None)
    assert item[0] == LINES[0]
    stop.set()


def test_follow_stops_after_idle_time(tmp_path):
    src = tmp_path / "enriched.tsv"
    write_file(src, LINES[:1])
    clock = Clock()
    reader = FileLines(str(src), follow=True, poll_seconds=0.0, max_idle_seconds=5, clock=clock)
    seen = []
    for item in reader:
        seen.append(item)
        clock.now += 1
    assert seen[0][0] == LINES[0] and seen[1:] == [None] * (len(seen) - 1)
    assert 4 <= len(seen) - 1 <= 6


def test_bad_modes_are_refused():
    with pytest.raises(ValueError):
        forwarder(FakeSdk(), on_bad_record="ignore")
    with pytest.raises(ValueError):
        forwarder(FakeSdk(), batch_size=0)


# ---- command line -------------------------------------------------------------------------------


def cli_setup(tmp_path, monkeypatch, sdk):
    src = tmp_path / "enriched.tsv"
    write_file(src, LINES)
    config = {
        "workspace_url": "https://ws.example.com",
        "zerobus_endpoint": "https://1234.zerobus.us-west-2.cloud.databricks.com",
        "table": "main.snowplow.events",
        "input": str(src),
        "checkpoint_path": str(tmp_path / "cp.json"),
    }
    (tmp_path / "config.json").write_text(json.dumps(config), encoding="utf-8")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "client-id")
    monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "client-secret")
    opened = []

    class Sdk:
        def __init__(self, host, unity_catalog_url):
            assert (host, unity_catalog_url) == (config["zerobus_endpoint"], config["workspace_url"])

        def create_stream(self, client_id, client_secret, table_properties):
            opened.append((client_id, client_secret, table_properties.table_name))
            return sdk.open_stream()

    return ["--config", str(tmp_path / "config.json")], Sdk, opened


def test_cli_writes_the_file_and_saves_the_checkpoint(tmp_path, monkeypatch):
    sdk = FakeSdk()
    argv, factory, opened = cli_setup(tmp_path, monkeypatch, sdk)
    assert cli.main(argv, sdk_factory=factory) == 0
    assert len(sdk.rows) == 6 and opened == [("client-id", "client-secret", "main.snowplow.events")]
    assert cli.main(argv, sdk_factory=factory) == 0  # resumes at the end: nothing sent again
    assert len(sdk.rows) == 6


def test_cli_exit_1_when_the_stream_cannot_open(tmp_path, monkeypatch):
    argv, factory, _ = cli_setup(tmp_path, monkeypatch, FakeSdk(open_error="Table not found"))
    assert cli.main(argv, sdk_factory=factory) == 1


def test_cli_exit_2_without_credentials(tmp_path, monkeypatch):
    argv, factory, _ = cli_setup(tmp_path, monkeypatch, FakeSdk())
    monkeypatch.delenv("DATABRICKS_CLIENT_SECRET")
    assert cli.main(argv, sdk_factory=factory) == 2
