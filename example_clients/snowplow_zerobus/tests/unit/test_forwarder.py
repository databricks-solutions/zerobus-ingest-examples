import json
import threading
from pathlib import Path

import pytest

from snowplow_zerobus.client import RejectedRecord, ZerobusError
from snowplow_zerobus.forwarder import Checkpoint, FileLines, Forwarder
from snowplow_zerobus.mapper import BadEvent, EventMapper

SAMPLE = Path(__file__).resolve().parent.parent / "data" / "enriched_sample.tsv"
LINES = SAMPLE.read_text(encoding="utf-8").splitlines(keepends=True)
TABLE = "main.snowplow.events"


class FakeClient:
    """Stands in for ZerobusRestClient: records batches; refuses records that match `refuse`."""

    def __init__(self, refuse=None, error_on_call=None):
        self.batches = []
        self.refuse = refuse or (lambda record: False)
        self.error_on_call = error_on_call
        self.calls = 0

    def insert_isolating(self, table, records, offset=0):
        self.calls += 1
        if self.error_on_call == self.calls:
            raise ZerobusError("insert failed after retries: HTTP 503")
        rejected = [RejectedRecord(i, 400, "HTTP 400 refused") for i, r in enumerate(records) if self.refuse(r)]
        self.batches.append([r for i, r in enumerate(records) if not self.refuse(r)])
        return rejected


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def lines_of(*items):
    return [(line, 0) for line in items]


def test_batches_by_size_and_final_flush():
    client = FakeClient()
    stats = Forwarder(client, TABLE, EventMapper(), batch_size=4, flush_interval_seconds=60).run(lines_of(*LINES))
    assert [len(b) for b in client.batches] == [4, 2]
    assert stats.records_written == 6 and stats.lines == 6


def test_flushes_on_time_when_quiet():
    client, clock = FakeClient(), Clock()
    fw = Forwarder(client, TABLE, EventMapper(), batch_size=100, flush_interval_seconds=1.0, clock=clock)

    def source():
        yield LINES[0], 0
        clock.now = 0.5
        yield None
        assert client.batches == []
        clock.now = 1.5
        yield None
        assert [len(b) for b in client.batches] == [1]

    fw.run(source())


def test_unreadable_line_is_set_aside_and_the_rest_written(tmp_path):
    dead = tmp_path / "dead.jsonl"
    client = FakeClient()
    stats = Forwarder(client, TABLE, EventMapper(), batch_size=10, dead_letter_path=str(dead)).run(
        lines_of(LINES[0], "only\tthree\tfields\n", LINES[1])
    )
    assert stats.bad_events == 1 and stats.records_written == 2
    entry = json.loads(dead.read_text().strip())
    assert entry["reason"] == "unreadable" and "Expected 131 fields" in entry["error"]
    assert entry["line"] == "only\tthree\tfields"


def test_refused_record_is_set_aside(tmp_path):
    dead = tmp_path / "dead.jsonl"
    client = FakeClient(refuse=lambda r: r.get("event") == "struct")
    stats = Forwarder(client, TABLE, EventMapper(), batch_size=10, dead_letter_path=str(dead)).run(lines_of(*LINES))
    assert stats.rejected_records == 2 and stats.records_written == 4
    reasons = [json.loads(x)["reason"] for x in dead.read_text().splitlines()]
    assert reasons == ["refused", "refused"]


def test_fail_mode_stops_on_unreadable_line():
    with pytest.raises(BadEvent):
        Forwarder(FakeClient(), TABLE, EventMapper(), on_bad_record="fail").run(lines_of("x\n"))


def test_fail_mode_stops_on_refused_record():
    client = FakeClient(refuse=lambda r: r.get("event") == "struct")
    with pytest.raises(ZerobusError, match="refused"):
        Forwarder(client, TABLE, EventMapper(), on_bad_record="fail").run(lines_of(*LINES))


def test_blank_lines_are_skipped():
    client = FakeClient()
    stats = Forwarder(client, TABLE, EventMapper()).run(lines_of("\n", LINES[0], "  \n"))
    assert stats.skipped_blank == 2 and stats.records_written == 1


def write_file(path, lines):
    path.write_text("".join(lines), encoding="utf-8")


def test_checkpoint_moves_after_each_accepted_batch_and_resumes(tmp_path):
    src, cp = tmp_path / "enriched.tsv", tmp_path / "cp.json"
    write_file(src, LINES[:4])
    client = FakeClient()
    Forwarder(client, TABLE, EventMapper(), batch_size=2, checkpoint=Checkpoint(str(cp))).run(FileLines(str(src)))
    assert json.loads(cp.read_text())["offset"] == src.stat().st_size
    with src.open("a", encoding="utf-8") as fh:
        fh.writelines(LINES[4:])
    checkpoint = Checkpoint(str(cp))
    client2 = FakeClient()
    Forwarder(client2, TABLE, EventMapper(), batch_size=10, checkpoint=checkpoint).run(FileLines(str(src), checkpoint.offset))
    assert sum(len(b) for b in client2.batches) == 2  # only the two new lines


def test_checkpoint_does_not_move_when_a_batch_fails(tmp_path):
    src, cp = tmp_path / "enriched.tsv", tmp_path / "cp.json"
    write_file(src, LINES)
    client = FakeClient(error_on_call=2)
    with pytest.raises(ZerobusError):
        Forwarder(client, TABLE, EventMapper(), batch_size=3, checkpoint=Checkpoint(str(cp))).run(FileLines(str(src)))
    first_three = len("".join(LINES[:3]).encode("utf-8"))
    assert json.loads(cp.read_text())["offset"] == first_three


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
        Forwarder(FakeClient(), TABLE, EventMapper(), on_bad_record="ignore")
    with pytest.raises(ValueError):
        Forwarder(FakeClient(), TABLE, EventMapper(), batch_size=0)
