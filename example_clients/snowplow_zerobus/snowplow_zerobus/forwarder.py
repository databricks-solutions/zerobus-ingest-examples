"""Read enriched events line by line, batch them, and write each batch to Zerobus Ingest.

Delivery is at least once. With a file input and a checkpoint file, the checkpoint holds the
byte offset after the last line that was written or set aside, and it moves only after the
batch holding that line is accepted. A restart resumes from it, so a batch in flight when the
process stops is sent again.
"""

import json
import logging
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterator, List, Optional, TextIO, Tuple

from snowplow_zerobus.client import ZerobusError, ZerobusRestClient
from snowplow_zerobus.mapper import BadEvent, EventMapper

logger = logging.getLogger("snowplow_zerobus")

BAD_RECORD_MODES = ("dead-letter", "fail")


@dataclass
class Stats:
    lines: int = 0
    records_written: int = 0
    batches: int = 0
    bad_events: int = 0
    rejected_records: int = 0
    skipped_blank: int = 0
    extra: Dict[str, Any] = field(default_factory=dict)

    def summary(self) -> str:
        return (
            f"lines read {self.lines}, records written {self.records_written} in {self.batches} batches, "
            f"unreadable events {self.bad_events}, records refused {self.rejected_records}"
        )


class Checkpoint:
    """Byte offset of the next unread line, kept in a small file (written atomically)."""

    def __init__(self, path: Optional[str]):
        self.path = path
        self.offset = 0
        if path and os.path.exists(path):
            with open(path, encoding="utf-8") as fh:
                self.offset = int(json.load(fh).get("offset", 0))

    def save(self, offset: int) -> None:
        if not self.path or offset == self.offset:
            return
        tmp = f"{self.path}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"offset": offset}, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.path)
        self.offset = offset


class FileLines:
    """Lines of a file from a start offset. With follow=True, waits for more lines at the end
    (like `tail -f`) until stop is set or max_idle_seconds pass with nothing new.

    Yields (line, offset_after_line), or None when there is nothing new, so the caller can
    flush on time."""

    def __init__(
        self,
        path: str,
        start_offset: int = 0,
        follow: bool = False,
        poll_seconds: float = 0.2,
        max_idle_seconds: Optional[float] = None,
        stop: Optional[threading.Event] = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.path = path
        self.start_offset = start_offset
        self.follow = follow
        self.poll_seconds = poll_seconds
        self.max_idle_seconds = max_idle_seconds
        self.stop = stop or threading.Event()
        self.clock = clock

    def __iter__(self) -> Iterator[Optional[Tuple[str, int]]]:
        with open(self.path, "rb") as fh:
            fh.seek(self.start_offset)
            partial = b""
            idle_since = self.clock()
            while not self.stop.is_set():
                chunk = fh.readline()
                if chunk:
                    partial += chunk
                    if not partial.endswith(b"\n"):
                        continue  # the writer has not finished this line yet
                    line, partial = partial, b""
                    idle_since = self.clock()
                    yield line.decode("utf-8", errors="replace"), fh.tell()
                    continue
                if not self.follow:
                    if partial:  # last line without a newline
                        yield partial.decode("utf-8", errors="replace"), fh.tell()
                    return
                if self.max_idle_seconds is not None and self.clock() - idle_since >= self.max_idle_seconds:
                    logger.info(f"no new lines for {self.max_idle_seconds:g}s; stopping")
                    return
                yield None
                self.stop.wait(self.poll_seconds)


class StreamLines:
    """Lines from a text stream such as stdin (no checkpoint). A reader thread lets the
    forwarder flush on time while the stream is quiet."""

    def __init__(self, stream: TextIO, poll_seconds: float = 0.2, stop: Optional[threading.Event] = None):
        self.stream = stream
        self.poll_seconds = poll_seconds
        self.stop = stop or threading.Event()

    def __iter__(self) -> Iterator[Optional[Tuple[str, int]]]:
        import queue

        q: "queue.Queue[Optional[str]]" = queue.Queue(maxsize=10000)

        def read() -> None:
            for line in self.stream:
                q.put(line)
            q.put(None)

        threading.Thread(target=read, daemon=True).start()
        while not self.stop.is_set():
            try:
                line = q.get(timeout=self.poll_seconds)
            except queue.Empty:
                yield None
                continue
            if line is None:
                return
            yield line, 0


class Forwarder:
    def __init__(
        self,
        client: ZerobusRestClient,
        table: str,
        mapper: EventMapper,
        *,
        batch_size: int = 200,
        flush_interval_seconds: float = 1.0,
        on_bad_record: str = "dead-letter",
        dead_letter_path: Optional[str] = None,
        checkpoint: Optional[Checkpoint] = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        if on_bad_record not in BAD_RECORD_MODES:
            raise ValueError(f"on_bad_record must be one of {BAD_RECORD_MODES}, got {on_bad_record!r}")
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        self.client = client
        self.table = table
        self.mapper = mapper
        self.batch_size = batch_size
        self.flush_interval = flush_interval_seconds
        self.on_bad_record = on_bad_record
        self.dead_letter_path = dead_letter_path
        self.checkpoint = checkpoint or Checkpoint(None)
        self.clock = clock
        self.stats = Stats()
        self._pending: List[Tuple[Dict[str, Any], str]] = []
        self._consumed_offset = self.checkpoint.offset
        self._last_flush = clock()

    # ---- bad records ------------------------------------------------------------------------

    def _set_aside(self, reason: str, line: str, error: str) -> None:
        logger.warning(f"set aside one {reason} record: {error[:300]}")
        if self.dead_letter_path:
            with open(self.dead_letter_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps({"reason": reason, "error": error, "line": line.rstrip("\r\n")}) + "\n")

    # ---- batches ----------------------------------------------------------------------------

    def flush(self) -> None:
        if self._pending:
            batch, self._pending = self._pending, []
            records = [record for record, _ in batch]
            rejected = self.client.insert_isolating(self.table, records)
            self.stats.batches += 1
            self.stats.records_written += len(records) - len(rejected)
            for item in rejected:
                self.stats.rejected_records += 1
                if self.on_bad_record == "fail":
                    raise ZerobusError(f"record refused by {self.table}: {item.message}", status=item.status)
                self._set_aside("refused", batch[item.index][1], item.message)
        self.checkpoint.save(self._consumed_offset)
        self._last_flush = self.clock()

    def handle(self, line: str, offset_after: int) -> None:
        self.stats.lines += 1
        if offset_after:
            self._consumed_offset = offset_after
        if not line.strip():
            self.stats.skipped_blank += 1
            return
        try:
            record = self.mapper.to_record(line)
        except BadEvent as exc:
            self.stats.bad_events += 1
            if self.on_bad_record == "fail":
                raise
            self._set_aside("unreadable", line, str(exc))
            return
        self._pending.append((record, line))
        if len(self._pending) >= self.batch_size:
            self.flush()

    def run(self, lines) -> Stats:
        for item in lines:
            if item is not None:
                self.handle(*item)
            if self.clock() - self._last_flush >= self.flush_interval:
                self.flush()
        self.flush()
        return self.stats

