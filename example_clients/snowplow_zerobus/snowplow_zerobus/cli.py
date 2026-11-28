"""Command line: python -m snowplow_zerobus --config config.json [options]

The client ID and the OAuth secret come from the DATABRICKS_CLIENT_ID and
DATABRICKS_CLIENT_SECRET environment variables, never from the config file.
String values in the config file can name environment variables as ${NAME}.
"""

import argparse
import json
import logging
import os
import signal
import sys
import threading
from typing import Any, Dict, List, Optional

from snowplow_zerobus import __version__
from snowplow_zerobus.client import ZerobusError, ZerobusRestClient
from snowplow_zerobus.forwarder import BAD_RECORD_MODES, Checkpoint, FileLines, Forwarder, StreamLines
from snowplow_zerobus.mapper import EXTRA_FIELDS_MODES, BadEvent, EventMapper

logger = logging.getLogger("snowplow_zerobus")

REQUIRED = ("workspace_url", "workspace_id", "zerobus_endpoint", "table")
DEFAULTS: Dict[str, Any] = {
    "input": "-",
    "follow": False,
    "checkpoint_path": None,
    "dead_letter_path": None,
    "batch_size": 200,
    "flush_interval_seconds": 1.0,
    "max_idle_seconds": None,
    "max_retries": 5,
    "request_timeout_seconds": 60,
    "on_bad_record": "dead-letter",
    "extra_fields": "drop",
    "columns": None,
    "contexts_column": "contexts",
    "unstruct_column": "unstruct_event",
}


def _expand(value: Any) -> Any:
    if isinstance(value, str):
        return os.path.expandvars(value)
    if isinstance(value, list):
        return [_expand(v) for v in value]
    return value


def load_config(path: Optional[str], overrides: Dict[str, Any]) -> Dict[str, Any]:
    cfg = dict(DEFAULTS)
    if path:
        with open(path, encoding="utf-8") as fh:
            cfg.update({k: _expand(v) for k, v in json.load(fh).items()})
    cfg.update({k: v for k, v in overrides.items() if v is not None})
    missing = [k for k in REQUIRED if not cfg.get(k) or "${" in str(cfg.get(k))]
    if missing:
        raise ValueError(f"config is missing {', '.join(missing)}")
    if cfg["on_bad_record"] not in BAD_RECORD_MODES:
        raise ValueError(f"on_bad_record must be one of {BAD_RECORD_MODES}")
    if cfg["extra_fields"] not in EXTRA_FIELDS_MODES:
        raise ValueError(f"extra_fields must be one of {EXTRA_FIELDS_MODES}")
    if cfg["checkpoint_path"] and cfg["input"] == "-":
        raise ValueError("checkpoint_path needs a file input, not stdin")
    return cfg


def parse_args(argv: Optional[List[str]]) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="snowplow_zerobus", description="Forward Snowplow enriched events to Zerobus Ingest.")
    p.add_argument("--config", help="JSON config file (see config.example.json)")
    p.add_argument("--input", help="enriched TSV file to read, or - for stdin (default)")
    p.add_argument("--follow", action="store_const", const=True, help="keep reading the file as it grows")
    p.add_argument("--checkpoint-path", help="file that stores the read offset of a file input")
    p.add_argument("--dead-letter-path", help="JSON Lines file for records set aside")
    p.add_argument("--batch-size", type=int)
    p.add_argument("--flush-interval-seconds", type=float)
    p.add_argument("--max-idle-seconds", type=float, help="with --follow, stop after this long with no new lines")
    p.add_argument("--on-bad-record", choices=BAD_RECORD_MODES)
    p.add_argument("--extra-fields", choices=EXTRA_FIELDS_MODES)
    p.add_argument("--log-level", default="INFO")
    p.add_argument("--version", action="version", version=f"snowplow_zerobus {__version__}")
    return p.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(stream=sys.stderr, level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(message)s")
    overrides = {k: v for k, v in vars(args).items() if k not in ("config", "log_level")}
    try:
        cfg = load_config(args.config, overrides)
        client_id = os.environ.get("DATABRICKS_CLIENT_ID")
        client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET")
        if not client_id or not client_secret:
            raise ValueError("set DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET")
        mapper = EventMapper(cfg["columns"], cfg["extra_fields"], cfg["contexts_column"], cfg["unstruct_column"])
    except (ValueError, OSError) as exc:
        logger.error(f"configuration error: {exc}")
        return 2

    stop = threading.Event()

    def on_signal(signum, _frame):
        logger.info(f"signal {signum}: flushing and stopping")
        stop.set()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    client = ZerobusRestClient(
        cfg["workspace_url"],
        cfg["workspace_id"],
        cfg["zerobus_endpoint"],
        client_id,
        client_secret,
        timeout_seconds=float(cfg["request_timeout_seconds"]),
        max_retries=int(cfg["max_retries"]),
    )
    checkpoint = Checkpoint(cfg["checkpoint_path"])
    forwarder = Forwarder(
        client,
        cfg["table"],
        mapper,
        batch_size=int(cfg["batch_size"]),
        flush_interval_seconds=float(cfg["flush_interval_seconds"]),
        on_bad_record=cfg["on_bad_record"],
        dead_letter_path=cfg["dead_letter_path"],
        checkpoint=checkpoint,
    )
    if cfg["input"] == "-":
        lines = StreamLines(sys.stdin, stop=stop)
    else:
        lines = FileLines(cfg["input"], checkpoint.offset, follow=bool(cfg["follow"]), max_idle_seconds=cfg["max_idle_seconds"], stop=stop)
        if checkpoint.offset:
            logger.info(f"resuming {cfg['input']} at byte {checkpoint.offset}")
    logger.info(f"snowplow_zerobus {__version__}: {cfg['input']} -> {cfg['table']}")
    try:
        stats = forwarder.run(lines)
    except (ZerobusError, BadEvent) as exc:
        logger.error(f"stopped: {exc}")
        logger.info(forwarder.stats.summary())
        return 1
    logger.info(stats.summary())
    return 0
