"""Turn one Snowplow enriched event (TSV) into one Zerobus Ingest JSON record.

The Snowplow Python Analytics SDK does the TSV to JSON step. This module then:
- keeps the atomic fields named in `columns`,
- writes `*_tstamp` fields as epoch microseconds (the JSON form of a Delta TIMESTAMP),
- writes `se_value` as a number (the SDK returns it as a string); a value that isn't a number
  is sent unchanged, so the table's rescue column can keep it or Zerobus Ingest refuses the record,
- merges every `contexts_*` key into one object and every `unstruct_event_*` key into another,
  each sent as a JSON-encoded string for a VARIANT column,
- either drops the other atomic fields or sends them too (`extra_fields="send"`), for a
  table with a rescue column to keep.
"""

import json
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Optional

from snowplow_analytics_sdk.event_transformer import transform
from snowplow_analytics_sdk.snowplow_event_transformation_exception import SnowplowEventTransformationException

DEFAULT_COLUMNS = (
    "event_id",
    "app_id",
    "platform",
    "event",
    "event_vendor",
    "event_name",
    "event_version",
    "collector_tstamp",
    "dvce_created_tstamp",
    "derived_tstamp",
    "etl_tstamp",
    "user_id",
    "domain_userid",
    "network_userid",
    "domain_sessionid",
    "domain_sessionidx",
    "page_url",
    "page_title",
    "page_referrer",
    "se_category",
    "se_action",
    "se_label",
    "se_property",
    "se_value",
    "useragent",
    "v_tracker",
)

EXTRA_FIELDS_MODES = ("drop", "send")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


# Fields that the SDK returns as strings but the Snowplow atomic schema stores as numbers.
NUMBER_AS_STRING = ("se_value",)


def _number_or_raw(value: str) -> Any:
    try:
        return float(value)
    except ValueError:
        return value


class BadEvent(Exception):
    """The line is not a Snowplow enriched event that the SDK can read."""


def tstamp_to_micros(value: str) -> int:
    """'2026-11-28T02:40:35.855Z' (SDK output) to epoch microseconds."""
    text = value.rstrip("Z")
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
        try:
            parsed = datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        delta = parsed - _EPOCH
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    raise BadEvent(f"unreadable timestamp {value!r}")


class EventMapper:
    def __init__(
        self,
        columns: Optional[Iterable[str]] = None,
        extra_fields: str = "drop",
        contexts_column: Optional[str] = "contexts",
        unstruct_column: Optional[str] = "unstruct_event",
    ):
        if extra_fields not in EXTRA_FIELDS_MODES:
            raise ValueError(f"extra_fields must be one of {EXTRA_FIELDS_MODES}, got {extra_fields!r}")
        self.columns = tuple(columns) if columns else DEFAULT_COLUMNS
        self.extra_fields = extra_fields
        self.contexts_column = contexts_column or None
        self.unstruct_column = unstruct_column or None

    def to_record(self, line: str) -> Dict[str, Any]:
        line = line.rstrip("\r\n")
        try:
            event = transform(line, add_geolocation_data=False)
        except SnowplowEventTransformationException as exc:
            raise BadEvent("; ".join(exc.error_messages)) from None
        except (ValueError, TypeError) as exc:  # the SDK's int() and float() conversions raise these
            raise BadEvent(str(exc)) from None

        record: Dict[str, Any] = {}
        contexts: Dict[str, Any] = {}
        unstruct: Dict[str, Any] = {}
        for key, value in event.items():
            if key.startswith("contexts_"):
                contexts[key] = value
            elif key.startswith("unstruct_event_"):
                unstruct[key] = value
            elif key in self.columns or self.extra_fields == "send":
                if key.endswith("_tstamp"):
                    value = tstamp_to_micros(value)
                elif key in NUMBER_AS_STRING:
                    value = _number_or_raw(value)
                record[key] = value
        if self.contexts_column and contexts:
            record[self.contexts_column] = json.dumps(contexts, separators=(",", ":"))
        if self.unstruct_column and unstruct:
            record[self.unstruct_column] = json.dumps(unstruct, separators=(",", ":"))
        return record
