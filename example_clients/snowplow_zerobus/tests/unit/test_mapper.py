import json
from pathlib import Path

import pytest

from snowplow_zerobus.mapper import DEFAULT_COLUMNS, BadEvent, EventMapper, tstamp_to_micros

SAMPLE = Path(__file__).resolve().parent.parent / "data" / "enriched_sample.tsv"
LINES = SAMPLE.read_text(encoding="utf-8").splitlines(keepends=True)


def by_event(kind):
    return next(line for line in LINES if line.split("\t")[5] == kind)


def with_field(line, index, value):
    fields = line.rstrip("\n").split("\t")
    fields[index] = value
    return "\t".join(fields) + "\n"


def test_sample_lines_are_full_enriched_events():
    assert len(LINES) == 6
    assert all(len(line.rstrip("\n").split("\t")) == 131 for line in LINES)


def test_tstamp_to_micros():
    assert tstamp_to_micros("1970-01-01T00:00:01.5Z") == 1_500_000
    assert tstamp_to_micros("2026-11-28T02:45:35.559Z") == (1_795_833_935 * 1_000_000) + 559_000
    assert tstamp_to_micros("2026-11-28T02:45:35Z") == 1_795_833_935 * 1_000_000
    with pytest.raises(BadEvent):
        tstamp_to_micros("yesterday")


def test_page_view_keeps_only_table_columns():
    record = EventMapper().to_record(by_event("page_view"))
    assert record["event"] == "page_view"
    assert record["event_name"] == "page_view"
    assert record["app_id"] == "dice-roll-demo"
    assert record["user_id"] == "user-probe"
    assert set(record) - {"contexts", "unstruct_event"} <= set(DEFAULT_COLUMNS)
    assert "user_ipaddress" not in record and "v_etl" not in record
    assert isinstance(record["collector_tstamp"], int)
    assert "unstruct_event" not in record


def test_contexts_and_unstruct_are_json_strings():
    record = EventMapper().to_record(by_event("unstruct"))
    contexts = json.loads(record["contexts"])
    assert list(contexts) == ["contexts_com_snowplowanalytics_snowplow_web_page_1"]
    assert "id" in contexts["contexts_com_snowplowanalytics_snowplow_web_page_1"][0]
    unstruct = json.loads(record["unstruct_event"])
    click = unstruct["unstruct_event_com_snowplowanalytics_snowplow_link_click_1"]
    assert click["targetUrl"].startswith("https://dice.example.com/result/")


def test_structured_event_value_is_a_number():
    record = EventMapper().to_record(by_event("struct"))
    assert record["se_category"] == "dice" and record["se_action"] == "roll"
    assert isinstance(record["se_value"], float) and 1 <= record["se_value"] <= 6


def test_value_that_is_not_a_number_is_sent_unchanged():
    line = with_field(by_event("struct"), 57, "not-a-number")  # se_value is field 58 of 131
    assert EventMapper().to_record(line)["se_value"] == "not-a-number"


def test_extra_fields_send_keeps_every_atomic_field():
    record = EventMapper(extra_fields="send").to_record(by_event("page_view"))
    assert record["v_etl"] == "snowplow-micro-4.7.0"
    assert record["page_urlhost"] == "dice.example.com"
    assert isinstance(record["etl_tstamp"], int)


def test_custom_columns_and_no_variant_columns():
    record = EventMapper(columns=["event_id", "event"], contexts_column=None, unstruct_column=None).to_record(by_event("unstruct"))
    assert set(record) == {"event_id", "event"}


def test_truncated_line_is_a_bad_event():
    with pytest.raises(BadEvent, match="Expected 131 fields"):
        EventMapper().to_record("\t".join(LINES[0].split("\t")[:20]))


def test_bad_integer_is_a_bad_event():
    with pytest.raises(BadEvent):
        EventMapper().to_record(with_field(LINES[0], 16, "abc"))  # domain_sessionidx


def test_unknown_extra_fields_mode():
    with pytest.raises(ValueError):
        EventMapper(extra_fields="keep")
