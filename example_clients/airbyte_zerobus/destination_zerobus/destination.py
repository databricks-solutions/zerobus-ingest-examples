"""Airbyte destination that writes records to Zerobus Ingest over its REST API."""

import json
import logging
import os
import uuid
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Mapping, Optional

from airbyte_cdk.destinations import Destination
from airbyte_cdk.models import (
    AirbyteConnectionStatus,
    AirbyteMessage,
    AirbyteRecordMessage,
    ConfiguredAirbyteCatalog,
    DestinationSyncMode,
    FailureType,
    Status,
    Type,
)
from airbyte_cdk.utils.airbyte_secrets_utils import add_to_secrets
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

from .client import ZerobusError, ZerobusRestClient

logger = logging.getLogger("airbyte")

# Environment variables read when the config doesn't hold the value, in this order. The config value wins.
CLIENT_ID_ENV = ("ZEROBUS_CLIENT_ID", "DATABRICKS_CLIENT_ID")
CLIENT_SECRET_ENV = ("ZEROBUS_CLIENT_SECRET", "DATABRICKS_CLIENT_SECRET")


def _from_config_or_env(config: Mapping[str, Any], key: str, env_names) -> str:
    value = config.get(key)
    if value not in (None, ""):
        return str(value)
    for name in env_names:
        if os.environ.get(name):
            return os.environ[name]
    raise ValueError(f"{key} is missing: set it in the config or in the environment variable {' or '.join(env_names)}")


@dataclass
class ZerobusConfig:
    workspace_url: str
    workspace_id: str
    zerobus_endpoint: str
    client_id: str
    client_secret: str
    catalog: str
    schema: str
    table_prefix: str = ""
    batch_size: int = 500
    nested_values: str = "json_string"
    include_airbyte_metadata: bool = True
    on_bad_record: str = "fail"
    max_retries: int = 5
    request_timeout_seconds: int = 60
    check_table: Optional[str] = None

    @classmethod
    def from_mapping(cls, config: Mapping[str, Any]) -> "ZerobusConfig":
        client_id = _from_config_or_env(config, "client_id", CLIENT_ID_ENV).strip()
        secret = _from_config_or_env(config, "client_secret", CLIENT_SECRET_ENV)
        cfg = cls(
            workspace_url=str(config["workspace_url"]).strip(),
            workspace_id=str(config["workspace_id"]).strip(),
            zerobus_endpoint=str(config["zerobus_endpoint"]).strip(),
            client_id=client_id,
            client_secret=secret,
            catalog=str(config["catalog"]).strip(),
            schema=str(config["schema"]).strip(),
            table_prefix=str(config.get("table_prefix") or ""),
            batch_size=int(config.get("batch_size", 500)),
            nested_values=str(config.get("nested_values", "json_string")),
            include_airbyte_metadata=bool(config.get("include_airbyte_metadata", True)),
            on_bad_record=str(config.get("on_bad_record", "fail")),
            max_retries=int(config.get("max_retries", 5)),
            request_timeout_seconds=int(config.get("request_timeout_seconds", 60)),
            check_table=(str(config["check_table"]).strip() or None) if config.get("check_table") else None,
        )
        add_to_secrets(cfg.client_secret)  # masked in every log line, also when it came from the environment
        for name in ("workspace_url", "zerobus_endpoint"):
            value = getattr(cfg, name)
            if not value.startswith(("https://", "http://")):
                raise ValueError(f"{name} must start with https:// (http:// only for a local test endpoint)")
        if not 1 <= cfg.batch_size <= 10000:
            raise ValueError("batch_size must be between 1 and 10000")
        if cfg.nested_values not in ("json_string", "as_is"):
            raise ValueError("nested_values must be json_string or as_is")
        if cfg.on_bad_record not in ("fail", "skip"):
            raise ValueError("on_bad_record must be fail or skip")
        return cfg

    def table_for(self, stream_name: str) -> str:
        return f"{self.catalog}.{self.schema}.{self.table_prefix}{stream_name}"


def _client(cfg: ZerobusConfig) -> ZerobusRestClient:
    return ZerobusRestClient(
        cfg.workspace_url,
        cfg.workspace_id,
        cfg.zerobus_endpoint,
        cfg.client_id,
        cfg.client_secret,
        timeout_seconds=cfg.request_timeout_seconds,
        max_retries=cfg.max_retries,
        on_token=add_to_secrets,  # the CDK masks registered secrets in everything it logs
    )


def to_row(record: AirbyteRecordMessage, cfg: ZerobusConfig) -> Dict[str, Any]:
    row: Dict[str, Any] = {}
    for key, value in (record.data or {}).items():
        if cfg.nested_values == "json_string" and isinstance(value, (dict, list)):
            value = json.dumps(value, separators=(",", ":"), default=str)
        row[key] = value
    if cfg.include_airbyte_metadata:
        row["_airbyte_raw_id"] = str(uuid.uuid4())
        row["_airbyte_emitted_at"] = record.emitted_at
    return row


class DestinationZerobus(Destination):
    def check(self, logger: logging.Logger, config: Mapping[str, Any]) -> AirbyteConnectionStatus:
        try:
            cfg = ZerobusConfig.from_mapping(config)
            client = _client(cfg)
            if cfg.check_table:
                table = cfg.table_for(cfg.check_table)
                client.fetch_table_token(table)
                return AirbyteConnectionStatus(status=Status.SUCCEEDED, message=f"Got a Zerobus Ingest token scoped to {table}.")
            client.check_credentials()
            return AirbyteConnectionStatus(
                status=Status.SUCCEEDED,
                message="Client credentials accepted. Set check_table to also check the table grants.",
            )
        except (ValueError, KeyError, ZerobusError) as exc:
            return AirbyteConnectionStatus(status=Status.FAILED, message=f"Zerobus Ingest check failed: {exc}")

    def write(
        self,
        config: Mapping[str, Any],
        configured_catalog: ConfiguredAirbyteCatalog,
        input_messages: Iterable[AirbyteMessage],
    ) -> Iterable[AirbyteMessage]:
        cfg = ZerobusConfig.from_mapping(config)
        client = _client(cfg)
        streams = {}
        for configured_stream in configured_catalog.streams:
            name = configured_stream.stream.name
            if configured_stream.destination_sync_mode != DestinationSyncMode.append:
                raise AirbyteTracedException(
                    message=f"Stream {name}: Zerobus Ingest destinations support the Append sync mode only.",
                    internal_message=f"destination_sync_mode={configured_stream.destination_sync_mode}",
                    failure_type=FailureType.config_error,
                )
            streams[name] = cfg.table_for(name)

        buffers: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        totals = {"written": 0, "skipped": 0}

        def flush(stream: str) -> None:
            rows = buffers.pop(stream, [])
            if not rows:
                return
            table = streams[stream]
            try:
                if cfg.on_bad_record == "skip":
                    rejected = client.insert_isolating(table, rows)
                    for bad in rejected:
                        logger.warning(f"Zerobus Ingest refused record {bad.index} of a {len(rows)}-record chunk for stream {stream}: {bad.message}")
                    totals["skipped"] += len(rejected)
                    totals["written"] += len(rows) - len(rejected)
                else:
                    client.insert(table, rows)
                    totals["written"] += len(rows)
            except ZerobusError as exc:
                raise AirbyteTracedException(
                    message=f"Zerobus Ingest refused a write for stream {stream} (table {table}). {exc}",
                    internal_message=str(exc),
                    failure_type=FailureType.config_error if exc.config_error or exc.status in (400, 413, 422) else FailureType.system_error,
                ) from None

        def flush_all() -> None:
            for stream in list(buffers):
                flush(stream)

        for message in input_messages:
            if message.type == Type.RECORD:
                record = message.record
                if record.stream not in streams:
                    logger.debug(f"Skipping a record for stream {record.stream}, which is not in the configured catalog")
                    continue
                buffers[record.stream].append(to_row(record, cfg))
                if len(buffers[record.stream]) >= cfg.batch_size:
                    flush(record.stream)
            elif message.type == Type.STATE:
                # Every record before this state message must be written before the state is returned.
                flush_all()
                yield message
        flush_all()
        logger.info(
            f"Zerobus Ingest: {totals['written']} records written, {totals['skipped']} refused and skipped, "
            f"{client.requests_sent} insert requests, {client.retries} retries"
        )
