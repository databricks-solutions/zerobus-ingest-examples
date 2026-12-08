"""Airbyte destination that writes records to Zerobus Ingest with the Zerobus Python SDK.

The SDK gets and refreshes the table-scoped OAuth token, and retries, reconnects and backs off on
transient failures, so this file only maps Airbyte messages to SDK calls: one SDK stream per Airbyte
stream, `flush()` before each state message is returned, and an optional skip of refused records.
"""

import json
import logging
import os
import uuid
from typing import Any, Dict, Iterable, Mapping

from airbyte_cdk.destinations import Destination
from airbyte_cdk.models import AirbyteConnectionStatus, AirbyteMessage, ConfiguredAirbyteCatalog, DestinationSyncMode, FailureType, Status, Type
from airbyte_cdk.utils.airbyte_secrets_utils import add_to_secrets
from airbyte_cdk.utils.traced_exception import AirbyteTracedException
from zerobus.sdk.shared import NonRetriableException, TableProperties, ZerobusException
from zerobus.sdk.sync import ZerobusSdk

logger = logging.getLogger("airbyte")


def _setting(config: Mapping[str, Any], key: str, env: str) -> str:
    """A config value, else the environment variable (so the secret doesn't have to be in a file)."""
    value = config.get(key) or os.environ.get(env)
    if not value:
        raise ValueError(f"{key} is missing: set it in the config or in the environment variable {env}")
    return str(value).strip()


def to_row(data: Mapping[str, Any], emitted_at: int) -> Dict[str, Any]:
    """Objects and arrays become JSON text (for STRING columns), plus the two Airbyte metadata columns."""
    row = {k: json.dumps(v, separators=(",", ":"), default=str) if isinstance(v, (dict, list)) else v for k, v in data.items()}
    row["_airbyte_raw_id"] = str(uuid.uuid4())
    row["_airbyte_emitted_at"] = emitted_at
    return row


class ZerobusWriter:
    def __init__(self, config: Mapping[str, Any], sdk=None):
        self.client_id = _setting(config, "client_id", "DATABRICKS_CLIENT_ID")
        self.client_secret = _setting(config, "client_secret", "DATABRICKS_CLIENT_SECRET")
        add_to_secrets(self.client_secret)  # the CDK masks it in everything it logs
        self.prefix = f"{config['catalog']}.{config['schema']}.{config.get('table_prefix') or ''}"
        self.skip_bad = config.get("on_bad_record", "skip") == "skip"
        self.sdk = sdk or ZerobusSdk(config["zerobus_endpoint"], config["workspace_url"])
        self.streams: Dict[str, Any] = {}
        self.sent = self.skipped = 0

    def _open(self, table: str):
        return self.sdk.create_stream(self.client_id, self.client_secret, TableProperties(table))

    def ingest(self, name: str, record) -> None:
        while True:
            if name not in self.streams:
                self.streams[name] = self._open(self.prefix + name)
            try:
                self.streams[name].ingest_record_offset(record)
                self.sent += 1
                return
            except ZerobusException as exc:
                self._recover(name, exc)  # then send this record again on the new stream

    def flush(self) -> None:
        for name in list(self.streams):
            while name in self.streams:  # gone after a skip with nothing left to resend
                try:
                    self.streams[name].flush()
                    break
                except ZerobusException as exc:
                    self._recover(name, exc)

    def _recover(self, name: str, exc: ZerobusException) -> None:
        """A refused record closes the stream. In skip mode, drop it and resend the records queued after it."""
        refused = isinstance(exc, NonRetriableException) and "invalid argument" in str(exc).lower()
        if not (self.skip_bad and refused):
            raise exc
        try:
            unacked = list(self.streams[name].get_unacked_records())  # the refused record comes first: acks are in order
        except ZerobusException:
            raise exc from None  # the stream is still open: this record couldn't be queued, nothing was refused
        if not unacked:
            raise exc
        try:
            self.streams.pop(name).close()
        except ZerobusException:
            pass  # the stream has already failed; its records are in unacked
        self.skipped += 1
        self.sent -= len(unacked)
        logger.warning(f"Zerobus Ingest refused a record for stream {name}, skipped it: {exc}")
        for record in unacked[1:]:
            self.ingest(name, record.decode("utf-8"))

    def close(self) -> None:
        for name, stream in self.streams.items():
            try:
                stream.close()
            except ZerobusException as exc:  # after a failure; what flush() raised is the error that counts
                logger.warning(f"Zerobus Ingest: closing the stream for {name} failed: {exc}")
        self.streams.clear()


class DestinationZerobus(Destination):
    def check(self, logger: logging.Logger, config: Mapping[str, Any]) -> AirbyteConnectionStatus:
        try:
            writer = ZerobusWriter(config)
            if not config.get("check_table"):
                return AirbyteConnectionStatus(status=Status.SUCCEEDED, message="Config is complete. Set check_table to open a stream to a table.")
            table = f"{config['catalog']}.{config['schema']}.{config['check_table']}"
            writer.streams[table] = writer._open(table)
            writer.close()
            return AirbyteConnectionStatus(status=Status.SUCCEEDED, message=f"Opened a Zerobus Ingest stream to {table}.")
        except (ValueError, KeyError, ZerobusException) as exc:
            return AirbyteConnectionStatus(status=Status.FAILED, message=f"Zerobus Ingest check failed: {exc}")

    def write(
        self, config: Mapping[str, Any], configured_catalog: ConfiguredAirbyteCatalog, input_messages: Iterable[AirbyteMessage]
    ) -> Iterable[AirbyteMessage]:
        for s in configured_catalog.streams:
            if s.destination_sync_mode != DestinationSyncMode.append:
                raise ValueError(f"Stream {s.stream.name}: Zerobus Ingest destinations support the Append sync mode only.")
        names = {s.stream.name for s in configured_catalog.streams}
        writer = ZerobusWriter(config)
        try:
            for message in input_messages:
                if message.type == Type.RECORD and message.record.stream in names:
                    writer.ingest(message.record.stream, to_row(message.record.data or {}, message.record.emitted_at))
                elif message.type == Type.STATE:
                    writer.flush()  # every record before this state is acknowledged before Airbyte gets the state
                    yield message
            writer.flush()
            logger.info(f"Zerobus Ingest: {writer.sent} records written, {writer.skipped} refused and skipped")
        except ZerobusException as exc:
            failure = FailureType.config_error if isinstance(exc, NonRetriableException) else FailureType.system_error
            raise AirbyteTracedException(message=f"Zerobus Ingest: {exc}", internal_message=str(exc), failure_type=failure) from exc
        finally:
            writer.close()
