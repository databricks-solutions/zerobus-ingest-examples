"""Zerobus Ingest REST client used by the Snowplow forwarder.

It gets a table-scoped OAuth token with the service principal's client credentials
(`authorization_details` for one table), sends JSON arrays to
`/zerobus/v1/tables/<table>/insert`, retries transient failures, and, when asked,
splits a rejected chunk to find the records that the service refuses.

Tokens and the client secret are never logged.
"""

import json
import logging
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import requests

logger = logging.getLogger("snowplow_zerobus")

RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}
# The 4xx answer seen when the service refused the chunk itself in the tested run. Splitting the chunk can isolate the bad record.
REJECTED_STATUS = {400}
TOKEN_REFRESH_MARGIN_SECONDS = 300
DEFAULT_TOKEN_LIFETIME_SECONDS = 3600


class ZerobusError(Exception):
    """A failure that retrying will not fix with the same configuration."""

    def __init__(self, message: str, status: Optional[int] = None, config_error: bool = False):
        super().__init__(message)
        self.status = status
        self.config_error = config_error


class ZerobusRejected(ZerobusError):
    """The service refused the chunk (HTTP 400)."""


@dataclass
class RejectedRecord:
    index: int
    status: int
    message: str


def _short(text: str, limit: int = 500) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= limit else text[:limit] + "..."


class ZerobusRestClient:
    def __init__(
        self,
        workspace_url: str,
        workspace_id: str,
        zerobus_endpoint: str,
        client_id: str,
        client_secret: str,
        *,
        timeout_seconds: float = 60.0,
        max_retries: int = 5,
        backoff_base_seconds: float = 1.0,
        backoff_max_seconds: float = 30.0,
        session: Optional[requests.Session] = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        on_token: Optional[Callable[[str], None]] = None,
    ):
        self.workspace_url = workspace_url.rstrip("/")
        self.workspace_id = workspace_id
        self.zerobus_endpoint = zerobus_endpoint.rstrip("/")
        self._client_id = client_id
        self._client_secret = client_secret
        self.timeout = timeout_seconds
        self.max_retries = max_retries
        self.backoff_base = backoff_base_seconds
        self.backoff_max = backoff_max_seconds
        self.session = session or requests.Session()
        self._sleep = sleep
        self._clock = clock
        self._on_token = on_token
        self._tokens: Dict[str, Tuple[str, float]] = {}
        self.requests_sent = 0
        self.retries = 0

    # ---- auth -------------------------------------------------------------------------------

    @staticmethod
    def authorization_details(table: str) -> List[Dict[str, Any]]:
        parts = table.split(".")
        if len(parts) != 3 or not all(parts):
            raise ZerobusError(f"table name must be catalog.schema.table, got {table!r}", config_error=True)
        catalog, schema, _ = parts
        return [
            {"type": "unity_catalog_privileges", "privileges": ["USE CATALOG"], "object_type": "CATALOG", "object_full_path": catalog},
            {
                "type": "unity_catalog_privileges",
                "privileges": ["USE SCHEMA"],
                "object_type": "SCHEMA",
                "object_full_path": f"{catalog}.{schema}",
            },
            {
                "type": "unity_catalog_privileges",
                "privileges": ["SELECT", "MODIFY"],
                "object_type": "TABLE",
                "object_full_path": table,
                "operations": ["zerobuswrite"],
            },
        ]

    def _token_request(self, data: Mapping[str, str]) -> Tuple[str, float]:
        url = f"{self.workspace_url}/oidc/v1/token"
        attempt = 0
        while True:
            try:
                response = self.session.post(url, auth=(self._client_id, self._client_secret), data=data, timeout=self.timeout)
            except requests.RequestException as exc:
                if attempt >= self.max_retries:
                    raise ZerobusError(f"token request failed after {attempt + 1} attempts: {type(exc).__name__}") from None
                self._backoff(attempt, f"token request {type(exc).__name__}")
                attempt += 1
                continue
            if response.status_code == 200:
                body = response.json()
                token = body.get("access_token")
                if not token:
                    raise ZerobusError("token response had no access_token")
                lifetime = float(body.get("expires_in") or DEFAULT_TOKEN_LIFETIME_SECONDS)
                if self._on_token:
                    self._on_token(token)
                return token, self._clock() + lifetime
            if response.status_code in RETRYABLE_STATUS and attempt < self.max_retries:
                self._backoff(attempt, f"token request HTTP {response.status_code}")
                attempt += 1
                continue
            raise ZerobusError(
                f"token request refused: HTTP {response.status_code} {_short(response.text)}",
                status=response.status_code,
                config_error=response.status_code in (400, 401, 403),
            )

    def fetch_table_token(self, table: str) -> str:
        data = {
            "grant_type": "client_credentials",
            "scope": "all-apis",
            "resource": f"api://databricks/workspaces/{self.workspace_id}/zerobusDirectWriteApi",
            "authorization_details": json.dumps(self.authorization_details(table)),
        }
        token, expires_at = self._token_request(data)
        self._tokens[table] = (token, expires_at)
        return token

    def check_credentials(self) -> None:
        """Client-credentials token without a table scope: proves the client ID and secret only."""
        self._token_request({"grant_type": "client_credentials", "scope": "all-apis"})

    def _token_for(self, table: str) -> str:
        cached = self._tokens.get(table)
        if cached and cached[1] - TOKEN_REFRESH_MARGIN_SECONDS > self._clock():
            return cached[0]
        return self.fetch_table_token(table)

    # ---- insert -----------------------------------------------------------------------------

    def _backoff(self, attempt: int, why: str) -> None:
        delay = min(self.backoff_max, self.backoff_base * (2**attempt))
        self.retries += 1
        logger.warning(f"Zerobus Ingest: {why}; retry {attempt + 1}/{self.max_retries} in {delay:.1f}s")
        self._sleep(delay)

    def insert(self, table: str, records: Sequence[Mapping[str, Any]]) -> None:
        """POST one JSON array. Raises ZerobusRejected for a refused chunk, ZerobusError otherwise."""
        url = f"{self.zerobus_endpoint}/zerobus/v1/tables/{table}/insert"
        body = json.dumps(list(records), separators=(",", ":"), default=str)
        attempt = 0
        refreshed = False
        while True:
            headers = {"Content-Type": "application/json", "Authorization": f"Bearer {self._token_for(table)}"}
            try:
                self.requests_sent += 1
                response = self.session.post(url, data=body.encode("utf-8"), headers=headers, timeout=self.timeout)
            except requests.RequestException as exc:
                if attempt >= self.max_retries:
                    raise ZerobusError(f"insert into {table} failed after {attempt + 1} attempts: {type(exc).__name__}") from None
                self._backoff(attempt, f"insert {type(exc).__name__}")
                attempt += 1
                continue
            status = response.status_code
            if 200 <= status < 300:
                return
            if status == 401 and not refreshed:
                # Expired or revoked token: get a new one once, then try again.
                logger.info(f"Zerobus Ingest: token refused for {table} (HTTP 401); getting a new token")
                self._tokens.pop(table, None)
                refreshed = True
                continue
            if status in RETRYABLE_STATUS and attempt < self.max_retries:
                self._backoff(attempt, f"insert HTTP {status}")
                attempt += 1
                continue
            message = f"insert into {table} refused: HTTP {status} {_short(response.text)}"
            if status in REJECTED_STATUS:
                raise ZerobusRejected(message, status=status)
            raise ZerobusError(message, status=status, config_error=status in (401, 403, 404))

    def insert_isolating(self, table: str, records: Sequence[Mapping[str, Any]], offset: int = 0) -> List[RejectedRecord]:
        """Send the chunk; if it is refused, split it in halves until each refused record is alone.

        Returns the refused records (index into the original chunk). The accepted halves are sent.
        """
        if not records:
            return []
        try:
            self.insert(table, records)
            return []
        except ZerobusRejected as exc:
            if len(records) == 1:
                return [RejectedRecord(index=offset, status=exc.status or 0, message=str(exc))]
        middle = len(records) // 2
        return self.insert_isolating(table, records[:middle], offset) + self.insert_isolating(table, records[middle:], offset + middle)
