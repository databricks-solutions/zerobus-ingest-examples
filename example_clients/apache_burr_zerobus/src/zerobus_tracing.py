"""Send the spans of Apache Burr applications to Zerobus Ingest through the OpenTelemetry OTLP/HTTP exporter."""
import json
import logging
import os
import signal
import sys
import threading
import time

import requests
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult

log = logging.getLogger("zerobus_tracing")

WORKSPACE_URL = os.environ["DATABRICKS_WORKSPACE_URL"].rstrip("/")
WORKSPACE_ID = os.environ["ZEROBUS_WORKSPACE_ID"]
TABLE = os.environ["ZEROBUS_TABLE"]
# Reuse a token for at most this many seconds, and the token doesn't get closer than 5 minutes to its expiry.
TOKEN_CACHE_SECONDS = int(os.environ.get("TOKEN_CACHE_SECONDS", "3000"))
# Keep each export request under the record size limit (see the Zerobus Ingest quotas page).
MAX_REQUEST_BYTES = 10_000_000


class ZerobusTokenAuth(requests.auth.AuthBase):
    """Sets the Authorization header on every request that the exporter's session sends."""

    def __init__(self, client_id, client_secret):
        self._basic = (client_id, client_secret)
        self._lock = threading.Lock()
        self._token = None
        self._expires_at = 0.0

    def _request_token(self):
        catalog, schema, _ = TABLE.split(".")
        authorization_details = [
            {"type": "unity_catalog_privileges", "privileges": ["USE CATALOG"],
             "object_type": "CATALOG", "object_full_path": catalog},
            {"type": "unity_catalog_privileges", "privileges": ["USE SCHEMA"],
             "object_type": "SCHEMA", "object_full_path": f"{catalog}.{schema}"},
            {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
             "object_type": "TABLE", "object_full_path": TABLE},
        ]
        resp = requests.post(
            f"{WORKSPACE_URL}/oidc/v1/token",
            auth=self._basic,
            data={
                "grant_type": "client_credentials",
                "scope": "zerobus",
                "resource": f"api://databricks/workspaces/{WORKSPACE_ID}/zerobusDirectWriteApi",
                "authorization_details": json.dumps(authorization_details),
            },
            timeout=5,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"token request failed: HTTP {resp.status_code} {resp.text[:200]}")
        body = resp.json()
        expires_in = int(body.get("expires_in", 3600))
        lifetime = min(TOKEN_CACHE_SECONDS, expires_in - 300)
        log.info("token request: HTTP 200, expires in %d s, reused for %d s", expires_in, lifetime)
        self._token = body["access_token"]
        self._expires_at = time.monotonic() + lifetime

    def _drop_rejected_token(self, resp, **kwargs):
        # Zerobus Ingest rejected the token, so the next export requests a new one.
        if resp.status_code == 401:
            with self._lock:
                self._token = None
        return resp

    def __call__(self, r):
        with self._lock:
            if self._token is None or time.monotonic() >= self._expires_at:
                self._request_token()
            r.headers["Authorization"] = f"Bearer {self._token}"
        r.register_hook("response", self._drop_rejected_token)
        return r


class SizeLimitedSpanExporter(OTLPSpanExporter):
    """Splits a batch in half until each export request is at most MAX_REQUEST_BYTES."""

    def export(self, spans):
        if len(spans) > 1 and encode_spans(spans).ByteSize() > MAX_REQUEST_BYTES:
            half = len(spans) // 2
            results = [self.export(spans[:half]), self.export(spans[half:])]
            return SpanExportResult.FAILURE if SpanExportResult.FAILURE in results else SpanExportResult.SUCCESS
        return super().export(spans)


session = requests.Session()
session.auth = ZerobusTokenAuth(os.environ["DATABRICKS_CLIENT_ID"], os.environ["DATABRICKS_CLIENT_SECRET"])

exporter = SizeLimitedSpanExporter(
    endpoint=f"{os.environ['ZEROBUS_SERVER_ENDPOINT'].rstrip('/')}/v1/traces",
    headers={"x-databricks-zerobus-table-name": TABLE},
    session=session,
    max_request_size=MAX_REQUEST_BYTES,
)
provider = TracerProvider(resource=Resource.create({"service.name": os.environ.get("OTEL_SERVICE_NAME", "burr-app")}))
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)


def _stop(signum, frame):
    # Stop the app with exit status 143, not 0. The tracer provider exports the spans when the process closes.
    sys.exit(128 + signum)


signal.signal(signal.SIGTERM, _stop)
