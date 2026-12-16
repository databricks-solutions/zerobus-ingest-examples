"""Offline tests for the tracing module and the Burr app. They need no workspace and no network.

A local HTTP server on 127.0.0.1 plays both the workspace's token endpoint and the
Zerobus Ingest OTLP endpoint, and records what the app sends to each.

Run from the example folder:
    python -m unittest discover -s tests -v
"""

import base64
import json
import os
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

TABLE = "main.default.offline_otel_spans"
REQUESTS = {"token": [], "traces": []}
REJECT_NEXT_EXPORT = threading.Event()  # set it to answer the next OTLP request with HTTP 401
EXPORTER_LOGGER = "opentelemetry.exporter.otlp.proto.http.trace_exporter"


class FakeEndpoints(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/oidc/v1/token":
            REQUESTS["token"].append({"auth": self.headers.get("Authorization"), "form": parse_qs(body.decode())})
            reply = json.dumps({"access_token": f"offline-token-{len(REQUESTS['token'])}", "token_type": "Bearer",
                                "expires_in": 3600}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
        elif self.path == "/v1/traces" and REJECT_NEXT_EXPORT.is_set():
            REJECT_NEXT_EXPORT.clear()
            reply = b""
            self.send_response(401)
        elif self.path == "/v1/traces":
            REQUESTS["traces"].append({"headers": dict(self.headers), "body": body})
            reply = b""
            self.send_response(200)
            self.send_header("Content-Type", "application/x-protobuf")
        else:
            reply = b""
            self.send_response(404)
        self.send_header("Content-Length", str(len(reply)))
        self.end_headers()
        self.wfile.write(reply)

    def log_message(self, *args):
        pass


def setUpModule():
    global server, app, zerobus_tracing
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeEndpoints)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    os.environ.update({
        "DATABRICKS_WORKSPACE_URL": base,
        "DATABRICKS_CLIENT_ID": "offline-client",
        "DATABRICKS_CLIENT_SECRET": "offline",
        "ZEROBUS_WORKSPACE_ID": "offline-workspace",
        "ZEROBUS_SERVER_ENDPOINT": base,
        "ZEROBUS_TABLE": TABLE,
        "OTEL_SERVICE_NAME": "burr-offline",
    })
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
    import app  # noqa: F401  imports zerobus_tracing, which reads the variables
    import zerobus_tracing


def tearDownModule():
    zerobus_tracing.provider.shutdown()
    server.shutdown()
    server.server_close()


def export_one_run():
    """Run the app once and export its spans. Returns the OTLP requests that the export sent."""
    before = len(REQUESTS["traces"])
    app.build_app().run(halt_after=["record_result"])
    zerobus_tracing.provider.force_flush()
    return REQUESTS["traces"][before:]


def spans_of(requests):
    spans = []
    for request in requests:
        message = ExportTraceServiceRequest()
        message.ParseFromString(request["body"])
        spans += [span for rs in message.resource_spans for ss in rs.scope_spans for span in ss.spans]
    return spans


def headers_of(request):
    return {key.lower(): value for key, value in request["headers"].items()}


class TracingTest(unittest.TestCase):
    def test_1_token_request_is_table_scoped(self):
        export_one_run()
        self.assertEqual(len(REQUESTS["token"]), 1)
        token = REQUESTS["token"][0]
        self.assertEqual(token["auth"], "Basic " + base64.b64encode(b"offline-client:offline").decode())
        form = {key: values[0] for key, values in token["form"].items()}
        self.assertEqual(form["grant_type"], "client_credentials")
        self.assertEqual(form["scope"], "zerobus")
        self.assertEqual(form["resource"], "api://databricks/workspaces/offline-workspace/zerobusDirectWriteApi")
        grants = {(d["object_type"], d["object_full_path"]): sorted(d["privileges"])
                  for d in json.loads(form["authorization_details"])}
        self.assertEqual(grants, {("CATALOG", "main"): ["USE CATALOG"],
                                  ("SCHEMA", "main.default"): ["USE SCHEMA"],
                                  ("TABLE", TABLE): ["MODIFY", "SELECT"]})

    def test_2_export_has_token_table_header_and_burr_spans(self):
        requests = export_one_run()
        self.assertTrue(requests, "no OTLP request was sent")
        for request in requests:
            headers = headers_of(request)
            self.assertEqual(headers["authorization"], "Bearer offline-token-1")
            self.assertEqual(headers["x-databricks-zerobus-table-name"], TABLE)
            self.assertEqual(headers["content-type"], "application/x-protobuf")
        spans = spans_of(requests)
        self.assertEqual(sorted(s.name for s in spans), ["pick_number", "record_result", "roll_dice", "run"])
        self.assertEqual(len({s.trace_id for s in spans}), 1)
        pick = next(s for s in spans if s.name == "pick_number")
        attributes = {a.key: a.value.int_value for a in pick.attributes}
        self.assertEqual(attributes["sides"], 6)
        self.assertIn(attributes["roll"], range(1, 7))

    def test_3_token_is_reused_then_refreshed(self):
        export_one_run()
        self.assertEqual(len(REQUESTS["token"]), 1, "a cached token is reused")
        zerobus_tracing.session.auth._expires_at = 0.0  # make the cached token expire
        requests = export_one_run()
        self.assertEqual(len(REQUESTS["token"]), 2, "an expired token is requested again")
        self.assertEqual(headers_of(requests[-1])["authorization"], "Bearer offline-token-2")

    def test_4_rejected_token_is_requested_again(self):
        tokens = len(REQUESTS["token"])
        REJECT_NEXT_EXPORT.set()
        with self.assertLogs(EXPORTER_LOGGER, "ERROR") as logs:
            self.assertEqual(export_one_run(), [], "the batch that got 401 is dropped, not retried")
        self.assertIn("code: 401", logs.output[0])
        self.assertEqual(len(REQUESTS["token"]), tokens, "the 401 itself doesn't request a token")
        requests = export_one_run()
        self.assertEqual(len(REQUESTS["token"]), tokens + 1, "the next export requests a new token")
        self.assertEqual(headers_of(requests[-1])["authorization"], f"Bearer offline-token-{tokens + 1}")

    def test_5_large_batch_is_split_and_one_oversized_span_is_dropped(self):
        tracer = zerobus_tracing.provider.get_tracer("offline-test")
        before = len(REQUESTS["traces"])
        for name in ("big-1", "big-2", "big-3"):
            with tracer.start_as_current_span(name) as span:
                span.set_attribute("blob", "x" * 4_000_000)
        with tracer.start_as_current_span("too-big") as span:
            span.set_attribute("blob", "x" * 11_000_000)
        with tracer.start_as_current_span("small"):
            pass
        with self.assertLogs(EXPORTER_LOGGER, "WARNING") as logs:
            zerobus_tracing.provider.force_flush()
        requests = REQUESTS["traces"][before:]
        self.assertGreater(len(requests), 1, "the 23 MB batch is split into several requests")
        for request in requests:
            self.assertLessEqual(len(request["body"]), zerobus_tracing.MAX_REQUEST_BYTES)
        self.assertEqual(sorted(s.name for s in spans_of(requests)), ["big-1", "big-2", "big-3", "small"])
        self.assertTrue(any("Dropping span batch" in line for line in logs.output))


if __name__ == "__main__":
    unittest.main()
