"""Offline tests for the token class. No workspace, no network: the token endpoint is mocked.

Run from the example folder:
    python -m unittest discover -s tests -v
"""

import json
import sys
import unittest
from pathlib import Path
from unittest import mock

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import zerobus_auth  # noqa: E402
from zerobus_auth import ZerobusTokenAuth  # noqa: E402

TABLE = "main.default.demo_otel_spans"


def token_response(value, expires_in=3600):
    response = mock.Mock()
    response.raise_for_status.return_value = None
    response.json.return_value = {"access_token": value, "expires_in": expires_in}
    return response


def export_request():
    return requests.Request("POST", "https://zerobus.example.invalid/v1/traces", data=b"").prepare()


class ZerobusTokenAuthTest(unittest.TestCase):
    # time.monotonic() runs once when a token is stored, and once per later check of its age.

    def make_auth(self, responses, **kwargs):
        auth = ZerobusTokenAuth(
            workspace_url="https://workspace.example.invalid/",
            workspace_id="1234",
            client_id="client-id",
            client_secret="client-secret",
            table=TABLE,
            **kwargs,
        )
        auth._http = mock.Mock()
        auth._http.post.side_effect = responses
        return auth

    def test_token_request_is_scoped_to_the_table(self):
        auth = self.make_auth([token_response("token-1")])
        request = auth(export_request())

        self.assertEqual(request.headers["Authorization"], "Bearer token-1")
        url = auth._http.post.call_args.args[0]
        kwargs = auth._http.post.call_args.kwargs
        self.assertEqual(url, "https://workspace.example.invalid/oidc/v1/token")
        self.assertEqual(kwargs["auth"], ("client-id", "client-secret"))
        data = kwargs["data"]
        self.assertEqual(data["grant_type"], "client_credentials")
        self.assertEqual(data["scope"], "zerobus")
        self.assertEqual(data["resource"], "api://databricks/workspaces/1234/zerobusDirectWriteApi")
        details = json.loads(data["authorization_details"])
        self.assertEqual(
            [(d["object_type"], d["object_full_path"], d["privileges"]) for d in details],
            [
                ("CATALOG", "main", ["USE CATALOG"]),
                ("SCHEMA", "main.default", ["USE SCHEMA"]),
                ("TABLE", TABLE, ["SELECT", "MODIFY"]),
            ],
        )

    def test_reuses_the_token_within_the_cache_time(self):
        auth = self.make_auth([token_response("token-1")])
        with mock.patch.object(zerobus_auth.time, "monotonic", side_effect=[1000.0, 3999.0]):
            auth(export_request())
            request = auth(export_request())
        self.assertEqual(auth._http.post.call_count, 1)
        self.assertEqual(request.headers["Authorization"], "Bearer token-1")

    def test_requests_a_new_token_after_the_cache_time(self):
        auth = self.make_auth([token_response("token-1"), token_response("token-2")], cache_seconds=120)
        with mock.patch.object(zerobus_auth.time, "monotonic", side_effect=[1000.0, 1121.0, 1121.0]):
            auth(export_request())
            request = auth(export_request())
        self.assertEqual(auth._http.post.call_count, 2)
        self.assertEqual(request.headers["Authorization"], "Bearer token-2")

    def test_renews_five_minutes_before_a_short_expiry(self):
        auth = self.make_auth([token_response("token-1", expires_in=600), token_response("token-2")])
        with mock.patch.object(zerobus_auth.time, "monotonic", side_effect=[1000.0, 1299.0, 1301.0, 1301.0]):
            auth(export_request())
            auth(export_request())
            self.assertEqual(auth._http.post.call_count, 1)
            request = auth(export_request())
        self.assertEqual(auth._http.post.call_count, 2)
        self.assertEqual(request.headers["Authorization"], "Bearer token-2")


if __name__ == "__main__":
    unittest.main()
