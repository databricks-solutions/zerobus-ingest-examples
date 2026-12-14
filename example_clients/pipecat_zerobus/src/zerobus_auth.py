import json
import threading
import time

import requests
from requests.auth import AuthBase


class ZerobusTokenAuth(AuthBase):
    """Puts a table-scoped Zerobus Ingest OAuth token on each request."""

    def __init__(self, workspace_url, workspace_id, client_id, client_secret, table,
                 cache_seconds=3000, refresh_margin_seconds=300):
        self._token_url = workspace_url.rstrip("/") + "/oidc/v1/token"
        self._resource = f"api://databricks/workspaces/{workspace_id}/zerobusDirectWriteApi"
        self._client = (client_id, client_secret)
        catalog, schema, _ = table.split(".")
        self._details = json.dumps([
            {"type": "unity_catalog_privileges", "privileges": ["USE CATALOG"],
             "object_type": "CATALOG", "object_full_path": catalog},
            {"type": "unity_catalog_privileges", "privileges": ["USE SCHEMA"],
             "object_type": "SCHEMA", "object_full_path": f"{catalog}.{schema}"},
            {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
             "object_type": "TABLE", "object_full_path": table},
        ])
        self._cache_seconds = cache_seconds
        self._margin = refresh_margin_seconds
        self._token = None
        self._renew_at = 0.0
        self._lock = threading.Lock()
        self._http = requests.Session()  # token requests use their own session

    def _request_token(self):
        resp = self._http.post(self._token_url, auth=self._client, timeout=30, data={
            "grant_type": "client_credentials",
            "scope": "zerobus",
            "resource": self._resource,
            "authorization_details": self._details,
        })
        resp.raise_for_status()
        body = resp.json()
        expires_in = int(body.get("expires_in", 3600))
        lifetime = min(self._cache_seconds, expires_in - self._margin)
        self._token = body["access_token"]
        self._renew_at = time.monotonic() + lifetime

    def __call__(self, r):
        with self._lock:
            if self._token is None or time.monotonic() >= self._renew_at:
                self._request_token()
            r.headers["Authorization"] = "Bearer " + self._token
        return r
