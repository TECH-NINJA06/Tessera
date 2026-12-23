"""Tessera server SDK for Python 3.9+.

- ``Tessera(api_key=...)``: the REST API (connections, assets, playback IDs, signing
  keys, watch folders, webhook endpoints, usage and views).
- ``sign_viewer_token(...)``: viewer tokens for signed playback IDs (Ed25519 JWS;
  needs the ``cryptography`` package).
- ``verify_webhook(...)``: Standard Webhooks signature check for incoming events.

The REST client uses only the standard library.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Iterable, Mapping, Optional

__all__ = ["Tessera", "TesseraError", "sign_viewer_token", "verify_webhook", "WebhookVerificationError"]


class TesseraError(Exception):
    """An RFC 9457 problem returned by the API."""

    def __init__(self, status: int, body: Mapping[str, Any]):
        self.status = status
        self.code = body.get("code", f"http.{status}")
        self.detail = body.get("detail")
        self.errors = body.get("errors")
        super().__init__(f"{self.code}: {self.detail or body.get('title') or 'request failed'}")


class _Resource:
    def __init__(self, client: "Tessera"):
        self._c = client


class _Connections(_Resource):
    def create(self, **body: Any) -> dict:
        return self._c.request("POST", "/v1/connections", body)

    def get(self, id: str) -> dict:
        return self._c.request("GET", f"/v1/connections/{id}")

    def list(self) -> dict:
        return self._c.request("GET", "/v1/connections")

    def health(self, id: str) -> dict:
        return self._c.request("GET", f"/v1/connections/{id}/health")

    def delete(self, id: str) -> dict:
        return self._c.request("DELETE", f"/v1/connections/{id}")

    def wait_until_verified(self, id: str, timeout: float = 300) -> dict:
        end = time.monotonic() + timeout
        while True:
            c = self.get(id)
            if c["state"] != "verifying":
                return c
            if time.monotonic() > end:
                raise TimeoutError(f"connection {id} still verifying")
            time.sleep(0.5)


class _Assets(_Resource):
    def create(self, **body: Any) -> dict:
        """``connection_id`` plus ``path`` (object stores) or ``drive_file_id`` (Drive)."""
        return self._c.request("POST", "/v1/assets", body)

    def get(self, id: str) -> dict:
        return self._c.request("GET", f"/v1/assets/{id}")

    def list(self, cursor: Optional[str] = None) -> dict:
        return self._c.request("GET", "/v1/assets" + (f"?cursor={cursor}" if cursor else ""))

    def delete(self, id: str) -> dict:
        return self._c.request("DELETE", f"/v1/assets/{id}")

    def check_source(self, id: str) -> dict:
        return self._c.request("POST", f"/v1/assets/{id}/check-source")

    def add_rungs(self, id: str, rungs: Iterable[str]) -> dict:
        return self._c.request("POST", f"/v1/assets/{id}/rungs", {"rungs": list(rungs)})

    def wait_for(self, id: str, states: Iterable[str] = ("committed", "failed"), timeout: float = 3600) -> dict:
        end = time.monotonic() + timeout
        states = tuple(states)
        while True:
            a = self.get(id)
            if a["state"] in states:
                return a
            if time.monotonic() > end:
                raise TimeoutError(f"asset {id} is still {a['state']}")
            time.sleep(1)


class _PlaybackIds(_Resource):
    def create(self, **body: Any) -> dict:
        """``asset_id``, ``policy`` ("public" or "signed"), ``allowed_origins``."""
        return self._c.request("POST", "/v1/playback-ids", body)

    def get(self, id: str) -> dict:
        return self._c.request("GET", f"/v1/playback-ids/{id}")

    def disable(self, id: str) -> dict:
        return self._c.request("DELETE", f"/v1/playback-ids/{id}")

    def device_url(self, id: str, ttl: Optional[int] = None, device: Optional[str] = None) -> dict:
        """URLs with a short-lived device token, for TVs and casting receivers that cannot send headers."""
        return self._c.request("GET", f"/v1/playback-ids/{id}/device-url" + _query({"ttl": ttl, "device": device}))


class _Clips(_Resource):
    """Saved clips (semantic_clips feature): a snapped range of a revision with its own playback ID."""

    def create(self, asset_id: str, **body: Any) -> dict:
        """``start_s`` and ``end_s``, or ``query`` (the best search hit); ``padding_s``, ``title``, ``policy``."""
        return self._c.request("POST", f"/v1/assets/{asset_id}/clips", body)

    def list(self, **params: Any) -> dict:
        return self._c.request("GET", "/v1/clips" + _query(params))

    def get(self, id: str) -> dict:
        return self._c.request("GET", f"/v1/clips/{id}")

    def delete(self, id: str) -> dict:
        return self._c.request("DELETE", f"/v1/clips/{id}")


class _SigningKeys(_Resource):
    def create(self) -> dict:
        """The private key is returned once; keep it on your server."""
        return self._c.request("POST", "/v1/signing-keys")

    def list(self) -> dict:
        return self._c.request("GET", "/v1/signing-keys")

    def revoke(self, id: str) -> dict:
        return self._c.request("DELETE", f"/v1/signing-keys/{id}")


class _WatchFolders(_Resource):
    def create(self, **body: Any) -> dict:
        return self._c.request("POST", "/v1/watch-folders", body)

    def get(self, id: str) -> dict:
        return self._c.request("GET", f"/v1/watch-folders/{id}")

    def list(self) -> dict:
        return self._c.request("GET", "/v1/watch-folders")

    def delete(self, id: str) -> dict:
        return self._c.request("DELETE", f"/v1/watch-folders/{id}")


class _WebhookEndpoints(_Resource):
    def create(self, url: str, event_types: Iterable[str] = ()) -> dict:
        """The ``whsec_…`` secret is returned once."""
        return self._c.request("POST", "/v1/webhook-endpoints", {"url": url, "event_types": list(event_types)})

    def list(self) -> dict:
        return self._c.request("GET", "/v1/webhook-endpoints")

    def delete(self, id: str) -> dict:
        return self._c.request("DELETE", f"/v1/webhook-endpoints/{id}")

    def test(self, id: str) -> dict:
        return self._c.request("POST", f"/v1/webhook-endpoints/{id}/test")

    def deliveries(self, state: Optional[str] = None) -> dict:
        return self._c.request("GET", "/v1/webhook-deliveries" + (f"?state={state}" if state else ""))

    def replay(self, event_id: str, endpoint_id: str) -> dict:
        return self._c.request("POST", f"/v1/webhook-deliveries/{event_id}/{endpoint_id}/replay")


class Tessera:
    """The Tessera REST API. ``api_key`` is ``ak_….secret`` as returned at creation."""

    def __init__(self, api_key: str, base_url: str = "http://127.0.0.1:8080", timeout: float = 60):
        self.api_key = api_key.removeprefix("Bearer ").strip()
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.connections = _Connections(self)
        self.assets = _Assets(self)
        self.playback_ids = _PlaybackIds(self)
        self.clips = _Clips(self)
        self.signing_keys = _SigningKeys(self)
        self.watch_folders = _WatchFolders(self)
        self.webhook_endpoints = _WebhookEndpoints(self)

    def request(self, method: str, path: str, body: Optional[Mapping[str, Any]] = None, idempotency_key: Optional[str] = None) -> dict:
        """Any API call. POSTs carry an Idempotency-Key, so a retried call is safe."""
        headers = {"authorization": f"Bearer {self.api_key}", "user-agent": "tessera-python/0.1"}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["content-type"] = "application/json"
        if method == "POST":
            headers["idempotency-key"] = idempotency_key or str(uuid.uuid4())
        req = urllib.request.Request(self.base_url + path, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                text = r.read().decode()
                return json.loads(text) if text else {}
        except urllib.error.HTTPError as e:
            text = e.read().decode()
            try:
                problem = json.loads(text) if text else {}
            except ValueError:
                problem = {"detail": text}
            raise TesseraError(e.code, problem) from None

    def usage(self, query: str = "") -> dict:
        return self.request("GET", "/v1/usage" + query)

    def views(self, query: str = "") -> dict:
        return self.request("GET", "/v1/analytics/views" + query)

    def analytics_views(self, **params: Any) -> dict:
        """QoE totals and breakdowns: asset_id, from_, to, device, country, cdn, group_by, source, limit."""
        return self.request("GET", "/v1/analytics/views" + _query(params))

    def analytics_export(self, table: str = "sessions", format: str = "ndjson", **params: Any) -> bytes:
        """Raw rows for your warehouse (sessions, beacons or cmcd as ndjson, csv or
        parquet; from_, to, asset_id; at most 31 days per call): the file's bytes."""
        req = urllib.request.Request(
            self.base_url + "/v1/analytics/export" + _query({"table": table, "format": format, **params}),
            headers={"authorization": f"Bearer {self.api_key}", "user-agent": "tessera-python/0.1"},
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            text = e.read().decode()
            try:
                problem = json.loads(text) if text else {}
            except ValueError:
                problem = {"detail": text}
            raise TesseraError(e.code, problem) from None


def _query(params: Mapping[str, Any]) -> str:
    """``?k=v&…`` from the non-None values; ``from_`` is sent as ``from``."""
    q = {k.rstrip("_"): str(v) for k, v in params.items() if v is not None}
    return "?" + urllib.parse.urlencode(q) if q else ""


def _b64url(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def sign_viewer_token(
    private_key: str,
    key_id: str,
    playback_id: str,
    audience: str = "v",
    expires_in: int = 3600,
    now: Optional[int] = None,
) -> str:
    """A viewer token for a signed playback ID: append ``?token=`` to the HLS/DASH URL.

    ``private_key`` is the seed returned by ``signing_keys.create()``.
    """
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    seed = base64.urlsafe_b64decode(private_key + "=" * (-len(private_key) % 4))
    if len(seed) != 32:
        raise ValueError("private_key must be the 32-byte seed (base64url)")
    key = Ed25519PrivateKey.from_private_bytes(seed)
    exp = (now if now is not None else int(time.time())) + expires_in
    header = _b64url(json.dumps({"alg": "EdDSA", "typ": "JWT", "kid": key_id}, separators=(",", ":")).encode())
    claims = _b64url(json.dumps({"sub": playback_id, "aud": audience, "exp": exp}, separators=(",", ":")).encode())
    signing_input = f"{header}.{claims}"
    return f"{signing_input}.{_b64url(key.sign(signing_input.encode()))}"


class WebhookVerificationError(Exception):
    pass


def verify_webhook(
    secret: str,
    headers: Mapping[str, str],
    body: bytes | str,
    tolerance_seconds: int = 300,
    now: Optional[int] = None,
) -> dict:
    """Check a Standard Webhooks signature and return the event (``type``, ``data``)."""
    lower = {k.lower(): v for k, v in headers.items()}
    msg_id, ts, sigs = lower.get("webhook-id"), lower.get("webhook-timestamp"), lower.get("webhook-signature")
    if not (msg_id and ts and sigs):
        raise WebhookVerificationError("missing webhook-id, webhook-timestamp or webhook-signature")
    current = now if now is not None else int(time.time())
    if abs(current - int(ts)) > tolerance_seconds:
        raise WebhookVerificationError("timestamp outside tolerance")
    raw = body.encode() if isinstance(body, str) else body
    key = base64.b64decode(secret.removeprefix("whsec_"))
    expected = hmac.new(key, f"{msg_id}.{ts}.".encode() + raw, hashlib.sha256).digest()
    for s in sigs.split(" "):
        version, _, value = s.partition(",")
        if version == "v1" and hmac.compare_digest(base64.b64decode(value), expected):
            return json.loads(raw)
    raise WebhookVerificationError("no matching signature")
