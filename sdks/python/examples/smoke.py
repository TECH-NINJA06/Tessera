"""End-to-end check of the SDK against a running Tessera (dev mode); same
environment as the TypeScript smoke test."""

import json
import os
import sys
import urllib.error
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from tessera_sdk import Tessera, TesseraError, WebhookVerificationError, sign_viewer_token, verify_webhook  # noqa: E402

env = os.environ.__getitem__
tessera = Tessera(api_key=env("TESSERA_API_KEY"), base_url=env("TESSERA_BASE_URL"))

try:
    tessera.assets.get("00000000-0000-0000-0000-000000000000")
    raise SystemExit("expected a 404")
except TesseraError as e:
    assert e.status == 404, e

conn = tessera.connections.create(name="py-smoke", provider="fs", path=env("TESSERA_FS_DIR"))
assert tessera.connections.wait_until_verified(conn["id"])["state"] == "active"
created = tessera.assets.create(connection_id=conn["id"], path=env("TESSERA_SOURCE"), storage_policy="eager")
asset = tessera.assets.wait_for(created["id"])
assert asset["state"] == "committed", asset

key = tessera.signing_keys.create()
pb = tessera.playback_ids.create(asset_id=asset["id"], policy="signed")
token = sign_viewer_token(key["private_key"], key["id"], pb["id"], expires_in=600)
with urllib.request.urlopen(f"{env('TESSERA_EDGE_URL')}/{pb['id']}.m3u8?token={token}") as r:
    master = r.read().decode()
    assert r.status == 200 and master.startswith("#EXTM3U"), master
try:
    urllib.request.urlopen(f"{env('TESSERA_EDGE_URL')}/{pb['id']}.m3u8")
    raise SystemExit("signed playback without a token must be refused")
except urllib.error.HTTPError as e:
    assert e.code == 403

# Clips: a snapped range with its own playback ID, played through the edge.
clip = tessera.clips.create(asset["id"], start_s=0.5, end_s=1.5, title="smoke")
assert clip["start_s"] == 0 and clip["end_s"] > 1.5 and clip["playback_id"], clip
assert [c["id"] for c in tessera.clips.list(asset_id=asset["id"])["data"]] == [clip["id"]]
assert tessera.clips.get(clip["id"])["title"] == "smoke"
with urllib.request.urlopen(f"{env('TESSERA_EDGE_URL')}/{clip['playback_id']}.m3u8") as r:
    assert r.status == 200 and r.read().decode().startswith("#EXTM3U")
tessera.clips.delete(clip["id"])

headers = {"Webhook-Id": env("WEBHOOK_ID"), "Webhook-Timestamp": env("WEBHOOK_TS"), "Webhook-Signature": env("WEBHOOK_SIG")}
event = verify_webhook(env("WEBHOOK_SECRET"), headers, env("WEBHOOK_BODY"), now=int(env("WEBHOOK_TS")))
assert event["type"] == "asset.ready", event
try:
    verify_webhook(env("WEBHOOK_SECRET"), headers, env("WEBHOOK_BODY") + " ", now=int(env("WEBHOOK_TS")))
    raise SystemExit("a tampered webhook verified")
except WebhookVerificationError:
    pass

views = tessera.analytics_views(asset_id=asset["id"])
assert isinstance(views["views"]["sessions"], int), views
try:
    rows = tessera.analytics_export("sessions", "csv")
    assert rows.startswith(b'"asset_id"'), rows[:80]
except TesseraError as e:
    assert e.code == "analytics.unavailable", e  # no ClickHouse behind this API

print(f"OK python asset={asset['id']} rungs={json.dumps(asset['rungs_materialized'])}")
