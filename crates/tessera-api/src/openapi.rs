//! The OpenAPI 3.1 description of `/v1` (spec: "One REST API (OpenAPI 3.1, JSON)"; server SDKs are generated from
//! it). Served at `GET /openapi.json`. A test checks that every route the router registers is described here.

use serde_json::{Value, json};

fn problem_responses(extra: &[(&str, &str)]) -> Value {
    let mut r = serde_json::Map::new();
    for (code, desc) in extra {
        r.insert((*code).into(), json!({"description": desc, "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}}}));
    }
    r.insert("401".into(), json!({"$ref": "#/components/responses/Unauthorized"}));
    r.insert("default".into(), json!({"$ref": "#/components/responses/Problem"}));
    Value::Object(r)
}

fn ok(status: &str, desc: &str, schema: &str) -> Value {
    json!({status: {"description": desc, "content": {"application/json": {"schema": {"$ref": format!("#/components/schemas/{schema}")}}}}})
}

fn op(summary: &str, tag: &str, body: Option<&str>, success: Value, problems: &[(&str, &str)], mutating: bool) -> Value {
    let mut o = json!({"summary": summary, "tags": [tag], "responses": success});
    if let (Value::Object(resp), Value::Object(p)) = (&mut o["responses"], problem_responses(problems)) {
        resp.extend(p);
    }
    let mut params = vec![];
    if mutating {
        params.push(json!({"$ref": "#/components/parameters/IdempotencyKey"}));
    }
    if !params.is_empty() {
        o["parameters"] = params.into();
    }
    if let Some(schema) = body {
        o["requestBody"] = json!({"required": true, "content": {"application/json": {"schema": {"$ref": format!("#/components/schemas/{schema}")}}}});
    }
    o
}

fn list(summary: &str, tag: &str, item: &str) -> Value {
    let mut o = op(summary, tag, None, json!({"200": {"description": "A page", "content": {"application/json": {"schema": {
        "type": "object",
        "properties": {"data": {"type": "array", "items": {"$ref": format!("#/components/schemas/{item}")}}, "next_cursor": {"type": ["string", "null"]}}
    }}}}}), &[], false);
    o["parameters"] = json!([{"$ref": "#/components/parameters/Limit"}, {"$ref": "#/components/parameters/Cursor"}]);
    o
}

pub fn document() -> Value {
    let id = json!([{"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}]);
    let with_id = |mut o: Value| {
        let mut params = id.as_array().unwrap().clone();
        if let Some(Value::Array(p)) = o.get("parameters") {
            params.extend(p.iter().cloned());
        }
        o["parameters"] = params.into();
        o
    };
    let mut doc = json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Tessera API",
            "version": "1.0.0",
            "description": "Bring-your-own-storage video: connections to the customer's buckets, assets processed into HLS/DASH in place, signed playback. Errors are RFC 9457 problem documents with stable `code` values; every mutating call accepts `Idempotency-Key`; lists use cursor pagination."
        },
        "servers": [{"url": "/"}],
        "security": [{"bearer": []}, {"basic": []}],
        "tags": [
            {"name": "connections"}, {"name": "assets"}, {"name": "uploads"}, {"name": "playback"}, {"name": "webhooks"}, {"name": "account"},
            {"name": "keys"}, {"name": "account"}, {"name": "live"}
        ],
        "paths": {
            "/v1/connections": {
                "post": op("Add a storage connection; its conformance check runs in the background", "connections", Some("CreateConnection"), ok("201", "Created, state `verifying`", "Connection"), &[("409", "connection.name_taken"), ("422", "connection.invalid_options")], true),
                "get": list("List connections", "connections", "Connection"),
            },
            "/v1/connections/{id}": {
                "get": with_id(op("Get a connection (state, capabilities, conformance report)", "connections", None, ok("200", "The connection", "Connection"), &[("404", "resource.not_found")], false)),
                "patch": with_id(op("Choose the bucket a gdrive or agent connection's videos stream from (your own; fixed once assets use it)", "connections", Some("PatchConnection"), ok("200", "The connection", "Connection"), &[("404", "resource.not_found"), ("409", "connection.in_use"), ("422", "connection.invalid_options")], true)),
                "delete": with_id(op("Delete a connection (its sealed credentials are destroyed)", "connections", None, ok("200", "Deleted", "Connection"), &[("404", "resource.not_found"), ("409", "connection.in_use")], true)),
            },
            "/v1/connections/google/authorize": {
                "post": op("Start the Google Drive connect flow (Tessera's OAuth client, drive.file scope, PKCE): returns the consent URL; Google redirects to /oauth/google/callback, which creates the gdrive connection", "connections", Some("GoogleAuthorize"), json!({"200": {"description": "`{authorize_url, redirect_uri, scope, expires_in}`"}}), &[("422", "connection.invalid_options"), ("503", "google.not_configured")], true),
            },
            "/v1/connections/{id}/picker": {
                "get": with_id(op("Google Picker settings for a Drive connection: a short-lived access token, the API key and the project number (each picked file becomes readable by Tessera)", "connections", None, json!({"200": {"description": "`{access_token, developer_key, app_id, client_id, scope}`"}}), &[("404", "resource.not_found"), ("409", "connection.not_active"), ("503", "google.picker_not_configured")], false)),
            },
            "/v1/connections/{id}/verify": {
                "post": with_id(op("Re-run the conformance check (`{\"profile\": \"full\"}` for every check)", "connections", None, ok("202", "Verification started", "Connection"), &[("404", "resource.not_found")], true)),
            },
            "/v1/connections/{id}/agent-token": {
                "post": with_id(op("Issue a new enrollment token for an agent connection (returned once); the old token stops working and its session ends at the next heartbeat", "connections", None, ok("200", "The connection, with `enrollment_token`", "Connection"), &[("404", "resource.not_found"), ("409", "connection.not_agent")], true)),
            },
            "/v1/connections/{id}/health": {
                "get": with_id(op("Credential validity, quota burn, I/O, last error (with its `source`) and the customer-origin outage, if the storage is failing", "connections", None, ok("200", "Health", "ConnectionHealth"), &[("404", "resource.not_found")], false)),
            },
            "/v1/assets": {
                "post": op("Register an existing file by path; its job graph starts", "assets", Some("CreateAsset"), ok("201", "Created, state `pending`", "Asset"), &[("402", "d3.quota_exceeded"), ("409", "connection.not_active"), ("422", "asset.invalid"), ("503", "workflow.unavailable")], true),
                "get": list("List assets", "assets", "Asset"),
            },
            "/v1/assets/{id}": {
                "get": with_id(op("State, revisions, job timeline, metadata, playback IDs", "assets", None, ok("200", "The asset", "Asset"), &[("404", "resource.not_found")], false)),
                "delete": with_id(op("Delete Tessera-created folders and records (never the source)", "assets", None, json!({"202": {"description": "Deletion started"}}), &[("404", "resource.not_found")], true)),
            },
            "/v1/assets/{id}/rungs": {
                "post": with_id(op("Force materialization of named rungs on the committed revision (a new tessera.json generation; new sessions see them)", "assets", Some("AddRungs"), json!({"200": {"description": "Already materialized"}, "202": {"description": "Materialization queued: `{job_id, rungs}`"}}), &[("404", "resource.not_found"), ("409", "asset.not_ready"), ("409", "rungs.busy"), ("422", "rungs.invalid"), ("503", "workflow.unavailable")], true)),
            },
            "/v1/assets/{id}/drm": {
                "get": with_id(op("Phase 5 DRM: the asset's key id, scheme (cbcs), key provider and DRM systems, with whether each has a license server. Never the key: content keys stay sealed in Tessera's database and out of your bucket. Players get license URLs from the edge (`GET /{playback_id}/drm`).", "assets", None, json!({"200": {"description": "`{asset_id, kid, scheme, provider, systems: [{system, key_system, system_id, license_server}], signals}`"}}), &[("404", "resource.not_found"), ("404", "drm.not_protected")], false)),
            },
            "/v1/assets/{id}/writeback": {
                "post": with_id(op("Tier C: copy the current revision's outputs to the agent's folder again (queued; runs when the agent is online; identical files are not resent)", "assets", None, json!({"202": {"description": "Queued: `{asset_id, revision_id, writeback: {state, generation, done_generation, attempts, files, bytes, error}}`"}}), &[("404", "resource.not_found"), ("409", "writeback.not_agent"), ("409", "asset.not_ready")], true)),
            },
            "/v1/signup": {
                "post": {"summary": "Create an account (no auth): a tenant, its owner, a first API key (secret shown once) and a dashboard session. Processing and publishing wait for email verification", "tags": ["account"], "security": [],
                         "requestBody": {"required": true, "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Signup"}}}},
                         "responses": {"201": {"description": "`{tenant_id, user_id, api_key: {id, secret}, session: {token, expires_at}}`"}, "409": {"description": "signup.email_taken"}, "422": {"description": "signup.invalid"}, "429": {"description": "signup.rate_limited"}}},
            },
            "/v1/login": {
                "post": {"summary": "Sign in (no auth): a session token (`ses_…`, 7 days) that authenticates like an API key", "tags": ["account"], "security": [],
                         "requestBody": {"required": true, "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Login"}}}},
                         "responses": {"200": {"description": "`{tenant_id, user_id, email_verified, session: {token, expires_at}}`"}, "401": {"description": "login.invalid"}, "429": {"description": "login.rate_limited"}}},
            },
            "/v1/me": {
                "get": op("The caller: organization, plan, user and whether the email is verified", "account", None, json!({"200": {"description": "`{tenant_id, organization, plan, email_verified, user, auth}`"}}), &[], false),
            },
            "/v1/logout": {
                "post": op("Revoke the current dashboard session", "account", None, json!({"204": {"description": "Signed out"}}), &[], false),
            },
            "/v1/billing": {
                "get": op("Plan, this month's encoded and delivered minutes, free-tier limits (1,000 encoded / 100,000 delivered minutes a month)", "account", None, json!({"200": {"description": "`{plan, month, limits, stripe}`"}}), &[], false),
            },
            "/v1/billing/checkout": {
                "post": op("Upgrade: a Stripe Checkout page for the plan (test mode during the beta)", "account", Some("Checkout"), json!({"201": {"description": "`{id, url}`: send the user to url"}}), &[("409", "billing.already_subscribed"), ("503", "billing.not_configured")], true),
            },
            "/v1/analytics/views": {
                "get": op("Viewer QoE from player beacons: views, startup time, rebuffer ratio, bitrate and errors, filterable by asset, device, country and CDN, with breakdowns and time series (`?asset_id=&from=&to=&device=&country=&cdn=&group_by=asset|device|country|cdn|os|browser|day|hour&source=auto|raw|daily&limit=`; default last 7 days, at most 731 days, 31 for hourly). Windows past the plan's raw retention (90 days free, 395 paid) come from daily aggregates (`source: daily`: whole UTC days, no os/browser/hour, `viewers` null). Without ClickHouse: totals only", "assets", None, json!({"200": {"description": "Analytics", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/AnalyticsViews"}}}}}), &[("422", "analytics.invalid"), ("503", "analytics.unavailable")], false),
            },
            "/v1/analytics/export": {
                "get": op("Warehouse export: the tenant's raw QoE rows streamed as NDJSON, CSV (header row) or Parquet (`?table=sessions|beacons|cmcd&format=ndjson|csv|parquet&from=&to=&asset_id=`; default sessions, ndjson, the last day; at most 31 days per request). Content types: application/x-ndjson, text/csv, application/vnd.apache.parquet. Needs ClickHouse (503 analytics.unavailable otherwise)", "assets", None, json!({"200": {"description": "The rows, streamed", "content": {
                    "application/x-ndjson": {"schema": {"type": "string"}},
                    "text/csv": {"schema": {"type": "string"}},
                    "application/vnd.apache.parquet": {"schema": {"type": "string", "format": "binary"}}
                }}}), &[("422", "analytics.invalid"), ("503", "analytics.unavailable")], false),
            },
            "/v1/webhook-endpoints": {
                "post": op("Add a webhook endpoint (Standard Webhooks signing). The `whsec_` secret is returned once. Events: asset.created, asset.fast_start_ready, asset.ready, asset.rung_added, asset.failed, asset.source_changed, connection.unhealthy, upload.completed", "webhooks", Some("CreateWebhookEndpoint"), ok("201", "Created; includes `secret` once", "WebhookEndpoint"), &[("422", "webhook_endpoint.invalid")], true),
                "get": list("List webhook endpoints", "webhooks", "WebhookEndpoint"),
            },
            "/v1/webhook-endpoints/{id}": {
                "delete": with_id(op("Delete a webhook endpoint (its pending deliveries are dead-lettered)", "webhooks", None, ok("200", "Deleted", "WebhookEndpoint"), &[("404", "resource.not_found")], true)),
            },
            "/v1/webhook-endpoints/{id}/test": {
                "post": with_id(op("Send a webhook.test event to this endpoint", "webhooks", None, json!({"202": {"description": "`{event_id}`"}}), &[("404", "resource.not_found")], true)),
            },
            "/v1/webhook-deliveries": {
                "get": op("Webhook log; `?state=failed` is the dead-letter view (retries ended after 72 h)", "webhooks", None, json!({"200": {"description": "`{data: [delivery]}`"}}), &[("422", "webhook_delivery.invalid")], false),
            },
            "/v1/webhook-deliveries/{event_id}/{endpoint_id}/replay": {
                "post": op("Replay a delivery (a new 72 h window)", "webhooks", None, json!({"202": {"description": "Pending again"}}), &[("404", "resource.not_found")], true),
            },
            "/v1/watch-folders": {
                "post": op("Watch a path (object stores: a prefix; Drive: a folder id); new files become assets without an API call. Feeds: listing diff, or Drive's change feed", "assets", Some("CreateWatchFolder"), ok("201", "Watching; files already there are the baseline", "WatchFolder"), &[("409", "connection.not_active"), ("409", "watch_folder.scope"), ("422", "watch_folder.invalid"), ("503", "workflow.unavailable")], true),
                "get": list("List watch folders", "assets", "WatchFolder"),
            },
            "/v1/watch-folders/{id}": {
                "get": with_id(op("A watch folder and the files its feed has seen (with their assets)", "assets", None, ok("200", "The watch folder", "WatchFolder"), &[("404", "resource.not_found")], false)),
                "delete": with_id(op("Stop watching (assets already made stay)", "assets", None, ok("200", "Stopped", "WatchFolder"), &[("404", "resource.not_found")], true)),
            },
            "/v1/assets/{id}/check-source": {
                "post": with_id(op("Check the source's version; a change starts a new revision", "assets", None, json!({"200": {"description": "`{changed, revision_id?}`"}}), &[("404", "resource.not_found")], true)),
            },
            "/v1/uploads": {
                "post": op("Create a resumable (tus 1.0) upload into a connection", "uploads", Some("CreateUpload"), ok("201", "Created; `url` is the tus upload URL", "Upload"), &[("422", "upload.invalid")], true),
            },
            "/v1/uploads/{id}": {
                "get": with_id(op("Upload state and offset", "uploads", None, ok("200", "The upload", "Upload"), &[("404", "resource.not_found")], false)),
            },
            "/v1/playback-ids": {
                "post": op("Create a public or signed playback ID", "playback", Some("CreatePlaybackId"), ok("201", "Created", "PlaybackId"), &[("422", "playback_id.invalid")], true),
            },
            "/v1/playback-ids/{id}": {
                "get": with_id(op("Get a playback ID", "playback", None, ok("200", "The playback ID", "PlaybackId"), &[("404", "resource.not_found")], false)),
                "delete": with_id(op("Disable a playback ID", "playback", None, ok("200", "Disabled", "PlaybackId"), &[("404", "resource.not_found")], true)),
            },
            "/v1/playback-ids/{id}/p2p": {
                "get": with_id(op("Peer-assisted delivery for a playback ID: opt-in and swarm epoch (needs the p2p feature)", "playback", None, ok("200", "P2P settings", "P2pSettings"), &[("403", "feature.not_enabled"), ("404", "resource.not_found")], false)),
                "put": with_id(op("Turn peer-assisted delivery on or off for a playback ID (viewers also need the page's consent)", "playback", Some("SetP2p"), ok("200", "P2P settings", "P2pSettings"), &[("403", "feature.not_enabled"), ("404", "resource.not_found")], true)),
            },
            "/v1/playback-ids/{id}/p2p/rotate": {
                "post": with_id(op("Start a new swarm epoch: trackers close every socket and refuse every token of the old one", "playback", None, ok("200", "P2P settings", "P2pSettings"), &[("403", "feature.not_enabled"), ("404", "resource.not_found")], true)),
            },
            "/v1/analytics/delivery": {
                "get": {
                    "summary": "Bytes players got from peers and over HTTP, per CDN (P2P share; default: last 7 days)", "tags": ["assets"],
                    "parameters": [
                        {"name": "from", "in": "query", "schema": {"type": "string", "format": "date-time"}},
                        {"name": "to", "in": "query", "schema": {"type": "string", "format": "date-time"}},
                        {"name": "asset_id", "in": "query", "schema": {"type": "string", "format": "uuid"}}
                    ],
                    "responses": {"200": {"description": "Totals and per-CDN rows", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Delivery"}}}}, "default": {"$ref": "#/components/responses/Problem"}}
                }
            },
            "/v1/signing-keys": {
                "post": op("Create an Ed25519 signing key; the private key is returned once", "playback", None, ok("201", "Created", "SigningKey"), &[], true),
                "get": list("List signing keys", "playback", "SigningKey"),
            },
            "/v1/signing-keys/{id}": {
                "delete": with_id(op("Revoke a signing key (its tokens stop working)", "playback", None, ok("200", "Revoked", "SigningKey"), &[("404", "resource.not_found")], true)),
            },
            "/v1/api-keys": {
                "post": op("Create an API key; the secret is returned once", "keys", Some("CreateApiKey"), ok("201", "Created", "ApiKey"), &[], true),
                "get": list("List API keys", "keys", "ApiKey"),
            },
            "/v1/api-keys/{id}": {
                "delete": with_id(op("Revoke an API key", "keys", None, ok("200", "Revoked", "ApiKey"), &[("404", "resource.not_found")], true)),
            },
            "/v1/usage": {
                "get": {
                    "summary": "Usage totals per kind (default: last 30 days)", "tags": ["account"],
                    "parameters": [
                        {"name": "from", "in": "query", "schema": {"type": "string", "format": "date-time"}},
                        {"name": "to", "in": "query", "schema": {"type": "string", "format": "date-time"}},
                        {"name": "asset_id", "in": "query", "schema": {"type": "string", "format": "uuid"}}
                    ],
                    "responses": {"200": {"description": "Totals", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Usage"}}}}, "default": {"$ref": "#/components/responses/Problem"}}
                }
            },
            "/v1/features": {
                "get": op("Phase 4 features and whether each is enabled for this account (operators enable them)", "account", None, ok("200", "Features", "Features"), &[], false),
            },
            "/v1/vpc/pools": {
                "get": op("Customer-VPC worker pools (feature `vpc_workers`): their certificates and connected workers. Operators create pools and issue certificates", "account", None, ok("200", "Pools", "VpcPools"), &[("403", "feature.not_enabled")], false),
            },
            "/v1/settings": {
                "get": op("Tenant settings", "account", None, ok("200", "Settings", "Settings"), &[], false),
                "patch": op("Update tenant settings", "account", Some("Settings"), ok("200", "Settings", "Settings"), &[("422", "settings.invalid")], true),
            },
            "/v1/origin-outages": {
                "get": {
                    "summary": "Customer-origin outages: your storage failing, with the provider's error, apart from Tessera's incidents (open ones and the last 30 days)", "tags": ["connections"],
                    "parameters": [
                        {"name": "state", "in": "query", "schema": {"enum": ["open", "all"], "default": "all"}},
                        {"name": "connection_id", "in": "query", "schema": {"type": "string", "format": "uuid"}}
                    ],
                    "responses": {"200": {"description": "Outages, newest first", "content": {"application/json": {"schema": {"type": "object", "properties": {
                        "data": {"type": "array", "items": {"$ref": "#/components/schemas/OriginOutage"}}, "next_cursor": {"type": ["string", "null"]}
                    }}}}}, "422": {"$ref": "#/components/responses/Problem"}, "default": {"$ref": "#/components/responses/Problem"}}
                }
            },
            "/v1/regions": {
                "get": op("Regions this Tessera runs in (workers, shields), for region pinning and connection placement", "account", None, ok("200", "Regions", "Regions"), &[], false),
            },
        },
        "components": {
            "securitySchemes": {
                "bearer": {"type": "http", "scheme": "bearer", "description": "`<key id>.<secret>`"},
                "basic": {"type": "http", "scheme": "basic", "description": "key id as user, secret as password"}
            },
            "parameters": {
                "IdempotencyKey": {"name": "Idempotency-Key", "in": "header", "schema": {"type": "string", "maxLength": 255}, "description": "Retries with the same key and request replay the first response (`Idempotent-Replayed: true`)."},
                "Limit": {"name": "limit", "in": "query", "schema": {"type": "integer", "minimum": 1, "maximum": 100, "default": 50}},
                "Cursor": {"name": "cursor", "in": "query", "schema": {"type": "string"}}
            },
            "responses": {
                "Unauthorized": {"description": "auth.missing_credentials / auth.invalid_credentials", "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}}},
                "Problem": {"description": "Error", "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}}}
            },
            "schemas": {
                "Problem": {"type": "object", "required": ["type", "code", "title", "status"], "properties": {
                    "type": {"type": "string", "examples": ["urn:tessera:problem:connection.quota_exhausted"]},
                    "code": {"type": "string"}, "title": {"type": "string"}, "status": {"type": "integer"},
                    "detail": {"type": "string"},
                    "errors": {"type": "array", "items": {"type": "object", "properties": {"field": {"type": "string"}, "message": {"type": "string"}}}}
                }},
                "CreateConnection": {"type": "object", "required": ["name", "provider"], "additionalProperties": false, "properties": {
                    "name": {"type": "string"},
                    "provider": {"enum": ["s3", "r2", "gcs", "b2", "s3_compatible", "fs", "gdrive", "agent"], "description": "gdrive is Tier B: sources are picked by file id and read once; usually created by the connect flow (/v1/connections/google/authorize). agent is Tier C: a NAS or disk served by the local agent over an outbound tunnel (no inbound ports); takes no options or credentials and returns a one-time `enrollment_token` for the agent; sources are `<root>/<path>` on the agent's folders, read once; renditions are pinned in D3."},
                    "root": {"type": "string", "default": "tessera", "description": "Prefix Tessera writes under; credentials should be limited to it."},
                    "bucket": {"type": "string"}, "region": {"type": "string"}, "endpoint": {"type": "string", "format": "uri"},
                    "account_id": {"type": "string", "description": "R2"}, "path": {"type": "string", "description": "fs (development only)"},
                    "emulate_drive": {"type": "boolean", "description": "fs (development only): behave like a Tier B drive"},
                    "home_region": {"type": "string", "description": "Tessera region (GET /v1/regions) to home the connection in when its bucket region does not say (drives, agents, fs). Default: the region serving `region`. Its jobs run there and the edge reads through that region's shield."},
                    "streaming_connection_id": {"type": "string", "format": "uuid", "description": "gdrive and agent: a connection of your own bucket (B2, R2, S3, ...) that their videos stream from; needed before the first asset. Tessera stores no media itself."},
                    "credentials_location": {"enum": ["tessera", "customer"], "default": "tessera", "description": "customer (feature `vpc_workers`): send no credentials; the workers of your VPC pool hold them in your account, verify the connection there and run its jobs there. Object stores only; every rung is made at ingest."},
                    "vpc_pool_id": {"type": "string", "format": "uuid", "description": "With credentials_location customer: the pool (GET /v1/vpc/pools); default your only active pool"},
                    "credentials": {"type": "object", "properties": {
                        "access_key_id": {"type": "string"}, "secret_access_key": {"type": "string", "writeOnly": true},
                        "service_account_json": {"description": "GCS key, object or string", "writeOnly": true},
                        "refresh_token": {"type": "string", "writeOnly": true, "description": "gdrive"},
                        "client_id": {"type": "string", "description": "gdrive: the customer's own OAuth client (default: Tessera's)"},
                        "client_secret": {"type": "string", "writeOnly": true}
                    }}
                }},
                "PatchConnection": {"type": "object", "required": ["streaming_connection_id"], "additionalProperties": false, "properties": {
                    "streaming_connection_id": {"type": "string", "format": "uuid", "description": "gdrive and agent: a connection of your own bucket (B2, R2, S3, ...) that their videos stream from; needed before the first asset. Tessera stores no media itself."}
                }},
                "Connection": {"type": "object", "properties": {
                    "streaming_connection_id": {"type": ["string", "null"], "format": "uuid", "description": "gdrive and agent: the bucket their videos stream from"},
                    "credentials_location": {"enum": ["tessera", "customer"]}, "vpc_pool_id": {"type": ["string", "null"], "format": "uuid"},
                    "id": {"type": "string", "format": "uuid"}, "name": {"type": "string"}, "provider": {"type": "string"},
                    "tier": {"enum": ["A", "B", "C"]}, "root": {"type": "string"},
                    "state": {"enum": ["verifying", "active", "failed", "deleted"]},
                    "capabilities": {"type": ["object", "null"]}, "conformance": {"type": ["object", "null"]},
                    "last_error": {"type": ["object", "null"]}, "health": {"type": ["object", "null"], "description": "OAuth connections: last daily token check"},
                    "oauth_client": {"enum": ["tessera", "customer", null], "description": "gdrive: whose OAuth client (and Cloud project quota)"},
                    "oauth_scope": {"type": ["string", "null"]},
                    "agent": {"type": "object", "description": "agent connections: the local agent's presence, as the relay records it", "properties": {
                        "online": {"type": "boolean"}, "last_seen": {"type": ["string", "null"], "format": "date-time"},
                        "connected_at": {"type": ["string", "null"], "format": "date-time"}, "agent_version": {"type": ["string", "null"]},
                        "os": {"type": ["string", "null"]}, "relay": {"type": ["string", "null"]},
                        "roots": {"type": ["array", "null"], "items": {"type": "object", "properties": {"name": {"type": "string"}, "read_only": {"type": "boolean"}}}},
                        "token_created_at": {"type": "string", "format": "date-time"}
                    }},
                    "enrollment_token": {"type": "string", "description": "agent connections: returned once, on creation and rotation (`tsa_...`); Tessera keeps only its SHA-256"},
                    "home_region": {"type": ["string", "null"], "description": "The Tessera region the connection is homed in (null: no regions configured)"},
                    "created_at": {"type": "string", "format": "date-time"}
                }},
                "GoogleAuthorize": {"type": "object", "required": ["name"], "additionalProperties": false, "properties": {
                    "name": {"type": "string"}, "root": {"type": "string", "default": "tessera", "description": "Drive folder for Tessera's archive copy of renditions"},
                    "client_id": {"type": "string", "description": "Customer-owned client mode: your Google OAuth client (your Cloud project; Internal user type on Workspace). Add Tessera's /oauth/google/callback to its redirect URIs."},
                    "client_secret": {"type": "string", "writeOnly": true},
                    "scope": {"enum": ["drive.file", "drive.readonly", "drive"], "default": "drive.file", "description": "Broader than drive.file only with your own client (watch folders)"}
                }},
                "ConnectionHealth": {"type": "object", "properties": {
                    "state": {"type": "string"}, "credentials": {"type": "object"}, "quota": {"type": ["array", "null"]},
                    "io": {"type": ["object", "null"]}, "last_error": {"type": ["object", "null"]},
                    "token": {"type": ["object", "null"], "description": "OAuth: `{ok, code?}`; `oauth.invalid_grant` means reconnect"},
                    "token_checked_at": {"type": ["string", "null"]},
                    "outage": {"oneOf": [{"$ref": "#/components/schemas/OriginOutage"}, {"type": "null"}], "description": "The open customer-origin outage: the storage is failing (not Tessera)"},
                    "recent_outages": {"type": "array", "items": {"$ref": "#/components/schemas/OriginOutage"}, "description": "Outages of the last 30 days, newest first"}
                }},
                "OriginOutage": {"type": "object", "description": "The customer's storage failing, reported apart from Tessera's incidents (spec: \"Customer-origin outages are reported separately, with the provider's error\").", "properties": {
                    "id": {"type": "string", "format": "uuid"}, "connection_id": {"type": "string", "format": "uuid"},
                    "provider": {"type": "string"}, "source": {"const": "customer_storage"},
                    "state": {"enum": ["open", "resolved"]},
                    "provider_error": {"type": "object", "properties": {"code": {"type": "string", "description": "Stable code, e.g. connection.permission_denied, storage.error, agent.offline, origin.unavailable"}, "message": {"type": "string", "description": "The provider's message (URL query strings removed)"}}},
                    "errors": {"type": "integer", "description": "Failed requests counted"},
                    "started_at": {"type": "string", "format": "date-time"}, "last_seen_at": {"type": "string", "format": "date-time"},
                    "resolved_at": {"type": ["string", "null"], "format": "date-time", "description": "When the storage answered again, or after 15 quiet minutes"}
                }},
                "CreateAsset": {"type": "object", "required": ["connection_id"], "additionalProperties": false, "properties": {
                    "connection_id": {"type": "string", "format": "uuid"},
                    "path": {"type": "string", "description": "Source object path (object stores, fs)"},
                    "drive_file_id": {"type": "string", "description": "gdrive: the id of a file picked with the Google Picker. Exactly one of path and drive_file_id."},
                    "storage_policy": {"enum": ["eager", "lazy", "archive"], "description": "Default: lazy on object stores (Tier A), eager on Tiers B and C. Lazy writes the 360p and 720p anchors at ingest and builds the rest on demand; archive writes 360p and builds the rest on first play."},
                    "rungs": {"type": "array", "items": {"type": "string", "pattern": "^(av1_)?(240p|360p|480p|720p|1080p|1440p|2160p)$"}, "description": "H.264 rungs; `av1_<rung>` names an AV1 rung (its H.264 twin is added as the fallback)"},
                    "demote_after_days": {"type": "integer", "minimum": 1, "maximum": 3650, "description": "Lazy and archive: delete rungs built on demand after this many days without plays."},
                    "codecs": {"type": "array", "items": {"enum": ["h264", "av1"]}, "default": ["h264"], "description": "Codec families. `av1` adds an AV1 twin (`av1_720p`) of every rung; H.264 always stays as the fallback, and players pick AV1 only where it decodes. AV1 rungs follow the storage policy like other non-anchor rungs: eager writes them at ingest, lazy builds them on demand, archive on first play."},
                    "auto_captions": {"type": "boolean", "default": false, "description": "Speech-recognition (Whisper) captions on the default audio track, labelled auto-generated. Needs a worker with TESSERA_ASR_CMD."},
                    "ai_index": {"type": "boolean", "default": true, "description": "Phase 4: false keeps this asset out of the AI index when the account has the ai_index feature"},
                    "drm": {"type": "object", "required": ["systems"], "additionalProperties": false, "description": "Phase 5 (tenant feature drm): encrypt the ladder with CENC cbcs, one segment set for every system. A content key is made by the key provider (a CPIX multi-DRM vendor, or locally) and kept sealed in Tessera's database, never in your bucket. H.264 only for now; captions and thumbnails stay clear. 403 feature.not_enabled without the feature; 502 drm.provider_failed when the key provider fails.", "properties": {
                        "systems": {"type": "array", "minItems": 1, "items": {"enum": ["clearkey", "widevine", "playready", "fairplay"]}, "description": "clearkey is licensed by the edge itself (testing); widevine, playready and fairplay licenses come from the vendor configured on the edge"}
                    }}
                }},
                "Signup": {"type": "object", "required": ["email", "password"], "additionalProperties": false, "properties": {
                    "email": {"type": "string", "format": "email"}, "password": {"type": "string", "minLength": 10, "writeOnly": true}, "organization": {"type": "string"}
                }},
                "Login": {"type": "object", "required": ["email", "password"], "additionalProperties": false, "properties": {
                    "email": {"type": "string", "format": "email"}, "password": {"type": "string", "writeOnly": true}
                }},
                "Checkout": {"type": "object", "required": ["plan"], "additionalProperties": false, "properties": {"plan": {"enum": ["pro"]}}},
                "CreateWebhookEndpoint": {"type": "object", "required": ["url"], "additionalProperties": false, "properties": {
                    "url": {"type": "string", "format": "uri", "description": "https; public address"},
                    "event_types": {"type": "array", "items": {"type": "string"}, "description": "Empty: every event"}
                }},
                "WebhookEndpoint": {"type": "object", "properties": {
                    "id": {"type": "string", "format": "uuid"}, "url": {"type": "string"},
                    "event_types": {"type": "array", "items": {"type": "string"}}, "state": {"type": "string"},
                    "secret": {"type": "string", "description": "Only in the create response"}
                }},
                "CreateWatchFolder": {"type": "object", "required": ["connection_id"], "additionalProperties": false, "properties": {
                    "connection_id": {"type": "string", "format": "uuid"},
                    "path": {"type": "string", "description": "Object stores and fs: the prefix to watch (\"\" for all); Tessera's own folder is never watched"},
                    "drive_folder_id": {"type": "string", "description": "Drive: the folder to watch (needs drive.readonly: a customer-owned OAuth client)"},
                    "recursive": {"type": "boolean", "default": true},
                    "storage_policy": {"enum": ["eager", "lazy", "archive"]},
                    "rungs": {"type": "array", "items": {"enum": ["240p", "360p", "480p", "720p", "1080p", "1440p", "2160p"]}},
                    "settle_seconds": {"type": "integer", "minimum": 0, "maximum": 86400, "default": 10, "description": "A file is ingested once unchanged this long"},
                    "include_existing": {"type": "boolean", "default": false, "description": "Also ingest files already there"}
                }},
                "WatchFolder": {"type": "object", "properties": {
                    "id": {"type": "string", "format": "uuid"}, "connection_id": {"type": "string", "format": "uuid"},
                    "path": {"type": ["string", "null"]}, "drive_folder_id": {"type": ["string", "null"]},
                    "feed": {"enum": ["listing", "drive_changes"]}, "state": {"enum": ["active", "deleted"]},
                    "last_polled_at": {"type": ["string", "null"]}, "last_error": {"type": ["object", "null"]},
                    "files": {"type": "array", "items": {"type": "object"}}
                }},
                "AddRungs": {"type": "object", "required": ["rungs"], "additionalProperties": false, "properties": {
                    "rungs": {"type": "array", "minItems": 1, "maxItems": 14, "items": {"type": "string", "pattern": "^(av1_)?(240p|360p|480p|720p|1080p|1440p|2160p)$"}}
                }},
                "Asset": {"type": "object", "properties": {
                    "ai_index": {"oneOf": [{"$ref": "#/components/schemas/LibraryEntry"}, {"type": "null"}], "description": "AI index status (Phase 4); null when never queued"},
                    "id": {"type": "string", "format": "uuid"}, "connection_id": {"type": "string", "format": "uuid"},
                    "path": {"type": "string"}, "storage_policy": {"enum": ["eager", "lazy", "archive"]},
                    "demote_after_days": {"type": ["integer", "null"]},
                    "watch_folder_id": {"type": ["string", "null"], "description": "Set when a watch folder registered the asset"},
                    "rungs_materialized": {"type": ["array", "null"], "items": {"type": "string"}},
                    "rungs_pending": {"type": "array", "items": {"type": "string"}, "description": "Rungs a lazy or archive asset will build on demand"},
                    "revisions": {"type": "array", "items": {"type": "object", "properties": {
                        "codecs": {"type": "array", "items": {"enum": ["h264", "av1"]}},
                        "auto_captions": {"type": "boolean"},
                        "drm": {"type": ["object", "null"], "description": "Phase 5: `{systems, kid, scheme, provider}` when the asset is DRM-protected"},
                        "hdr": {"type": ["object", "null"], "description": "HDR ladder (Phase 4, `hdr` feature): set at probe time for HDR10 (PQ) and HLG sources. `rungs` are the HDR twins (`hdr_hevc_<rung>`, and `hdr_av1_<rung>` with AV1); every other rung stays SDR, tone-mapped with `tone_map`.", "properties": {
                            "transfer": {"enum": ["pq", "hlg"]}, "rungs": {"type": "array", "items": {"type": "string"}}, "tone_map": {"type": "string"}
                        }},
                        "per_title": {"type": ["object", "null"], "description": "Per-title ladder plan (Phase 4, tenant feature per_title); null when the default ladder applies", "properties": {
                            "status": {"enum": ["planned", "failed"]}, "version": {"type": "integer"},
                            "rungs": {"type": "object", "description": "Kept H.264 rungs (AV1 twins follow): crf_offset, est_kbps, est_vmaf, default_kbps, default_vmaf", "additionalProperties": {"type": "object"}},
                            "dropped": {"type": "array", "items": {"type": "string"}, "description": "Rungs that add no visible quality over the rung below"},
                            "tolerance": {"type": "number", "description": "VMAF points a rung may give up"},
                            "analysis": {"type": "object", "description": "First-pass cost: windows, sampled_s, elapsed_s, reference"},
                            "error": {"type": "string"}
                        }}
                    }}},
                    "state": {"enum": ["pending", "probing", "fast_start_ready", "encoding", "committed", "failed", "superseded"]},
                    "current_revision_id": {"type": ["string", "null"]}, "duration_s": {"type": ["number", "null"]},
                    "metadata": {"type": ["object", "null"]}, "error": {"type": ["object", "null"]},
                    "playback_ids": {"type": "array", "items": {"$ref": "#/components/schemas/PlaybackId"}}
                }},
                "CreateUpload": {"type": "object", "required": ["connection_id", "filename", "size"], "properties": {
                    "connection_id": {"type": "string", "format": "uuid"}, "filename": {"type": "string"},
                    "size": {"type": "integer", "minimum": 1}, "create_asset": {"type": "boolean", "default": true}
                }},
                "Upload": {"type": "object", "properties": {
                    "id": {"type": "string"}, "url": {"type": "string", "description": "tus upload URL (carries its own capability)"},
                    "size": {"type": "integer"}, "offset": {"type": "integer"},
                    "state": {"enum": ["open", "completed", "aborted", "expired"]}, "asset_id": {"type": ["string", "null"]}
                }},
                "CreatePlaybackId": {"type": "object", "required": ["asset_id", "policy"], "properties": {
                    "asset_id": {"type": "string", "format": "uuid"}, "policy": {"enum": ["public", "signed"]},
                    "allowed_origins": {"type": "array", "items": {"type": "string"}}
                }},
                "PlaybackId": {"type": "object", "properties": {
                    "id": {"type": "string"}, "asset_id": {"type": "string"}, "policy": {"type": "string"},
                    "hls_url": {"type": "string"}, "dash_url": {"type": "string"},
                    "thumbnail_url": {"type": "string"}, "storyboard_url": {"type": "string"}
                }},
                "SigningKey": {"type": "object", "properties": {
                    "id": {"type": "string"}, "public_key": {"type": "string"},
                    "private_key": {"type": "string", "description": "Only in the create response"}
                }},
                "CreateApiKey": {"type": "object", "required": ["name"], "properties": {"name": {"type": "string"}}},
                "ApiKey": {"type": "object", "properties": {
                    "id": {"type": "string"}, "name": {"type": "string"},
                    "secret": {"type": "string", "description": "Only in the create response"},
                    "token": {"type": "string", "description": "Only in the create response: `<id>.<secret>`"}
                }},
                "Usage": {"type": "object", "properties": {"usage": {"type": "array", "items": {"type": "object", "properties": {
                    "kind": {"type": "string", "description": "e.g. `encode.source_minutes`, `delivery.bytes`, `streaming.bytes_evicted`, `streaming.objects_evicted`, `streaming.bytes_restored`, `writeback.bytes`, `vpc.jobs`, `vpc.worker_seconds`, `vpc.source_bytes_read`, `vpc.bytes_written`"}, "quantity": {"type": "number"}, "events": {"type": "integer"}
                }}}, "streaming_copies": {"type": "object", "description": "Drive and agent videos in your own streaming buckets: resident `bytes`, `objects`, `revisions`, plus `evicted_revisions` and `idle_days` (null: never evicted)"}}},
                "P2pSettings": {"type": "object", "properties": {"playback_id": {"type": "string"}, "enabled": {"type": "boolean"}, "epoch": {"type": "integer", "minimum": 1}, "updated_at": {"type": ["string", "null"], "format": "date-time"}}},
                "SetP2p": {"type": "object", "required": ["enabled"], "additionalProperties": false, "properties": {"enabled": {"type": "boolean"}}},
                "Delivery": {"type": "object", "properties": {"from": {"type": "string"}, "to": {"type": "string"}, "source": {"enum": ["raw", "postgres"]},
                    "totals": {"type": "object", "description": "`sessions`, `p2p_bytes`, `http_bytes`, `p2p_share` (null without data), `p2p_rejected` (peer segments that failed their hash)"},
                    "by_cdn": {"type": "array", "items": {"type": "object", "description": "The same per CDN the player last fetched from over HTTP (`edge`: the playback edge)"}}}},
                "Features": {"type": "object", "properties": {"data": {"type": "array", "items": {"type": "object", "properties": {
                    "feature": {"enum": ["vpc_workers", "ai_index", "semantic_clips", "p2p", "hdr", "per_title", "drm", "live"]}, "enabled": {"type": "boolean"}
                }}}}},
                "VpcPools": {"type": "object", "properties": {"data": {"type": "array", "items": {"type": "object", "properties": {
                    "id": {"type": "string", "format": "uuid"}, "name": {"type": "string"}, "region": {"type": ["string", "null"]},
                    "state": {"enum": ["active", "revoked"]}, "connected_workers": {"type": "integer"},
                    "last_seen_at": {"type": ["string", "null"], "format": "date-time"},
                    "certificates": {"type": "array", "items": {"type": "object", "properties": {
                        "id": {"type": "string", "format": "uuid"}, "fingerprint_sha256": {"type": "string"},
                        "not_after": {"type": "string", "format": "date-time"}, "revoked_at": {"type": ["string", "null"], "format": "date-time"}
                    }}}
                }}}}},
                "Settings": {"type": "object", "properties": {
                    "superseded_grace_days": {"type": "integer", "minimum": 0, "maximum": 365},
                    "streaming_idle_days": {"type": ["integer", "null"], "minimum": 0, "maximum": 3650, "description": "Drive and agent videos: streaming copies nobody played for this many days are deleted from your bucket once the drive or NAS is confirmed to hold a full copy, and copied back on the next play. 0 or null (default): never."},
                    "regions_allowed": {"type": "array", "items": {"type": "string"}, "description": "Region pinning: workers, shields and streaming buckets are restricted to these regions (ids from GET /v1/regions); jobs on storage homed elsewhere are refused with `region.not_allowed`. Empty: any region."}
                }},
                "Regions": {"type": "object", "properties": {
                    "region": {"type": ["string", "null"], "description": "This API's region"},
                    "regions": {"type": "array", "items": {"type": "object", "properties": {
                        "id": {"type": "string"}, "serves": {"type": "array", "items": {"type": "string"}, "description": "Cloud/bucket regions homed here"},
                        "shield": {"type": "boolean"}
                    }}}
                }},
                "QoeMetrics": {"type": "object", "properties": {
                    "sessions": {"type": "integer"}, "viewers": {"type": ["integer", "null"], "description": "Distinct pseudonymous viewers (null from daily aggregates)"},
                    "avg_startup_ms": {"type": ["number", "null"]}, "p50_startup_ms": {"type": ["number", "null"]}, "p95_startup_ms": {"type": ["number", "null"]},
                    "watch_seconds": {"type": "number"}, "rebuffer_seconds": {"type": "number"},
                    "rebuffer_ratio": {"type": ["number", "null"], "description": "Rebuffering over watch plus rebuffering time"},
                    "avg_bitrate_kbps": {"type": ["number", "null"]}, "sessions_with_errors": {"type": "integer"}, "error_rate": {"type": ["number", "null"]}
                }},
                "AnalyticsViews": {"type": "object", "properties": {
                    "from": {"type": "string"}, "to": {"type": "string"}, "asset_id": {"type": ["string", "null"]},
                    "device": {"type": ["string", "null"]}, "country": {"type": ["string", "null"]}, "cdn": {"type": ["string", "null"]},
                    "group_by": {"type": ["string", "null"]}, "source": {"type": "string", "enum": ["raw", "daily", "postgres"]},
                    "views": {"$ref": "#/components/schemas/QoeMetrics"},
                    "groups": {"type": "array", "description": "With group_by. Time series have one entry per bucket, empty ones included", "items": {"allOf": [
                        {"$ref": "#/components/schemas/QoeMetrics"},
                        {"type": "object", "properties": {"key": {"type": "string", "description": "Asset id, device, country, CDN, OS, browser (empty: unknown), YYYY-MM-DD or YYYY-MM-DDTHH:00:00Z"}}}
                    ]}},
                    "truncated": {"type": "boolean", "description": "More groups than limit"}
                }}
            }
        }
    });
    cdn_paths(&mut doc, &with_id);
    security_paths(&mut doc, &with_id);
    ai_paths(&mut doc, &with_id);
    clip_paths(&mut doc, &with_id);
    device_paths(&mut doc, &with_id);
    live_paths(&mut doc, &with_id);
    live_clip_paths(&mut doc, &with_id);
    attach_examples(&mut doc);
    doc
}

/// `/v1/cdns` (Phase 3 week 31): multi-CDN delivery, Common Access Tokens, content
/// steering.
fn cdn_paths(doc: &mut Value, with_id: &dyn Fn(Value) -> Value) {
    if let Some(tags) = doc["tags"].as_array_mut() {
        tags.push(json!({"name": "delivery"}));
    }
    let mut add = |path: &str, ops: Value| doc["paths"][path] = ops;
    add("/v1/cdns", json!({
        "post": op("Add a CDN in front of the playback edge (a content steering pathway); its token key is returned once", "delivery", Some("CreateCdn"), ok("201", "Created", "Cdn"), &[("409", "cdn.name_taken / cdn.limit_reached"), ("422", "cdn.invalid")], true),
        "get": op("List CDNs with their health, preferred first", "delivery", None, json!({"200": {"description": "CDNs", "content": {"application/json": {"schema": {"type": "object", "properties": {"data": {"type": "array", "items": {"$ref": "#/components/schemas/Cdn"}}, "next_cursor": {"type": "null"}}}}}}}), &[], false),
    }));
    add("/v1/cdns/{id}", json!({
        "get": with_id(op("Get a CDN: routing, key ids, health", "delivery", None, ok("200", "The CDN", "Cdn"), &[("404", "resource.not_found")], false)),
        "patch": with_id(op("Change routing; `enabled: false` is the manual switch that steers sessions away from the CDN within the steering TTL", "delivery", Some("PatchCdn"), ok("200", "The CDN", "Cdn"), &[("404", "resource.not_found"), ("422", "cdn.invalid")], true)),
        "delete": with_id(op("Remove a CDN (new sessions stop using it)", "delivery", None, json!({"200": {"description": "Deleted"}}), &[("404", "resource.not_found")], true)),
    }));
    add("/v1/cdns/{id}/rotate-key", json!({
        "post": with_id(op("Rotate the CDN's token key: the new key signs at once, older keys verify for grace_seconds more", "delivery", Some("RotateCdnKey"), ok("200", "The CDN with the new kid (and key, when generated)", "Cdn"), &[("404", "resource.not_found"), ("422", "cdn.invalid")], true)),
    }));
    let schemas = &mut doc["components"]["schemas"];
    schemas["CreateCdn"] = json!({"type": "object", "required": ["name", "base_url"], "additionalProperties": false, "properties": {
        "name": {"type": "string", "pattern": "^[a-z0-9][a-z0-9._-]{0,31}$", "description": "The pathway id (HLS PATHWAY-ID, DASH serviceLocation) and the `cdn` value in player beacons"},
        "base_url": {"type": "string", "format": "uri", "description": "The CDN's URL for the edge: `<base_url>/<playback id>/...` is fetched from the edge's `/<playback id>/...`; `<base_url>/_health` from its `/_health`"},
        "token_type": {"enum": ["cat", "hmac"], "default": "cat", "description": "cat: CTA-5007 Common Access Token (COSE_Mac0, HMAC 256/256) in the `cat` query parameter or CTA-Common-Access-Token header; hmac: `<exp>.<HMAC-SHA256>` in `ct` (deploy/cdn scheme). Either way scoped to `<base path>/<playback id>/`"},
        "priority": {"type": "integer", "minimum": 0, "maximum": 100, "default": 1, "description": "Lower is preferred"},
        "weight": {"type": "integer", "minimum": 0, "maximum": 1000, "default": 100, "description": "Share of sessions among CDNs of equal priority"},
        "enabled": {"type": "boolean", "default": true},
        "key": {"type": "string", "writeOnly": true, "description": "Your own key, base64url, 16-64 bytes. Default: 32 random bytes, returned once"}
    }});
    schemas["PatchCdn"] = json!({"type": "object", "additionalProperties": false, "properties": {
        "base_url": {"type": "string", "format": "uri"}, "priority": {"type": "integer", "minimum": 0, "maximum": 100},
        "weight": {"type": "integer", "minimum": 0, "maximum": 1000}, "enabled": {"type": "boolean"}
    }});
    schemas["RotateCdnKey"] = json!({"type": "object", "additionalProperties": false, "properties": {
        "key": {"type": "string", "writeOnly": true}, "grace_seconds": {"type": "integer", "minimum": 0, "maximum": 2592000, "default": 86400}
    }});
    schemas["Cdn"] = json!({"type": "object", "properties": {
        "id": {"type": "string", "format": "uuid"}, "name": {"type": "string"}, "base_url": {"type": "string"},
        "token_type": {"enum": ["cat", "hmac"]}, "token_parameter": {"enum": ["cat", "ct"]},
        "priority": {"type": "integer"}, "weight": {"type": "integer"}, "enabled": {"type": "boolean"},
        "keys": {"type": "array", "items": {"type": "object", "properties": {"kid": {"type": "string"}, "created_at": {"type": "string"}, "retire_at": {"type": ["string", "null"]}}}},
        "kid": {"type": "string", "description": "Create and rotate responses: the new key's id (the CAT `kid`)"},
        "key": {"type": "string", "description": "Create and rotate responses, when Tessera generated the key: base64url, shown once"},
        "health": {"type": "object", "properties": {
            "state": {"enum": ["healthy", "unhealthy", "disabled", "unknown"]},
            "probe_ok": {"type": ["boolean", "null"]}, "checked_at": {"type": ["string", "null"]}, "latency_ms": {"type": ["integer", "null"]},
            "consecutive_failures": {"type": "integer"}, "error": {"type": ["string", "null"]},
            "beacons": {"type": ["integer", "null"], "description": "Player beacons naming this CDN in the last two minutes (ClickHouse)"},
            "beacon_errors": {"type": ["integer", "null"]},
            "throughput_kbps": {"type": ["number", "null"], "description": "Last throughput a steering client reported on this pathway"}
        }},
        "created_at": {"type": "string"}, "updated_at": {"type": "string"}
    }});
}

/// Phase 3 week 33: webhook secret rotation, data-key rotation, deletion on request.
fn security_paths(doc: &mut Value, with_id: &dyn Fn(Value) -> Value) {
    let mut add = |path: &str, ops: Value| doc["paths"][path] = ops;
    add("/v1/webhook-endpoints/{id}/rotate-secret", json!({
        "post": with_id(op("Rotate the endpoint's signing secret (returned once). Until overlap_s ends, deliveries carry two signatures (`v1,<new> v1,<old>`), so receivers switch with no failed delivery", "webhooks", Some("RotateWebhookSecret"), ok("200", "The endpoint with the new secret", "WebhookEndpoint"), &[("404", "resource.not_found"), ("422", "webhook_endpoint.invalid")], true)),
    }));
    add("/v1/account/rotate-data-key", json!({
        "post": op("Give the account a new data key and re-seal every stored credential and secret with it", "account", None, json!({"200": {"description": "Rotated", "content": {"application/json": {"schema": {"type": "object", "properties": {"rotated": {"type": "boolean"}, "resealed": {"type": "object"}}}}}}}), &[], true),
    }));
    add("/v1/account/delete", json!({
        "post": op("Step 1 of deleting the account (dashboard session only): a confirmation code valid 15 minutes. Nothing is deleted yet", "account", None, json!({"202": {"description": "Confirmation code", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/DeletionRequest"}}}}}), &[("403", "account.session_required")], true),
    }));
    add("/v1/account/delete/confirm", json!({
        "post": op("Step 2: confirm with the code and your password. Deletes D0 (keys, sessions, connections, assets, webhooks...), QoE data and shield caches, and with delete_storage_folders the folders Tessera created in your storage; your source media stays. Answers with a receipt token: GET /deletion-receipts/{id} with it", "account", Some("ConfirmDeletion"), json!({"202": {"description": "Deletion started", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/DeletionStarted"}}}}}), &[("403", "account.confirmation_invalid / account.session_required")], true),
    }));
    let viewer = json!([{"name": "viewer_id", "in": "path", "required": true, "schema": {"type": "string", "maxLength": 128}, "description": "The viewer id your player sent; Tessera stores only its pseudonym"}]);
    let mut del = op("Delete one viewer's QoE data (beacons, sessions and their CMCD request logs)", "analytics", None, json!({"200": {"description": "Deleted", "content": {"application/json": {"schema": {"type": "object", "properties": {"viewer_id": {"type": "string", "description": "The pseudonym"}, "sessions_deleted": {"type": "integer"}, "deleted": {"type": "boolean"}}}}}}}), &[("422", "viewer.invalid"), ("503", "analytics.unavailable")], true);
    if let Some(Value::Array(p)) = del.get("parameters").cloned() {
        let mut v = viewer.as_array().unwrap().clone();
        v.extend(p);
        del["parameters"] = v.into();
    } else {
        del["parameters"] = viewer;
    }
    add("/v1/analytics/viewers/{viewer_id}", json!({"delete": del}));
    let schemas = &mut doc["components"]["schemas"];
    schemas["RotateWebhookSecret"] = json!({"type": "object", "additionalProperties": false, "properties": {
        "overlap_s": {"type": "integer", "minimum": 0, "maximum": 604800, "default": 86400, "description": "How long the old secret keeps signing"}
    }});
    schemas["DeletionRequest"] = json!({"type": "object", "properties": {
        "deletion_id": {"type": "string", "format": "uuid"}, "confirmation": {"type": "string"}, "expires_at": {"type": "string"}, "confirm": {"type": "string"}
    }});
    schemas["ConfirmDeletion"] = json!({"type": "object", "required": ["deletion_id", "confirmation", "password"], "additionalProperties": false, "properties": {
        "deletion_id": {"type": "string", "format": "uuid"}, "confirmation": {"type": "string"}, "password": {"type": "string", "writeOnly": true},
        "delete_storage_folders": {"type": "boolean", "default": false, "description": "Also delete the folders Tessera created in your buckets and streaming buckets (renditions, commit records). Source media is never deleted"}
    }});
    schemas["DeletionStarted"] = json!({"type": "object", "properties": {
        "receipt_id": {"type": "string", "format": "uuid"}, "receipt_token": {"type": "string", "description": "Shown once; the receipt outlives the account"},
        "receipt_url": {"type": "string"}, "state": {"enum": ["running"]}
    }});
}

/// Phase 4: the AI index (behind the `ai_index` feature).
fn ai_paths(doc: &mut Value, with_id: &dyn Fn(Value) -> Value) {
    let off = ("403", "feature.not_enabled");
    let mut add = |path: &str, ops: Value| doc["paths"][path] = ops;
    add("/v1/assets/search", json!({
        "post": op("Search your indexed videos: hybrid scores (transcript vectors, BM25 over transcripts, frame vectors) per 4 s segment, with timestamps usable as clip ranges. Indexes are read from your storage", "assets", Some("SearchRequest"), ok("200", "Ranked segments", "SearchResults"), &[off, ("422", "search.invalid")], false),
    }));
    add("/v1/assets/{id}/transcript", json!({
        "get": with_id(op("The asset's indexed transcript (timed cues), read from your storage", "assets", None, ok("200", "Transcript", "Transcript"), &[off, ("404", "index.not_found")], false)),
    }));
    let mut lib = list("The AI index library: each asset's title, duration, indexed revision, index version, models and state", "assets", "LibraryEntry");
    lib["responses"]["403"] = json!({"description": "feature.not_enabled", "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}}});
    add("/v1/index", json!({"get": lib}));
    add("/v1/index/backfill", json!({
        "post": op("Queue committed assets without an index for their current revision (all, or asset_ids); force re-indexes ready ones, e.g. after a model change", "assets", Some("BackfillRequest"), json!({"202": {"description": "Queued: `{queued, asset_ids, force}`"}}), &[off, ("422", "backfill.invalid")], true),
    }));
    let schemas = &mut doc["components"]["schemas"];
    schemas["SearchRequest"] = json!({"type": "object", "required": ["query"], "additionalProperties": false, "properties": {
        "query": {"type": "string", "minLength": 1, "maxLength": 500},
        "asset_ids": {"type": "array", "items": {"type": "string", "format": "uuid"}, "maxItems": 100},
        "created_after": {"type": "string", "format": "date-time"}, "created_before": {"type": "string", "format": "date-time"},
        "min_score": {"type": "number", "minimum": 0, "maximum": 1, "default": 0.05},
        "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 10},
        "mode": {"enum": ["hybrid", "semantic", "keyword"], "default": "hybrid"},
        "weights": {"type": "object", "properties": {"semantic": {"type": "number"}, "keyword": {"type": "number"}, "visual": {"type": "number"}}, "description": "Default 0.5 / 0.35 / 0.15, renormalized over the signals an index has"},
        "expand": {"type": "boolean", "description": "Add keywords from your local LLM (llama.cpp) first; off by default"}
    }});
    schemas["SearchResults"] = json!({"type": "object", "properties": {
        "query": {"type": "string"}, "expanded_query": {"type": ["string", "null"]}, "mode": {"type": "string"},
        "data": {"type": "array", "items": {"type": "object", "properties": {
            "asset_id": {"type": "string"}, "revision_id": {"type": "string"}, "title": {"type": "string"}, "segment": {"type": "integer", "description": "The media segment number (1-based, the packager's)"},
            "start_s": {"type": "number"}, "end_s": {"type": "number"}, "score": {"type": "number"},
            "scores": {"type": "object", "properties": {"semantic": {"type": ["number", "null"]}, "keyword": {"type": "number"}, "visual": {"type": ["number", "null"]}}},
            "snippet": {"type": "string"}, "matched_terms": {"type": "array", "items": {"type": "string"}}, "thumbnail": {"type": ["string", "null"]},
            "clip": {"type": "object", "description": "The segment as a clip range: asset, revision, start and end on segment boundaries"}
        }}},
        "assets_searched": {"type": "integer"}, "segments_searched": {"type": "integer"}, "truncated": {"type": "boolean"},
        "warnings": {"type": "array", "items": {"type": "string"}}, "took_ms": {"type": "integer"}
    }});
    schemas["Transcript"] = json!({"type": "object", "properties": {
        "asset_id": {"type": "string"}, "revision_id": {"type": "string"}, "index_version": {"type": "integer"},
        "source": {"enum": ["sidecar", "captions", "asr", "none"]}, "models": {"type": "object"},
        "cues": {"type": "array", "items": {"type": "object", "properties": {"start_s": {"type": "number"}, "end_s": {"type": "number"}, "text": {"type": "string"}}}}
    }});
    schemas["LibraryEntry"] = json!({"type": "object", "properties": {
        "asset_id": {"type": "string"}, "title": {"type": "string"}, "duration_s": {"type": "number"},
        "state": {"enum": ["pending", "running", "ready", "failed"]}, "revision_id": {"type": ["string", "null"]}, "wanted_revision_id": {"type": "string"},
        "stale": {"type": "boolean", "description": "The index describes an older revision (a new one is being indexed)"},
        "index_version": {"type": "integer"}, "segments": {"type": "integer"}, "models": {"type": "object"}, "transcript_source": {"type": ["string", "null"]},
        "index_bytes": {"type": "integer"}, "indexed_minutes": {"type": "number"}, "indexed_at": {"type": ["string", "null"]},
        "error": {"type": ["object", "null"]}, "warnings": {"type": "array"}, "updated_at": {"type": "string"}
    }});
    schemas["BackfillRequest"] = json!({"type": "object", "additionalProperties": false, "properties": {
        "asset_ids": {"type": "array", "items": {"type": "string", "format": "uuid"}, "maxItems": 1000}, "force": {"type": "boolean", "default": false}
    }});
}

/// Phase 4: semantic clips (behind the `semantic_clips` feature).
fn clip_paths(doc: &mut Value, with_id: &dyn Fn(Value) -> Value) {
    let off = ("403", "feature.not_enabled");
    let mut add = |path: &str, ops: Value| doc["paths"][path] = ops;
    add("/v1/assets/{id}/clips", json!({
        "post": with_id(op("Cut a clip: a time range (or the best search hit for `query`) snapped to segment boundaries, with its own playback ID. Plays the revision's existing segments through virtual manifests; no media is written", "assets", Some("CreateClip"), ok("201", "Created", "Clip"), &[off, ("404", "clip.no_match"), ("409", "clip.revision_not_playable"), ("422", "clip.invalid")], true)),
    }));
    let mut l = list("Saved clips, oldest first; `asset_id` filters to one asset", "assets", "Clip");
    l["parameters"].as_array_mut().unwrap().push(json!({"name": "asset_id", "in": "query", "schema": {"type": "string", "format": "uuid"}}));
    l["responses"]["403"] = json!({"description": "feature.not_enabled", "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}}});
    add("/v1/clips", json!({"get": l}));
    add("/v1/clips/{id}", json!({
        "get": with_id(op("Get a clip", "assets", None, ok("200", "The clip", "Clip"), &[off, ("404", "resource.not_found")], false)),
        "delete": with_id(op("Delete a clip and its playback IDs (the parent asset is untouched)", "assets", None, json!({"200": {"description": "Deleted: `{id, asset_id, deleted}`"}}), &[off, ("404", "resource.not_found")], true)),
    }));
    let schemas = &mut doc["components"]["schemas"];
    schemas["CreateClip"] = json!({"type": "object", "additionalProperties": false, "description": "Either start_s and end_s, or query", "properties": {
        "start_s": {"type": "number", "description": "Snapped down to the start of its segment"},
        "end_s": {"type": "number", "description": "Snapped up to the end of its segment"},
        "revision_id": {"type": "string", "format": "uuid", "description": "Pin this revision (a search hit's); default the current one"},
        "asset_id": {"type": "string", "format": "uuid", "description": "Optional; a search hit's `clip` object can be posted as is"},
        "query": {"type": "string", "minLength": 1, "maxLength": 500, "description": "Clip the best search hit in this asset (needs ai_index)"},
        "mode": {"enum": ["hybrid", "semantic", "keyword"]},
        "padding_s": {"type": "number", "minimum": 0, "maximum": 60, "default": 0, "description": "Widen the range on both sides before snapping"},
        "title": {"type": "string", "maxLength": 200},
        "policy": {"enum": ["public", "signed"], "default": "public"},
        "allowed_origins": {"type": "array", "items": {"type": "string"}, "maxItems": 50}
    }});
    schemas["Clip"] = json!({"type": "object", "properties": {
        "id": {"type": "string", "format": "uuid"}, "asset_id": {"type": "string"}, "revision_id": {"type": "string", "description": "Pinned: new revisions of the parent do not change the clip"},
        "title": {"type": ["string", "null"]}, "start_s": {"type": "number"}, "end_s": {"type": "number"}, "duration_s": {"type": "number"}, "segments": {"type": "integer"},
        "requested": {"type": "object", "properties": {"start_s": {"type": "number"}, "end_s": {"type": "number"}}},
        "timeline": {"type": "object", "description": "Players start the clip at 0; parent time = clip time + parent_offset_s"},
        "source": {"type": "object", "description": "`{kind: range}`, `{kind: search, query, segment, score, snippet}`, `{kind: highlight, …}` or `{kind: live, live_stream_id, session_id, wallclock, waited_ms}`"},
        "live_stream_id": {"type": ["string", "null"], "description": "Phase 5: the live stream a live clip was cut from"},
        "state": {"enum": ["ready", "revision_purged"]},
        "playback_id": {"type": "string"}, "hls_url": {"type": "string"}, "dash_url": {"type": "string"},
        "playback_ids": {"type": "array", "items": {"$ref": "#/components/schemas/PlaybackId"}},
        "created_by": {"type": "string"}, "created_at": {"type": "string", "format": "date-time"}
    }});
}

/// Phase 5: playback URLs with an embedded device token, for TVs and casting receivers.
fn device_paths(doc: &mut Value, with_id: &dyn Fn(Value) -> Value) {
    let mut get = with_id(op("Playback URLs with an embedded, short-lived device token scoped to this playback ID, for TVs and casting receivers that cannot send headers or cookies (Chromecast, AirPlay, Roku, Tizen, webOS)", "playback", None, ok("200", "Device URLs", "DeviceUrl"), &[("404", "resource.not_found"), ("409", "playback_id.disabled"), ("422", "device_url.invalid")], false));
    get["parameters"].as_array_mut().unwrap().extend([
        json!({"name": "ttl", "in": "query", "schema": {"type": "integer", "minimum": crate::tv::MIN_TTL_S, "maximum": crate::tv::MAX_TTL_S, "default": crate::tv::DEFAULT_TTL_S}, "description": "Token lifetime in seconds; segments stay playable for the video's duration after it"}),
        json!({"name": "device", "in": "query", "schema": {"enum": tessera_tokens::device::DEVICES, "default": "other"}}),
    ]);
    doc["paths"]["/v1/playback-ids/{id}/device-url"] = json!({"get": get});
    doc["components"]["schemas"]["DeviceUrl"] = json!({"type": "object", "properties": {
        "playback_id": {"type": "string"}, "policy": {"enum": ["public", "signed"]}, "device": {"type": "string"},
        "token": {"type": "string", "description": "`dv1.…`; the edge takes it as `?token=` like a viewer token. Public IDs ignore it"},
        "expires_at": {"type": "string", "format": "date-time"},
        "hls_url": {"type": "string"}, "dash_url": {"type": "string"}, "thumbnail_url": {"type": "string"},
        "beacon_url": {"type": "string", "description": "QoE beacons: POST text/plain JSON, no token needed"}
    }});
}

/// Phase 5: live clipping (live DVR clips behind `live` and `semantic_clips`; highlights behind `ai_index` and `semantic_clips`).
fn live_clip_paths(doc: &mut Value, with_id: &dyn Fn(Value) -> Value) {
    let off = ("403", "feature.not_enabled");
    let mut add = |path: &str, ops: Value| doc["paths"][path] = ops;
    let mut l = with_id(list("Clips cut from the live stream, oldest first", "live", "Clip"));
    l["responses"]["403"] = json!({"description": "feature.not_enabled", "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}}});
    l["responses"]["404"] = json!({"description": "resource.not_found", "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}}});
    add("/v1/live-streams/{id}/clips", json!({
        "post": with_id(op("Clip the stream's newest session: a wall-clock range or offsets from the live edge inside the DVR window (or of its recording once recorded), snapped to segment boundaries, with its own playback ID. An end up to 30 s past the live edge waits for its segment. Plays the existing segments; no media is written", "live", Some("CreateLiveClip"), ok("201", "Created", "Clip"),
            &[off, ("404", "resource.not_found"), ("409", "live_clip.not_live"), ("422", "live_clip.outside_dvr_window"), ("503", "live_clip.stalled")], true)),
        "get": l,
    }));
    add("/v1/assets/{id}/highlights", json!({
        "post": with_id(op("Highlights of an indexed asset (such as a live recording): the best search hits for each query, one per segment, the top `limit` saved as clips", "assets", Some("HighlightsRequest"), ok("200", "Highlights", "Highlights"),
            &[off, ("404", "resource.not_found"), ("409", "highlights.not_indexed"), ("422", "highlights.invalid")], true)),
    }));
    let schemas = &mut doc["components"]["schemas"];
    schemas["CreateLiveClip"] = json!({"type": "object", "additionalProperties": false, "description": "A start (start, start_offset_s or last_s) and optionally an end (end or end_offset_s; default the live edge)", "properties": {
        "start": {"type": "string", "format": "date-time", "description": "Wall clock (the playlists' EXT-X-PROGRAM-DATE-TIME)"},
        "end": {"type": "string", "format": "date-time", "description": "Wall clock, at most 30 s in the future"},
        "start_offset_s": {"type": "number", "maximum": 0, "description": "Seconds from the live edge, e.g. -30"},
        "end_offset_s": {"type": "number", "maximum": 0},
        "last_s": {"type": "number", "exclusiveMinimum": 0, "maximum": crate::live::clips::MAX_CLIP_S, "description": "The last N seconds up to the live edge"},
        "title": {"type": "string", "maxLength": 200},
        "policy": {"enum": ["public", "signed"], "default": "public"},
        "allowed_origins": {"type": "array", "items": {"type": "string"}, "maxItems": 50}
    }});
    schemas["HighlightsRequest"] = json!({"type": "object", "required": ["queries"], "additionalProperties": false, "properties": {
        "queries": {"type": "array", "items": {"type": "string", "minLength": 1, "maxLength": 500}, "minItems": 1, "maxItems": 10},
        "limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5},
        "min_score": {"type": "number", "minimum": 0, "maximum": 1},
        "mode": {"enum": ["hybrid", "semantic", "keyword"]},
        "padding_s": {"type": "number", "minimum": 0, "maximum": 60, "default": 0},
        "create": {"type": "boolean", "default": true, "description": "Save each highlight as a clip"},
        "policy": {"enum": ["public", "signed"], "default": "public"},
        "allowed_origins": {"type": "array", "items": {"type": "string"}, "maxItems": 50}
    }});
    schemas["Highlights"] = json!({"type": "object", "properties": {
        "asset_id": {"type": "string"}, "queries": {"type": "array", "items": {"type": "string"}},
        "data": {"type": "array", "items": {"type": "object", "properties": {
            "query": {"type": "string"}, "revision_id": {"type": "string"}, "segment": {"type": "integer"}, "start_s": {"type": "number"}, "end_s": {"type": "number"},
            "score": {"type": "number"}, "snippet": {"type": ["string", "null"]}, "clip": {"oneOf": [{"$ref": "#/components/schemas/Clip"}, {"type": "null"}]}
        }}},
        "created": {"type": "integer"}, "warnings": {"type": "array"}
    }});
}

/// Phase 5: live streaming (behind the `live` feature).
fn live_paths(doc: &mut Value, with_id: &dyn Fn(Value) -> Value) {
    let off = ("403", "feature.not_enabled");
    let mut add = |path: &str, ops: Value| doc["paths"][path] = ops;
    let mut l = list("Live streams, oldest first", "live", "LiveStream");
    l["responses"]["403"] = json!({"description": "feature.not_enabled", "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}}});
    add("/v1/live-streams", json!({
        "post": op("Create a live stream: its stream key (shown once), SRT, RTMP and WHIP ingest URLs and a playback ID. Segments and the recording are written to your connection's bucket", "live", Some("CreateLiveStream"), ok("201", "Created", "LiveStream"), &[off, ("422", "live_stream.invalid")], true),
        "get": l,
    }));
    add("/v1/live-streams/{id}", json!({
        "get": with_id(op("Get a live stream: state, playback IDs and its last ten sessions with their recordings", "live", None, ok("200", "The stream", "LiveStream"), &[off, ("404", "resource.not_found")], false)),
        "delete": with_id(op("Delete a live stream and its playback IDs; a connected encoder is cut off. Recordings stay as assets", "live", None, json!({"200": {"description": "Deleted: `{id, deleted}`"}}), &[off, ("404", "resource.not_found")], true)),
    }));
    add("/v1/live-streams/{id}/rotate-key", json!({
        "post": with_id(op("Replace the stream key (returned once); the old key stops authenticating new connections at once", "live", None, ok("200", "The stream with its new key", "LiveStream"), &[off, ("404", "resource.not_found")], true)),
    }));
    add("/v1/live-streams/{id}/playback-ids", json!({
        "post": with_id(op("Add a playback ID (public or signed, with viewer tokens as for assets) to the stream", "live", Some("CreateLivePlaybackId"), ok("201", "Created", "LivePlaybackId"), &[off, ("404", "resource.not_found"), ("422", "playback_id.invalid")], true)),
    }));
    let schemas = &mut doc["components"]["schemas"];
    schemas["CreateLiveStream"] = json!({"type": "object", "required": ["name", "connection_id"], "additionalProperties": false, "properties": {
        "name": {"type": "string", "minLength": 1, "maxLength": 200},
        "connection_id": {"type": "string", "format": "uuid", "description": "An active object-storage (Tier A) connection: segments and recordings go to its bucket"},
        "ladder": {"type": "array", "items": {"enum": ["1080p", "720p", "480p", "360p", "240p"]}, "minItems": 1, "maxItems": 5, "default": ["1080p", "720p", "480p"], "description": "H.264 rungs; none taller than the source is encoded"},
        "latency_mode": {"enum": ["low", "standard"], "default": "low", "description": "low: LL-HLS (0.5 s parts, 2 s segments) and LL-DASH; standard: 4 s segments"},
        "dvr_window_s": {"type": "integer", "minimum": 30, "maximum": 21600, "default": 1800, "description": "How far back viewers can seek"},
        "record": {"type": "boolean", "default": true, "description": "Each session becomes an asset with a committed revision when it ends"},
        "policy": {"enum": ["public", "signed"], "default": "public"},
        "allowed_origins": {"type": "array", "items": {"type": "string"}, "maxItems": 50}
    }});
    schemas["CreateLivePlaybackId"] = json!({"type": "object", "required": ["policy"], "additionalProperties": false, "properties": {
        "policy": {"enum": ["public", "signed"]}, "allowed_origins": {"type": "array", "items": {"type": "string"}, "maxItems": 50}
    }});
    schemas["LivePlaybackId"] = json!({"type": "object", "properties": {
        "id": {"type": "string"}, "policy": {"type": "string"}, "allowed_origins": {"type": "array"}, "hls_url": {"type": "string"}, "dash_url": {"type": "string"}, "created_at": {"type": "string"}
    }});
    schemas["LiveStream"] = json!({"type": "object", "properties": {
        "id": {"type": "string", "format": "uuid"}, "name": {"type": "string"}, "connection_id": {"type": "string"},
        "ladder": {"type": "array", "items": {"type": "string"}}, "latency_mode": {"type": "string"}, "dvr_window_s": {"type": "integer"}, "record": {"type": "boolean"},
        "state": {"enum": ["idle", "connected", "live", "ended"]},
        "stream_key": {"type": "string", "description": "Create and rotate-key answers only: shown once, stored hashed"},
        "stream_key_hint": {"type": "string"}, "key_rotated_at": {"type": "string"},
        "ingest": {"type": "object", "description": "`srt` {url, stream_id}, `rtmp` {url, server, stream_key}, `whip` {url, bearer_token, media}; the key is filled in only when it is shown"},
        "playback_id": {"type": ["string", "null"]}, "hls_url": {"type": ["string", "null"]}, "dash_url": {"type": ["string", "null"]},
        "playback_ids": {"type": "array", "items": {"$ref": "#/components/schemas/LivePlaybackId"}},
        "current_session": {"type": ["object", "null"]},
        "sessions": {"type": "array", "items": {"type": "object", "description": "{id, state (connected, live, ended, recorded, failed), protocol, started_at, live_at, ended_at, duration_s, recording: {asset_id, revision_id, state, recorded_at}, stats, error}"}},
        "created_at": {"type": "string"}, "updated_at": {"type": "string"}
    }});
}

/// Put every example ([`crate::examples`]) on its operation: request body, response
/// for its status, and a curl sample.
fn attach_examples(doc: &mut Value) {
    for e in crate::examples::examples() {
        let m = e.method.to_ascii_lowercase();
        let Some(op) = doc["paths"].get_mut(e.path).and_then(|p| p.get_mut(&m)) else { continue };
        if let Some(b) = &e.body {
            op["requestBody"]["content"]["application/json"]["example"] = b.clone();
        }
        let status = e.status.to_string();
        if e.status != 204 {
            op["responses"][&status]["content"]["application/json"]["example"] = e.response.clone();
        }
        if op["responses"][&status]["description"].is_null() {
            op["responses"][&status]["description"] = json!("Example");
        }
        let auth = if e.auth == Some("") { String::new() } else { " \\\n  -H \"Authorization: Bearer $TESSERA_API_KEY\"".to_string() };
        let body = e.body.as_ref().map(|b| format!(" \\\n  -H \"Content-Type: application/json\" \\\n  -d '{b}'")).unwrap_or_default();
        op["x-codeSamples"] = json!([{"lang": "curl", "source": format!("curl -X {} \"https://api.tessera.example{}\"{auth}{body}", e.method, e.path)}]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every `/v1` route the router registers is described, with each method.
    #[test]
    fn every_route_is_documented() {
        let doc = document();
        let src = include_str!("lib.rs");
        let v1 = &src[src.find("let v1 = Router::new()").unwrap()..src.find(".nest(\"/v1\", v1)").unwrap()];
        let mut routes = 0;
        let mut rest = v1;
        while let Some(i) = rest.find(".route(") {
            rest = &rest[i + 7..];
            let path_start = rest.find('"').unwrap() + 1;
            let path_end = path_start + rest[path_start..].find('"').unwrap();
            let path = format!("/v1{}", &rest[path_start..path_end]);
            let close = rest.find(".route(").unwrap_or(rest.len());
            let handlers = &rest[path_end..close];
            for m in ["get", "post", "patch", "delete"] {
                if handlers.contains(&format!("{m}(")) {
                    assert!(doc["paths"][&path][m].is_object(), "{m} {path} is not in the OpenAPI document");
                    routes += 1;
                }
            }
        }
        assert!(routes >= 20, "found only {routes} routes");
    }
}
