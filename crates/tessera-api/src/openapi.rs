//! The OpenAPI 3.1 description of `/v1` (spec: "One REST API (OpenAPI 3.1, JSON)";
//! server SDKs are generated from it). Served at `GET /openapi.json`. A test checks
//! that every route the router registers is described here.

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
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Tessera API",
            "version": "1.0.0",
            "description": "Bring-your-own-storage video: connections to the customer's buckets, assets processed into HLS/DASH in place, signed playback. Errors are RFC 9457 problem documents with stable `code` values; every mutating call accepts `Idempotency-Key`; lists use cursor pagination."
        },
        "servers": [{"url": "/"}],
        "security": [{"bearer": []}, {"basic": []}],
        "tags": [
            {"name": "connections"}, {"name": "assets"}, {"name": "uploads"}, {"name": "playback"},
            {"name": "keys"}, {"name": "account"}
        ],
        "paths": {
            "/v1/connections": {
                "post": op("Add a storage connection; its conformance check runs in the background", "connections", Some("CreateConnection"), ok("201", "Created, state `verifying`", "Connection"), &[("409", "connection.name_taken"), ("422", "connection.invalid_options")], true),
                "get": list("List connections", "connections", "Connection"),
            },
            "/v1/connections/{id}": {
                "get": with_id(op("Get a connection (state, capabilities, conformance report)", "connections", None, ok("200", "The connection", "Connection"), &[("404", "resource.not_found")], false)),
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
            "/v1/connections/{id}/health": {
                "get": with_id(op("Credential validity, quota burn, I/O and last error", "connections", None, ok("200", "Health", "ConnectionHealth"), &[("404", "resource.not_found")], false)),
            },
            "/v1/assets": {
                "post": op("Register an existing file by path; its job graph starts", "assets", Some("CreateAsset"), ok("201", "Created, state `pending`", "Asset"), &[("409", "connection.not_active"), ("422", "asset.invalid"), ("503", "workflow.unavailable")], true),
                "get": list("List assets", "assets", "Asset"),
            },
            "/v1/assets/{id}": {
                "get": with_id(op("State, revisions, job timeline, metadata, playback IDs", "assets", None, ok("200", "The asset", "Asset"), &[("404", "resource.not_found")], false)),
                "delete": with_id(op("Delete Tessera-created folders and records (never the source)", "assets", None, json!({"202": {"description": "Deletion started"}}), &[("404", "resource.not_found")], true)),
            },
            "/v1/assets/{id}/rungs": {
                "post": with_id(op("Force materialization of named rungs on the committed revision (a new tessera.json generation; new sessions see them)", "assets", Some("AddRungs"), json!({"200": {"description": "Already materialized"}, "202": {"description": "Materialization queued: `{job_id, rungs}`"}}), &[("404", "resource.not_found"), ("409", "asset.not_ready"), ("409", "rungs.busy"), ("422", "rungs.invalid"), ("503", "workflow.unavailable")], true)),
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
            "/v1/settings": {
                "get": op("Tenant settings", "account", None, ok("200", "Settings", "Settings"), &[], false),
                "patch": op("Update tenant settings", "account", Some("Settings"), ok("200", "Settings", "Settings"), &[("422", "settings.invalid")], true),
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
                    "provider": {"enum": ["s3", "r2", "gcs", "b2", "s3_compatible", "fs", "gdrive"], "description": "gdrive is Tier B: sources are picked by file id and read once; usually created by the connect flow (/v1/connections/google/authorize)."},
                    "root": {"type": "string", "default": "tessera", "description": "Prefix Tessera writes under; credentials should be limited to it."},
                    "bucket": {"type": "string"}, "region": {"type": "string"}, "endpoint": {"type": "string", "format": "uri"},
                    "account_id": {"type": "string", "description": "R2"}, "path": {"type": "string", "description": "fs (development only)"},
                    "emulate_drive": {"type": "boolean", "description": "fs (development only): behave like a Tier B drive"},
                    "credentials": {"type": "object", "properties": {
                        "access_key_id": {"type": "string"}, "secret_access_key": {"type": "string", "writeOnly": true},
                        "service_account_json": {"description": "GCS key, object or string", "writeOnly": true},
                        "refresh_token": {"type": "string", "writeOnly": true, "description": "gdrive"},
                        "client_id": {"type": "string", "description": "gdrive: the customer's own OAuth client (default: Tessera's)"},
                        "client_secret": {"type": "string", "writeOnly": true}
                    }}
                }},
                "Connection": {"type": "object", "properties": {
                    "id": {"type": "string", "format": "uuid"}, "name": {"type": "string"}, "provider": {"type": "string"},
                    "tier": {"enum": ["A", "B", "C"]}, "root": {"type": "string"},
                    "state": {"enum": ["verifying", "active", "failed", "deleted"]},
                    "capabilities": {"type": ["object", "null"]}, "conformance": {"type": ["object", "null"]},
                    "last_error": {"type": ["object", "null"]}, "health": {"type": ["object", "null"], "description": "OAuth connections: last daily token check"},
                    "created_at": {"type": "string", "format": "date-time"}
                }},
                "GoogleAuthorize": {"type": "object", "required": ["name"], "additionalProperties": false, "properties": {
                    "name": {"type": "string"}, "root": {"type": "string", "default": "tessera", "description": "Drive folder for Tessera's archive copy of renditions"}
                }},
                "ConnectionHealth": {"type": "object", "properties": {
                    "state": {"type": "string"}, "credentials": {"type": "object"}, "quota": {"type": ["array", "null"]},
                    "io": {"type": ["object", "null"]}, "last_error": {"type": ["object", "null"]},
                    "token": {"type": ["object", "null"], "description": "OAuth: `{ok, code?}`; `oauth.invalid_grant` means reconnect"},
                    "token_checked_at": {"type": ["string", "null"]}
                }},
                "CreateAsset": {"type": "object", "required": ["connection_id"], "additionalProperties": false, "properties": {
                    "connection_id": {"type": "string", "format": "uuid"},
                    "path": {"type": "string", "description": "Source object path (object stores, fs)"},
                    "drive_file_id": {"type": "string", "description": "gdrive: the id of a file picked with the Google Picker. Exactly one of path and drive_file_id."},
                    "storage_policy": {"enum": ["eager", "lazy", "archive"], "description": "Default: lazy on object stores (Tier A), eager on Tiers B and C. Lazy writes the 360p and 720p anchors at ingest and builds the rest on demand; archive writes 360p and builds the rest on first play."},
                    "rungs": {"type": "array", "items": {"enum": ["240p", "360p", "480p", "720p", "1080p", "1440p", "2160p"]}},
                    "demote_after_days": {"type": "integer", "minimum": 1, "maximum": 3650, "description": "Lazy and archive: delete rungs built on demand after this many days without plays."}
                }},
                "AddRungs": {"type": "object", "required": ["rungs"], "additionalProperties": false, "properties": {
                    "rungs": {"type": "array", "minItems": 1, "maxItems": 7, "items": {"enum": ["240p", "360p", "480p", "720p", "1080p", "1440p", "2160p"]}}
                }},
                "Asset": {"type": "object", "properties": {
                    "id": {"type": "string", "format": "uuid"}, "connection_id": {"type": "string", "format": "uuid"},
                    "path": {"type": "string"}, "storage_policy": {"enum": ["eager", "lazy", "archive"]},
                    "demote_after_days": {"type": ["integer", "null"]},
                    "rungs_materialized": {"type": ["array", "null"], "items": {"type": "string"}},
                    "rungs_pending": {"type": "array", "items": {"type": "string"}, "description": "Rungs a lazy or archive asset will build on demand"},
                    "state": {"enum": ["pending", "probing", "fast_start_ready", "encoding", "committed", "failed", "superseded"]},
                    "current_revision_id": {"type": ["string", "null"]}, "duration_s": {"type": ["number", "null"]},
                    "metadata": {"type": ["object", "null"]}, "error": {"type": ["object", "null"]},
                    "revisions": {"type": "array", "items": {"type": "object"}},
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
                    "kind": {"type": "string"}, "quantity": {"type": "number"}, "events": {"type": "integer"}
                }}}}},
                "Settings": {"type": "object", "properties": {"superseded_grace_days": {"type": "integer", "minimum": 0, "maximum": 365}}}
            }
        }
    })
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
