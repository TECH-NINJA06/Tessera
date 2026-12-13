//! Watch folders (Phase 2 week 21; spec: "POST /v1/watch-folders: watch a path; new
//! files become assets"; done when "a file dropped in a watched folder becomes a
//! playable asset without an API call").
//!
//! Change feeds, normalized into one stream of `(source key, version, size)`
//! observations:
//! - **Drive** (`drive_changes`): Drive's own change feed (`changes.list` from a page
//!   token), filtered to the folder. It is polled; `changes.watch` push needs a public
//!   HTTPS endpoint and only shortens the delay. Needs a connection that can see the
//!   folder: `drive.readonly` or `drive` scope (a customer-owned OAuth client).
//! - **Object stores and fs** (`listing`): a listing diff under the prefix. S3 event
//!   notifications and GCS Pub/Sub can feed the same observations later; they need
//!   queue permissions this deployment does not have yet.
//!
//! A file becomes an asset once its version and size have not changed for the
//! folder's `settle_seconds` (an upload in progress is not ingested); a registered
//! file that changes gets a new revision. Tessera's own folder is never watched, and
//! only video files are. Files already there when the folder is created are a
//! baseline, ingested only with `include_existing`.

use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tessera_core::{ConnectionState, Provider, StoragePolicy, ids};
use tessera_db::connections::{self, ConnectionRow};
use tessera_db::watch::{self, NewWatchFolder, WatchFolderRow};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, ApiQuery, PageParams, path_id};
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

const VIDEO_EXTENSIONS: &[&str] = &[
    "mp4", "m4v", "mov", "mkv", "webm", "avi", "mxf", "ts", "mts", "m2ts", "mpg", "mpeg", "wmv", "flv", "3gp",
];

fn is_video_name(name: &str) -> bool {
    name.rsplit_once('.')
        .is_some_and(|(_, ext)| VIDEO_EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str()))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateWatchFolder {
    pub connection_id: Uuid,
    /// Object stores and fs: the prefix to watch ("" for everything).
    #[serde(default)]
    pub path: Option<String>,
    /// Drive: the folder's id.
    #[serde(default)]
    pub drive_folder_id: Option<String>,
    #[serde(default = "yes")]
    pub recursive: bool,
    #[serde(default)]
    pub storage_policy: Option<StoragePolicy>,
    #[serde(default)]
    pub rungs: Option<Vec<String>>,
    /// Seconds a file must stay unchanged before it is ingested. Default 10.
    #[serde(default)]
    pub settle_seconds: Option<i32>,
    /// Also ingest the files already there. Default: only new files.
    #[serde(default)]
    pub include_existing: bool,
}

fn yes() -> bool {
    true
}

pub fn view(w: &WatchFolderRow) -> Value {
    json!({
        "id": w.id,
        "connection_id": w.connection_id,
        "path": (w.feed == "listing").then_some(&w.path),
        "drive_folder_id": (w.feed == "drive_changes").then_some(&w.path),
        "feed": w.feed,
        "recursive": w.recursive,
        "storage_policy": w.storage_policy,
        "rungs": w.ladder.as_ref().map(|l| &l.0["rungs"]),
        "settle_seconds": w.settle_seconds,
        "state": w.state,
        "last_polled_at": w.last_polled_at.map(ts),
        "last_error": w.last_error.as_ref().map(|e| &e.0),
        "created_at": ts(w.created_at),
    })
}

async fn open(state: &AppState, tenant: Uuid, row: &ConnectionRow) -> Result<tessera_connector::Connection, Problem> {
    let mut tx = state.db.tenant_tx(tenant).await?;
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    tx.commit().await?;
    let (c, _) = crate::verify::open_row(row, &dek, false)?;
    Ok(c)
}

pub async fn create(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(req): ApiJson<CreateWatchFolder>,
) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    crate::assets::engine(&state)?;
    let invalid = |f: &str, m: &str| Problem::invalid("watch_folder.invalid", vec![FieldError::new(f, m)]);
    let mut tx = state.db.tenant_tx(tenant).await?;
    let conn = connections::get(&mut tx, tenant, req.connection_id)
        .await?
        .ok_or_else(|| invalid("connection_id", "no such connection"))?;
    tx.commit().await?;
    if conn.state != ConnectionState::Active.as_str() {
        return Err(Problem::new(StatusCode::CONFLICT, "connection.not_active", "Connection not active"));
    }
    let drive = conn.provider == Provider::Gdrive.as_str();
    let (path, feed) = match (drive, &req.path, &req.drive_folder_id) {
        (true, None, Some(id)) if tessera_connector::drive::valid_file_id(id) => (id.clone(), "drive_changes"),
        (true, _, _) => return Err(invalid("drive_folder_id", "a Drive connection watches a folder: pass drive_folder_id")),
        (false, Some(p), None) => {
            let p = p.trim().trim_matches('/').to_string();
            if p.split('/').any(|s| s == "." || s == "..") || p.len() > 1024 {
                return Err(invalid("path", "not a valid prefix"));
            }
            (p, "listing")
        }
        (false, _, _) => return Err(invalid("path", "pass the prefix to watch (\"\" for the whole bucket)")),
    };
    if drive {
        let scope = conn.options.0.get("oauth_scope").and_then(|v| v.as_str());
        if scope.is_some_and(|s| !s.contains("auth/drive.readonly") && !s.ends_with("auth/drive") && !s.contains("auth/drive ")) {
            return Err(Problem::new(StatusCode::CONFLICT, "watch_folder.scope", "Connection cannot watch folders")
                .detail("this connection was granted drive.file, which sees only picked files; watch folders need drive.readonly (connect with your own OAuth client)"));
        }
    }
    let tier: tessera_core::Tier = conn.tier.parse().unwrap_or(tessera_core::Tier::A);
    if tier == tessera_core::Tier::B && req.storage_policy.is_some_and(|p| p != StoragePolicy::Eager) {
        return Err(invalid("storage_policy", "a Tier B (drive) source is read once: only eager"));
    }
    let settle = req.settle_seconds.unwrap_or(10);
    if !(0..=86_400).contains(&settle) {
        return Err(invalid("settle_seconds", "0-86400"));
    }
    let ladder = crate::assets::ladder_spec(req.rungs.as_deref()).map_err(|e| Problem::invalid("watch_folder.invalid", vec![e]))?;

    let id = ids::new_id();
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = watch::insert(
        &mut tx,
        &NewWatchFolder {
            id,
            tenant_id: tenant,
            connection_id: conn.id,
            path: &path,
            feed,
            recursive: req.recursive,
            storage_policy: req.storage_policy.map(|p| p.as_str()),
            ladder: &ladder,
            settle_seconds: settle,
        },
    )
    .await?;
    tx.commit().await?;
    // The starting point of the feed: what is there now is the baseline.
    let opened = open(&state, tenant, &conn).await?;
    let initial = scan(&opened, &conn, &row).await?;
    let mut cursor = None;
    let mut tx = state.db.tenant_tx(tenant).await?;
    for o in &initial.items {
        watch::observe(&mut tx, tenant, id, &o.key, o.version.as_deref(), o.size, !req.include_existing).await?;
    }
    if let Some(d) = opened.drive() {
        let token = d.start_page_token().await.map_err(|e| storage(e.to_string()))?;
        cursor = Some(json!({"page_token": token}));
    }
    watch::polled(&mut tx, tenant, id, cursor.as_ref(), None).await?;
    tx.commit().await?;
    let mut v = view(&row);
    v["baseline_files"] = json!(initial.items.len());
    Ok((StatusCode::CREATED, Json(v)))
}

fn storage(detail: String) -> Problem {
    Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "Storage error").detail(detail)
}

pub async fn list(State(state): State<AppState>, auth: AuthContext, ApiQuery(page): ApiQuery<PageParams>) -> Result<Json<Value>, Problem> {
    let limit = page.limit();
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let rows = watch::list(&mut tx, auth.tenant_id, page.uuid_cursor()?, limit).await?;
    tx.commit().await?;
    let next = (rows.len() as i64 == limit).then(|| rows.last().map(|r| r.id.to_string())).flatten();
    Ok(Json(json!({"data": rows.iter().map(view).collect::<Vec<_>>(), "next_cursor": next})))
}

pub async fn get(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "watch folder")?;
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let row = watch::get(&mut tx, auth.tenant_id, id).await?.ok_or_else(|| Problem::not_found("watch folder"))?;
    let items = watch::items(&mut tx, auth.tenant_id, id, 100).await?;
    tx.commit().await?;
    let mut v = view(&row);
    v["files"] = items
        .iter()
        .map(|i| {
            json!({
                "source": i.key, "size": i.size, "version": i.version, "baseline": i.baseline,
                "asset_id": i.asset_id, "first_seen_at": ts(i.first_seen_at), "registered_at": i.registered_at.map(ts),
            })
        })
        .collect::<Vec<_>>()
        .into();
    Ok(Json(v))
}

pub async fn delete(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "watch folder")?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = watch::delete(&mut tx, auth.tenant_id, id).await?.ok_or_else(|| Problem::not_found("watch folder"))?;
    tx.commit().await?;
    Ok(Json(view(&row)))
}

/// One observation from a change feed.
#[derive(Debug, Clone)]
struct Observed {
    key: String,
    version: Option<String>,
    size: Option<i64>,
}

#[derive(Default)]
struct Scan {
    items: Vec<Observed>,
    cursor: Option<Value>,
}

/// Read the folder's feed: everything there (listing, or the first Drive scan), or
/// the changes since the cursor (Drive).
async fn scan(conn: &tessera_connector::Connection, row: &ConnectionRow, w: &WatchFolderRow) -> Result<Scan, Problem> {
    let mut out = Scan::default();
    if w.feed == "drive_changes" {
        let d = conn.drive().ok_or_else(|| Problem::internal("Drive client missing"))?;
        let token = w.cursor.as_ref().and_then(|c| c.0["page_token"].as_str().map(str::to_string));
        let files = match token {
            None => d.list_folder(&w.path).await.map_err(|e| storage(e.to_string()))?,
            Some(t) => {
                let (changes, next) = d.changes(&t).await.map_err(|e| storage(e.to_string()))?;
                out.cursor = Some(json!({"page_token": next}));
                changes
                    .into_iter()
                    .filter(|c| !c.removed)
                    .filter_map(|c| c.file)
                    .filter(|f| !f.trashed && f.parents.iter().any(|p| *p == w.path))
                    .collect()
            }
        };
        for f in files {
            if f.mime_type.starts_with("video/") || is_video_name(&f.name) {
                out.items.push(Observed {
                    key: format!("{}{}", tessera_connector::drive::ID_PREFIX, f.id),
                    version: f.head_revision_id.clone().or(f.md5_checksum.clone()),
                    size: f.size.map(|s| s as i64),
                });
            }
        }
        return Ok(out);
    }
    let prefix = if w.path.is_empty() { String::new() } else { format!("{}/", w.path) };
    let own = format!("{}/", row.root);
    let mut lister = conn
        .operator()
        .lister_with(&prefix)
        .recursive(w.recursive)
        .await
        .map_err(|e| storage(e.to_string()))?;
    use futures::TryStreamExt;
    while let Some(entry) = lister.try_next().await.map_err(|e| storage(e.to_string()))? {
        let path = entry.path().trim_start_matches('/').to_string();
        let meta = entry.metadata();
        // Tessera's own folder is output, never input.
        if meta.is_dir() || path.starts_with(&own) || path.starts_with(".tessera-tmp/") || !is_video_name(&path) {
            continue;
        }
        let version = meta
            .etag()
            .map(str::to_string)
            .or_else(|| meta.last_modified().map(|t| t.to_string()));
        out.items.push(Observed { key: path, version, size: Some(meta.content_length() as i64) });
    }
    Ok(out)
}

#[derive(Debug, Default, Serialize)]
pub struct WatchReport {
    pub folders_polled: usize,
    pub files_seen: usize,
    pub assets_registered: usize,
    pub revisions_started: usize,
    pub errors: usize,
}

/// Poll every watch folder due (not polled for `every`).
pub async fn run_once(state: &AppState, every: Duration) -> Result<WatchReport, Problem> {
    let mut c = state.db.pool().acquire().await?;
    let due = watch::due(&mut c, every.as_secs() as i32).await?;
    drop(c);
    let mut report = WatchReport::default();
    for (tenant, id) in due {
        if let Err(p) = poll(state, tenant, id, &mut report).await {
            report.errors += 1;
            tracing::warn!(watch_folder = %id, error = %p.title, detail = ?p.detail, "watch folder poll failed");
            let err = json!({"code": p.code, "detail": p.detail});
            if let Ok(mut tx) = state.db.tenant_tx(tenant).await {
                let _ = watch::polled(&mut tx, tenant, id, None, Some(&err)).await;
                let _ = tx.commit().await;
            }
        }
    }
    Ok(report)
}

async fn poll(state: &AppState, tenant: Uuid, id: Uuid, report: &mut WatchReport) -> Result<(), Problem> {
    let mut tx = state.db.tenant_tx(tenant).await?;
    let Some(w) = watch::get(&mut tx, tenant, id).await? else { return Ok(()) };
    let conn_row = connections::get(&mut tx, tenant, w.connection_id)
        .await?
        .filter(|c| c.state == ConnectionState::Active.as_str())
        .ok_or_else(|| Problem::new(StatusCode::CONFLICT, "connection.not_active", "Connection not active"))?;
    tx.commit().await?;
    let conn = open(state, tenant, &conn_row).await?;
    let found = scan(&conn, &conn_row, &w).await?;
    report.folders_polled += 1;
    report.files_seen += found.items.len();
    let mut tx = state.db.tenant_tx(tenant).await?;
    for o in &found.items {
        watch::observe(&mut tx, tenant, id, &o.key, o.version.as_deref(), o.size, false).await?;
    }
    watch::polled(&mut tx, tenant, id, found.cursor.as_ref(), None).await?;
    tx.commit().await?;

    // Settled files: new ones become assets, changed ones get a new revision.
    let settle = time::Duration::seconds(w.settle_seconds as i64);
    let now = time::OffsetDateTime::now_utc();
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let items = watch::items(&mut tx, tenant, id, 10_000).await?;
    tx.commit().await?;
    for item in items {
        let changed = item.asset_id.is_some() && item.registered_version != item.version;
        let new = item.asset_id.is_none() && !item.baseline;
        if !(new || changed) || item.stable_since + settle > now {
            continue;
        }
        if new {
            let policy = w.storage_policy.as_deref().and_then(|p| p.parse().ok());
            let spec = w.ladder.as_ref().map(|l| l.0.clone()).unwrap_or_else(crate::assets::default_ladder_spec);
            let (asset, _) = crate::assets::register(state, tenant, w.connection_id, &item.key, policy, None, &spec).await?;
            let mut tx = state.db.tenant_tx(tenant).await?;
            watch::set_asset_watch_folder(&mut tx, tenant, asset.id, id).await?;
            watch::registered(&mut tx, tenant, id, &item.key, asset.id, item.version.as_deref()).await?;
            tx.commit().await?;
            report.assets_registered += 1;
            tracing::info!(watch_folder = %id, source = %item.key, asset = %asset.id, "watch folder: new file registered");
        } else if let Some(asset) = item.asset_id {
            let r = crate::assets::reprocess_if_changed(state, tenant, asset).await?;
            let mut tx = state.db.tenant_tx(tenant).await?;
            watch::registered(&mut tx, tenant, id, &item.key, asset, item.version.as_deref()).await?;
            tx.commit().await?;
            if r["changed"] == true {
                report.revisions_started += 1;
                tracing::info!(watch_folder = %id, source = %item.key, asset = %asset, "watch folder: changed file reprocessed");
            }
        }
    }
    Ok(())
}

/// Background loop: poll due watch folders every `every`.
pub async fn background(state: AppState, every: Duration) {
    loop {
        tokio::time::sleep(every.min(Duration::from_secs(5)).max(Duration::from_millis(200))).await;
        match run_once(&state, every).await {
            Ok(r) if r.assets_registered + r.revisions_started + r.errors > 0 => {
                tracing::info!(registered = r.assets_registered, revisions = r.revisions_started, errors = r.errors, "watch folders polled");
            }
            Ok(_) => {}
            Err(p) => tracing::warn!(error = %p.title, "watch folder pass failed"),
        }
    }
}
