//! `/v1/connections`: storage connections (spec: "Core endpoints").

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_conformance::KitProfile;
use tessera_core::{ConnectionState, Provider, ids, vault};
use tessera_db::connections::{self, ConnectionRow, NewConnection};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, ApiQuery, PageParams, path_id};
use crate::problem::{FieldError, Problem};
use tessera_connector::provider::{self as providers, ConnectionOptions, Credentials};
use crate::regions;
use crate::state::AppState;
use crate::{ts, verify};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateConnection {
    pub name: String,
    pub provider: Provider,
    /// Tessera root prefix inside the bucket. Default `tessera`.
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default)]
    pub bucket: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    /// Development only: an `fs` connection that behaves like a Tier B drive.
    #[serde(default)]
    pub emulate_drive: Option<bool>,
    /// Set by the connect flow (never by callers): the scopes Google granted.
    #[serde(skip)]
    pub oauth_scope: Option<String>,
    /// Tessera region to home the connection in when its bucket region does not
    /// say (drives, agents, fs); default: the region serving `region`.
    #[serde(default)]
    pub home_region: Option<String>,
    /// gdrive and agent: the connection of your own bucket their videos stream from.
    #[serde(default)]
    pub streaming_connection_id: Option<Uuid>,
    /// `customer` (customer-VPC mode): no credentials are sent; the workers of `vpc_pool_id` hold them.
    #[serde(default)]
    pub credentials_location: Option<String>,
    #[serde(default)]
    pub vpc_pool_id: Option<Uuid>,
    #[serde(default)]
    pub credentials: Credentials,
}

pub fn view(row: &ConnectionRow) -> Value {
    let mut v = json!({
        "id": row.id,
        "name": row.name,
        "provider": row.provider,
        "tier": row.tier,
        "root": row.root,
        "state": row.state,
        "capabilities": row.capabilities.as_ref().map(|c| &c.0),
        "conformance": row.conformance.as_ref().map(|c| &c.0),
        "last_error": row.last_error.as_ref().map(|c| &c.0),
        "health": row.health.as_ref().map(|h| &h.0),
        "created_at": ts(row.created_at),
        "updated_at": ts(row.updated_at),
        "verified_at": row.verified_at.map(ts),
        "home_region": row.region,
        "streaming_connection_id": row.streaming_connection_id,
        "credentials_location": if row.customer_held() { "customer" } else { "tessera" },
        "vpc_pool_id": row.vpc_pool_id,
    });
    if let Value::Object(opts) = &row.options.0 {
        for (k, val) in opts {
            v[k] = val.clone();
        }
    }
    v
}

fn location(id: Uuid) -> HeaderMap {
    let mut h = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(&format!("/v1/connections/{id}")) {
        h.insert(header::LOCATION, v);
    }
    h
}

pub async fn create(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(req): ApiJson<CreateConnection>,
) -> Result<impl IntoResponse, Problem> {
    let (row, token) = create_connection_full(&state, auth.tenant_id, req).await?;
    let mut v = with_agents(&state, auth.tenant_id, vec![view(&row)]).await?.remove(0);
    if let Some(t) = token {
        v["enrollment_token"] = json!(t.expose());
    }
    Ok((StatusCode::CREATED, location(row.id), Json(v)))
}

/// A Tier C connection is online when the relay saw its agent recently (a relay that
/// died cannot mark its agents offline; three missed heartbeats can).
const AGENT_STALE: time::Duration = time::Duration::seconds(90);

/// Add `agent` (presence) to the views of agent connections.
async fn with_agents(state: &AppState, tenant: Uuid, mut views: Vec<Value>) -> Result<Vec<Value>, Problem> {
    let ids: Vec<Uuid> = views
        .iter()
        .filter(|v| v["provider"] == Provider::Agent.as_str())
        .filter_map(|v| v["id"].as_str()?.parse().ok())
        .collect();
    if ids.is_empty() {
        return Ok(views);
    }
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let rows = tessera_db::agents::list(&mut tx, tenant, &ids).await?;
    let queued = tessera_db::writebacks::counts(&mut tx, tenant, &ids).await?;
    tx.commit().await?;
    let now = time::OffsetDateTime::now_utc();
    for v in &mut views {
        if let Some(a) = rows.iter().find(|a| v["id"] == a.connection_id.to_string()) {
            let online = a.online && a.last_seen.is_some_and(|t| now - t < AGENT_STALE);
            let mut writeback = json!({"pending": 0, "running": 0, "done": 0, "failed": 0});
            for (_, state, n) in queued.iter().filter(|(c, _, _)| *c == a.connection_id) {
                writeback[state.as_str()] = json!(n);
            }
            v["agent"] = json!({
                "online": online,
                // Offline (week 28): playback continues from the streaming bucket, ingests pause,
                // write-backs queue; `health` turns `agent.offline` after 15 minutes.
                "offline_for_s": (!online).then(|| a.last_seen.map(|t| (now - t).whole_seconds())).flatten(),
                "writeback": writeback,
                "last_seen": a.last_seen.map(ts),
                "connected_at": a.connected_at.map(ts),
                "agent_version": a.agent_version,
                "os": a.os,
                "relay": a.relay,
                "roots": a.roots.as_ref().map(|r| &r.0),
                "token_created_at": ts(a.token_created_at),
            });
        }
    }
    Ok(views)
}

/// `POST /v1/connections/{id}/agent-token`: a new enrollment token for an agent connection. The old one stops working
/// at once; a session using it ends at its next heartbeat.
pub async fn rotate_agent_token(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    let row = load(&state, tenant, &id).await?;
    if row.provider != Provider::Agent.as_str() {
        return Err(Problem::new(StatusCode::CONFLICT, "connection.not_agent", "Not an agent connection")
            .detail("only agent (Tier C) connections have enrollment tokens"));
    }
    let token = ids::new_agent_token();
    let mut tx = state.db.tenant_tx(tenant).await?;
    tessera_db::agents::set_token(&mut tx, tenant, row.id, &ids::agent_token_sha256(token.expose())).await?;
    tx.commit().await?;
    let mut v = with_agents(&state, tenant, vec![view(&row)]).await?.remove(0);
    v["enrollment_token"] = json!(token.expose());
    Ok(Json(v))
}

/// Validate, seal and store a connection, and start its conformance check.
pub async fn create_connection(state: &AppState, tenant: Uuid, req: CreateConnection) -> Result<ConnectionRow, Problem> {
    Ok(create_connection_full(state, tenant, req).await?.0)
}

/// [`create_connection`], plus the one-time enrollment token of an agent connection.
pub async fn create_connection_full(
    state: &AppState,
    tenant: Uuid,
    mut req: CreateConnection,
) -> Result<(ConnectionRow, Option<tessera_core::SecretString>), Problem> {
    let mut errs = vec![];
    // Drive without the customer's own OAuth client: Tessera's client (default mode).
    let tessera_client = state.config.google.as_ref().map(|g| g.client_id.clone());
    if req.provider == Provider::Gdrive && req.credentials.client_id.is_none() && req.credentials.client_secret.is_none() {
        match &state.config.google {
            Some(g) => {
                req.credentials.client_id = Some(tessera_core::SecretString::new(g.client_id.clone()));
                req.credentials.client_secret = Some(g.client_secret.clone());
            }
            None => errs.push(FieldError::new(
                "credentials.client_id",
                "this Tessera has no Google OAuth client configured: pass your own client_id and client_secret",
            )),
        }
    }
    let name = req.name.trim().to_string();
    if name.is_empty() || name.len() > 200 {
        errs.push(FieldError::new("name", "must be 1-200 characters"));
    }
    let root = match providers::normalize_root(req.root.as_deref().unwrap_or("tessera")) {
        Ok(r) => r,
        Err(m) => {
            errs.push(FieldError::new("root", m));
            String::new()
        }
    };
    let home_region = regions::home_region(state, req.home_region.as_deref(), req.region.as_deref()).unwrap_or_else(|e| {
        errs.push(e);
        None
    });
    let options = ConnectionOptions {
        bucket: req.bucket,
        region: req.region,
        endpoint: req.endpoint,
        account_id: req.account_id,
        path: req.path,
        emulate_drive: req.emulate_drive.filter(|e| *e),
        oauth_client: (req.provider == Provider::Gdrive).then(|| {
            let ours = req.credentials.client_id.as_ref().map(|c| c.expose().to_string()) == tessera_client;
            if ours { "tessera" } else { "customer" }.to_string()
        }),
        oauth_scope: req.oauth_scope.clone().filter(|_| req.provider == Provider::Gdrive),
    };
    let customer_held = match req.credentials_location.as_deref() {
        None | Some("tessera") => false,
        Some("customer") => true,
        Some(_) => {
            errs.push(FieldError::new("credentials_location", "tessera or customer"));
            false
        }
    };
    let invalid_for_vpc = customer_held
        && (matches!(req.provider, Provider::Gdrive | Provider::Agent) || options.emulate_drive.is_some() || req.streaming_connection_id.is_some());
    if invalid_for_vpc {
        errs.push(FieldError::new("credentials_location", "customer-held credentials are for object stores (s3, gcs, r2, b2, s3_compatible) only"));
    }
    if customer_held && req.credentials.kind() != "none" {
        errs.push(FieldError::new("credentials", "must be omitted: customer-held credentials stay with your VPC workers"));
    }
    if req.vpc_pool_id.is_some() && !customer_held {
        errs.push(FieldError::new("vpc_pool_id", "only with credentials_location: customer"));
    }
    // The workers check the credentials in the customer's account; here only the options are checked.
    errs.extend(
        providers::validate(req.provider, &options, &req.credentials, state.config.dev_mode)
            .into_iter()
            .filter(|e| !(customer_held && e.field.starts_with("credentials"))),
    );
    if !state.config.dev_mode
        && let Some(e) = &options.endpoint
        && let Err(m) = providers::check_endpoint_resolves(e).await
    {
        errs.push(FieldError::new("endpoint", m));
    }
    if req.streaming_connection_id.is_some() && !tessera_core::model::read_once(req.provider.as_str(), options.tier(req.provider).as_str()) {
        errs.push(FieldError::new("streaming_connection_id", "only for gdrive and agent connections: other storage is streamed from directly"));
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("connection.invalid_options", errs));
    }

    let vpc_pool = match customer_held {
        true => Some(crate::vpc::pool_for_connection(state, tenant, req.vpc_pool_id).await?),
        false => None,
    };
    let id = ids::new_id();
    let verification_id = ids::new_id();
    let mut tx = state.db.tenant_tx(tenant).await?;
    // A pinned tenant's storage must be homed in one of its regions.
    let allowed = tessera_db::tenants::get(&mut tx, tenant).await?.map(|t| t.regions_allowed).unwrap_or_default();
    if !tessera_core::region::allows(&allowed, home_region.as_deref().unwrap_or("")) {
        return Err(regions::not_allowed(home_region.as_deref().unwrap_or("none"), &allowed));
    }
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    let sealed = vault::seal(
        &dek,
        &vault::credentials_aad(tenant, id),
        &req.credentials.to_sealable(),
    );
    drop(dek);
    let options_json = serde_json::to_value(&options).expect("options serialize");
    if let Some(bucket) = req.streaming_connection_id {
        check_streaming(state, &mut tx, tenant, &allowed, bucket).await?;
    }
    let mut row = connections::insert(
        &mut tx,
        &NewConnection {
            id,
            tenant_id: tenant,
            name: &name,
            provider: req.provider.as_str(),
            tier: options.tier(req.provider).as_str(),
            root: &root,
            options: &options_json,
            credentials: &sealed,
            verification_id,
            region: home_region.as_deref(),
        },
    )
    .await
    .map_err(|e| {
        if tessera_db::is_unique_violation(&e, connections::NAME_INDEX) {
            Problem::new(
                StatusCode::CONFLICT,
                "connection.name_taken",
                "Name already in use",
            )
            .detail(format!("a connection named {name:?} already exists"))
        } else {
            e.into()
        }
    })?;
    if let Some(bucket) = req.streaming_connection_id
        && let Some(r) = connections::set_streaming(&mut tx, tenant, id, bucket).await?
    {
        row = r;
    }
    if let Some(pool) = vpc_pool
        && let Some(r) = tessera_db::vpc::set_customer_held(&mut tx, tenant, id, pool).await?
    {
        row = r;
    }
    let token = (req.provider == Provider::Agent).then(ids::new_agent_token);
    if let Some(t) = &token {
        tessera_db::agents::set_token(&mut tx, tenant, id, &ids::agent_token_sha256(t.expose())).await?;
    }
    tx.commit().await?;
    verify::spawn(state.clone(), tenant, id, verification_id, KitProfile::Connect);
    Ok((row, token))
}

/// A streaming bucket is another live connection of the tenant that can deliver (not
/// a drive or an agent), homed where the tenant allows.
async fn check_streaming(state: &AppState, tx: &mut tessera_db::Tx, tenant: Uuid, allowed: &[String], bucket: Uuid) -> Result<(), Problem> {
    let invalid = |m: &str| Problem::invalid("connection.invalid_options", vec![FieldError::new("streaming_connection_id", m)]);
    let row = connections::get(tx, tenant, bucket).await?.ok_or_else(|| invalid("no such connection"))?;
    if tessera_core::model::read_once(&row.provider, &row.tier) {
        return Err(invalid("must be a bucket: a drive or an agent cannot stream to viewers"));
    }
    let home = state.home_of(&row);
    if !tessera_core::region::allows(allowed, home.as_deref().unwrap_or("")) {
        return Err(regions::not_allowed(home.as_deref().unwrap_or("none"), allowed));
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchConnection {
    pub streaming_connection_id: Uuid,
}

/// `PATCH /v1/connections/{id}`: choose the bucket a drive's or agent's videos stream
/// from. Fixed once assets use it: their streaming copies live there.
pub async fn patch(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
    ApiJson(req): ApiJson<PatchConnection>,
) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    let id = path_id(&id, "connection")?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = connections::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("connection"))?;
    if !tessera_core::model::read_once(&row.provider, &row.tier) {
        return Err(Problem::invalid(
            "connection.invalid_options",
            vec![FieldError::new("streaming_connection_id", "only for gdrive and agent connections: other storage is streamed from directly")],
        ));
    }
    let allowed = tessera_db::tenants::get(&mut tx, tenant).await?.map(|t| t.regions_allowed).unwrap_or_default();
    check_streaming(&state, &mut tx, tenant, &allowed, req.streaming_connection_id).await?;
    if row.streaming_connection_id.is_some_and(|b| b != req.streaming_connection_id) {
        let in_use = connections::count_assets(&mut tx, tenant, id).await?;
        if in_use > 0 {
            return Err(Problem::new(StatusCode::CONFLICT, "connection.in_use", "Connection in use")
                .detail(format!("{in_use} asset(s) stream from the current bucket; delete them first, or add a second connection"))
                .with("assets", in_use));
        }
    }
    let row = connections::set_streaming(&mut tx, tenant, id, req.streaming_connection_id)
        .await?
        .ok_or_else(|| Problem::not_found("connection"))?;
    tx.commit().await?;
    state.edge_cache.invalidate();
    Ok(Json(with_agents(&state, tenant, vec![view(&row)]).await?.remove(0)))
}

pub async fn list(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiQuery(page): ApiQuery<PageParams>,
) -> Result<Json<Value>, Problem> {
    let limit = page.limit();
    let after = page.uuid_cursor()?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let rows = connections::list(&mut tx, auth.tenant_id, after, limit).await?;
    tx.commit().await?;
    let next = (rows.len() as i64 == limit)
        .then(|| rows.last().map(|r| r.id.to_string()))
        .flatten();
    Ok(Json(json!({
        "data": with_agents(&state, auth.tenant_id, rows.iter().map(view).collect()).await?,
        "next_cursor": next,
    })))
}

async fn load(state: &AppState, tenant: Uuid, raw_id: &str) -> Result<ConnectionRow, Problem> {
    let id = path_id(raw_id, "connection")?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = connections::get(&mut tx, tenant, id)
        .await?
        .ok_or_else(|| Problem::not_found("connection"))?;
    tx.commit().await?;
    Ok(row)
}

pub async fn get(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let row = load(&state, auth.tenant_id, &id).await?;
    Ok(Json(with_agents(&state, auth.tenant_id, vec![view(&row)]).await?.remove(0)))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerifyRequest {
    #[serde(default)]
    pub profile: Option<String>,
}

/// Re-run the conformance check (`{"profile": "full"}` runs every check).
pub async fn verify(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
    body: bytes::Bytes,
) -> Result<impl IntoResponse, Problem> {
    // The body is optional.
    let req: VerifyRequest = if body.iter().all(u8::is_ascii_whitespace) {
        VerifyRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| {
            Problem::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "request.invalid_body",
                "Invalid request body",
            )
            .detail(e.to_string())
        })?
    };
    let profile = match req.profile.as_deref() {
        None | Some("connect") => KitProfile::Connect,
        Some("full") => KitProfile::Full,
        Some(_) => {
            return Err(Problem::invalid(
                "connection.invalid_options",
                vec![FieldError::new("profile", "must be \"connect\" or \"full\"")],
            ));
        }
    };
    let tenant = auth.tenant_id;
    let id = path_id(&id, "connection")?;
    let verification_id = ids::new_id();
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = connections::start_verification(&mut tx, tenant, id, verification_id)
        .await?
        .ok_or_else(|| Problem::not_found("connection"))?;
    tx.commit().await?;
    state.forget_connection(tenant, id);
    verify::spawn(state.clone(), tenant, id, verification_id, profile);
    Ok((StatusCode::ACCEPTED, Json(view(&row))))
}

pub async fn delete(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    let id = path_id(&id, "connection")?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let in_use = connections::count_assets(&mut tx, tenant, id).await?;
    if in_use > 0 {
        return Err(Problem::new(
            StatusCode::CONFLICT,
            "connection.in_use",
            "Connection in use",
        )
        .detail(format!("{in_use} asset(s) use this connection; delete them first"))
        .with("assets", in_use));
    }
    let streaming = connections::count_streaming_from(&mut tx, tenant, id).await?;
    if streaming > 0 {
        return Err(Problem::new(StatusCode::CONFLICT, "connection.in_use", "Connection in use")
            .detail(format!("{streaming} connection(s) stream from this bucket; delete them first"))
            .with("connections", streaming));
    }
    let row = connections::soft_delete(&mut tx, tenant, id)
        .await?
        .ok_or_else(|| Problem::not_found("connection"))?;
    tx.commit().await?;
    state.forget_connection(tenant, id);
    Ok(Json(view(&row)))
}

/// Spec: "GET /v1/connections/{id}/health: token validity, quota burn, last error".
pub async fn health(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let row = load(&state, auth.tenant_id, &id).await?;
    let live = state.cached_connection(auth.tenant_id, row.id);
    let state_enum: Option<ConnectionState> = row.state.parse().ok();
    let (outage, recent) = crate::origin::for_connection(&state, auth.tenant_id, row.id).await?;
    Ok(Json(json!({
        "id": row.id,
        "state": row.state,
        "credentials": {
            // Static keys and service accounts do not expire; they were valid at the
            // last successful verification.
            "valid": match state_enum {
                Some(ConnectionState::Active) => Some(true),
                Some(ConnectionState::Failed) => Some(false),
                _ => None,
            },
            "checked_at": row.verified_at.map(ts),
        },
        // OAuth (Drive): the daily refresh; `ok: false` with `oauth.invalid_grant`
        // means access was revoked or expired and the connection must be reconnected.
        "token": row.health.as_ref().map(|h| &h.0),
        "token_checked_at": row.health_checked_at.map(ts),
        "quota": live.as_ref().map(|c| c.budgets().snapshots()),
        "io": live.as_ref().map(|c| c.io_stats()),
        "last_error": row.last_error.as_ref().map(|e| crate::origin::error_view(&e.0)),
        // Week 35: the customer's storage failing, with the provider's error, apart from Tessera's own failures
        // (spec: "Customer-origin outages are reported separately").
        "outage": outage,
        "recent_outages": recent,
    })))
}
