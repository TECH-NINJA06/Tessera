//! Deletion on request (Phase 3 week 33: "DPA and data-deletion workflow"; spec: "GDPR and India's DPDP rules:
//! Tessera acts as processor; ...

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::SecretString;
use tessera_core::ids::{new_id, random_token};
use tessera_db::deletion;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, path_id};
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

const CONFIRM_WITHIN: time::Duration = time::Duration::minutes(15);

fn session_only(auth: &AuthContext) -> Result<Uuid, Problem> {
    auth.user_id.ok_or_else(|| {
        Problem::new(StatusCode::FORBIDDEN, "account.session_required", "Signed-in user required")
            .detail("deleting the account needs a dashboard session (POST /v1/login), not an API key")
    })
}

/// `POST /v1/account/delete`: step 1, a confirmation code.
pub async fn request(State(state): State<AppState>, auth: AuthContext) -> Result<impl IntoResponse, Problem> {
    let user = session_only(&auth)?;
    let (id, code) = (new_id(), random_token(12));
    let expires = OffsetDateTime::now_utc() + CONFIRM_WITHIN;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    deletion::insert_request(&mut tx, id, auth.tenant_id, user, &crate::accounts::sha256(&code), expires).await?;
    tx.commit().await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "deletion_id": id,
            "confirmation": code,
            "expires_at": ts(expires),
            "confirm": "POST /v1/account/delete/confirm with deletion_id, confirmation and your password",
        })),
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Confirm {
    pub deletion_id: Uuid,
    pub confirmation: SecretString,
    pub password: SecretString,
    /// Also delete the folders Tessera created in your storage (default false:
    /// your storage is left as it is).
    #[serde(default)]
    pub delete_storage_folders: bool,
}

/// `POST /v1/account/delete/confirm`: step 2, start the deletion job.
pub async fn confirm(State(state): State<AppState>, auth: AuthContext, ApiJson(req): ApiJson<Confirm>) -> Result<impl IntoResponse, Problem> {
    let user = session_only(&auth)?;
    let tenant = auth.tenant_id;
    let wrong = || Problem::new(StatusCode::FORBIDDEN, "account.confirmation_invalid", "Confirmation failed")
        .detail("the deletion id, confirmation code or password is wrong, or the code expired");
    let mut tx = state.db.tenant_tx(tenant).await?;
    let r = deletion::get_request(&mut tx, tenant, req.deletion_id).await?.ok_or_else(wrong)?;
    let hash = deletion::password_hash(&mut tx, tenant, user).await?.ok_or_else(wrong)?;
    let code_ok = crate::auth::ct_eq(&r.confirmation_sha256, &crate::accounts::sha256(req.confirmation.expose()));
    if r.user_id != user || !code_ok || r.confirmed_at.is_some() || r.expires_at <= OffsetDateTime::now_utc() {
        return Err(wrong());
    }
    if !crate::accounts::password_ok(req.password.expose(), &hash) {
        return Err(wrong());
    }
    if !deletion::confirm_request(&mut tx, tenant, r.id).await? {
        return Err(wrong());
    }
    let email = tessera_db::accounts::get_user(&mut tx, tenant, user).await?.map(|u| u.email);
    let (receipt_id, token) = (new_id(), format!("drt_{}", random_token(32)));
    let receipt = json!({
        "receipt_id": receipt_id,
        "tenant_id": tenant,
        "requested_at": ts(r.created_at),
        "confirmed_at": ts(OffsetDateTime::now_utc()),
        "delete_storage_folders": req.delete_storage_folders,
        "steps": [],
    });
    deletion::insert_receipt(&mut tx, receipt_id, tenant, &crate::accounts::sha256(&token), req.delete_storage_folders, &receipt, email.as_deref()).await?;
    tessera_db::webhooks::emit(
        &mut tx,
        tenant,
        tessera_db::webhooks::ACCOUNT_DELETION_STARTED,
        json!({"receipt_id": receipt_id, "delete_storage_folders": req.delete_storage_folders}),
    )
    .await?;
    tx.commit().await?;
    tracing::warn!(%tenant, receipt = %receipt_id, "account deletion confirmed");
    let st = state.clone();
    let delete_storage = req.delete_storage_folders;
    tokio::spawn(async move { run(&st, tenant, receipt_id, receipt, delete_storage, email).await });
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "receipt_id": receipt_id,
            "receipt_token": token,
            "receipt_url": format!("/deletion-receipts/{receipt_id}"),
            "state": "running",
        })),
    ))
}

fn step(name: &str, status: &str, detail: Value) -> Value {
    json!({"step": name, "status": status, "detail": detail, "at": ts(OffsetDateTime::now_utc())})
}

async fn record(state: &AppState, tenant: Uuid, id: Uuid, receipt: &Value, done: Option<(&str, &Value)>) {
    let r = async {
        let mut tx = state.db.tenant_tx(tenant).await?;
        deletion::update_receipt(&mut tx, tenant, id, receipt, done).await?;
        tx.commit().await
    }
    .await;
    if let Err(e) = r {
        tracing::error!(%tenant, receipt = %id, error = %e, "deletion receipt not updated");
    }
}

/// The deletion job. Every step is recorded as it ends; a step that fails is
/// recorded and the job goes on, except D0, whose failure fails the receipt.
pub async fn run(state: &AppState, tenant: Uuid, id: Uuid, mut receipt: Value, delete_storage: bool, email: Option<String>) {
    let push = |receipt: &mut Value, s: Value| receipt["steps"].as_array_mut().expect("steps").push(s);

    // 1. The account's endpoints hear of it while they still exist.
    let s = match crate::webhooks::dispatch_once(state).await {
        Ok(r) => step("webhooks_notified", "done", json!({"delivered": r.delivered, "retrying": r.retrying})),
        Err(p) => step("webhooks_notified", "failed", json!(p.title)),
    };
    push(&mut receipt, s);
    record(state, tenant, id, &receipt, None).await;

    // 2. Tessera-created folders in the customer's storage, when asked.
    let s = if delete_storage {
        match storage_folders(state, tenant).await {
            Ok(v) => step("storage_folders", "done", v),
            Err(p) => step("storage_folders", "failed", json!(p.detail.unwrap_or_else(|| p.title.to_string()))),
        }
    } else {
        step("storage_folders", "skipped", json!("kept: delete_storage_folders was not requested"))
    };
    push(&mut receipt, s);
    record(state, tenant, id, &receipt, None).await;

    // 3. D2: shield caches, and this process's caches.
    let s = shield_caches(state, tenant).await;
    push(&mut receipt, s);

    // 4. QoE analytics.
    let s = match &state.config.analytics {
        Some(a) => match a.delete_tenant(tenant).await {
            Ok(()) => step("qoe_analytics", "done", json!("ClickHouse beacons, sessions, CMCD logs and daily rollups")),
            Err(e) => step("qoe_analytics", "failed", json!(e.to_string())),
        },
        None => step("qoe_analytics", "done", json!("no ClickHouse: QoE beacons are D0 rows, deleted with them")),
    };
    push(&mut receipt, s);
    record(state, tenant, id, &receipt, None).await;

    // 5. D0.
    let d0 = async {
        let mut tx = state.db.tenant_tx(tenant).await?;
        let counts = deletion::counts(&mut tx, tenant).await?;
        deletion::delete_tenant(&mut tx, tenant).await?;
        tx.commit().await?;
        Ok::<_, tessera_db::sqlx::Error>(counts)
    }
    .await;
    let ok = d0.is_ok();
    let s = match d0 {
        Ok(counts) => step("d0", "done", Value::Object(counts.into_iter().map(|(k, n)| (k, json!(n))).collect())),
        Err(e) => step("d0", "failed", json!(e.to_string())),
    };
    push(&mut receipt, s);
    state.forget_tenant(tenant);
    let completed = ts(OffsetDateTime::now_utc());
    receipt["completed_at"] = json!(completed);
    let event = json!({
        "type": "account.deleted",
        "receipt_id": id,
        "tenant_id": tenant,
        "email": email,
        "completed_at": completed,
        "receipt": receipt.clone(),
    });
    record(state, tenant, id, &receipt, Some((if ok { "completed" } else { "failed" }, &event))).await;
    tracing::warn!(%tenant, receipt = %id, ok, "account deletion finished");
}

async fn storage_folders(state: &AppState, tenant: Uuid) -> Result<Value, Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let assets = deletion::asset_ids(&mut tx, tenant).await?;
    let conns = deletion::live_connections(&mut tx, tenant).await?;
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    tx.commit().await?;
    let mut out = vec![];
    for row in conns {
        if matches!(row.provider.as_str(), "gdrive" | "agent") {
            out.push(json!({"connection_id": row.id, "status": "skipped", "detail": format!("{}: Tessera writes no folders there (renditions live in the streaming bucket)", row.provider)}));
            continue;
        }
        if row.customer_held() {
            out.push(json!({"connection_id": row.id, "status": "skipped", "detail": "customer-held: Tessera cannot open it; delete the folders from your account"}));
            continue;
        }
        let conn = match crate::verify::open_row(&row, &dek, false) {
            Ok((c, _)) => c,
            Err(p) => {
                out.push(json!({"connection_id": row.id, "status": "failed", "detail": p.detail.unwrap_or_else(|| p.title.to_string())}));
                continue;
            }
        };
        let (mut removed, mut failed) = (0, 0);
        for a in &assets {
            let folder = format!("{}/{a}/", row.root);
            let exists = conn.operator().exists(&folder).await.unwrap_or(true);
            if !exists {
                continue;
            }
            match conn.operator().delete_with(&folder).recursive(true).await {
                Ok(()) => removed += 1,
                Err(e) => {
                    failed += 1;
                    tracing::warn!(%tenant, connection = %row.id, error = %e.kind(), "Tessera folder not deleted");
                }
            }
        }
        out.push(json!({"connection_id": row.id, "root": row.root, "status": if failed == 0 { "done" } else { "partial" }, "folders_deleted": removed, "folders_failed": failed}));
    }
    Ok(json!({"connections": out, "source_media": "kept"}))
}

async fn shield_caches(state: &AppState, tenant: Uuid) -> Value {
    state.forget_tenant(tenant);
    let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build().expect("http client");
    let mut nodes = vec![];
    for (region, cluster) in &state.config.shields {
        for url in &cluster.urls {
            let mut req = http.post(format!("{url}/_purge/t/{tenant}"));
            if let Some(k) = &cluster.key {
                req = req.header("x-tessera-shield-key", k);
            }
            let r = match req.send().await {
                Ok(r) if r.status().is_success() => {
                    let v: Value = r.json().await.unwrap_or_default();
                    json!({"region": region, "node": url, "status": "done", "slices_purged": v["purged"]})
                }
                Ok(r) => json!({"region": region, "node": url, "status": "failed", "detail": format!("HTTP {}", r.status().as_u16())}),
                Err(_) => json!({"region": region, "node": url, "status": "failed", "detail": "unreachable"}),
            };
            nodes.push(r);
        }
    }
    let all_ok = nodes.iter().all(|n| n["status"] == "done");
    step("shield_caches", if all_ok { "done" } else { "partial" }, json!({"nodes": nodes, "edge_caches": "cleared"}))
}

/// `GET /deletion-receipts/{id}` with `Authorization: Bearer <receipt token>`.
pub async fn get_receipt(State(state): State<AppState>, Path(id): Path<String>, headers: HeaderMap) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "deletion receipt")?;
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .filter(|t| t.len() <= 128)
        .ok_or_else(|| Problem::not_found("deletion receipt"))?;
    let mut c = state.db.pool().acquire().await?;
    let row = deletion::receipt(&mut c, id).await?;
    drop(c);
    // Unknown id and wrong token look the same.
    let row = row
        .filter(|r| crate::auth::ct_eq(&r.token_sha256, &crate::accounts::sha256(token)))
        .ok_or_else(|| Problem::not_found("deletion receipt"))?;
    let mut v = row.receipt.0;
    v["state"] = json!(row.state);
    v["created_at"] = json!(ts(row.created_at));
    v["completed_at"] = json!(row.completed_at.map(ts));
    Ok(Json(v))
}

/// `DELETE /v1/analytics/viewers/{viewer_id}`: one viewer's QoE data.
pub async fn delete_viewer(State(state): State<AppState>, auth: AuthContext, Path(viewer): Path<String>) -> Result<Json<Value>, Problem> {
    if viewer.is_empty() || viewer.len() > 128 {
        return Err(Problem::invalid("viewer.invalid", vec![FieldError::new("viewer_id", "1-128 characters, as the player sent it")]));
    }
    let pseudonym = crate::edge::viewer_id(auth.tenant_id, &viewer);
    let sessions = match &state.config.analytics {
        Some(a) => a.delete_viewer(auth.tenant_id, &pseudonym).await.map_err(|e| {
            Problem::new(StatusCode::SERVICE_UNAVAILABLE, "analytics.unavailable", "Analytics store unavailable").detail(e.to_string())
        })?,
        // Without ClickHouse beacons are stored without a viewer id.
        None => 0,
    };
    tracing::info!(tenant = %auth.tenant_id, sessions, "viewer QoE data deleted");
    Ok(Json(json!({"viewer_id": pseudonym, "sessions_deleted": sessions, "deleted": true})))
}
