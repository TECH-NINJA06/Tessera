//! D0 integration tests against a real Postgres (see `tessera_db::testing`).

use serde_json::json;
use tessera_db::testing::TestDb;
use tessera_db::{api_keys, bootstrap, connections, idempotency, tenants};
use uuid::Uuid;

async fn tenant(t: &TestDb, name: &str) -> Uuid {
    let id = Uuid::now_v7();
    let mut c = t.owner.acquire().await.unwrap();
    tenants::insert(
        &mut c,
        &tenants::NewTenant {
            id,
            name,
            wrapped_dek: b"wrapped",
            dek_wrapper: "test",
        },
    )
    .await
    .unwrap();
    id
}

async fn connection(t: &TestDb, tenant: Uuid, name: &str) -> Uuid {
    let id = Uuid::now_v7();
    let mut tx = t.db.tenant_tx(tenant).await.unwrap();
    connections::insert(
        &mut tx,
        &connections::NewConnection {
            id,
            tenant_id: tenant,
            name,
            provider: "s3",
            tier: "A",
            root: "tessera",
            options: &json!({"bucket": "b"}),
            credentials: b"sealed",
            verification_id: Uuid::now_v7(),
            region: None,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    id
}

#[tokio::test]
async fn migrations_are_reversible() {
    let Some(t) = TestDb::create().await else { return };
    bootstrap::undo(&t.owner, 0).await.unwrap();
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename <> '_sqlx_migrations'",
    )
    .fetch_one(&t.owner)
    .await
    .unwrap();
    assert_eq!(n, 0, "down migration left tables behind");
    bootstrap::migrate(&t.owner).await.unwrap();
    t.cleanup().await;
}

#[tokio::test]
async fn row_level_security_isolates_tenants() {
    let Some(t) = TestDb::create().await else { return };
    let (a, b) = (tenant(&t, "a").await, tenant(&t, "b").await);
    let ca = connection(&t, a, "main").await;

    // Tenant B cannot see A's connection, even when it asks for it by id and
    // "forgets" the tenant filter: the policy hides the row.
    let mut tx = t.db.tenant_tx(b).await.unwrap();
    assert!(connections::get(&mut tx, b, ca).await.unwrap().is_none());
    let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM connections")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(visible, 0);
    // Nor can it write a row claiming to be A's.
    let err = connections::insert(
        &mut tx,
        &connections::NewConnection {
            id: Uuid::now_v7(),
            tenant_id: a,
            name: "sneaky",
            provider: "s3",
            tier: "A",
            root: "tessera",
            options: &json!({}),
            credentials: b"x",
            verification_id: Uuid::now_v7(),
            region: None,
        },
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("row-level security"), "{err}");
    drop(tx);

    // Without a tenant set, the app role sees nothing at all.
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM connections")
        .fetch_one(t.db.pool())
        .await
        .unwrap();
    assert_eq!(n, 0);
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM tenants")
        .fetch_one(t.db.pool())
        .await
        .unwrap();
    assert_eq!(n, 0);

    // The app role cannot create tenants.
    let mut c = t.db.pool().acquire().await.unwrap();
    assert!(
        tenants::insert(
            &mut c,
            &tenants::NewTenant {
                id: Uuid::now_v7(),
                name: "x",
                wrapped_dek: b"",
                dek_wrapper: ""
            }
        )
        .await
        .is_err()
    );
    drop(c);

    // Tenant A sees its own.
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    assert!(connections::get(&mut tx, a, ca).await.unwrap().is_some());
    assert_eq!(connections::list(&mut tx, a, None, 10).await.unwrap().len(), 1);
    drop(tx);
    t.cleanup().await;
}

#[tokio::test]
async fn references_cannot_cross_tenants() {
    let Some(t) = TestDb::create().await else { return };
    let (a, b) = (tenant(&t, "a").await, tenant(&t, "b").await);
    let ca = connection(&t, a, "main").await;
    // Even the owner (no RLS) cannot attach B's asset to A's connection.
    let err = sqlx::query(
        "INSERT INTO assets (id, tenant_id, connection_id, source_path, storage_policy)
         VALUES ($1, $2, $3, 'x.mp4', 'eager')",
    )
    .bind(Uuid::now_v7())
    .bind(b)
    .bind(ca)
    .execute(&t.owner)
    .await
    .unwrap_err();
    assert!(err.to_string().contains("foreign key"), "{err}");
    t.cleanup().await;
}

#[tokio::test]
async fn names_are_unique_among_live_connections() {
    let Some(t) = TestDb::create().await else { return };
    let a = tenant(&t, "a").await;
    let c1 = connection(&t, a, "main").await;
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    let dup = connections::insert(
        &mut tx,
        &connections::NewConnection {
            id: Uuid::now_v7(),
            tenant_id: a,
            name: "main",
            provider: "s3",
            tier: "A",
            root: "tessera",
            options: &json!({}),
            credentials: b"x",
            verification_id: Uuid::now_v7(),
            region: None,
        },
    )
    .await
    .unwrap_err();
    assert!(tessera_db::is_unique_violation(&dup, connections::NAME_INDEX));
    drop(tx);
    // After deletion the name is free again, and the credentials are gone.
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    let deleted = connections::soft_delete(&mut tx, a, c1).await.unwrap().unwrap();
    assert!(deleted.credentials.is_none());
    assert_eq!(deleted.state, "deleted");
    tx.commit().await.unwrap();
    connection(&t, a, "main").await;
    t.cleanup().await;
}

#[tokio::test]
async fn stale_verifications_cannot_overwrite_newer_ones() {
    let Some(t) = TestDb::create().await else { return };
    let a = tenant(&t, "a").await;
    let c = connection(&t, a, "main").await;
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    let old = connections::get(&mut tx, a, c).await.unwrap().unwrap().verification_id.unwrap();
    let new = Uuid::now_v7();
    connections::start_verification(&mut tx, a, c, new).await.unwrap().unwrap();
    let failed = connections::VerificationResult {
        state: "failed",
        capabilities: None,
        conformance: None,
        last_error: Some(&json!({"code": "x"})),
    };
    assert!(!connections::finish_verification(&mut tx, a, c, old, &failed).await.unwrap());
    let ok = connections::VerificationResult {
        state: "active",
        capabilities: Some(&json!({})),
        conformance: Some(&json!({})),
        last_error: None,
    };
    assert!(connections::finish_verification(&mut tx, a, c, new, &ok).await.unwrap());
    let row = connections::get(&mut tx, a, c).await.unwrap().unwrap();
    assert_eq!(row.state, "active");
    assert!(row.verified_at.is_some());
    tx.commit().await.unwrap();

    // The cross-tenant recovery query sees only rows still verifying.
    let pending = connections::to_verify(&mut t.db.pool().acquire().await.unwrap()).await.unwrap();
    assert!(pending.is_empty());
    t.cleanup().await;
}

#[tokio::test]
async fn api_key_lookup_and_revocation() {
    let Some(t) = TestDb::create().await else { return };
    let a = tenant(&t, "a").await;
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    api_keys::insert(&mut tx, "ak_0123456789abcdef0123", a, "ci", &[7u8; 32]).await.unwrap();
    tx.commit().await.unwrap();

    let mut c = t.db.pool().acquire().await.unwrap();
    let found = api_keys::auth_lookup(&mut c, "ak_0123456789abcdef0123").await.unwrap().unwrap();
    assert_eq!(found.tenant_id, a);
    assert_eq!(found.secret_sha256, vec![7u8; 32]);
    assert!(!found.revoked);
    assert!(api_keys::auth_lookup(&mut c, "ak_ffffffffffffffffffff").await.unwrap().is_none());

    let mut tx = t.db.tenant_tx(a).await.unwrap();
    api_keys::revoke(&mut tx, a, "ak_0123456789abcdef0123").await.unwrap().unwrap();
    tx.commit().await.unwrap();
    let found = api_keys::auth_lookup(&mut c, "ak_0123456789abcdef0123").await.unwrap().unwrap();
    assert!(found.revoked);
    drop(c);
    t.cleanup().await;
}

#[tokio::test]
async fn idempotency_claims() {
    let Some(t) = TestDb::create().await else { return };
    let a = tenant(&t, "a").await;
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    use idempotency::Claim;
    assert!(matches!(idempotency::claim(&mut tx, a, "k1", b"fp").await.unwrap(), Claim::Proceed));
    assert!(matches!(idempotency::claim(&mut tx, a, "k1", b"fp").await.unwrap(), Claim::InProgress));
    assert!(matches!(idempotency::claim(&mut tx, a, "k1", b"other").await.unwrap(), Claim::Mismatch));
    idempotency::complete(&mut tx, a, "k1", 201, &json!({"content-type": "application/json"}), b"{}", false)
        .await
        .unwrap();
    match idempotency::claim(&mut tx, a, "k1", b"fp").await.unwrap() {
        Claim::Replay(r) => {
            assert_eq!(r.response_status, 201);
            assert_eq!(r.response_body, b"{}");
        }
        other => panic!("{other:?}"),
    }
    // Released keys can be claimed again.
    assert!(matches!(idempotency::claim(&mut tx, a, "k2", b"fp").await.unwrap(), Claim::Proceed));
    idempotency::release(&mut tx, a, "k2").await.unwrap();
    assert!(matches!(idempotency::claim(&mut tx, a, "k2", b"fp").await.unwrap(), Claim::Proceed));
    tx.commit().await.unwrap();
    t.cleanup().await;
}

#[tokio::test]
async fn asset_revision_and_job_lifecycle() {
    use tessera_core::{JobKind, JobState, RevisionState};
    use tessera_db::{assets, jobs, revisions};
    use tessera_db::revisions::Transition;
    let Some(t) = TestDb::create().await else { return };
    let a = tenant(&t, "a").await;
    let c = connection(&t, a, "main").await;
    let (asset, rev) = (Uuid::now_v7(), Uuid::now_v7());
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    assets::insert(
        &mut tx,
        &assets::NewAsset { id: asset, tenant_id: a, connection_id: c, source_path: "in/clip.mp4", storage_policy: "eager", ladder: None },
    )
    .await
    .unwrap();
    revisions::insert(&mut tx, rev, a, asset, &json!({"rungs": ["360p"]})).await.unwrap();
    assets::set_current_revision(&mut tx, a, asset, rev).await.unwrap();
    tx.commit().await.unwrap();

    let mut tx = t.db.tenant_tx(a).await.unwrap();
    // Guarded transitions.
    assert_eq!(revisions::transition(&mut tx, a, rev, RevisionState::Committed, None).await.unwrap(), Transition::Refused("pending".into()));
    assert_eq!(revisions::transition(&mut tx, a, rev, RevisionState::Probing, None).await.unwrap(), Transition::Applied);
    assert_eq!(revisions::transition(&mut tx, a, rev, RevisionState::Probing, None).await.unwrap(), Transition::AlreadyThere);
    assert_eq!(revisions::transition(&mut tx, a, Uuid::now_v7(), RevisionState::Probing, None).await.unwrap(), Transition::NotFound);

    // Retried steps reuse their job row.
    let j1 = jobs::start(&mut tx, a, rev, JobKind::Probe, 0, "w1", Some("wf")).await.unwrap();
    let j2 = jobs::start(&mut tx, a, rev, JobKind::Probe, 0, "w2", None).await.unwrap();
    assert_eq!(j1.id, j2.id);
    assert_eq!((j2.attempts, j2.worker.as_deref(), j2.workflow_id.as_deref()), (2, Some("w2"), Some("wf")));
    jobs::finish(&mut tx, a, j2.id, JobState::Succeeded, Some(&json!({"bytes": 1})), None).await.unwrap();
    let list = jobs::list_for_revision(&mut tx, a, rev).await.unwrap();
    assert_eq!((list.len(), list[0].state.as_str()), (1, "succeeded"));

    assets::set_probe(&mut tx, a, asset, &json!({"etag": "x"}), &json!({"duration_s": 2.0})).await.unwrap();
    let row = assets::get(&mut tx, a, asset).await.unwrap().unwrap();
    assert_eq!(row.current_revision_id, Some(rev));
    assert_eq!(row.metadata.unwrap().0["duration_s"], 2.0);
    tx.commit().await.unwrap();

    // The connection cannot be deleted from under its asset.
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    assert_eq!(tessera_db::connections::count_assets(&mut tx, a, c).await.unwrap(), 1);
    drop(tx);
    t.cleanup().await;
}

/// Week 18: demand counters count every concurrent session (record-then-count is
/// serialized per revision), and one rung job at a time per revision.
#[tokio::test]
async fn demand_counts_concurrent_sessions_and_claims_once() {
    use tessera_core::JobKind;
    use tessera_db::demand::{self, Claim};
    use tessera_db::{assets, revisions};
    let Some(t) = TestDb::create().await else { return };
    let a = tenant(&t, "a").await;
    let c = connection(&t, a, "main").await;
    let (asset, rev) = (Uuid::now_v7(), Uuid::now_v7());
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    assets::insert(
        &mut tx,
        &assets::NewAsset { id: asset, tenant_id: a, connection_id: c, source_path: "in/clip.mp4", storage_policy: "lazy", ladder: None },
    )
    .await
    .unwrap();
    revisions::insert(&mut tx, rev, a, asset, &json!({"rungs": ["360p", "720p", "1080p"]})).await.unwrap();
    tx.commit().await.unwrap();

    // Ten sessions at once: the last to count sees all ten.
    let counts = futures::future::join_all((0..10).map(|_| {
        let db = t.db.clone();
        async move {
            let mut tx = db.tenant_tx(a).await.unwrap();
            demand::record(&mut tx, a, rev, demand::SESSION, None).await.unwrap();
            // Hold the transaction a moment, as a busy edge would.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let n = demand::sessions_24h(&mut tx, a, rev).await.unwrap();
            tx.commit().await.unwrap();
            n
        }
    }))
    .await;
    let mut sorted = counts.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=10).collect::<Vec<i64>>(), "every session counted once, in order: {counts:?}");

    // One rung job per revision: a second claim sees the first.
    let rungs = vec!["1080p".to_string()];
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    let Claim::Claimed(first) = demand::claim(&mut tx, a, rev, JobKind::Materialize, &rungs, "test").await.unwrap() else {
        panic!("first claim must win");
    };
    let Claim::Busy(busy) = demand::claim(&mut tx, a, rev, JobKind::Demote, &rungs, "test").await.unwrap() else {
        panic!("second claim must be busy");
    };
    assert_eq!(busy.id, first.id);
    demand::finish_job(&mut tx, a, first.id, tessera_core::JobState::Succeeded, Some(&json!({"added": rungs})), None).await.unwrap();
    let job = demand::get_job(&mut tx, a, first.id).await.unwrap().unwrap();
    assert_eq!(job.detail.unwrap().0, json!({"rungs": ["1080p"], "reason": "test", "added": ["1080p"]}), "detail merges");
    assert!(matches!(demand::claim(&mut tx, a, rev, JobKind::Materialize, &rungs, "again").await.unwrap(), Claim::Claimed(_)));
    demand::clear(&mut tx, a, rev).await.unwrap();
    assert_eq!(demand::sessions_24h(&mut tx, a, rev).await.unwrap(), 0);
    tx.commit().await.unwrap();
    t.cleanup().await;
}

#[tokio::test]
async fn vpc_pools_are_tenant_scoped_and_certs_resolve_across_tenants() {
    let Some(t) = TestDb::create().await else { return };
    let (a, b) = (tenant(&t, "a").await, tenant(&t, "b").await);
    let mut c = t.owner.acquire().await.unwrap();
    let pool = tessera_db::vpc::insert_pool(&mut c, Uuid::now_v7(), a, "acct", Some("us-east")).await.unwrap();
    let fp = [7u8; 32];
    let not_after = time::OffsetDateTime::now_utc() + time::Duration::days(1);
    let cert = tessera_db::vpc::insert_cert(&mut c, Uuid::now_v7(), &pool, &fp, not_after).await.unwrap();
    drop(c);
    let mut tx = t.db.tenant_tx(b).await.unwrap();
    assert!(tessera_db::vpc::list_pools(&mut tx, b).await.unwrap().is_empty());
    let all: i64 = sqlx::query_scalar("SELECT count(*) FROM vpc_pool_certs").fetch_one(&mut *tx).await.unwrap();
    assert_eq!(all, 0, "B sees none of A's certificates");
    assert!(sqlx::query("SELECT * FROM vpc_ca").fetch_all(&mut *tx).await.is_err(), "the CA is owner-only");
    tx.commit().await.unwrap();
    // The gateway's lookup (app role, no tenant) maps the fingerprint to A's pool.
    let mut c = t.db.pool().acquire().await.unwrap();
    let auth = tessera_db::vpc::lookup_cert(&mut c, &fp).await.unwrap().unwrap();
    assert_eq!((auth.pool_id, auth.tenant_id, auth.cert_id), (pool.id, a, cert.id));
    assert_eq!(auth.refusal(time::OffsetDateTime::now_utc()), None);
    assert_eq!(auth.refusal(not_after + time::Duration::seconds(1)), Some("vpc.cert_expired"));
    drop(c);
    let mut c = t.owner.acquire().await.unwrap();
    tessera_db::vpc::revoke_pool(&mut c, pool.id).await.unwrap();
    let auth = tessera_db::vpc::lookup_cert(&mut c, &fp).await.unwrap().unwrap();
    assert_eq!(auth.refusal(time::OffsetDateTime::now_utc()), Some("vpc.pool_revoked"));
    assert!(tessera_db::vpc::lookup_cert(&mut c, &[8u8; 32]).await.unwrap().is_none());
    t.cleanup().await;
}

/// Phase 5: live streams are tenant-scoped; workers find a key's tenant only through the lookup; one open session
/// per stream; live revisions stay out of job recovery.
#[tokio::test]
async fn live_streams_keys_and_sessions() {
    use tessera_db::live;
    let Some(t) = TestDb::create().await else { return };
    let (a, b) = (tenant(&t, "a").await, tenant(&t, "b").await);
    let conn = connection(&t, a, "media").await;
    let (id, hash) = (Uuid::now_v7(), [7u8; 32]);
    let ladder = vec!["720p".to_string()];
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    let new = live::NewLiveStream { id, tenant_id: a, name: "s", connection_id: conn, ladder: &ladder, latency_mode: "low", dvr_window_s: 60, record: true, key_hash: &hash, key_hint: "abcd" };
    live::insert(&mut tx, &new).await.unwrap();
    tx.commit().await.unwrap();
    let mut tx = t.db.tenant_tx(b).await.unwrap();
    assert!(live::get(&mut tx, b, id).await.unwrap().is_none(), "RLS hides a's stream from b");
    assert!(live::list(&mut tx, b, None, 10).await.unwrap().is_empty());
    tx.commit().await.unwrap();
    let mut c = t.db.pool().acquire().await.unwrap();
    assert_eq!(live::lookup_key(&mut c, &hash).await.unwrap(), Some((a, id)));
    assert_eq!(live::lookup_key(&mut c, &[8u8; 32]).await.unwrap(), None);
    drop(c);
    let mut tx = t.db.tenant_tx(a).await.unwrap();
    let session = |sid: Uuid| {
        let (asset, rev) = (Uuid::now_v7(), Uuid::now_v7());
        (sid, asset, rev)
    };
    let both = [session(Uuid::now_v7()), session(Uuid::now_v7())];
    for (i, (sid, asset, rev)) in both.into_iter().enumerate() {
        let path = format!("live/{sid}");
        tessera_db::assets::insert(&mut tx, &tessera_db::assets::NewAsset { id: asset, tenant_id: a, connection_id: conn, source_path: &path, storage_policy: "eager", ladder: None }).await.unwrap();
        tessera_db::revisions::insert(&mut tx, rev, a, asset, &json!({})).await.unwrap();
        let s = live::NewSession { id: sid, tenant_id: a, live_stream_id: id, asset_id: asset, revision_id: rev, protocol: "srt", worker: "w1", record: true };
        assert_eq!(live::open_session(&mut tx, &s).await.unwrap().is_some(), i == 0, "one open session per stream");
    }
    tx.commit().await.unwrap();
    let mut c = t.db.pool().acquire().await.unwrap();
    let in_flight: Vec<Uuid> = tessera_db::revisions::in_flight(&mut c).await.unwrap().into_iter().map(|r| r.2).collect();
    assert!(!in_flight.contains(&both[0].2), "the live revision is the worker's, not the job graph's");
    assert!(in_flight.contains(&both[1].2), "a revision without a session is still recovered");
    assert_eq!(live::sessions_of_worker(&mut c, "w1").await.unwrap().len(), 1);
    t.cleanup().await;
}
