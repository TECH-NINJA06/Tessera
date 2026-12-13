//! Commit protocol (spec: "Asset model and commit protocol").
//!
//! 1. Every output object is written and recorded (size + checksum) by the caller.
//! 2. Each object is verified ([`crate::verify`]).
//! 3. `tessera.json` is written last: create-only (If-None-Match) where the provider
//!    enforces it, otherwise stat-check + write + read-back.
//! 4. (Caller) D0 is updated and the webhook emitted.
//!
//! **Sealed commit records.** `tessera.json` carries a SHA-256 of its own body, and a
//! reader treats a record that does not parse or does not match its seal as *not
//! committed*. Writing a file is not atomic on every backend: OpenDAL's local-fs
//! create-only write opens the target with `create_new` and then writes, so a crash in
//! between leaves an empty or torn `tessera.json` in place. Object stores only expose
//! complete objects, but the seal makes the rule hold everywhere. A torn record found
//! at commit time is deleted and the commit retried, so a crash never blocks a
//! revision for good. Experiment E6 kills workers at random points to prove that no
//! reader ever sees a partial revision.

use bytes::Bytes;
use serde::Serialize;

use crate::connection::{Connection, ConnectorError};
use crate::verify::{ObjectRecord, Verification, sha256_hex, verify_object};

pub const COMMIT_FILE: &str = "tessera.json";
const SEAL_VERSION: u64 = 1;

#[derive(Debug, thiserror::Error)]
pub enum CommitError {
    #[error("{} object(s) failed verification; first: {}", .0.len(), .0[0].detail)]
    VerificationFailed(Vec<Verification>),
    #[error("revision already committed at {0}")]
    AlreadyCommitted(String),
    #[error("commit record read-back mismatch at {0} (concurrent writer?)")]
    ReadBackMismatch(String),
    #[error("{path}: expected committed generation {expected}, found {found:?}")]
    GenerationConflict {
        path: String,
        expected: u64,
        found: Option<u64>,
    },
    #[error(transparent)]
    Connector(#[from] ConnectorError),
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CommitMode {
    /// Provider-enforced create-only write.
    ConditionalWrite,
    /// Stat says absent, write, read back and compare.
    ReadBackVerified,
}

#[derive(Debug, Clone, Serialize)]
pub struct CommitOutcome {
    pub commit_path: String,
    pub mode: CommitMode,
    pub verifications: Vec<Verification>,
    /// A torn record from an earlier crashed commit was found and replaced.
    pub repaired_torn_record: bool,
}

/// Seal a commit body: `{"tessera_commit": 1, "sha256": <hex>, "body": <body>}`, where
/// the hash covers the body's JSON serialization.
pub fn seal(body: &serde_json::Value) -> Bytes {
    let body_bytes = serde_json::to_vec(body).expect("JSON value serializes");
    let sealed = serde_json::json!({
        "tessera_commit": SEAL_VERSION,
        "sha256": sha256_hex(&body_bytes),
        "body": body,
    });
    Bytes::from(serde_json::to_vec_pretty(&sealed).expect("JSON value serializes"))
}

/// Open a sealed record: the body if it parses and matches its seal.
pub fn unseal(bytes: &[u8]) -> Result<serde_json::Value, String> {
    let v: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|e| format!("not JSON ({e})"))?;
    if v["tessera_commit"].as_u64() != Some(SEAL_VERSION) {
        return Err("missing or unknown tessera_commit version".into());
    }
    let want = v["sha256"].as_str().ok_or("missing sha256")?;
    let body = v.get("body").ok_or("missing body")?;
    let got = sha256_hex(&serde_json::to_vec(body).map_err(|e| e.to_string())?);
    if got != want {
        return Err("seal mismatch".into());
    }
    Ok(body.clone())
}

/// What a reader finds in a revision folder.
#[derive(Debug, Clone, PartialEq)]
pub enum CommitRead {
    /// No commit record: not committed.
    Absent,
    /// A record exists but is incomplete or corrupt: not committed.
    Torn(String),
    /// Committed; the record's body.
    Committed(serde_json::Value),
}

/// Verify records 16 at a time. (Batches of `join_all` rather than a stream
/// combinator: futures built by a closure kept inside a stream are not provably
/// `Send` when borrowed, which callers spawned onto tokio need.)
async fn verify_all(
    conn: &Connection,
    records: &[ObjectRecord],
    trust_etag: bool,
) -> Result<Vec<Verification>, ConnectorError> {
    let mut out = Vec::with_capacity(records.len());
    for batch in records.chunks(16) {
        for v in futures::future::join_all(batch.iter().map(|r| verify_object(conn, r, trust_etag))).await {
            out.push(v?);
        }
    }
    Ok(out)
}

fn commit_path(revision_prefix: &str) -> String {
    format!("{}/{}", revision_prefix.trim_end_matches('/'), COMMIT_FILE)
}

/// Read and validate a revision's commit record.
pub async fn read_commit(
    conn: &Connection,
    revision_prefix: &str,
) -> Result<CommitRead, ConnectorError> {
    match conn.read_all(&commit_path(revision_prefix)).await {
        Ok(bytes) => Ok(match unseal(&bytes) {
            Ok(body) => CommitRead::Committed(body),
            Err(why) => CommitRead::Torn(why),
        }),
        Err(ConnectorError::NotFound(_)) => Ok(CommitRead::Absent),
        Err(e) => Err(e),
    }
}

/// Readers use this: a revision exists only if its commit record exists and is intact.
pub async fn is_committed(
    conn: &Connection,
    revision_prefix: &str,
) -> Result<bool, ConnectorError> {
    Ok(matches!(
        read_commit(conn, revision_prefix).await?,
        CommitRead::Committed(_)
    ))
}

/// Commit a revision folder. `revision_prefix` is `<root>/<asset_id>/<revision_id>`
/// relative to the connection root; `records` are the objects already written;
/// `body` becomes the sealed `tessera.json`.
pub async fn commit_revision(
    conn: &Connection,
    revision_prefix: &str,
    records: &[ObjectRecord],
    body: &serde_json::Value,
) -> Result<CommitOutcome, CommitError> {
    let caps = conn.capabilities();
    let trust_etag = caps
        .checksums
        .exposed
        .contains(&crate::capability::ExposedChecksum::EtagIsMd5);

    // Step 2: verify every object, bounded concurrency.
    let verifications = verify_all(conn, records, trust_etag).await?;
    let failed: Vec<Verification> = verifications.iter().filter(|v| !v.ok).cloned().collect();
    if !failed.is_empty() {
        return Err(CommitError::VerificationFailed(failed));
    }

    // Step 3: write the sealed commit record last.
    let path = commit_path(revision_prefix);
    let sealed = seal(body);
    let mut repaired = false;
    let mode = loop {
        let attempt = if caps.conditional_write.effective() {
            match conn.write_if_not_exists(&path, sealed.clone()).await {
                Ok(_) => Ok(CommitMode::ConditionalWrite),
                Err(ConnectorError::ConditionFailed(_)) => Err(None),
                Err(e) => Err(Some(e)),
            }
        } else if conn.exists(&path).await? {
            Err(None)
        } else {
            conn.write(&path, sealed.clone())
                .await
                .map(|_| CommitMode::ReadBackVerified)
                .map_err(Some)
        };
        match attempt {
            Ok(mode) => break mode,
            Err(Some(e)) => return Err(e.into()),
            // A record is already there: committed, or torn by an earlier crash.
            Err(None) => match read_commit(conn, revision_prefix).await? {
                CommitRead::Torn(_) if !repaired => {
                    conn.delete(&path).await?;
                    repaired = true;
                }
                _ => return Err(CommitError::AlreadyCommitted(path)),
            },
        }
    };

    // Read back in both modes: cheap (one small object) and it also catches
    // providers whose write returned before the object became readable.
    let stored = conn.read_all(&path).await?;
    if sha256_hex(&stored) != sha256_hex(&sealed) {
        return Err(CommitError::ReadBackMismatch(path));
    }

    Ok(CommitOutcome {
        commit_path: path,
        mode,
        verifications,
        repaired_torn_record: repaired,
    })
}

/// Commit generation `generation` of a revision (spec: "A lazy revision stays
/// committed while rungs are added; each addition is a new tessera.json
/// generation"). `body` must carry `"generation": generation`.
///
/// - Generation 1 is [`commit_revision`]: create-only.
/// - Generation `n > 1` replaces a committed generation `n - 1`: conditional on its
///   ETag (If-Match) where the provider supports it, else overwrite and read back.
///   Object stores replace objects atomically; `fs` connections use OpenDAL's
///   atomic write directory, so a reader sees the old record or the new one.
/// - Re-committing an identical body is a no-op success, so a step retried after a
///   crash that happened right after its commit converges.
pub async fn commit_generation(
    conn: &Connection,
    revision_prefix: &str,
    records: &[ObjectRecord],
    body: &serde_json::Value,
    generation: u64,
) -> Result<CommitOutcome, CommitError> {
    let path = commit_path(revision_prefix);
    let existing = read_commit(conn, revision_prefix).await?;
    if let CommitRead::Committed(current) = &existing
        && current == body
    {
        return Ok(CommitOutcome {
            commit_path: path,
            mode: CommitMode::ReadBackVerified,
            verifications: vec![],
            repaired_torn_record: false,
        });
    }
    if generation <= 1 {
        return commit_revision(conn, revision_prefix, records, body).await;
    }
    let current_gen = match &existing {
        CommitRead::Committed(c) => c["generation"].as_u64().unwrap_or(1),
        _ => {
            return Err(CommitError::GenerationConflict {
                path,
                expected: generation - 1,
                found: None,
            });
        }
    };
    if current_gen != generation - 1 {
        return Err(CommitError::GenerationConflict {
            path,
            expected: generation - 1,
            found: Some(current_gen),
        });
    }

    let caps = conn.capabilities();
    let trust_etag = caps
        .checksums
        .exposed
        .contains(&crate::capability::ExposedChecksum::EtagIsMd5);
    let verifications = verify_all(conn, records, trust_etag).await?;
    let failed: Vec<Verification> = verifications.iter().filter(|v| !v.ok).cloned().collect();
    if !failed.is_empty() {
        return Err(CommitError::VerificationFailed(failed));
    }

    let sealed = seal(body);
    let etag = conn.stat(&path).await?.etag().map(str::to_string);
    let if_match_supported = conn.operator().info().capability().write_with_if_match;
    let mode = match etag.filter(|_| if_match_supported) {
        Some(etag) => {
            match conn
                .write_with(
                    &path,
                    sealed.clone(),
                    opendal::options::WriteOptions {
                        if_match: Some(etag),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(_) => CommitMode::ConditionalWrite,
                Err(ConnectorError::ConditionFailed(_)) => {
                    return Err(CommitError::GenerationConflict {
                        path,
                        expected: generation - 1,
                        found: None,
                    });
                }
                // Providers that declare If-Match but refuse it fall back below.
                Err(ConnectorError::Unsupported(_)) => {
                    conn.write(&path, sealed.clone()).await?;
                    CommitMode::ReadBackVerified
                }
                Err(e) => return Err(e.into()),
            }
        }
        None => {
            conn.write(&path, sealed.clone()).await?;
            CommitMode::ReadBackVerified
        }
    };
    let stored = conn.read_all(&path).await?;
    if sha256_hex(&stored) != sha256_hex(&sealed) {
        return Err(CommitError::ReadBackMismatch(path));
    }
    Ok(CommitOutcome {
        commit_path: path,
        mode,
        verifications,
        repaired_torn_record: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real source's duration (Tears of Steel, 30 s cut) must survive the
    /// seal/unseal round trip: found on real Drive in week 20.
    #[test]
    fn seals_survive_float_round_trips() {
        for d in [30.021520833333334f64, 3979.076042, 0.1 + 0.2, 1e-7, 123456.789012345678] {
            let body = serde_json::json!({"generation": 1, "duration_s": d, "nested": {"x": d / 3.0}});
            assert_eq!(unseal(&seal(&body)).unwrap(), body, "{d}");
        }
    }
    use crate::verify::write_recorded;
    use serde_json::json;

    #[tokio::test]
    async fn commit_then_second_commit_conflicts() {
        let c = Connection::memory("t");
        let p = "root/asset1/rev1";
        let mut recs = vec![];
        for (name, body) in [
            ("hls/master.m3u8", "#EXTM3U\n"),
            ("cmaf/360p/init.mp4", "init"),
        ] {
            recs.push(
                write_recorded(&c, &format!("{p}/{name}"), Bytes::from(body))
                    .await
                    .unwrap(),
            );
        }
        assert!(!is_committed(&c, p).await.unwrap());
        let out = commit_revision(&c, p, &recs, &json!({"v": 1}))
            .await
            .unwrap();
        assert_eq!(out.verifications.len(), 2);
        assert!(is_committed(&c, p).await.unwrap());
        assert_eq!(
            read_commit(&c, p).await.unwrap(),
            CommitRead::Committed(json!({"v": 1}))
        );

        let err = commit_revision(&c, p, &recs, &json!({"v": 2}))
            .await
            .unwrap_err();
        assert!(matches!(err, CommitError::AlreadyCommitted(_)), "{err:?}");
    }

    #[tokio::test]
    async fn missing_object_blocks_commit() {
        let c = Connection::memory("t");
        let p = "root/a/r";
        let rec =
            ObjectRecord::from_bytes(format!("{p}/cmaf/720p/seg_00001.m4s"), b"never written");
        let err = commit_revision(&c, p, &[rec], &json!({}))
            .await
            .unwrap_err();
        assert!(
            matches!(err, CommitError::Connector(ConnectorError::NotFound(_))),
            "{err:?}"
        );
        assert!(!is_committed(&c, p).await.unwrap());
    }

    #[tokio::test]
    async fn corrupted_object_blocks_commit() {
        let c = Connection::memory("t");
        let p = "root/a/r";
        let rec = write_recorded(&c, &format!("{p}/x"), Bytes::from_static(b"good bytes"))
            .await
            .unwrap();
        c.write(&format!("{p}/x"), Bytes::from_static(b"evil bytes"))
            .await
            .unwrap();
        let err = commit_revision(&c, p, &[rec], &json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, CommitError::VerificationFailed(_)), "{err:?}");
        assert!(!is_committed(&c, p).await.unwrap());
    }

    #[test]
    fn seal_detects_truncation_and_tampering() {
        let sealed = seal(&json!({"revision": "r1", "objects": [{"path": "a", "size": 3}]}));
        assert!(unseal(&sealed).is_ok());
        assert!(
            unseal(&sealed[..sealed.len() / 2]).is_err(),
            "truncated record must not open"
        );
        assert!(unseal(b"").is_err(), "empty record must not open");
        let tampered = String::from_utf8(sealed.to_vec())
            .unwrap()
            .replace("\"size\": 3", "\"size\": 4");
        assert_eq!(unseal(tampered.as_bytes()).unwrap_err(), "seal mismatch");
    }

    #[tokio::test]
    async fn torn_record_is_not_committed_and_is_repaired() {
        let c = Connection::memory("t");
        let p = "root/a/r";
        // A crash mid-write left a truncated record behind.
        let sealed = seal(&json!({"v": 1}));
        c.write(&format!("{p}/{COMMIT_FILE}"), sealed.slice(..10))
            .await
            .unwrap();
        assert!(matches!(
            read_commit(&c, p).await.unwrap(),
            CommitRead::Torn(_)
        ));
        assert!(!is_committed(&c, p).await.unwrap());

        let rec = write_recorded(&c, &format!("{p}/x"), Bytes::from_static(b"data"))
            .await
            .unwrap();
        let out = commit_revision(&c, p, &[rec], &json!({"v": 1}))
            .await
            .unwrap();
        assert!(out.repaired_torn_record);
        assert!(is_committed(&c, p).await.unwrap());
    }

    #[tokio::test]
    async fn generations_replace_in_order_and_retries_converge() {
        let c = Connection::memory("gen");
        let rec = crate::verify::write_recorded(&c, "r/seg1", Bytes::from_static(b"segment"))
            .await
            .unwrap();
        let g1 = serde_json::json!({"generation": 1, "state": "fast_start_ready"});
        let g2 = serde_json::json!({"generation": 2, "state": "committed"});
        // Generation 2 cannot skip generation 1.
        assert!(matches!(
            commit_generation(&c, "r", &[rec.clone()], &g2, 2).await,
            Err(CommitError::GenerationConflict { .. })
        ));
        commit_generation(&c, "r", &[rec.clone()], &g1, 1).await.unwrap();
        // A retried generation-1 commit with the same body is a no-op.
        commit_generation(&c, "r", &[rec.clone()], &g1, 1).await.unwrap();
        commit_generation(&c, "r", &[rec.clone()], &g2, 2).await.unwrap();
        assert_eq!(read_commit(&c, "r").await.unwrap(), CommitRead::Committed(g2.clone()));
        commit_generation(&c, "r", &[rec.clone()], &g2, 2).await.unwrap();
        // A stale writer that still thinks generation 1 is current is refused.
        let other = serde_json::json!({"generation": 2, "state": "other"});
        assert!(matches!(
            commit_generation(&c, "r", &[rec], &other, 2).await,
            Err(CommitError::GenerationConflict { found: Some(2), .. })
        ));
    }
}
