//! T16: safe GC of orphan object bytes (SPEC 5.3).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod store_support;

use bytes::Bytes;
use scion_core::{ErrorCode, FaultAction, ObjectId, points};
use scion_store::gc::{GcState, collect_orphans};
use scion_store::{Area, MemOptions, ObjectRepoConfig, ObjectState};
use std::time::{Duration, SystemTime};
use store_support::{repo, repo_with};

const GRACE: Duration = Duration::from_secs(3600);

fn at(s: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000 + s)
}

#[tokio::test]
async fn orphans_are_reclaimed_only_after_two_passes_and_the_grace_period() {
    let (repo, h) = repo();
    let blobs = &repo.storage().blobs;
    let (live, _) = repo
        .put_blob(Bytes::from(vec![7u8; 200_000]))
        .await
        .unwrap();
    let orphan = ObjectId::hash_blob(b"died mid-upload");
    let orphan_key = repo.key(&orphan, Area::Live);
    blobs
        .put(&orphan_key, Bytes::from_static(b"frame"))
        .await
        .unwrap();
    let foreign = format!("{}foreign-file", &orphan_key[..orphan_key.len() - 64]);
    blobs.put(&foreign, Bytes::from_static(b"x")).await.unwrap();

    let short = collect_orphans(
        &repo,
        &mut GcState::default(),
        at(0),
        Duration::from_secs(60),
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(short.code, ErrorCode::InvalidArgument);

    let mut st = GcState::default();
    let r = collect_orphans(&repo, &mut st, at(0), GRACE, false)
        .await
        .unwrap();
    assert_eq!(r.marked, std::slice::from_ref(&orphan_key));
    assert!(r.deleted.is_empty());
    let r = collect_orphans(&repo, &mut st, at(3599), GRACE, false)
        .await
        .unwrap();
    assert!(r.deleted.is_empty() && r.marked.is_empty(), "{r:?}");
    // The state survives a restart as JSON.
    let mut st: GcState = serde_json::from_str(&serde_json::to_string(&st).unwrap()).unwrap();
    let r = collect_orphans(&repo, &mut st, at(3600), GRACE, true)
        .await
        .unwrap();
    assert_eq!(
        r.deleted,
        std::slice::from_ref(&orphan_key),
        "dry run reports"
    );
    assert!(
        blobs.exists(&orphan_key).await.unwrap(),
        "dry run deletes nothing"
    );
    let r = collect_orphans(&repo, &mut st, at(3600), GRACE, false)
        .await
        .unwrap();
    assert_eq!(r.deleted, std::slice::from_ref(&orphan_key));
    assert_eq!(r.bytes, 5);
    assert!(!blobs.exists(&orphan_key).await.unwrap());
    assert!(st.candidates.is_empty());
    // Live objects and foreign keys are untouched.
    assert!(blobs.exists(&repo.key(&live, Area::Live)).await.unwrap());
    assert!(blobs.exists(&foreign).await.unwrap());
    assert_eq!(repo.get(&live).await.unwrap().len(), 200_000);
    for row in h.meta.all_objects() {
        if row.state == ObjectState::Live && row.inline_data.is_none() {
            assert!(h.blobs.raw(&repo.key(&row.id, Area::Live)).is_some());
        }
    }
}

#[tokio::test]
async fn a_candidate_whose_upload_completes_is_adopted() {
    let (repo, _h) = repo();
    let body = vec![3u8; 100_000];
    let id = ObjectId::hash_blob(&body);
    let key = repo.key(&id, Area::Live);
    // An upload in flight: bytes first ...
    repo.storage()
        .blobs
        .put(&key, Bytes::from_static(b"partial"))
        .await
        .unwrap();
    let mut st = GcState::default();
    collect_orphans(&repo, &mut st, at(0), GRACE, false)
        .await
        .unwrap();
    assert!(st.candidates.contains_key(&key));
    // ... then it finishes (the row lands).
    repo.put_blob(Bytes::from(body)).await.unwrap();
    let r = collect_orphans(&repo, &mut st, at(10_000), GRACE, false)
        .await
        .unwrap();
    assert_eq!(r.adopted, std::slice::from_ref(&key));
    assert!(r.deleted.is_empty());
    assert!(repo.storage().blobs.exists(&key).await.unwrap());
}

#[tokio::test]
async fn an_upload_stalled_past_the_grace_period_re_writes_its_bytes() {
    let (repo, h) = repo_with(
        MemOptions::default(),
        ObjectRepoConfig {
            upload_recheck_after: Duration::from_millis(50),
            ..ObjectRepoConfig::default()
        },
    );
    let repo = std::sync::Arc::new(repo);
    let body = vec![9u8; 100_000];
    let id = ObjectId::hash_blob(&body);
    let key = repo.key(&id, Area::Live);
    repo.storage().faults.arm(
        points::UPLOAD_AFTER_BYTES,
        FaultAction::Delay(Duration::from_millis(400)),
        Some(1),
    );
    let up = {
        let repo = repo.clone();
        tokio::spawn(async move { repo.put_blob(Bytes::from(body)).await })
    };
    // While the upload stalls between bytes and row, GC marks and sweeps its bytes.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let grace = Duration::from_millis(300);
    let mut st = GcState::default();
    collect_orphans(&repo, &mut st, at(0), grace, false)
        .await
        .unwrap();
    let r = collect_orphans(&repo, &mut st, at(1), grace, false)
        .await
        .unwrap();
    assert_eq!(
        r.deleted,
        std::slice::from_ref(&key),
        "the stalled upload's bytes looked orphaned"
    );
    assert!(!repo.storage().blobs.exists(&key).await.unwrap());
    // The upload finishes, notices it was slow, and puts its bytes back.
    up.await.unwrap().unwrap();
    assert!(repo.storage().blobs.exists(&key).await.unwrap());
    assert_eq!(repo.get(&id).await.unwrap().len(), 100_000);
    for row in h.meta.all_objects() {
        if row.state == ObjectState::Live && row.inline_data.is_none() {
            assert!(h.blobs.raw(&repo.key(&row.id, Area::Live)).is_some());
        }
    }
}
