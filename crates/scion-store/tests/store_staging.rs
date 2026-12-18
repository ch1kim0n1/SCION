//! Write staging for group-commit Land: staged writes are visible to the stage only, the flush
//! publishes them in SPEC 5.3 order, and never re-introduces redacted content.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bytes::Bytes;
use scion_core::{ErrorCode, ObjectId};
use scion_store::{
    Area, Consistency, MemOptions, ObjectRepo, ObjectRepoConfig, ObjectRow, ObjectState, Staging,
    Storage,
};
use std::time::SystemTime;

fn staged(base: &Storage) -> (Staging, ObjectRepo) {
    let (staging, storage) = Staging::new(base);
    let cfg = ObjectRepoConfig {
        defer_existence_check: true,
        ..ObjectRepoConfig::default()
    };
    (staging, ObjectRepo::new(storage, cfg))
}

#[tokio::test]
async fn staged_writes_stay_private_until_the_flush() {
    let (base, _) = Storage::in_memory(MemOptions::default());
    let base_repo = ObjectRepo::new(base.clone(), ObjectRepoConfig::default());
    let (staging, repo) = staged(&base);
    let raw = Bytes::from(vec![3u8; 100_000]);
    let (id, _) = repo.put_blob(raw.clone()).await.unwrap();
    let key = base_repo.key(&id, Area::Live);

    assert_eq!(
        repo.get(&id).await.unwrap(),
        raw,
        "the stage reads its own write"
    );
    assert!(base_repo.stat(&id).await.unwrap().is_none(), "no base row");
    assert!(!base.blobs.exists(&key).await.unwrap(), "no base bytes");

    staging.flush().await.unwrap();
    assert_eq!(base_repo.get(&id).await.unwrap(), raw);
    assert_eq!(
        base_repo.stat(&id).await.unwrap().map(|r| r.state),
        Some(ObjectState::Live)
    );
    // A second flush has nothing left to write.
    staging.flush().await.unwrap();
}

#[tokio::test]
async fn an_existing_live_object_keeps_its_row() {
    let (base, _) = Storage::in_memory(MemOptions::default());
    let base_repo = ObjectRepo::new(base.clone(), ObjectRepoConfig::default());
    let raw = Bytes::from_static(b"already there");
    let (id, _) = base_repo.put_blob(raw.clone()).await.unwrap();
    let before = base
        .meta
        .get_objects(&[id], Consistency::Strong)
        .await
        .unwrap();

    let (staging, repo) = staged(&base);
    repo.put_blob(raw.clone()).await.unwrap();
    staging.flush().await.unwrap();
    let after = base
        .meta
        .get_objects(&[id], Consistency::Strong)
        .await
        .unwrap();
    assert_eq!(before, after, "the row is not rewritten");
    assert_eq!(base_repo.get(&id).await.unwrap(), raw);
}

#[tokio::test]
async fn the_flush_refuses_to_reintroduce_redacted_content() {
    let (base, _) = Storage::in_memory(MemOptions::default());
    let base_repo = ObjectRepo::new(base.clone(), ObjectRepoConfig::default());
    let raw = Bytes::from(vec![9u8; 100_000]);
    let id = ObjectId::hash_blob(&raw);
    base.meta
        .insert_object(ObjectRow {
            id,
            kind: id.kind(),
            size: raw.len() as u64,
            stored_size: 1,
            inline_data: None,
            state: ObjectState::Purged,
            created_at: SystemTime::UNIX_EPOCH,
        })
        .await
        .unwrap();
    let other = Bytes::from_static(b"innocent neighbour");

    let (staging, repo) = staged(&base);
    repo.put_blob(other.clone()).await.unwrap();
    repo.put_blob(raw.clone()).await.unwrap();
    let e = staging.flush().await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Redacted, "{e}");
    assert!(
        !base
            .blobs
            .exists(&base_repo.key(&id, Area::Live))
            .await
            .unwrap(),
        "purged bytes were not written back"
    );
    let other_id = ObjectId::hash_blob(&other);
    assert!(
        base_repo.stat(&other_id).await.unwrap().is_none(),
        "nothing is written when the flush fails"
    );
}
