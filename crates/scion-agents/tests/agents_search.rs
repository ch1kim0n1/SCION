//! T13: permission-aware code search.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::{cluster, land_files, repo};
use scion_agents::search::Index;
use scion_conformance::TestCluster;
use scion_core::ObjectId;
use scion_proto::v1;

const ACL: &str = r#"version = 1

[groups]
eng = ["github:alice", "github:admin"]

[[paths]]
prefix = "/"
read = ["group:eng", "github:bob"]
write = ["group:eng"]

[[paths]]
prefix = "/priv"
read = ["group:eng"]

[refs."*"]
update = ["group:eng"]

[admin]
redact = ["github:admin"]
purge = ["github:admin"]
refs = ["github:admin"]
"#;

fn paths(r: &scion_agents::search::Results) -> Vec<&str> {
    r.hits.iter().map(|h| h.path.as_str()).collect()
}

#[tokio::test]
async fn hits_are_filtered_by_the_subjects_live_access() {
    let c = cluster().await;
    c.set_policy(ACL).unwrap();
    let alice = repo(&c, "alice").await;
    let at = land_files(
        &alice,
        &[
            ("pub/a.rs", "fn find_token() {}\nlet token = 1;\n"),
            ("pub/dup.txt", "shared token body\n"),
            ("priv/dup.txt", "shared token body\n"),
            (
                "priv/keys/prod.rs",
                "const TOKEN_SECRET: &str = \"token\";\n",
            ),
        ],
    )
    .await;
    let index = Index::build(&alice, &at).await.unwrap();
    assert_eq!(index.len(), 4);
    let alice_tok = c.token_for(&TestCluster::gh("alice"));
    let bob_tok = c.token_for(&TestCluster::gh("bob"));
    // Any authenticated caller can ask; the server evaluates the subject.
    let checker = alice.client.clone();

    let a = index
        .search(&checker, &alice_tok, "token", 100)
        .await
        .unwrap();
    assert_eq!(
        paths(&a),
        [
            "priv/dup.txt",
            "priv/keys/prod.rs",
            "pub/a.rs",
            "pub/a.rs",
            "pub/dup.txt"
        ]
    );
    let b = index
        .search(&checker, &bob_tok, "token", 100)
        .await
        .unwrap();
    assert_eq!(paths(&b), ["pub/a.rs", "pub/a.rs", "pub/dup.txt"]);
    assert_eq!(b.total, 3, "denied hits are not counted");
    assert_eq!(b.hits[0].line, 1);
    // The same content under an unreadable directory is not reported by path.
    let d = index
        .search(&checker, &bob_tok, "shared token", 100)
        .await
        .unwrap();
    assert_eq!(paths(&d), ["pub/dup.txt"]);
    // Nothing about private-only matches.
    let s = index
        .search(&checker, &bob_tok, "TOKEN_SECRET", 100)
        .await
        .unwrap();
    assert_eq!(s, Default::default());
    // Limit truncates hits, not the count.
    let l = index.search(&checker, &bob_tok, "token", 1).await.unwrap();
    assert_eq!((l.hits.len(), l.total), (1, 3));

    // Redaction hides a blob at once, without reindexing.
    let admin = c
        .client(scion_conformance::Via::Server, &TestCluster::gh("admin"))
        .await;
    let blob = ObjectId::hash_blob(b"fn find_token() {}\nlet token = 1;\n");
    admin
        .admin()
        .redact(v1::RedactRequest {
            object_ids: vec![blob.as_bytes().to_vec()],
            reason: "leak".into(),
            purge_after_seconds: None,
        })
        .await
        .unwrap();
    let b = index
        .search(&checker, &bob_tok, "token", 100)
        .await
        .unwrap();
    assert_eq!(paths(&b), ["pub/dup.txt"]);

    // Revoking read access hides everything, again without reindexing.
    c.set_policy(&ACL.replace(", \"github:bob\"", "")).unwrap();
    let b = index
        .search(&checker, &bob_tok, "token", 100)
        .await
        .unwrap();
    assert!(b.hits.is_empty() && b.total == 0, "{b:?}");
}
