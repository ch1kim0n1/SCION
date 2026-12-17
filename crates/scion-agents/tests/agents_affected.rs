//! T6: a change to a Rust API and a new caller of the old signature each pass alone, merge
//! cleanly, and fail together. Runs real `cargo check` over a tiny fixture workspace.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::{cluster, land_files, repo};
use scion_agents::affected::integration_check;
use scion_agents::ci::Outcome;
use scion_agents::ops::Repo;
use scion_core::ObjectId;
use std::time::Duration;

const ROOT: &str = "[workspace]\nmembers = [\"lib\", \"app\", \"other\"]\nresolver = \"3\"\n";
const LIB_TOML: &str = "[package]\nname = \"lib\"\nversion = \"0.1.0\"\nedition = \"2024\"\n";
const APP_TOML: &str = "[package]\nname = \"app\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\nlib = { path = \"../lib\" }\n";
const OTHER_TOML: &str = "[package]\nname = \"other\"\nversion = \"0.1.0\"\nedition = \"2024\"\n";
const LIB_V1: &str = "pub fn greet(name: &str) -> String {\n    format!(\"hi {name}\")\n}\n";
const LIB_V2: &str =
    "pub fn greet(name: &str, punct: char) -> String {\n    format!(\"hi {name}{punct}\")\n}\n";
const LIB_COMPAT: &str = "pub fn greet(name: &str) -> String {\n    format!(\"hi {name}\")\n}\n\npub fn shout(name: &str) -> String {\n    greet(name).to_uppercase()\n}\n";
const APP_V1: &str = "pub fn run() -> String {\n    lib::greet(\"app\")\n}\n";
const APP_V2: &str = "pub fn run() -> String {\n    lib::greet(\"app\", '!')\n}\n";
const TOOL: &str = "fn main() {\n    println!(\"{}\", lib::greet(\"tool\"));\n}\n";

async fn change(r: &Repo, base: &ObjectId, files: &[(&str, &str)], msg: &str) -> ObjectId {
    r.commit(
        base,
        &files
            .iter()
            .map(|(p, c)| ((*p).to_owned(), Some(c.as_bytes().to_vec())))
            .collect::<Vec<_>>(),
        "Agent <agent@example.com>",
        msg,
    )
    .await
    .unwrap()
}

fn have_cargo() -> bool {
    std::process::Command::new("cargo")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
}

#[tokio::test]
async fn clean_merge_that_breaks_the_build_is_caught_and_attributed() {
    if !have_cargo() {
        println!("SKIP: cargo not found");
        return;
    }
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let base = land_files(
        &r,
        &[
            ("Cargo.toml", ROOT),
            ("lib/Cargo.toml", LIB_TOML),
            ("lib/src/lib.rs", LIB_V1),
            ("app/Cargo.toml", APP_TOML),
            ("app/src/lib.rs", APP_V1),
            ("other/Cargo.toml", OTHER_TOML),
            ("other/src/lib.rs", "pub fn x() {}\n"),
        ],
    )
    .await;
    // Task 1 changes the API and updates every existing caller: consistent on its own.
    let api = change(
        &r,
        &base,
        &[("lib/src/lib.rs", LIB_V2), ("app/src/lib.rs", APP_V2)],
        "greet takes punctuation",
    )
    .await;
    // Task 2 adds a new caller of the old signature in a new file: no textual overlap.
    let caller = change(&r, &base, &[("app/src/bin/tool.rs", TOOL)], "add tool").await;
    let t = Duration::from_secs(300);
    let rep = integration_check(
        &r,
        &base,
        &[("api".into(), api), ("caller".into(), caller)],
        "check",
        t,
    )
    .await
    .unwrap();
    for (label, run) in &rep.alone {
        assert_eq!(run.outcome, Outcome::Passed, "{label} alone:\n{}", run.log);
    }
    // Only what the change can affect is built: `other` is not.
    let api_run = &rep.alone[0].1;
    assert_eq!(
        api_run.affected.crates,
        ["app".to_owned(), "lib".to_owned()].into()
    );
    assert!(api_run.affected.fallback.is_none());
    assert_ne!(
        rep.combined.outcome,
        Outcome::Passed,
        "the merge is clean but broken"
    );
    assert!(rep.is_semantic_conflict());
    assert!(
        rep.combined.log.contains("app/src/bin/tool.rs"),
        "{}",
        rep.combined.log
    );
    assert_eq!(rep.impacted, ["app".to_owned()].into());
    assert_eq!(
        rep.contributing,
        vec!["api".to_owned(), "caller".to_owned()]
    );

    // Control: a compatible API addition with the same new caller passes combined.
    let compat = change(&r, &base, &[("lib/src/lib.rs", LIB_COMPAT)], "add shout").await;
    let ok = integration_check(
        &r,
        &base,
        &[("compat".into(), compat), ("caller".into(), caller)],
        "check",
        t,
    )
    .await
    .unwrap();
    assert_eq!(ok.combined.outcome, Outcome::Passed, "{}", ok.combined.log);
    assert!(!ok.is_semantic_conflict());
    assert!(ok.contributing.is_empty());

    // Uncertain impact (the root manifest changed) checks the whole workspace.
    let root_change = change(
        &r,
        &base,
        &[("Cargo.toml", &format!("{ROOT}\n[workspace.package]\n"))],
        "touch root",
    )
    .await;
    let rep = integration_check(&r, &base, &[("root".into(), root_change)], "check", t)
        .await
        .unwrap();
    let run = &rep.alone[0].1;
    assert!(run.affected.fallback.is_some());
    assert_eq!(run.affected.crates.len(), 3);
    assert_eq!(run.outcome, Outcome::Passed, "{}", run.log);
}
