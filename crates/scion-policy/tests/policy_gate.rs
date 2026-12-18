//! Landing gates on ref rules (T9).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use scion_core::Principal;
use scion_object::RefName;
use scion_policy::{LandGateRule, Policy, PolicyError};

const BASE: &str = r#"version = 1
[groups]
eng = ["github:alice", "service:ci"]
[[paths]]
prefix = "/"
read = ["group:eng"]
write = ["group:eng"]
"#;

fn gh(l: &str) -> Principal {
    Principal::GitHub {
        login: l.into(),
        id: None,
    }
}

#[test]
fn gates_parse_resolve_groups_and_change_the_epoch() {
    let plain = Policy::parse(&format!("{BASE}[refs.\"*\"]\nupdate = [\"group:eng\"]\n")).unwrap();
    let gated = Policy::parse(&format!(
        "{BASE}[refs.\"*\"]\nupdate = [\"group:eng\"]\n[refs.main]\nupdate = [\"group:eng\"]\n\
         required_checks = [\"test\", \"lint\", \"test\"]\ncheck_reporters = [\"service:ci\"]\n\
         required_approvals = 2\napprovers = [\"group:eng\"]\n"
    ))
    .unwrap();
    let main = RefName::main();
    assert_eq!(plain.land_gate(&main), None);
    assert_eq!(
        gated.land_gate(&main),
        Some(LandGateRule {
            required_checks: vec!["lint".into(), "test".into()],
            required_approvals: 2,
            check_inputs: Default::default(),
        })
    );
    let dev = RefName::parse("dev").unwrap();
    assert_eq!(gated.land_gate(&dev), None, "pattern rule has no gate");
    assert!(gated.can_report_checks(&Principal::Service("ci".into()), &main));
    assert!(!gated.can_report_checks(&gh("alice"), &main));
    assert!(gated.can_approve(&gh("alice"), &main));
    assert!(!gated.can_approve(&gh("alice"), &dev));
    assert_ne!(plain.epoch(), gated.epoch());
}

#[test]
fn unsatisfiable_or_dangling_gates_are_rejected() {
    for bad in [
        "[refs.main]\nrequired_checks = [\"t\"]\n",
        "[refs.main]\nrequired_approvals = 1\n",
        "[refs.main]\napprovers = [\"group:eng\"]\n",
        "[refs.main]\nrequired_checks = [\"\"]\ncheck_reporters = [\"service:ci\"]\n",
    ] {
        let r = Policy::parse(&format!("{BASE}{bad}"));
        assert!(matches!(r, Err(PolicyError::BadGate(_))), "{bad}: {r:?}");
    }
}
