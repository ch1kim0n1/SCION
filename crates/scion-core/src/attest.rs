//! Canonical bytes of a CI check attestation (THREAT_MODEL "an agent forges CI evidence";
//! PRODUCTION_READINESS P-SEC-2).
//!
//! A reporter whose ref gate lists its public key in `reporter_keys` signs these bytes with
//! Ed25519; the server verifies the signature when the result is recorded and again, against
//! the current policy, every time the evidence is counted. The revision is a content-addressed
//! changeset id, so the signature binds the result to exact content.

/// Signed message of one check result.
pub fn check_attestation(
    repo: &str,
    ref_name: &str,
    revision: &str,
    check: &str,
    passed: bool,
    detail: &str,
) -> Vec<u8> {
    let mut m = b"scion check attestation v1\0".to_vec();
    for f in [
        repo,
        ref_name,
        revision,
        check,
        if passed { "pass" } else { "fail" },
        detail,
    ] {
        m.extend_from_slice(&(f.len() as u64).to_be_bytes());
        m.extend_from_slice(f.as_bytes());
    }
    m
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_cannot_shift_into_each_other() {
        assert_ne!(
            check_attestation("r", "main", "ab", "c", true, ""),
            check_attestation("r", "main", "a", "bc", true, "")
        );
        assert_ne!(
            check_attestation("r", "main", "a", "c", true, ""),
            check_attestation("r", "main", "a", "c", false, "")
        );
    }
}
