//! Hash-chained audit log (THREAT_MODEL "history is tampered with"; PRODUCTION_READINESS
//! P-SEC-4).
//!
//! Every audit row `n` carries `hash_n = BLAKE3(domain || hash_{n-1} || seq_n || fields_n)`,
//! with `hash_0` = 32 zero bytes and every field length-prefixed. Editing, deleting,
//! reordering or inserting a row breaks the chain at that row, which [`verify_audit_chain`]
//! reports. Rewriting the whole chain consistently needs the operator to also replace every
//! externally recorded head ([`ChainedAudit::hash`] of the newest row), so deployments export
//! the head regularly (fsck prints it; see docs/operations/runbooks.md).
//!
//! Times are hashed at microsecond precision, the precision of the durable store.

use crate::types::AuditRow;
use std::time::{SystemTime, UNIX_EPOCH};

const DOMAIN: &[u8] = b"scion audit chain v1\0";

/// An audit row with its sequence number and chain hash (`None` for rows written before the
/// chain existed).
#[derive(Clone, Debug, PartialEq)]
pub struct ChainedAudit {
    /// Sequence number, increasing in commit order from 1.
    pub seq: u64,
    /// The row.
    pub row: AuditRow,
    /// `hash_seq`.
    pub hash: Option<[u8; 32]>,
}

fn micros(t: SystemTime) -> i128 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_micros() as i128,
        Err(e) => -(e.duration().as_micros() as i128),
    }
}

/// `hash_seq` of `row` after `prev` (`hash_{seq-1}`).
pub fn audit_hash(prev: &[u8; 32], seq: u64, row: &AuditRow) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(DOMAIN);
    h.update(prev);
    h.update(&seq.to_be_bytes());
    h.update(&micros(row.at).to_be_bytes());
    for f in [
        &row.actor,
        &row.action,
        &row.target,
        &row.reason,
        &row.detail,
    ] {
        h.update(&(f.len() as u64).to_be_bytes());
        h.update(f.as_bytes());
    }
    *h.finalize().as_bytes()
}

/// Chain `rows` (oldest first) starting after `prev` at sequence `first_seq`.
pub fn chain_rows(prev: [u8; 32], first_seq: u64, rows: &[AuditRow]) -> Vec<ChainedAudit> {
    let mut prev = prev;
    rows.iter()
        .enumerate()
        .map(|(i, row)| {
            let seq = first_seq + i as u64;
            prev = audit_hash(&prev, seq, row);
            ChainedAudit {
                seq,
                row: row.clone(),
                hash: Some(prev),
            }
        })
        .collect()
}

/// Check a run of chained rows, oldest first. The first hashed row is the anchor: its own
/// hash is trusted only if it starts the chain (`prev` = zero) or follows a verified row.
/// Rows without a hash may only precede the first hashed row (legacy rows from before the
/// chain); a gap in sequence numbers, a missing hash after the chain started, or a hash that
/// does not match is reported with its sequence number.
pub fn verify_audit_chain(rows: &[ChainedAudit]) -> Vec<String> {
    let mut out = Vec::new();
    let mut prev: Option<(u64, [u8; 32])> = None;
    let mut started = false;
    for r in rows {
        if let Some((pseq, _)) = prev
            && r.seq != pseq + 1
        {
            out.push(format!(
                "audit seq {}: follows seq {pseq} (rows missing)",
                r.seq
            ));
        }
        match r.hash {
            None if started => {
                out.push(format!(
                    "audit seq {}: hash missing inside the chain",
                    r.seq
                ));
            }
            None => {}
            Some(h) => {
                let expect_prev = match prev {
                    Some((_, p)) if started => p,
                    // The chain starts here: after legacy rows, or at the window start.
                    _ => {
                        started = true;
                        prev = Some((r.seq, h));
                        if r.seq == 1 {
                            let want = audit_hash(&[0; 32], 1, &r.row);
                            if want != h {
                                out.push("audit seq 1: hash does not match the row".into());
                            }
                        }
                        continue;
                    }
                };
                if audit_hash(&expect_prev, r.seq, &r.row) != h {
                    out.push(format!(
                        "audit seq {}: hash does not match the row and its predecessor",
                        r.seq
                    ));
                }
            }
        }
        prev = Some((r.seq, r.hash.unwrap_or([0; 32])));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn row(i: u64) -> AuditRow {
        AuditRow {
            at: UNIX_EPOCH + Duration::from_secs(1_700_000_000 + i),
            actor: format!("github:user{i}"),
            action: "redact".into(),
            target: format!("target{i}"),
            reason: "r".into(),
            detail: String::new(),
        }
    }

    #[test]
    fn untouched_chain_verifies() {
        let rows: Vec<AuditRow> = (0..10).map(row).collect();
        assert!(verify_audit_chain(&chain_rows([0; 32], 1, &rows)).is_empty());
    }

    #[test]
    fn edited_deleted_or_reordered_rows_are_detected() {
        let rows: Vec<AuditRow> = (0..10).map(row).collect();
        let good = chain_rows([0; 32], 1, &rows);

        let mut edited = good.clone();
        edited[4].row.reason = "nothing to see".into();
        assert_eq!(verify_audit_chain(&edited).len(), 1);

        let mut deleted = good.clone();
        deleted.remove(6);
        assert!(!verify_audit_chain(&deleted).is_empty());

        let mut swapped = good.clone();
        swapped.swap(2, 3);
        assert!(!verify_audit_chain(&swapped).is_empty());

        // Rewriting row 1 alone is caught because the chain starts at zero.
        let mut first = good;
        first[0].row.actor = "github:mallory".into();
        assert!(!verify_audit_chain(&first).is_empty());
    }

    #[test]
    fn legacy_rows_may_only_precede_the_chain() {
        let rows: Vec<AuditRow> = (0..4).map(row).collect();
        let mut c = vec![
            ChainedAudit {
                seq: 1,
                row: rows[0].clone(),
                hash: None,
            },
            ChainedAudit {
                seq: 2,
                row: rows[1].clone(),
                hash: None,
            },
        ];
        c.extend(chain_rows([7; 32], 3, &rows[2..]));
        assert!(verify_audit_chain(&c).is_empty());
        c[3].hash = None;
        assert_eq!(verify_audit_chain(&c).len(), 1);
    }
}
