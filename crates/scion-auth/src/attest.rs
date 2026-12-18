//! Ed25519 signing and verification of check attestations
//! ([`scion_core::attest::check_attestation`]).

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};

/// Sign `msg` with the 32-byte Ed25519 seed `seed`.
pub fn sign(seed: &[u8; 32], msg: &[u8]) -> [u8; 64] {
    SigningKey::from_bytes(seed).sign(msg).to_bytes()
}

/// The public key of `seed`.
pub fn public_key(seed: &[u8; 32]) -> [u8; 32] {
    SigningKey::from_bytes(seed).verifying_key().to_bytes()
}

/// Does `sig` sign `msg` under `public`? Malformed keys and signatures are false.
pub fn verify(public: &[u8; 32], msg: &[u8], sig: &[u8]) -> bool {
    let Ok(key) = VerifyingKey::from_bytes(public) else {
        return false;
    };
    let Ok(sig) = Signature::from_slice(sig) else {
        return false;
    };
    key.verify(msg, &sig).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_verify_roundtrip_and_rejections() {
        let seed = [7u8; 32];
        let pk = public_key(&seed);
        let sig = sign(&seed, b"msg");
        assert!(verify(&pk, b"msg", &sig));
        assert!(!verify(&pk, b"other", &sig));
        assert!(!verify(&public_key(&[8u8; 32]), b"msg", &sig));
        assert!(!verify(&pk, b"msg", &sig[..63]));
    }
}
