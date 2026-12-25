//! One question: did this key sign these bytes with ECDSA on P-256 and SHA-256?
//! Native programs ask `ring`, which is several times faster than `p256`. The
//! browser has no `ring`. Both accept the same signatures. In particular, both
//! accept a high S value, as the Web Crypto of TypeScript does.
use p256::ecdsa::VerifyingKey;

/// `false` also for a signature whose numbers are out of range.
pub(crate) type Check = fn(&VerifyingKey, &[u8], &[u8]) -> bool;

#[cfg(not(target_arch = "wasm32"))]
pub(crate) const FASTEST: Check = with_ring;
#[cfg(target_arch = "wasm32")]
pub(crate) const FASTEST: Check = with_p256;

#[cfg(any(target_arch = "wasm32", test))]
pub(crate) fn with_p256(key: &VerifyingKey, message: &[u8], signature: &[u8]) -> bool {
    use p256::ecdsa::{Signature, signature::Verifier};
    Signature::from_slice(signature).is_ok_and(|signature| key.verify(message, &signature).is_ok())
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn with_ring(key: &VerifyingKey, message: &[u8], signature: &[u8]) -> bool {
    use ring::signature::{ECDSA_P256_SHA256_FIXED, UnparsedPublicKey};
    let point = key.to_encoded_point(false);
    let key = UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, point.as_bytes());
    key.verify(message, signature).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use p256::{NonZeroScalar, elliptic_curve::PrimeField};
    use p256::{
        ecdsa::{Signature, SigningKey, signature::Signer},
        elliptic_curve::rand_core::OsRng,
    };

    /// Both answers, which must be equal.
    fn both(key: &VerifyingKey, message: &[u8], signature: &[u8]) -> bool {
        let answer = with_p256(key, message, signature);
        let other = with_ring(key, message, signature);
        assert_eq!(answer, other, "{}", hex::encode(signature));
        answer
    }

    #[test]
    fn both_libraries_accept_the_same_signatures() -> Result<()> {
        // The order of the group. One more or less is the edge of the range.
        let order =
            hex::decode("ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551")?;
        let (mut above, mut below) = (order.clone(), order.clone());
        above[31] += 1;
        below[31] -= 1;
        let one = [&[0; 31][..], &[1]].concat();
        let edges = [vec![0; 32], one, below, order, above, vec![255; 32]];
        let (mut high, mut low) = (0, 0);
        for n in 0..64_u32 {
            let signer = SigningKey::random(&mut OsRng);
            let key = signer.verifying_key();
            let message = format!("message {n}").into_bytes();
            let signature: Signature = signer.sign(&message);
            let bytes = signature.to_bytes().to_vec();
            assert!(both(key, &message, &bytes));
            // The other S of the same signature is valid too.
            let (r, s) = signature.split_scalars();
            let other = NonZeroScalar::new(-*s).unwrap();
            let mirrored = Signature::from_scalars(r.to_repr(), other.to_repr())?;
            assert!(both(key, &message, &mirrored.to_bytes()));
            for signature in [signature, mirrored] {
                match signature.normalize_s() {
                    Some(_) => high += 1,
                    None => low += 1,
                }
            }
            assert!(!both(key, b"another message", &bytes));
            let stranger = SigningKey::random(&mut OsRng);
            assert!(!both(stranger.verifying_key(), &message, &bytes));
            for at in 0..bytes.len() {
                let mut changed = bytes.clone();
                changed[at] ^= 1 << (n % 8);
                assert!(!both(key, &message, &changed));
            }
            for edge in &edges {
                assert!(!both(key, &message, &[edge, &bytes[32..]].concat()));
                assert!(!both(key, &message, &[&bytes[..32], edge].concat()));
                for second in &edges {
                    assert!(!both(key, &message, &[&edge[..], second].concat()));
                }
            }
            for length in [0, 1, 32, 63] {
                assert!(!both(key, &message, &bytes[..length]));
            }
            assert!(!both(key, &message, &[&bytes[..], &[0]].concat()));
            // The other common form of a signature is not accepted.
            let der = Signature::from_slice(&bytes)?.to_der();
            assert!(!both(key, &message, der.as_bytes()));
        }
        assert_eq!((high, low), (64, 64));
        Ok(())
    }
}
