//! Minimal one-time key management: a deterministic secret key per `(party, ctx)` and a key type
//! whose `sign` consumes it. A QOTS key must sign at most one word; there is no XMSS tree here.
//!
//! Consumption only stops reuse of one derived value. Derivation is deterministic, so after a
//! restart the same key can be derived and sign again: the caller must persist "signed in ctx"
//! before releasing a share and refuse to derive or sign for that `ctx` afterwards.

use crate::{
    assignment::Layout,
    hash::{Blake3Hash, ChainHash, Digest, KeyId},
    qots::qots_pk,
    quasi::{QShare, q_share_sign},
};

const SK_CONTEXT: &str = "quasi v1 one-time sk";

/// The `d + 1` chain secrets of key `key`, derived from `seed ‖ domain ‖ party ‖ ctx ‖ d ‖ chain`
/// (integers little endian). `domain` is the deployment tag of the `Blake3Hash` that will use them.
pub fn derive_sk(seed: &[u8; 32], domain: &[u8; 32], key: KeyId, d: usize) -> Vec<Digest> {
    (0..=d as u64)
        .map(|chain| {
            let mut material = [0u8; 96];
            material[..32].copy_from_slice(seed);
            material[32..64].copy_from_slice(domain);
            material[64..72].copy_from_slice(&key.party.to_le_bytes());
            material[72..80].copy_from_slice(&key.ctx.to_le_bytes());
            material[80..88].copy_from_slice(&(d as u64).to_le_bytes());
            material[88..].copy_from_slice(&chain.to_le_bytes());
            blake3::derive_key(SK_CONTEXT, &material)
        })
        .collect()
}

/// A one-time secret key. Not `Clone`; `sign` consumes it.
pub struct OneTimeKey {
    key: KeyId,
    sk: Vec<Digest>,
}

impl OneTimeKey {
    /// The key of `key` in the deployment of `h` (its domain tag) for words of length `d`.
    pub fn derive(seed: &[u8; 32], h: &Blake3Hash, key: KeyId, d: usize) -> OneTimeKey {
        OneTimeKey {
            key,
            sk: derive_sk(seed, h.domain(), key, d),
        }
    }

    pub fn key(&self) -> KeyId {
        self.key
    }

    pub fn public_key<H: ChainHash>(&self, h: &H) -> Vec<Digest> {
        qots_pk(h, self.key, &self.sk).expect("a derived key has d + 1 >= 1 chains")
    }

    /// Sign `msg` as `key.party` in context `key.ctx`. `None` if the party is not in `layout`, `msg`
    /// is not `m` bytes or the key was derived for another `d`; the key is spent either way.
    ///
    /// Sign only a statement fixed for the ctx before signing; see the split-view caveat in the
    /// crate docs.
    pub fn sign<H: ChainHash>(self, h: &H, layout: &Layout, msg: &[u8]) -> Option<QShare> {
        let party = usize::try_from(self.key.party).ok()?;
        q_share_sign(h, self.key.ctx, layout, &self.sk, party, msg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{hash::testing::ToyHash, quasi::q_share_verify};

    #[test]
    fn derivation_is_deterministic_and_separated() {
        let seed = [7u8; 32];
        let dom = [9u8; 32];
        let k = KeyId { party: 1, ctx: 2 };
        let sk = derive_sk(&seed, &dom, k, 3);
        assert_eq!(sk.len(), 4);
        assert_eq!(sk, derive_sk(&seed, &dom, k, 3));
        for other in [
            derive_sk(&[8u8; 32], &dom, k, 3),
            derive_sk(&seed, &[10u8; 32], k, 3),
            derive_sk(&seed, &dom, KeyId { party: 2, ctx: 2 }, 3),
            derive_sk(&seed, &dom, KeyId { party: 1, ctx: 3 }, 3),
            derive_sk(&seed, &dom, k, 4),
            derive_sk(&seed, &dom, k, 2),
        ] {
            assert!(sk.iter().zip(&other).all(|(a, b)| a != b));
        }
        assert!(sk.windows(2).all(|w| w[0] != w[1]));
    }

    #[test]
    fn signs_and_publishes() {
        let layout = Layout::striped(7, 5).unwrap();
        let key = KeyId { party: 3, ctx: 9 };
        let bh = Blake3Hash::new([2u8; 32]);
        let otk = OneTimeKey::derive(&[1u8; 32], &bh, key, layout.d());
        let pk = otk.public_key(&ToyHash);
        let msg = [1u8, 2, 3, 4, 5];
        let share = otk.sign(&ToyHash, &layout, &msg).unwrap();
        assert!(q_share_verify(&ToyHash, 9, &layout, &pk, &msg, &share));
        let wrong_d = OneTimeKey::derive(&[1u8; 32], &bh, key, layout.d() + 1);
        assert!(wrong_d.sign(&ToyHash, &layout, &msg).is_none());
        let wrong_len = OneTimeKey::derive(&[1u8; 32], &bh, key, layout.d());
        assert!(wrong_len.sign(&ToyHash, &layout, &msg[..4]).is_none());
    }

    #[test]
    fn derive_takes_the_domain_of_the_hash() {
        let key = KeyId { party: 1, ctx: 2 };
        let (a, b) = (Blake3Hash::new([2u8; 32]), Blake3Hash::new([3u8; 32]));
        let pk = |h: &Blake3Hash| OneTimeKey::derive(&[1u8; 32], h, key, 3).public_key(&ToyHash);
        assert_eq!(pk(&a), pk(&a));
        assert_ne!(pk(&a), pk(&b));
        assert_eq!(
            derive_sk(&[1u8; 32], a.domain(), key, 3),
            derive_sk(&[1u8; 32], &[2u8; 32], key, 3)
        );
    }
}
