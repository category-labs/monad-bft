//! Mirrors `Defs/Hash.lean`.

pub type Digest = [u8; 32];

/// Identity of one one-time key: party and signing context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyId {
    pub party: u64,
    pub ctx: u64,
}

/// Tweak of a single hash step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tweak {
    pub key: KeyId,
    pub chain: u64,
    pub step: u64,
}

pub trait ChainHash {
    fn step(&self, tweak: Tweak, x: &Digest) -> Digest;
}

/// `iter h k chain s t x`: apply `t` steps starting at step index `s` (Lean `iter`).
pub fn iter<H: ChainHash>(h: &H, key: KeyId, chain: u64, start: u64, t: u64, x: Digest) -> Digest {
    (0..t).fold(x, |x, i| {
        h.step(
            Tweak {
                key,
                chain,
                step: start + i,
            },
            &x,
        )
    })
}

/// The four tweak fields as little-endian bytes: party, ctx, chain, step.
fn tweak_bytes(tweak: Tweak) -> [u8; 32] {
    let mut t = [0u8; 32];
    t[..8].copy_from_slice(&tweak.key.party.to_le_bytes());
    t[8..16].copy_from_slice(&tweak.key.ctx.to_le_bytes());
    t[16..24].copy_from_slice(&tweak.chain.to_le_bytes());
    t[24..].copy_from_slice(&tweak.step.to_le_bytes());
    t
}

/// Production chain hash: keyed BLAKE3 under a deployment tag over `tweak ‖ x`.
///
/// The 64-byte input is one compression; the tag separates networks that reuse `(party, ctx)`.
pub struct Blake3Hash {
    domain: [u8; 32],
}

impl Blake3Hash {
    pub fn new(domain: [u8; 32]) -> Blake3Hash {
        Blake3Hash { domain }
    }

    /// The deployment tag; `OneTimeKey::derive` binds secret keys to it.
    pub fn domain(&self) -> &[u8; 32] {
        &self.domain
    }
}

impl ChainHash for Blake3Hash {
    fn step(&self, tweak: Tweak, x: &Digest) -> Digest {
        let mut input = [0u8; 64];
        input[..32].copy_from_slice(&tweak_bytes(tweak));
        input[32..].copy_from_slice(x);
        *blake3::keyed_hash(&self.domain, &input).as_bytes()
    }
}

/// Hashes for tests and differential testing only.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use super::{ChainHash, Digest, Tweak, tweak_bytes};

    /// Lean `toyHash`. NOT cryptographic: it is linear and trivially invertible.
    pub struct ToyHash;

    /// 167 is odd, so it is a unit mod 256.
    const INV_167: u8 = {
        let mut i = 1u8;
        while 167u8.wrapping_mul(i) != 1 {
            i += 2;
        }
        i
    };

    impl ToyHash {
        /// The `x` with `step(tweak, x) = y`.
        pub fn invert_step(&self, tweak: Tweak, y: &Digest) -> Digest {
            let t = tweak_bytes(tweak);
            let mut x = [0u8; 32];
            for b in 0..32 {
                x[(b + 1) % 32] =
                    INV_167.wrapping_mul(y[b].wrapping_sub(t[b]).wrapping_sub(b as u8));
            }
            x
        }
    }

    impl ChainHash for ToyHash {
        fn step(&self, tweak: Tweak, x: &Digest) -> Digest {
            let t = tweak_bytes(tweak);
            let mut out = [0u8; 32];
            for (b, o) in out.iter_mut().enumerate() {
                *o = 167u8
                    .wrapping_mul(x[(b + 1) % 32])
                    .wrapping_add(t[b])
                    .wrapping_add(b as u8);
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use std::array::from_fn;

    use super::{testing::ToyHash, *};

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn input(seed: u8) -> Digest {
        from_fn(|i| seed.wrapping_mul(31).wrapping_add(i as u8))
    }

    fn tw(party: u64, ctx: u64, chain: u64, step: u64) -> Tweak {
        Tweak {
            key: KeyId { party, ctx },
            chain,
            step,
        }
    }

    #[test]
    fn blake3_known_answers() {
        let h = Blake3Hash::new([0xA5; 32]);
        for (tweak, seed, expect) in [
            (
                tw(0, 0, 0, 0),
                0u8,
                "d1b343968f07403e88198b21bc0855dc8ebfed05e6a02f9c111ae28471f11809",
            ),
            (
                tw(3, 1 << 40, 2, 254),
                1,
                "fd84cbd68ec7302e1d47df4abdf380ab7fd2de99ed4ddb335d2e1d60777240b0",
            ),
            (
                tw(300, u64::MAX, 17, 4080),
                2,
                "dd45c6971240b5db957172dff1f52cce5f60e77bd28f0e50b52135e4395cf603",
            ),
        ] {
            assert_eq!(hex(&h.step(tweak, &input(seed))), expect);
            // The pinned value equals keyed BLAKE3 of the 32 little-endian tweak bytes ‖ x.
            let mut manual = blake3::Hasher::new_keyed(&[0xA5; 32]);
            for field in [tweak.key.party, tweak.key.ctx, tweak.chain, tweak.step] {
                manual.update(&field.to_le_bytes());
            }
            manual.update(&input(seed));
            assert_eq!(hex(manual.finalize().as_bytes()), expect);
        }
    }

    #[test]
    fn blake3_matches_manual_keyed_hasher() {
        let domain = [0x11; 32];
        let x = input(9);
        let mut hasher = blake3::Hasher::new_keyed(&domain);
        for field in [7u64, 8, 9, 10] {
            hasher.update(&field.to_le_bytes());
        }
        hasher.update(&x);
        assert_eq!(
            Blake3Hash::new(domain).step(tw(7, 8, 9, 10), &x),
            *hasher.finalize().as_bytes()
        );
        assert_ne!(
            Blake3Hash::new([0x12; 32]).step(tw(7, 8, 9, 10), &x),
            Blake3Hash::new(domain).step(tw(7, 8, 9, 10), &x)
        );
    }

    #[test]
    fn toy_hash_inverts() {
        let t = tw(5, 1 << 40, 3, 300);
        let x = input(4);
        assert_eq!(ToyHash.invert_step(t, &ToyHash.step(t, &x)), x);
    }
}
