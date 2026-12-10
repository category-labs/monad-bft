//! Mirrors `Defs/QOTS.lean`: d message chains of length 255, one checksum chain of length 255*d.

use crate::hash::{ChainHash, Digest, KeyId, iter};

/// Chain lengths for a word of length `d`.
pub fn chain_lens(d: usize) -> Vec<u64> {
    let mut lens = vec![255; d];
    lens.push(255 * d as u64);
    lens
}

/// Chain exposures: the word values, then `255*d - Σ a_i`.
pub fn exposures(word: &[u8]) -> Vec<u64> {
    let sum: u64 = word.iter().map(|&v| v as u64).sum();
    let mut e: Vec<u64> = word.iter().map(|&v| v as u64).collect();
    e.push((255 * word.len() as u64).saturating_sub(sum));
    e
}

/// Public key (chain ends). `None` unless `sk` is non-empty (`sk.len() = d + 1`).
pub fn qots_pk<H: ChainHash>(h: &H, key: KeyId, sk: &[Digest]) -> Option<Vec<Digest>> {
    let d = sk.len().checked_sub(1)?;
    let lens = chain_lens(d);
    Some(
        sk.iter()
            .enumerate()
            .map(|(j, x)| iter(h, key, j as u64, 0, lens[j], *x))
            .collect(),
    )
}

/// `None` unless `sk.len() = word.len() + 1`.
pub fn qots_sign<H: ChainHash>(
    h: &H,
    key: KeyId,
    sk: &[Digest],
    word: &[u8],
) -> Option<Vec<Digest>> {
    if sk.len() != word.len() + 1 {
        return None;
    }
    let e = exposures(word);
    Some(
        sk.iter()
            .enumerate()
            .map(|(j, x)| iter(h, key, j as u64, 0, e[j], *x))
            .collect(),
    )
}

pub fn qots_verify<H: ChainHash>(
    h: &H,
    key: KeyId,
    pk: &[Digest],
    word: &[u8],
    sig: &[Digest],
) -> bool {
    let d = word.len();
    if pk.len() != d + 1 || sig.len() != d + 1 {
        return false;
    }
    let e = exposures(word);
    let lens = chain_lens(d);
    (0..=d).all(|j| iter(h, key, j as u64, e[j], lens[j].saturating_sub(e[j]), sig[j]) == pk[j])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Blake3Hash;

    #[test]
    fn blake3_public_key_known_answer() {
        let h = Blake3Hash::new([0x5A; 32]);
        let key = KeyId { party: 2, ctx: 1 };
        let pk = qots_pk(&h, key, &[[1u8; 32], [2u8; 32]]).unwrap();
        let hex = |d: &Digest| d.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(
            hex(&pk[0]),
            "a99573dbfbbf3ab83f22270690375b6961db57f3c60d2d3ffb684970eb991c41"
        );
        assert_eq!(
            hex(&pk[1]),
            "1f44530cf8a97a00e8faab1ac586f78a793c5bb7a427e893af2fef78d1d57f46"
        );
    }

    #[test]
    fn wrong_length_keys_are_rejected() {
        let h = Blake3Hash::new([0; 32]);
        let key = KeyId { party: 0, ctx: 0 };
        assert!(qots_pk(&h, key, &[]).is_none());
        assert!(qots_sign(&h, key, &[[0; 32]], &[1, 2]).is_none());
        assert!(qots_sign(&h, key, &[[0; 32]; 3], &[1]).is_none());
        assert!(qots_sign(&h, key, &[[0; 32]; 2], &[1]).is_some());
    }
}
