//! Mirrors `horner`, `encode`, `points` in `Defs/GF256.lean`.

use crate::gf256::Gf256;

/// Evaluate the polynomial with coefficients `msg` (constant term first) at `x`.
pub fn horner(msg: &[Gf256], x: Gf256) -> Gf256 {
    msg.iter().rev().fold(Gf256::ZERO, |acc, &c| c + x * acc)
}

/// Non-systematic Reed–Solomon: evaluate `msg` at the points `0..len`. Requires `len <= 256`.
pub fn encode(msg: &[Gf256], len: usize) -> Vec<Gf256> {
    // Lean `points` wraps j mod 256; the truncation mirrors it.
    (0..len)
        .map(|j| horner(msg, Gf256((j % 256) as u8)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_and_linear() {
        let enc = encode(&[Gf256(7)], 4);
        assert!(enc.iter().all(|&v| v == Gf256(7)));
        let enc = encode(&[Gf256(1), Gf256(1)], 3);
        assert_eq!(enc, vec![Gf256(1), Gf256(0), Gf256(3)]);
    }
}
