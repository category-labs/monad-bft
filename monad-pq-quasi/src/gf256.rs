//! Mirrors the GF(2^8) part of `Defs/GF256.lean` (AES polynomial 0x11B).

use std::ops::{Add, Mul};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Gf256(pub u8);

impl Gf256 {
    pub const ZERO: Gf256 = Gf256(0);
    pub const ONE: Gf256 = Gf256(1);
}

/// Lean `GF256.xtime`: multiply by x and reduce.
fn xtime(a: u16) -> u16 {
    let b = a << 1;
    if b >= 256 { b ^ 0x11B } else { b }
}

/// Lean `GF256.add`.
impl Add for Gf256 {
    type Output = Gf256;

    // Addition in GF(2^8) is XOR.
    #[allow(clippy::suspicious_arithmetic_impl)]
    fn add(self, rhs: Gf256) -> Gf256 {
        Gf256(self.0 ^ rhs.0)
    }
}

/// Lean `GF256.mul` (shift-and-add, reduce by 0x11B).
impl Mul for Gf256 {
    type Output = Gf256;

    fn mul(self, rhs: Gf256) -> Gf256 {
        let (mut a, mut b, mut acc) = (self.0 as u16, rhs.0 as u16, 0u16);
        for _ in 0..8 {
            if b % 2 == 1 {
                acc ^= a;
            }
            a = xtime(a);
            b >>= 1;
        }
        Gf256(acc as u8)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aes_known_products() {
        assert_eq!(Gf256(0x57) * Gf256(0x83), Gf256(0xC1));
        assert_eq!(Gf256(0x57) * Gf256(0x13), Gf256(0xFE));
    }

    #[test]
    fn field_laws_hold_exhaustively() {
        // The multiplication table, built from `Mul`, makes the 2^24 triples cheap.
        let mul: Vec<u8> = (0..=255u8)
            .flat_map(|a| (0..=255u8).map(move |b| (Gf256(a) * Gf256(b)).0))
            .collect();
        let m = |a: u8, b: u8| mul[a as usize * 256 + b as usize];
        for a in 0..=255u8 {
            assert_eq!(m(a, 1), a);
            assert_eq!(m(a, 0), 0);
            assert!(
                (a == 0) || (0..=255u8).any(|b| m(a, b) == 1),
                "no inverse of {a}"
            );
            for b in 0..=255u8 {
                assert_eq!(m(a, b), m(b, a));
                assert!(m(a, b) != 0 || a == 0 || b == 0, "zero divisors {a} {b}");
                for c in 0..=255u8 {
                    assert_eq!(m(m(a, b), c), m(a, m(b, c)), "assoc {a} {b} {c}");
                    assert_eq!(m(a, b ^ c), m(a, b) ^ m(a, c), "distrib {a} {b} {c}");
                }
            }
        }
    }
}
