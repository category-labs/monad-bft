// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! Post-quantum signatures and key encapsulation for monad nodes.
//!
//! Each type covers every algorithm of its kind and says which one it holds,
//! so code that uses these keys handles any algorithm the same way, and
//! supporting another algorithm adds a variant rather than new types. A key
//! only ever verifies signatures, or decapsulates ciphertexts, of its own
//! algorithm. Which library implements an algorithm is private to this crate.
//!
//! The first algorithms are ML-DSA-65 (FIPS 204) for signatures and
//! ML-KEM-768 (FIPS 203) for key encapsulation, both NIST security category
//! 3, implemented by the RustCrypto `ml-dsa` and `ml-kem` crates. Private keys
//! are made only from seeds, as both standards define, so that a node's keys
//! can be derived from the post-quantum root of its keystore.
//!
//! Nothing here fixes a wire format. Each value converts to and from the
//! encoding its standard defines, and a protocol that carries one decides how
//! to say which algorithm it is.

mod error;
mod kem;
mod signature;

use std::fmt;

pub use error::PqError;
pub use kem::{Ciphertext, DecapsulationKey, EncapsulationKey, KemAlgorithm, SharedSecret};
pub use signature::{Signature, SignatureAlgorithm, SigningKey, VerifyingKey};

/// What a signature or KEM algorithm says about itself.
pub trait PqAlgorithm: Copy + fmt::Debug + fmt::Display {
    /// The scheme, as its standard names it, e.g. `ML-DSA`.
    fn scheme(self) -> &'static str;

    /// The parameter set, as its standard names it, e.g. `ML-DSA-65`.
    fn parameter_set(self) -> &'static str;

    /// The length of the seed that a private key is made from.
    fn seed_len(self) -> usize;
}

/// Fails unless `actual` is `expected`.
fn check_len(
    algorithm: impl PqAlgorithm,
    what: &'static str,
    expected: usize,
    actual: usize,
) -> Result<(), PqError> {
    if actual == expected {
        Ok(())
    } else {
        Err(PqError::InvalidLength {
            parameter_set: algorithm.parameter_set(),
            what,
            expected,
            actual,
        })
    }
}
