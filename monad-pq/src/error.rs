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

/// Why a post-quantum operation failed. Each variant names the parameter set
/// it concerns.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PqError {
    /// A seed, or an encoding to decode, has the wrong length.
    #[error("{parameter_set} {what} must be {expected} bytes, not {actual}")]
    InvalidLength {
        parameter_set: &'static str,
        what: &'static str,
        expected: usize,
        actual: usize,
    },

    /// An encoding has the right length but is not valid.
    #[error("invalid {parameter_set} {what}")]
    InvalidEncoding {
        parameter_set: &'static str,
        what: &'static str,
    },

    /// A signature does not verify.
    #[error("{0} signature does not verify")]
    InvalidSignature(&'static str),

    /// Signing failed: the system's random number generator failed, or the
    /// signing loop, which fails with negligible probability, found no
    /// signature.
    #[error("{0} signing failed")]
    SigningFailed(&'static str),

    /// The system could not provide randomness for encapsulation.
    #[error("{0} encapsulation failed")]
    EncapsulationFailed(&'static str),

    /// The ciphertext and decapsulation key use different algorithms.
    #[error("expected {expected} ciphertext, got {actual}")]
    AlgorithmMismatch {
        expected: &'static str,
        actual: &'static str,
    },
}
