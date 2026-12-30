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

//! Random inputs for tests. Tests use random passwords, salts and secrets,
//! except for known-answer tests: a fixed value would test nothing more, and
//! code scanners report every constant that is used as a password or salt.

use std::sync::OnceLock;

use rand::{distributions::Standard, rngs::OsRng, Rng};

/// `len` random bytes. They come from an iterator rather than by filling a
/// zeroed buffer, since a scanner would trace the result back to the zeros.
pub(crate) fn random_secret(len: usize) -> Vec<u8> {
    OsRng.sample_iter(Standard).take(len).collect()
}

/// `N` random bytes: see [random_secret].
pub(crate) fn random_bytes<const N: usize>() -> [u8; N] {
    random_secret(N).try_into().unwrap()
}

/// A new random password.
pub(crate) fn random_password() -> String {
    hex::encode(random_bytes::<16>())
}

/// The password of the keystores that tests write: random, but the same for
/// the whole run.
pub(crate) fn test_password() -> &'static str {
    static PASSWORD: OnceLock<String> = OnceLock::new();
    PASSWORD.get_or_init(random_password)
}
