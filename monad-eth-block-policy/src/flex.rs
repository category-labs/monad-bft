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

//! The FLEX_AUTH verifier that block validation and the pool share.

use std::sync::Arc;

use monad_transaction::FlexVerifier;

/// A FLEX_AUTH verifier that threads share. Libraries take one from their caller instead of
/// linking the C++ verifier, so that they also build where it is unavailable, such as for
/// `wasm32`: nodes pass `monad_flex_auth::Verifier`. It lives in this crate, which has no C
/// dependency, so that the pool can hold one without linking libsecp256k1.
#[derive(Clone)]
pub struct SharedFlexVerifier(Arc<dyn FlexVerifier + Send + Sync>);

impl SharedFlexVerifier {
    pub fn new(verifier: impl FlexVerifier + Send + Sync + 'static) -> Self {
        Self(Arc::new(verifier))
    }

    /// A verifier that rejects every FLEX_AUTH signature, for tests and mocks that run without
    /// the shared verifier.
    pub fn reject_all() -> Self {
        Self::new(|_: u8, _: &[u8], _: &[u8; 32], _: &[u8]| false)
    }
}

impl FlexVerifier for SharedFlexVerifier {
    fn verify(&self, scheme_id: u8, pp: &[u8], digest: &[u8; 32], auth_data: &[u8]) -> bool {
        self.0.verify(scheme_id, pp, digest, auth_data)
    }
}

impl std::fmt::Debug for SharedFlexVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SharedFlexVerifier")
    }
}
