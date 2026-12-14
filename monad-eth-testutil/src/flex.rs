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

//! The universal transaction vectors that execution generates, for consensus tests: the
//! flexible authentication vectors, built with OpenSSL, and the SENDER vectors.

use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use alloy_eips::eip2718::Decodable2718;
use alloy_primitives::{hex, Address, Bytes, B256};
use monad_eth_block_policy::flex::SharedFlexVerifier;
use monad_transaction::{FlexAuth, TxEnvelope, TxMonad};
use serde_json::Value;

const FLEX_VECTORS: &str =
    include_str!("../../monad-execution/test/data/monad_type40_flex_vectors.json");
const NATIVE_VECTORS: &str =
    include_str!("../../monad-execution/test/data/monad_type40_vectors.json");

/// A universal transaction (0x40) from execution's vector files.
#[derive(Clone, Debug)]
pub struct TxVector {
    pub name: String,
    /// For an invalid flexible authentication vector, the stage that rejects it: `decode`,
    /// `validation` or `authentication`.
    pub stage: Option<String>,
    pub canonical: Bytes,
    /// The declared SENDER, or for an ECDSA vector without one the signer.
    pub sender: Option<Address>,
    pub signing_hash: B256,
    pub hash: B256,
}

impl TxVector {
    fn from_json(value: &Value) -> Self {
        let field = |key: &str| {
            value[key]
                .as_str()
                .unwrap_or_else(|| panic!("vector {key}"))
        };
        let address = |key: &str| {
            value[key]
                .as_str()
                .map(|text| text.parse().expect("address"))
        };
        Self {
            name: field("name").to_owned(),
            stage: value["stage"].as_str().map(str::to_owned),
            canonical: hex::decode(field("canonical")).expect("canonical").into(),
            sender: address("sender").or_else(|| address("declaredSender")),
            signing_hash: field("signingHash").parse().expect("signing hash"),
            hash: field("hash").parse().expect("hash"),
        }
    }

    /// The decoded transaction. Panics for a vector that decoding rejects.
    pub fn tx(&self) -> TxEnvelope {
        TxEnvelope::decode_2718_exact(&self.canonical)
            .unwrap_or_else(|error| panic!("vector {} does not decode: {error}", self.name))
    }
}

fn parse(text: &str, key: &str) -> Vec<TxVector> {
    let json: Value = serde_json::from_str(text).expect("vector file");
    json[key]
        .as_array()
        .expect("vector list")
        .iter()
        .map(TxVector::from_json)
        .collect()
}

/// The chain ID of the flexible authentication vectors.
pub fn flex_vector_chain_id() -> u64 {
    let json: Value = serde_json::from_str(FLEX_VECTORS).expect("vector file");
    json["chainId"].as_u64().expect("chain ID")
}

/// The valid flexible authentication vectors: a transfer, a creation and an access-list
/// transaction for each Level 1 scheme.
pub fn flex_vectors() -> Vec<TxVector> {
    parse(FLEX_VECTORS, "vectors")
}

/// The invalid flexible authentication vectors, each with the stage that rejects it.
pub fn flex_invalid_vectors() -> Vec<TxVector> {
    parse(FLEX_VECTORS, "invalid")
}

/// The valid or invalid flexible authentication vector called `name`.
pub fn flex_vector(name: &str) -> TxVector {
    flex_vectors()
        .into_iter()
        .chain(flex_invalid_vectors())
        .find(|vector| vector.name == name)
        .unwrap_or_else(|| panic!("no flexible authentication vector {name}"))
}

/// The ECDSA-signed native vector called `name`, valid (such as `sender-transfer`) or not
/// (`sender-mismatch`, whose SENDER differs from its signer).
pub fn native_vector(name: &str) -> TxVector {
    parse(NATIVE_VECTORS, "vectors")
        .into_iter()
        .chain(parse(NATIVE_VECTORS, "unauthenticated"))
        .find(|vector| vector.name == name)
        .unwrap_or_else(|| panic!("no native vector {name}"))
}

/// A verifier that accepts exactly the signatures of the valid flexible authentication vectors,
/// for tests that cannot link the shared C++ verifier. Execution's tests check that the shared
/// verifier accepts those signatures and rejects the invalid vectors.
pub fn flex_vector_verifier() -> SharedFlexVerifier {
    let accepted: HashSet<(u8, Vec<u8>, [u8; 32], Vec<u8>)> = flex_vectors()
        .iter()
        .map(|vector| {
            let tx = vector.tx();
            let flex_auth = tx.flex_auth().expect("flexible authentication vector");
            (
                flex_auth.scheme_id,
                flex_auth.pp.to_vec(),
                vector.signing_hash.0,
                flex_auth.auth_data.to_vec(),
            )
        })
        .collect();
    SharedFlexVerifier::new(
        move |scheme_id: u8, pp: &[u8], digest: &[u8; 32], auth_data: &[u8]| {
            accepted.contains(&(scheme_id, pp.to_vec(), *digest, auth_data.to_vec()))
        },
    )
}

/// A placeholder FLEX_AUTH signature over `digest`: the digest repeated to `length` bytes.
fn placeholder_signature(digest: &[u8; 32], length: usize) -> Bytes {
    digest.iter().copied().cycle().take(length).collect()
}

/// A FLEX_AUTH transaction for `scheme_id` with a placeholder key of `key` bytes and a
/// placeholder signature over its signing digest, sent from that key's address. Unlike the
/// vectors, `tx` sets every other field, such as fees that clear the pool's minimum.
/// [`placeholder_flex_verifier`] accepts the signature; any change to the transaction breaks it.
pub fn make_flex_tx(scheme_id: u8, key: u8, tx: TxMonad) -> TxEnvelope {
    let (pp_length, auth_data_length) =
        monad_transaction::flex::scheme_lengths(scheme_id).expect("Level 1 scheme");
    let pp = Bytes::from(vec![key; pp_length]);
    let tx = TxMonad {
        sender: Some(monad_transaction::flex::address(scheme_id, &pp)),
        ..tx
    };
    let digest = tx.flex_signature_hash(scheme_id, &pp);
    tx.into_flex_signed(FlexAuth {
        scheme_id,
        pp,
        auth_data: placeholder_signature(&digest.0, auth_data_length),
    })
    .into()
}

/// A verifier that accepts exactly the placeholder signatures of [`make_flex_tx`].
pub fn placeholder_flex_verifier() -> SharedFlexVerifier {
    SharedFlexVerifier::new(
        |scheme_id: u8, pp: &[u8], digest: &[u8; 32], auth_data: &[u8]| {
            monad_transaction::flex::scheme_lengths(scheme_id).is_some_and(
                |(pp_length, auth_data_length)| {
                    pp.len() == pp_length
                        && auth_data == placeholder_signature(digest, auth_data_length).as_ref()
                },
            )
        },
    )
}

/// `verifier`, counting its verifications.
pub fn counting_verifier(verifier: SharedFlexVerifier) -> (SharedFlexVerifier, Arc<AtomicUsize>) {
    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();
    (
        SharedFlexVerifier::new(
            move |scheme_id: u8, pp: &[u8], digest: &[u8; 32], auth_data: &[u8]| {
                counter.fetch_add(1, Ordering::SeqCst);
                monad_transaction::FlexVerifier::verify(&verifier, scheme_id, pp, digest, auth_data)
            },
        ),
        count,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vectors_decode_with_their_hashes_and_digests() {
        for vector in flex_vectors() {
            let tx = vector.tx();
            assert_eq!(*tx.tx_hash(), vector.hash, "{}", vector.name);
            assert_eq!(tx.signature_hash(), vector.signing_hash, "{}", vector.name);
            assert!(tx.flex_auth().is_some(), "{}", vector.name);
        }
        for vector in flex_invalid_vectors() {
            let decoded = TxEnvelope::decode_2718_exact(&vector.canonical);
            assert_eq!(
                decoded.is_err(),
                vector.stage.as_deref() == Some("decode"),
                "{}",
                vector.name
            );
        }
    }
}
