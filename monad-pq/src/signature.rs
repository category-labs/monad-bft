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

use std::{fmt, sync::Arc};

use ml_dsa::{common::getrandom::SysRng, EncodedVerifyingKey, ExpandedSigningKey, MlDsa65};
use monad_crypto::signing_domain::SigningDomain;
use zeroize::Zeroizing;

use crate::{check_len, PqAlgorithm, PqError};

/// A post-quantum signature algorithm: a scheme and one of its parameter
/// sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum SignatureAlgorithm {
    /// ML-DSA-65 (FIPS 204), NIST security category 3.
    MlDsa65,
}

impl SignatureAlgorithm {
    /// Every supported signature algorithm.
    pub const ALL: &'static [Self] = &[Self::MlDsa65];

    /// The length of a verifying key's encoding.
    pub fn verifying_key_len(self) -> usize {
        match self {
            Self::MlDsa65 => 1952,
        }
    }

    /// The exact length of a signature. Each supported parameter set uses
    /// one fixed-length encoding, so the parser can frame it before decoding.
    pub fn signature_len(self) -> usize {
        match self {
            Self::MlDsa65 => 3309,
        }
    }
}

impl PqAlgorithm for SignatureAlgorithm {
    fn scheme(self) -> &'static str {
        match self {
            Self::MlDsa65 => "ML-DSA",
        }
    }

    fn parameter_set(self) -> &'static str {
        match self {
            Self::MlDsa65 => "ML-DSA-65",
        }
    }

    fn seed_len(self) -> usize {
        match self {
            Self::MlDsa65 => 32,
        }
    }
}

impl fmt::Display for SignatureAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.parameter_set())
    }
}

/// A private key for signing, made from a seed. Its secrets are zeroized
/// when it is dropped.
pub struct SigningKey(SigningKeyInner);

enum SigningKeyInner {
    MlDsa65 {
        key: Box<ExpandedSigningKey<MlDsa65>>,
        verifying_key: VerifyingKey,
    },
}

impl SigningKey {
    /// Makes `algorithm`'s key from `seed` with its standard's deterministic
    /// key generation: for ML-DSA, ML-DSA.KeyGen_internal (FIPS 204,
    /// Algorithm 6) with `seed` as ξ.
    pub fn from_seed(algorithm: SignatureAlgorithm, seed: &[u8]) -> Result<Self, PqError> {
        check_len(algorithm, "seed", algorithm.seed_len(), seed.len())?;
        Ok(Self(match algorithm {
            SignatureAlgorithm::MlDsa65 => {
                let seed =
                    Zeroizing::new(ml_dsa::Seed::try_from(seed).expect("the length was checked"));
                let key = Box::new(ExpandedSigningKey::<MlDsa65>::from_seed(&seed));
                let verifying_key =
                    VerifyingKey(VerifyingKeyInner::MlDsa65(Arc::new(key.verifying_key())));
                SigningKeyInner::MlDsa65 { key, verifying_key }
            }
        }))
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        match self.0 {
            SigningKeyInner::MlDsa65 { .. } => SignatureAlgorithm::MlDsa65,
        }
    }

    /// Shares the expanded public key without retaining the private key.
    pub fn verifying_key(&self) -> VerifyingKey {
        match &self.0 {
            SigningKeyInner::MlDsa65 { verifying_key, .. } => verifying_key.clone(),
        }
    }

    /// Signs `msg` in the signing domain `SD`. The domain's prefix is the
    /// signature's context string, which ML-DSA signs along with the message
    /// but apart from it, so a signature made in one domain never verifies in
    /// another.
    ///
    /// Signing is hedged, as FIPS 204 recommends: each signature mixes in
    /// fresh randomness from the system, so signing the same message twice
    /// gives two different signatures.
    pub fn sign<SD: SigningDomain>(&self, msg: &[u8]) -> Result<Signature, PqError> {
        match &self.0 {
            SigningKeyInner::MlDsa65 { key, .. } => key
                .sign_randomized(msg, SD::PREFIX, &mut SysRng)
                .map(|signature| Signature(SignatureInner::MlDsa65(Box::new(signature))))
                .map_err(|_| PqError::SigningFailed(self.algorithm().parameter_set())),
        }
    }
}

impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SigningKey")
            .field(&self.algorithm())
            .finish()
    }
}

/// A public key that verifies a [SigningKey]'s signatures.
#[derive(Clone, PartialEq)]
pub struct VerifyingKey(VerifyingKeyInner);

#[derive(Clone, PartialEq)]
enum VerifyingKeyInner {
    MlDsa65(Arc<ml_dsa::VerifyingKey<MlDsa65>>),
}

impl Eq for VerifyingKey {}

impl VerifyingKey {
    /// Decodes `algorithm`'s verifying key from the encoding its standard
    /// defines: for ML-DSA, pkEncode (FIPS 204, Algorithm 22).
    pub fn from_bytes(algorithm: SignatureAlgorithm, bytes: &[u8]) -> Result<Self, PqError> {
        check_len(
            algorithm,
            "verifying key",
            algorithm.verifying_key_len(),
            bytes.len(),
        )?;
        Ok(Self(match algorithm {
            SignatureAlgorithm::MlDsa65 => {
                // every byte string of the right length is a valid encoding
                let encoded = EncodedVerifyingKey::<MlDsa65>::try_from(bytes)
                    .expect("the length was checked");
                VerifyingKeyInner::MlDsa65(Arc::new(ml_dsa::VerifyingKey::decode(&encoded)))
            }
        }))
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        match self.0 {
            VerifyingKeyInner::MlDsa65(_) => SignatureAlgorithm::MlDsa65,
        }
    }

    /// The encoding its standard defines.
    pub fn to_bytes(&self) -> Vec<u8> {
        match &self.0 {
            VerifyingKeyInner::MlDsa65(key) => key.encode().to_vec(),
        }
    }

    /// Checks that `signature` is this key's signature of `msg` in the
    /// signing domain `SD`.
    pub fn verify<SD: SigningDomain>(
        &self,
        msg: &[u8],
        signature: &Signature,
    ) -> Result<(), PqError> {
        let valid = match (&self.0, &signature.0) {
            (VerifyingKeyInner::MlDsa65(key), SignatureInner::MlDsa65(signature)) => {
                key.verify_with_context(msg, SD::PREFIX, signature)
            }
        };
        if valid {
            Ok(())
        } else {
            Err(PqError::InvalidSignature(self.algorithm().parameter_set()))
        }
    }
}

impl fmt::Debug for VerifyingKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("VerifyingKey")
            .field(&self.algorithm())
            .finish()
    }
}

/// A signature made by a [SigningKey].
#[derive(Clone, PartialEq)]
pub struct Signature(SignatureInner);

#[derive(Clone, PartialEq)]
enum SignatureInner {
    MlDsa65(Box<ml_dsa::Signature<MlDsa65>>),
}

impl Eq for Signature {}

impl Signature {
    /// Decodes `algorithm`'s signature from the encoding its standard
    /// defines: for ML-DSA, sigEncode (FIPS 204, Algorithm 26). Fails on an
    /// encoding that the standard's decoding rejects, such as a malformed
    /// hint.
    pub fn from_bytes(algorithm: SignatureAlgorithm, bytes: &[u8]) -> Result<Self, PqError> {
        check_len(
            algorithm,
            "signature",
            algorithm.signature_len(),
            bytes.len(),
        )?;
        let invalid = PqError::InvalidEncoding {
            parameter_set: algorithm.parameter_set(),
            what: "signature",
        };
        Ok(Self(match algorithm {
            SignatureAlgorithm::MlDsa65 => SignatureInner::MlDsa65(Box::new(
                ml_dsa::Signature::<MlDsa65>::try_from(bytes).map_err(|_| invalid)?,
            )),
        }))
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        match self.0 {
            SignatureInner::MlDsa65(_) => SignatureAlgorithm::MlDsa65,
        }
    }

    /// The encoding its standard defines.
    pub fn to_bytes(&self) -> Vec<u8> {
        match &self.0 {
            SignatureInner::MlDsa65(signature) => signature.encode().to_vec(),
        }
    }
}

impl fmt::Debug for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Signature").field(&self.algorithm()).finish()
    }
}

#[cfg(test)]
mod tests {
    use monad_crypto::signing_domain::{ConsensusMessage, Vote};
    use serde_json::Value;

    use super::*;

    const ML_DSA_65: SignatureAlgorithm = SignatureAlgorithm::MlDsa65;

    fn vector(name: &str) -> Vec<u8> {
        let vectors: Value =
            serde_json::from_str(include_str!("../testdata/ml_dsa_65.json")).unwrap();
        hex::decode(vectors[name].as_str().unwrap()).unwrap()
    }

    fn key(seed_byte: u8) -> SigningKey {
        SigningKey::from_seed(ML_DSA_65, &[seed_byte; 32]).unwrap()
    }

    // From OpenSSL 3.5.5 (testdata/ml_dsa_65.json): the key from the seed,
    // and a deterministic signature whose context string is the
    // ConsensusMessage domain's prefix.
    #[test]
    fn test_openssl_vector() {
        let key = SigningKey::from_seed(ML_DSA_65, &vector("seed")).unwrap();
        let verifying_key = key.verifying_key();
        assert_eq!(verifying_key.to_bytes(), vector("public_key"));
        assert_eq!(
            VerifyingKey::from_bytes(ML_DSA_65, &vector("public_key")).unwrap(),
            verifying_key
        );

        assert_eq!(vector("context"), ConsensusMessage::PREFIX);
        let message = vector("message");
        let signature = Signature::from_bytes(ML_DSA_65, &vector("signature")).unwrap();
        assert_eq!(signature.to_bytes(), vector("signature"));
        verifying_key
            .verify::<ConsensusMessage>(&message, &signature)
            .unwrap();
        // the context string is signed
        assert_eq!(
            verifying_key.verify::<Vote>(&message, &signature),
            Err(PqError::InvalidSignature("ML-DSA-65"))
        );
    }

    #[test]
    fn test_sign_and_verify() {
        let key = key(1);
        let verifying_key = key.verifying_key();
        let message = b"a message";
        let signature = key.sign::<ConsensusMessage>(message).unwrap();
        assert_eq!(signature.algorithm(), ML_DSA_65);
        verifying_key
            .verify::<ConsensusMessage>(message, &signature)
            .unwrap();
        let decoded = Signature::from_bytes(ML_DSA_65, &signature.to_bytes()).unwrap();
        assert_eq!(decoded, signature);

        // hedged: signing again gives another signature, which also verifies
        let again = key.sign::<ConsensusMessage>(message).unwrap();
        assert_ne!(again, signature);
        verifying_key
            .verify::<ConsensusMessage>(message, &again)
            .unwrap();

        let rejected = Err(PqError::InvalidSignature("ML-DSA-65"));
        assert_eq!(verifying_key.verify::<Vote>(message, &signature), rejected);
        assert_eq!(
            verifying_key.verify::<ConsensusMessage>(b"another message", &signature),
            rejected
        );
        assert_eq!(
            self::key(2)
                .verifying_key()
                .verify::<ConsensusMessage>(message, &signature),
            rejected
        );
    }

    #[test]
    fn test_changed_signature_fails() {
        let verifying_key = VerifyingKey::from_bytes(ML_DSA_65, &vector("public_key")).unwrap();
        let message = vector("message");
        let bytes = vector("signature");
        let (mut undecodable, mut unverifiable) = (0, 0);
        for i in 0..bytes.len() {
            let mut changed = bytes.clone();
            changed[i] ^= 1 << (i % 8);
            match Signature::from_bytes(ML_DSA_65, &changed) {
                Ok(signature) => {
                    assert_eq!(
                        verifying_key.verify::<ConsensusMessage>(&message, &signature),
                        Err(PqError::InvalidSignature("ML-DSA-65")),
                        "byte {i}"
                    );
                    unverifiable += 1;
                }
                Err(err) => {
                    assert_eq!(
                        err,
                        PqError::InvalidEncoding {
                            parameter_set: "ML-DSA-65",
                            what: "signature"
                        },
                        "byte {i}"
                    );
                    undecodable += 1;
                }
            }
        }
        // both checks are reached: the hint's encoding is checked on decoding
        assert!(undecodable > 0 && unverifiable > 0);
    }

    #[test]
    fn test_verifying_key_shares_precomputation() {
        let key = key(1);
        let VerifyingKeyInner::MlDsa65(first) = key.verifying_key().0;
        let VerifyingKeyInner::MlDsa65(second) = key.verifying_key().0;
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[test]
    fn test_keys_depend_only_on_the_seed() {
        assert_eq!(key(1).verifying_key(), key(1).verifying_key());
        assert_ne!(key(1).verifying_key(), key(2).verifying_key());
    }

    #[test]
    fn test_lengths_are_checked() {
        for len in [0, 31, 33, 64] {
            assert_eq!(
                SigningKey::from_seed(ML_DSA_65, &vec![0; len]).unwrap_err(),
                PqError::InvalidLength {
                    parameter_set: "ML-DSA-65",
                    what: "seed",
                    expected: 32,
                    actual: len
                }
            );
        }
        assert_eq!(
            VerifyingKey::from_bytes(ML_DSA_65, &[0; 1951]).unwrap_err(),
            PqError::InvalidLength {
                parameter_set: "ML-DSA-65",
                what: "verifying key",
                expected: 1952,
                actual: 1951
            }
        );
        assert_eq!(
            Signature::from_bytes(ML_DSA_65, &[0; 3310]).unwrap_err(),
            PqError::InvalidLength {
                parameter_set: "ML-DSA-65",
                what: "signature",
                expected: 3309,
                actual: 3310
            }
        );
    }

    #[test]
    fn test_algorithms_describe_their_encodings() {
        for &algorithm in SignatureAlgorithm::ALL {
            let key = SigningKey::from_seed(algorithm, &vec![7; algorithm.seed_len()]).unwrap();
            assert_eq!(key.algorithm(), algorithm);
            let verifying_key = key.verifying_key();
            assert_eq!(verifying_key.algorithm(), algorithm);
            assert_eq!(
                verifying_key.to_bytes().len(),
                algorithm.verifying_key_len()
            );
            let signature = key.sign::<ConsensusMessage>(b"").unwrap();
            assert_eq!(signature.to_bytes().len(), algorithm.signature_len());
            assert_eq!(algorithm.to_string(), algorithm.parameter_set());
            assert!(algorithm.parameter_set().starts_with(algorithm.scheme()));
        }
        assert_eq!(ML_DSA_65.scheme(), "ML-DSA");
        assert_eq!(ML_DSA_65.parameter_set(), "ML-DSA-65");
    }

    #[test]
    fn test_keys_are_send_and_sync() {
        fn send_and_sync<T: Send + Sync>() {}
        send_and_sync::<SigningKey>();
        send_and_sync::<VerifyingKey>();
        send_and_sync::<Signature>();
    }
}
