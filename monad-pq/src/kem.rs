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

use ml_kem::{
    kem::common::getrandom, ml_kem_768, Decapsulate, DecapsulationKey768, EncapsulationKey768,
    KeyExport,
};
use zeroize::{Zeroize, Zeroizing};

use crate::{check_len, PqAlgorithm, PqError};

/// A post-quantum key encapsulation mechanism (KEM): a scheme and one of its
/// parameter sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum KemAlgorithm {
    /// ML-KEM-768 (FIPS 203), NIST security category 3.
    MlKem768,
}

impl KemAlgorithm {
    /// Every supported KEM.
    pub const ALL: &'static [Self] = &[Self::MlKem768];

    /// The length of an encapsulation key's encoding.
    pub fn encapsulation_key_len(self) -> usize {
        match self {
            Self::MlKem768 => 1184,
        }
    }

    /// The length of a ciphertext's encoding.
    pub fn ciphertext_len(self) -> usize {
        match self {
            Self::MlKem768 => 1088,
        }
    }

    /// The length of a shared secret.
    pub fn shared_secret_len(self) -> usize {
        match self {
            Self::MlKem768 => 32,
        }
    }
}

impl PqAlgorithm for KemAlgorithm {
    fn scheme(self) -> &'static str {
        match self {
            Self::MlKem768 => "ML-KEM",
        }
    }

    fn parameter_set(self) -> &'static str {
        match self {
            Self::MlKem768 => "ML-KEM-768",
        }
    }

    fn seed_len(self) -> usize {
        match self {
            Self::MlKem768 => 64,
        }
    }
}

impl fmt::Display for KemAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.parameter_set())
    }
}

/// A private key for decapsulating, made from a seed. Its secrets are
/// zeroized when it is dropped.
pub struct DecapsulationKey(DecapsulationKeyInner);

enum DecapsulationKeyInner {
    MlKem768 {
        key: Box<DecapsulationKey768>,
        encapsulation_key: EncapsulationKey,
    },
}

impl DecapsulationKey {
    /// Makes `algorithm`'s key from `seed` with its standard's deterministic
    /// key generation: for ML-KEM, ML-KEM.KeyGen_internal (FIPS 203,
    /// Algorithm 16) with `seed` as d || z.
    pub fn from_seed(algorithm: KemAlgorithm, seed: &[u8]) -> Result<Self, PqError> {
        check_len(algorithm, "seed", algorithm.seed_len(), seed.len())?;
        Ok(Self(match algorithm {
            KemAlgorithm::MlKem768 => {
                let seed =
                    Zeroizing::new(ml_kem::Seed::try_from(seed).expect("the length was checked"));
                let key = Box::new(DecapsulationKey768::from_seed(*seed));
                // Share only the public half. A peer retaining the public key
                // must not keep the decapsulation key alive after retirement.
                let encapsulation_key = EncapsulationKey(EncapsulationKeyInner::MlKem768(
                    Arc::new(key.encapsulation_key().clone()),
                ));
                DecapsulationKeyInner::MlKem768 {
                    key,
                    encapsulation_key,
                }
            }
        }))
    }

    pub fn algorithm(&self) -> KemAlgorithm {
        match self.0 {
            DecapsulationKeyInner::MlKem768 { .. } => KemAlgorithm::MlKem768,
        }
    }

    pub fn encapsulation_key(&self) -> EncapsulationKey {
        match &self.0 {
            DecapsulationKeyInner::MlKem768 {
                encapsulation_key, ..
            } => encapsulation_key.clone(),
        }
    }

    /// The shared secret that `ciphertext` holds for this key.
    ///
    /// A different algorithm is an error. For ML-KEM, as FIPS 203 specifies,
    /// a ciphertext of the right algorithm that was not made for this key, or
    /// was changed, gives an unrelated secret rather than an error (implicit
    /// rejection). Only the protocol's use of the secret can show that it is
    /// not the sender's.
    pub fn decapsulate(&self, ciphertext: &Ciphertext) -> Result<SharedSecret, PqError> {
        match (&self.0, &ciphertext.0) {
            (
                DecapsulationKeyInner::MlKem768 { key, .. },
                CiphertextInner::MlKem768(ciphertext),
            ) => {
                let mut secret = key.decapsulate(ciphertext);
                let shared = SharedSecret::new(&secret);
                secret.zeroize();
                Ok(shared)
            }
            #[allow(unreachable_patterns)] // reachable with a second KEM
            _ => Err(PqError::AlgorithmMismatch {
                expected: self.algorithm().parameter_set(),
                actual: ciphertext.algorithm().parameter_set(),
            }),
        }
    }
}

impl fmt::Debug for DecapsulationKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("DecapsulationKey")
            .field(&self.algorithm())
            .finish()
    }
}

/// A public key to encapsulate shared secrets to, for its
/// [DecapsulationKey].
#[derive(Clone, PartialEq, Eq)]
pub struct EncapsulationKey(EncapsulationKeyInner);

#[derive(Clone, PartialEq, Eq)]
enum EncapsulationKeyInner {
    MlKem768(Arc<EncapsulationKey768>),
}

impl EncapsulationKey {
    /// Decodes `algorithm`'s encapsulation key from the encoding its
    /// standard defines, with the checks the standard requires: for ML-KEM,
    /// the modulus check of FIPS 203 section 7.2, which rejects a key whose
    /// coefficients are not all reduced.
    pub fn from_bytes(algorithm: KemAlgorithm, bytes: &[u8]) -> Result<Self, PqError> {
        check_len(
            algorithm,
            "encapsulation key",
            algorithm.encapsulation_key_len(),
            bytes.len(),
        )?;
        let invalid = PqError::InvalidEncoding {
            parameter_set: algorithm.parameter_set(),
            what: "encapsulation key",
        };
        Ok(Self(match algorithm {
            KemAlgorithm::MlKem768 => {
                let encoded = ml_kem::Key::<EncapsulationKey768>::try_from(bytes)
                    .expect("the length was checked");
                EncapsulationKeyInner::MlKem768(Arc::new(
                    EncapsulationKey768::new(&encoded).map_err(|_| invalid)?,
                ))
            }
        }))
    }

    pub fn algorithm(&self) -> KemAlgorithm {
        match self.0 {
            EncapsulationKeyInner::MlKem768(_) => KemAlgorithm::MlKem768,
        }
    }

    /// The encoding its standard defines.
    pub fn to_bytes(&self) -> Vec<u8> {
        match &self.0 {
            EncapsulationKeyInner::MlKem768(key) => key.to_bytes().to_vec(),
        }
    }

    /// Makes a fresh shared secret for this key's holder, and the ciphertext
    /// that carries it. Fails if the system cannot supply fresh randomness.
    pub fn encapsulate(&self) -> Result<(Ciphertext, SharedSecret), PqError> {
        self.encapsulate_with(getrandom::fill)
    }

    fn encapsulate_with(
        &self,
        fill: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
    ) -> Result<(Ciphertext, SharedSecret), PqError> {
        match &self.0 {
            EncapsulationKeyInner::MlKem768(key) => {
                // RustCrypto's encapsulate() unwraps RNG errors. Supply the
                // same fresh 32 random bytes ourselves so failure propagates.
                let mut m = Zeroizing::new(ml_kem::B32::default());
                fill(m.as_mut_slice())
                    .map_err(|_| PqError::EncapsulationFailed(self.algorithm().parameter_set()))?;
                let (ciphertext, mut secret) = key.encapsulate_deterministic(&m);
                let shared = SharedSecret::new(&secret);
                secret.zeroize();
                Ok((
                    Ciphertext(CiphertextInner::MlKem768(Box::new(ciphertext))),
                    shared,
                ))
            }
        }
    }
}

impl fmt::Debug for EncapsulationKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("EncapsulationKey")
            .field(&self.algorithm())
            .finish()
    }
}

/// The ciphertext that carries a shared secret to a [DecapsulationKey].
#[derive(Clone, PartialEq, Eq)]
pub struct Ciphertext(CiphertextInner);

#[derive(Clone, PartialEq, Eq)]
enum CiphertextInner {
    MlKem768(Box<ml_kem_768::Ciphertext>),
}

impl Ciphertext {
    /// Decodes `algorithm`'s ciphertext from the encoding its standard
    /// defines. For ML-KEM every byte string of the right length is one.
    pub fn from_bytes(algorithm: KemAlgorithm, bytes: &[u8]) -> Result<Self, PqError> {
        check_len(
            algorithm,
            "ciphertext",
            algorithm.ciphertext_len(),
            bytes.len(),
        )?;
        Ok(Self(match algorithm {
            KemAlgorithm::MlKem768 => CiphertextInner::MlKem768(Box::new(
                ml_kem_768::Ciphertext::try_from(bytes).expect("the length was checked"),
            )),
        }))
    }

    pub fn algorithm(&self) -> KemAlgorithm {
        match self.0 {
            CiphertextInner::MlKem768(_) => KemAlgorithm::MlKem768,
        }
    }

    /// The encoding its standard defines.
    pub fn to_bytes(&self) -> Vec<u8> {
        match &self.0 {
            CiphertextInner::MlKem768(ciphertext) => ciphertext.to_vec(),
        }
    }
}

impl fmt::Debug for Ciphertext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Ciphertext")
            .field(&self.algorithm())
            .finish()
    }
}

/// A secret that encapsulating and decapsulating both give. It is zeroized
/// when it is dropped.
pub struct SharedSecret(Zeroizing<Vec<u8>>);

impl SharedSecret {
    fn new(bytes: &[u8]) -> Self {
        Self(Zeroizing::new(bytes.to_vec()))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for SharedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SharedSecret(..)")
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    const ML_KEM_768: KemAlgorithm = KemAlgorithm::MlKem768;

    fn vector(name: &str) -> Vec<u8> {
        let vectors: Value =
            serde_json::from_str(include_str!("../testdata/ml_kem_768.json")).unwrap();
        hex::decode(vectors[name].as_str().unwrap()).unwrap()
    }

    fn key(seed_byte: u8) -> DecapsulationKey {
        DecapsulationKey::from_seed(ML_KEM_768, &[seed_byte; 64]).unwrap()
    }

    // From OpenSSL 3.5.5 (testdata/ml_kem_768.json): the key from the seed,
    // and an encapsulation to it.
    #[test]
    fn test_openssl_vector() {
        let key = DecapsulationKey::from_seed(ML_KEM_768, &vector("seed")).unwrap();
        let encapsulation_key = key.encapsulation_key();
        assert_eq!(encapsulation_key.to_bytes(), vector("encapsulation_key"));
        assert_eq!(
            EncapsulationKey::from_bytes(ML_KEM_768, &vector("encapsulation_key")).unwrap(),
            encapsulation_key
        );

        let ciphertext = Ciphertext::from_bytes(ML_KEM_768, &vector("ciphertext")).unwrap();
        assert_eq!(ciphertext.to_bytes(), vector("ciphertext"));
        assert_eq!(
            key.decapsulate(&ciphertext).unwrap().as_bytes(),
            vector("shared_secret")
        );
    }

    #[test]
    fn test_encapsulation_key_shares_precomputation() {
        let key = key(1);
        let EncapsulationKeyInner::MlKem768(first) = key.encapsulation_key().0;
        let EncapsulationKeyInner::MlKem768(second) = key.encapsulation_key().0;
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[test]
    fn test_encapsulation_rng_failure() {
        let err = key(1)
            .encapsulation_key()
            .encapsulate_with(|_| Err(getrandom::Error::UNSUPPORTED))
            .unwrap_err();
        assert_eq!(err, PqError::EncapsulationFailed("ML-KEM-768"));
    }

    #[test]
    fn test_encapsulate_and_decapsulate() {
        let key = key(1);
        let encapsulation_key = key.encapsulation_key();
        let (ciphertext, secret) = encapsulation_key.encapsulate().unwrap();
        assert_eq!(ciphertext.algorithm(), ML_KEM_768);
        assert_eq!(
            key.decapsulate(&ciphertext).unwrap().as_bytes(),
            secret.as_bytes()
        );
        let decoded = Ciphertext::from_bytes(ML_KEM_768, &ciphertext.to_bytes()).unwrap();
        assert_eq!(decoded, ciphertext);

        // each encapsulation is fresh
        let (other_ciphertext, other_secret) = encapsulation_key.encapsulate().unwrap();
        assert_ne!(other_ciphertext, ciphertext);
        assert_ne!(other_secret.as_bytes(), secret.as_bytes());

        // implicit rejection: another key, or a changed ciphertext, gives an
        // unrelated secret rather than an error
        assert_ne!(
            self::key(2).decapsulate(&ciphertext).unwrap().as_bytes(),
            secret.as_bytes()
        );
        let mut changed = ciphertext.to_bytes();
        changed[0] ^= 1;
        let changed = Ciphertext::from_bytes(ML_KEM_768, &changed).unwrap();
        assert_ne!(
            key.decapsulate(&changed).unwrap().as_bytes(),
            secret.as_bytes()
        );
    }

    #[test]
    fn test_encapsulation_keys_are_checked() {
        // the first coefficient is 12 bits, here 0xfff: not reduced mod 3329
        let mut bytes = vector("encapsulation_key");
        bytes[0] = 0xff;
        bytes[1] |= 0x0f;
        assert_eq!(
            EncapsulationKey::from_bytes(ML_KEM_768, &bytes).unwrap_err(),
            PqError::InvalidEncoding {
                parameter_set: "ML-KEM-768",
                what: "encapsulation key"
            }
        );
        // 3328, the largest reduced coefficient, is accepted
        bytes[0] = 0x00;
        bytes[1] = (bytes[1] & 0xf0) | 0x0d;
        EncapsulationKey::from_bytes(ML_KEM_768, &bytes).unwrap();
    }

    #[test]
    fn test_keys_depend_only_on_the_seed() {
        assert_eq!(key(1).encapsulation_key(), key(1).encapsulation_key());
        assert_ne!(key(1).encapsulation_key(), key(2).encapsulation_key());
    }

    #[test]
    fn test_lengths_are_checked() {
        for len in [0, 32, 63, 65] {
            assert_eq!(
                DecapsulationKey::from_seed(ML_KEM_768, &vec![0; len]).unwrap_err(),
                PqError::InvalidLength {
                    parameter_set: "ML-KEM-768",
                    what: "seed",
                    expected: 64,
                    actual: len
                }
            );
        }
        assert_eq!(
            EncapsulationKey::from_bytes(ML_KEM_768, &[0; 1185]).unwrap_err(),
            PqError::InvalidLength {
                parameter_set: "ML-KEM-768",
                what: "encapsulation key",
                expected: 1184,
                actual: 1185
            }
        );
        assert_eq!(
            Ciphertext::from_bytes(ML_KEM_768, &[0; 1087]).unwrap_err(),
            PqError::InvalidLength {
                parameter_set: "ML-KEM-768",
                what: "ciphertext",
                expected: 1088,
                actual: 1087
            }
        );
    }

    #[test]
    fn test_algorithms_describe_their_encodings() {
        for &algorithm in KemAlgorithm::ALL {
            let key =
                DecapsulationKey::from_seed(algorithm, &vec![7; algorithm.seed_len()]).unwrap();
            assert_eq!(key.algorithm(), algorithm);
            let encapsulation_key = key.encapsulation_key();
            assert_eq!(encapsulation_key.algorithm(), algorithm);
            assert_eq!(
                encapsulation_key.to_bytes().len(),
                algorithm.encapsulation_key_len()
            );
            let (ciphertext, secret) = encapsulation_key.encapsulate().unwrap();
            assert_eq!(ciphertext.to_bytes().len(), algorithm.ciphertext_len());
            assert_eq!(secret.as_bytes().len(), algorithm.shared_secret_len());
            assert_eq!(
                key.decapsulate(&ciphertext).unwrap().as_bytes(),
                secret.as_bytes()
            );
            for &other in KemAlgorithm::ALL {
                if other != algorithm {
                    let wrong_key =
                        DecapsulationKey::from_seed(other, &vec![7; other.seed_len()]).unwrap();
                    assert_eq!(
                        wrong_key.decapsulate(&ciphertext).unwrap_err(),
                        PqError::AlgorithmMismatch {
                            expected: other.parameter_set(),
                            actual: algorithm.parameter_set(),
                        }
                    );
                }
            }
            assert_eq!(algorithm.to_string(), algorithm.parameter_set());
            assert!(algorithm.parameter_set().starts_with(algorithm.scheme()));
        }
        assert_eq!(ML_KEM_768.scheme(), "ML-KEM");
        assert_eq!(ML_KEM_768.parameter_set(), "ML-KEM-768");
    }

    #[test]
    fn test_keys_are_send_and_sync() {
        fn send_and_sync<T: Send + Sync>() {}
        send_and_sync::<DecapsulationKey>();
        send_and_sync::<EncapsulationKey>();
        send_and_sync::<Ciphertext>();
        send_and_sync::<SharedSecret>();
    }
}
