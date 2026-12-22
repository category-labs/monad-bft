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

//! The node's post-quantum keys. Each is made from the post-quantum root of
//! the node's v3 keystore with its own seed ([KeyBundle::derive_pq_seed]), so
//! the keystore holds no post-quantum key itself, and keys come and go
//! without changing the keystore.
//!
//! A [PqKeySpec] names each key by algorithm, role and generation, and all
//! three go into its seed:
//!
//! - Another algorithm for a role is a new key; the role's other keys are
//!   unchanged, so a node can hold both while the network moves over.
//! - Replacing a role's key is its next generation.
//! - [PqKeyConfig] selects the keys to derive. The node decides when to
//!   change that selection, independently of the keystore and its format.
//!
//! So a role's name, like an algorithm's, never changes once released:
//! renaming it would change its key.

use std::{collections::BTreeMap, path::Path, sync::Arc};

use monad_pq::{DecapsulationKey, KemAlgorithm, PqAlgorithm, SignatureAlgorithm, SigningKey};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::{
    bundle::{KeyBundle, PqKeyId},
    keystore::KeystoreError,
};

/// Names one of a node's post-quantum keys: its algorithm, what the node uses
/// it for, and which of that role's keys it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct PqKeySpec<A> {
    pub algorithm: A,
    /// What the node uses the key for.
    pub role: &'static str,
    /// Counts the role's keys from 0, so that a key can be replaced.
    pub generation: u32,
}

impl<A: PqAlgorithm> PqKeySpec<A> {
    pub fn generation(self, generation: u32) -> Self {
        Self { generation, ..self }
    }

    /// The identifier that the key's seed is derived for.
    pub fn id(&self) -> PqKeyId {
        PqKeyId {
            algorithm: self.algorithm.scheme(),
            parameter_set: self.algorithm.parameter_set(),
            role: self.role,
            generation: self.generation,
        }
    }
}

/// A rotatable signing credential. The secp256k1 point remains the node ID.
pub const NODE_SIGNING: PqKeySpec<SignatureAlgorithm> = PqKeySpec {
    algorithm: SignatureAlgorithm::MlDsa65,
    role: "node-signing",
    generation: 0,
};

/// The node's key for wireauth sessions: peers encapsulate to it to key, and
/// authenticate, a session with the node.
pub const WIREAUTH: PqKeySpec<KemAlgorithm> = PqKeySpec {
    algorithm: KemAlgorithm::MlKem768,
    role: "wireauth",
    generation: 0,
};

/// A selection of keys for one role. Used by the node and by `recover`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PqGenerations {
    pub active: u32,
    #[serde(default)]
    pub staged: Vec<u32>,
    #[serde(default)]
    pub retained: Vec<u32>,
}

impl PqGenerations {
    fn specs<'a, A: PqAlgorithm + 'a>(
        &'a self,
        base: PqKeySpec<A>,
    ) -> impl Iterator<Item = (PqKeySpec<A>, &'static str)> + 'a {
        std::iter::once((self.active, "active"))
            .chain(self.staged.iter().map(|&g| (g, "staged")))
            .chain(self.retained.iter().map(|&g| (g, "retained")))
            .map(move |(generation, status)| (base.generation(generation), status))
    }
}

/// Both roles must be explicit in a file. Omitting a role by mistake must
/// never reset its active generation to zero.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct PqKeyConfig {
    pub node_signing: PqGenerations,
    pub wireauth: PqGenerations,
}

impl PqKeyConfig {
    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let config: Self = toml::from_str(&text)
            .map_err(|e: toml::de::Error| format!("invalid {}: {}", path.display(), e.message()))?;
        config
            .validate()
            .map_err(|e| format!("invalid {}: {e:?}", path.display()))?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), KeystoreError> {
        for (role, generations) in [
            (NODE_SIGNING.role, &self.node_signing),
            (WIREAUTH.role, &self.wireauth),
        ] {
            let mut seen = std::collections::BTreeSet::from([generations.active]);
            for &generation in generations.staged.iter().chain(&generations.retained) {
                if !seen.insert(generation) {
                    return Err(KeystoreError::DuplicatePqGeneration { role, generation });
                }
            }
        }
        Ok(())
    }
}

/// An immutable selection of derived keys. Neither the root nor the password
/// is retained.
#[derive(Debug)]
pub struct PqKeys {
    config: PqKeyConfig,
    signing: BTreeMap<PqKeySpec<SignatureAlgorithm>, Arc<SigningKey>>,
    kem: BTreeMap<PqKeySpec<KemAlgorithm>, Arc<DecapsulationKey>>,
}

impl PqKeys {
    pub fn config(&self) -> &PqKeyConfig {
        &self.config
    }

    /// Share previously loaded keys with a new selection. Returns `None`
    /// if the selection is invalid or requires reopening the keystore.
    pub fn select_loaded(&self, config: &PqKeyConfig) -> Option<Self> {
        config.validate().ok()?;
        Some(Self {
            config: config.clone(),
            signing: config
                .node_signing
                .specs(NODE_SIGNING)
                .map(|(spec, _)| Some((spec, self.signing.get(&spec)?.clone())))
                .collect::<Option<_>>()?,
            kem: config
                .wireauth
                .specs(WIREAUTH)
                .map(|(spec, _)| Some((spec, self.kem.get(&spec)?.clone())))
                .collect::<Option<_>>()?,
        })
    }

    /// The active signing key.
    pub fn node_signing(&self) -> &SigningKey {
        &self.signing[&NODE_SIGNING.generation(self.config.node_signing.active)]
    }

    /// The active wireauth key.
    pub fn wireauth(&self) -> &DecapsulationKey {
        &self.kem[&WIREAUTH.generation(self.config.wireauth.active)]
    }

    /// A loaded key, including a staged or retained generation.
    pub fn signing_key(&self, spec: &PqKeySpec<SignatureAlgorithm>) -> Option<&SigningKey> {
        self.signing.get(spec).map(Arc::as_ref)
    }

    /// A loaded key, including a staged or retained generation.
    pub fn decapsulation_key(&self, spec: &PqKeySpec<KemAlgorithm>) -> Option<&DecapsulationKey> {
        self.kem.get(spec).map(Arc::as_ref)
    }

    /// Each key's public key, in a fixed order.
    pub fn public_keys(&self) -> Vec<PqPublicKey> {
        self.config
            .node_signing
            .specs(NODE_SIGNING)
            .map(|(spec, status)| {
                PqPublicKey::new(
                    &spec,
                    status,
                    self.signing[&spec].verifying_key().to_bytes(),
                )
            })
            .chain(self.config.wireauth.specs(WIREAUTH).map(|(spec, status)| {
                PqPublicKey::new(
                    &spec,
                    status,
                    self.kem[&spec].encapsulation_key().to_bytes(),
                )
            }))
            .collect()
    }
}

/// The public key of one of the node's post-quantum keys, with what names
/// the key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PqPublicKey {
    pub role: &'static str,
    pub parameter_set: &'static str,
    pub generation: u32,
    pub status: &'static str,
    /// The encoding the algorithm's standard defines.
    pub bytes: Vec<u8>,
}

impl PqPublicKey {
    fn new<A: PqAlgorithm>(spec: &PqKeySpec<A>, status: &'static str, bytes: Vec<u8>) -> Self {
        Self {
            role: spec.role,
            parameter_set: spec.algorithm.parameter_set(),
            generation: spec.generation,
            status,
            bytes,
        }
    }

    /// SHA-256 of the standard public key encoding, for operator comparison.
    pub fn fingerprint(&self) -> String {
        hex::encode(Sha256::digest(&self.bytes))
    }
}

impl KeyBundle {
    /// The default generation of each role.
    pub fn pq_keys(&self) -> Result<PqKeys, KeystoreError> {
        self.pq_keys_for(&PqKeyConfig::default())
    }

    pub fn pq_keys_for(&self, config: &PqKeyConfig) -> Result<PqKeys, KeystoreError> {
        config.validate()?;
        Ok(PqKeys {
            config: config.clone(),
            signing: config
                .node_signing
                .specs(NODE_SIGNING)
                .map(|(spec, _)| Ok((spec, Arc::new(self.pq_signing_key(&spec)?))))
                .collect::<Result<_, KeystoreError>>()?,
            kem: config
                .wireauth
                .specs(WIREAUTH)
                .map(|(spec, _)| Ok((spec, Arc::new(self.pq_decapsulation_key(&spec)?))))
                .collect::<Result<_, KeystoreError>>()?,
        })
    }

    /// The signing key that `spec` names, which need not be one of
    /// [PqKeys]: an earlier generation, say.
    pub fn pq_signing_key(
        &self,
        spec: &PqKeySpec<SignatureAlgorithm>,
    ) -> Result<SigningKey, KeystoreError> {
        SigningKey::from_seed(spec.algorithm, &self.pq_seed(spec)?).map_err(KeystoreError::PqKey)
    }

    /// The decapsulation key that `spec` names, which need not be one of
    /// [PqKeys].
    pub fn pq_decapsulation_key(
        &self,
        spec: &PqKeySpec<KemAlgorithm>,
    ) -> Result<DecapsulationKey, KeystoreError> {
        DecapsulationKey::from_seed(spec.algorithm, &self.pq_seed(spec)?)
            .map_err(KeystoreError::PqKey)
    }

    fn pq_seed<A: PqAlgorithm>(
        &self,
        spec: &PqKeySpec<A>,
    ) -> Result<Zeroizing<Vec<u8>>, KeystoreError> {
        let mut seed = Zeroizing::new(vec![0; spec.algorithm.seed_len()]);
        self.fill_pq_seed(&spec.id(), &mut seed)?;
        Ok(seed)
    }
}

#[cfg(test)]
mod tests {
    use monad_crypto::signing_domain::ConsensusMessage;
    use tempfile::TempDir;

    use super::*;
    use crate::{
        bundle::{Derivation, MIN_SCRYPT_LOG_N},
        test_utils::{random_bytes, random_secret},
    };

    fn bundle_with_root(pq_root: &[u8; 32]) -> KeyBundle {
        KeyBundle::assemble(
            MIN_SCRYPT_LOG_N,
            random_bytes(),
            (Derivation::V2, &random_secret(32)),
            (Derivation::V2, &random_secret(32)),
            pq_root,
        )
        .unwrap()
    }

    // The root is the one in bundle.rs's known-answer keystore. Computed
    // independently of this crate: the seeds with HKDF from Python's hmac,
    // the public keys from those seeds by OpenSSL 3.5.5.
    #[test]
    fn test_known_answer() {
        let bundle = bundle_with_root(
            &hex::decode("f6724ad91bd44a25be5ebdb7c60697f0633025ebafcde0486bd8d0782821875a")
                .unwrap()
                .try_into()
                .unwrap(),
        );
        assert_eq!(
            hex::encode(*bundle.derive_pq_seed::<32>(&NODE_SIGNING.id()).unwrap()),
            "486bd12b9e32a0c3c52361e79c48935bd196c87d34b545cac806ad5bbdf44f6b"
        );
        assert_eq!(
            hex::encode(*bundle.derive_pq_seed::<64>(&WIREAUTH.id()).unwrap()),
            "503d2e851a32bed9f2c510a7ce73cfa2a73d6f26c5e0c2326f79aaa2a9ba607c\
             a11d1a8ff1851547933b7d8d260eb1960a4c9c84be2beabfd0f5d46e618b26f8"
        );

        let keys = bundle.pq_keys().unwrap();
        let digests: Vec<_> = keys
            .public_keys()
            .iter()
            .map(|key| (key.role, key.fingerprint()))
            .collect();
        assert_eq!(
            digests,
            [
                (
                    "node-signing",
                    "a925f0b6878692ee4f9e2ad9e074e4ccbd5004bcfaa5ccc9a14f1f5b188feb29".to_owned()
                ),
                (
                    "wireauth",
                    "8ca4a96989fc9b50fed104e897c026c041bfad7dbb88b1a036eb81014d61d2d1".to_owned()
                ),
            ]
        );

        // the next generation is another seed, so another key
        let next = PqKeySpec {
            generation: 1,
            ..NODE_SIGNING
        };
        assert_eq!(
            hex::encode(*bundle.derive_pq_seed::<32>(&next.id()).unwrap()),
            "8d4149554748a6890e67ee53546d626bd518fdd04cfaacda8d6ac6dda99fe785"
        );
        assert_ne!(
            bundle.pq_signing_key(&next).unwrap().verifying_key(),
            keys.node_signing().verifying_key()
        );
    }

    #[test]
    fn test_public_keys_describe_the_keys() {
        let keys = bundle_with_root(&random_bytes()).pq_keys().unwrap();
        let public_keys = keys.public_keys();
        assert_eq!(
            public_keys
                .iter()
                .map(|key| (key.role, key.parameter_set, key.generation))
                .collect::<Vec<_>>(),
            [
                ("node-signing", "ML-DSA-65", 0),
                ("wireauth", "ML-KEM-768", 0)
            ]
        );
        assert_eq!(
            public_keys[0].bytes,
            keys.node_signing().verifying_key().to_bytes()
        );
        assert_eq!(
            public_keys[1].bytes,
            keys.wireauth().encapsulation_key().to_bytes()
        );
    }

    #[test]
    fn test_selection_reuses_loaded_keys_and_retires_others() {
        let bundle = bundle_with_root(&random_bytes());
        let mut config = PqKeyConfig::default();
        config.node_signing.staged = vec![1, 2];
        config.wireauth.active = 4;
        let keys = bundle.pq_keys_for(&config).unwrap();
        let staged = keys.signing_key(&NODE_SIGNING.generation(2)).unwrap();
        assert_eq!(
            staged.verifying_key(),
            bundle
                .pq_signing_key(&NODE_SIGNING.generation(2))
                .unwrap()
                .verifying_key()
        );
        config.node_signing.active = 2;
        config.node_signing.staged.clear();
        config.node_signing.retained = vec![0];
        let next = keys.select_loaded(&config).unwrap();
        assert!(std::ptr::eq(next.node_signing(), staged));
        assert!(std::ptr::eq(
            next.signing_key(&NODE_SIGNING).unwrap(),
            keys.node_signing()
        ));
        assert!(next.signing_key(&NODE_SIGNING.generation(1)).is_none());
        assert!(std::ptr::eq(next.wireauth(), keys.wireauth()));
        assert_eq!(
            next.public_keys(),
            bundle.pq_keys_for(&config).unwrap().public_keys()
        );
        config.wireauth.staged = vec![5];
        assert!(next.select_loaded(&config).is_none());
    }

    #[test]
    fn test_duplicate_generation_in_programmatic_selection() {
        let bundle = bundle_with_root(&random_bytes());
        let mut config = PqKeyConfig::default();
        config.wireauth.staged.push(0);
        assert!(bundle.pq_keys().unwrap().select_loaded(&config).is_none());
        assert!(matches!(
            bundle.pq_keys_for(&config),
            Err(KeystoreError::DuplicatePqGeneration {
                role: "wireauth",
                generation: 0
            })
        ));
    }

    #[test]
    fn test_config_rejects_ambiguous_or_incomplete_selections() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("pq.toml");
        for invalid in [
            "[node-signing]\nactive = 0",
            "[node-signing]\nactive = 0\n[wireauth]\nstaged = [1]",
            "[node-signing]\nactive = -1\n[wireauth]\nactive = 0",
            "[node-signing]\nactive = 0\n[wireauth]\nactive = 0\nstage = [1]",
            "[node-signing]\nactive = 1\nstaged = [1]\n[wireauth]\nactive = 0",
            "[node-signing]\nactive = 0\n[wireauth]\nactive = 2\nstaged = [3]\nretained = [3]",
        ] {
            std::fs::write(&path, invalid).unwrap();
            assert!(PqKeyConfig::load(&path).is_err(), "{invalid}");
        }
    }

    #[test]
    fn test_keys_work() {
        let keys = bundle_with_root(&random_bytes()).pq_keys().unwrap();
        let signature = keys
            .node_signing()
            .sign::<ConsensusMessage>(b"message")
            .unwrap();
        keys.node_signing()
            .verifying_key()
            .verify::<ConsensusMessage>(b"message", &signature)
            .unwrap();

        let (ciphertext, secret) = keys.wireauth().encapsulation_key().encapsulate().unwrap();
        assert_eq!(
            keys.wireauth().decapsulate(&ciphertext).unwrap().as_bytes(),
            secret.as_bytes()
        );
    }

    #[test]
    fn test_keys_depend_only_on_the_root() {
        let root = random_bytes();
        // two bundles with different secp256k1 and BLS secrets and salts
        let (first, second) = (bundle_with_root(&root), bundle_with_root(&root));
        assert_eq!(
            first.pq_keys().unwrap().public_keys(),
            second.pq_keys().unwrap().public_keys()
        );
        assert_ne!(
            bundle_with_root(&random_bytes())
                .pq_keys()
                .unwrap()
                .public_keys(),
            first.pq_keys().unwrap().public_keys()
        );
    }
}
