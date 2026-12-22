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

//! Version 3 keystores: one file holding all of a node's secrets.
//!
//! ```json
//! {
//!   "version": 3,
//!   "scrypt_log_n": 18,
//!   "salt": "<32 bytes>",
//!   "secp256k1": { "derivation": "v1", "pubkey": "<33 bytes, compressed>" },
//!   "bls12_381": { "derivation": "v1", "pubkey": "<48 bytes, compressed G1>" },
//!   "ciphertext": "<16-byte SIV tag || encrypted payload>"
//! }
//! ```
//!
//! The payload is
//!
//! ```text
//! len(secp secret) || secp secret || len(BLS secret) || BLS secret || post-quantum root
//! ```
//!
//! where each length is one byte. The secp256k1 and BLS secrets are 32 to 255
//! bytes, exactly as the single-key keystores they came from held them: a
//! secret's `derivation` says how it becomes a key, see [Derivation]. The
//! post-quantum root is 32 bytes. Post-quantum keys are not made from it
//! directly: each one has its own seed, see [KeyBundle::derive_pq_seed].
//!
//! The key is scrypt(password, salt, N = 2^`scrypt_log_n`, r = 8, p = 1,
//! dkLen = 64), with the password normalized as for v1 and v2 keystores. The
//! payload is encrypted with AES-256-SIV (RFC 5297). Every value in the file
//! other than the ciphertext is a separate piece of associated data, in the
//! order [BundleHeader::associated_data] gives, so changing any of them makes
//! decryption fail. The associated data is the parsed values, not the JSON
//! text: reformatting the file is harmless.
//!
//! Each file has a fresh random salt and so a fresh key, which is why there is
//! no nonce. AES-SIV would only reveal a repeated encryption of the same
//! header and payload even if a key were reused. The salt is SHA-256 of 32
//! fresh random bytes rather than the random bytes themselves, so that the
//! file shows no raw output of the generator that made the secrets.

use std::fmt;

use aes_siv::{siv::Aes256Siv, Key, KeyInit};
use hkdf::Hkdf;
use monad_bls::BlsKeyPair;
use monad_secp::KeyPair;
use rand::{CryptoRng, RngCore};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::{
    hex_string::{deserialize_bytes_from_hex_string, serialize_bytes_to_hex_string},
    kdf_module::KDFError,
    keystore::{normalize_password, KeystoreError, KeystoreSecret, KeystoreVersion},
};

/// The `version` of a keystore that holds all of a node's secrets.
pub const BUNDLE_VERSION: u32 = 3;
/// Length of a compressed secp256k1 public key.
pub const SECP_PUBKEY_LEN: usize = 33;
/// Length of a compressed BLS12-381 public key (G1).
pub const BLS_PUBKEY_LEN: usize = 48;
/// Shortest secp256k1 or BLS secret a v3 keystore holds. BLS KeyGen needs at
/// least 32 bytes of IKM, and a v1 secp256k1 secret is a 32-byte secret key.
pub const MIN_SECRET_LEN: usize = 32;
/// Longest secp256k1 or BLS secret a v3 keystore holds: its length is one
/// byte.
pub const MAX_SECRET_LEN: usize = 255;
/// Length of the root that the node's post-quantum keys are derived from.
pub const PQ_ROOT_LEN: usize = 32;
/// scrypt cost that new keystores are written with: N = 2^18, as for v1 and v2.
pub const DEFAULT_SCRYPT_LOG_N: u8 = 18;
/// Smallest scrypt cost a keystore may ask for.
pub const MIN_SCRYPT_LOG_N: u8 = 10;
/// Largest scrypt cost a keystore may ask for, checked before scrypt runs.
/// N = 2^20 at r = 8 needs 1 GiB.
pub const MAX_SCRYPT_LOG_N: u8 = 20;

/// The first piece of associated data.
const AD_DOMAIN: &[u8] = b"monad-keystore/v3";
const SCRYPT_R: u32 = 8;
const SCRYPT_P: u32 = 1;
/// AES-256-SIV takes two AES-256 keys, one for S2V and one for CTR.
const KEY_LEN: usize = 64;
const SALT_LEN: usize = 32;
const SIV_TAG_LEN: usize = 16;
const MIN_PAYLOAD_LEN: usize = 2 + 2 * MIN_SECRET_LEN + PQ_ROOT_LEN;
const MAX_PAYLOAD_LEN: usize = 2 + 2 * MAX_SECRET_LEN + PQ_ROOT_LEN;
/// Length of each secret of a new node's keystore.
const NEW_SECRET_LEN: usize = 32;
/// The start of the HKDF info for a post-quantum seed.
const PQ_INFO_DOMAIN: &[u8] = b"monad-keystore/pq-key/v1";
/// Longest output of HKDF-SHA256.
const MAX_PQ_SEED_LEN: usize = 255 * 32;

/// How a secret in a v3 keystore becomes a key: the same way as in a
/// single-key keystore of that version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Derivation {
    /// secp256k1: the secret is the secret key. BLS: the secret is the IKM
    /// for KeyGen, with an empty `key_info`.
    V1,
    /// The secret is an IKM. secp256k1: `hash_to_scalar` with DST
    /// `monad-ecdsa-keygen`. BLS: KeyGen with `key_info` `monad-bls-keygen`.
    V2,
}

impl Derivation {
    /// The name used in the file and in the associated data.
    pub fn as_str(self) -> &'static str {
        match self {
            Derivation::V1 => "v1",
            Derivation::V2 => "v2",
        }
    }

    fn single_key_version(self) -> KeystoreVersion {
        match self {
            Derivation::V1 => KeystoreVersion::Legacy,
            Derivation::V2 => KeystoreVersion::DirectIkm,
        }
    }
}

impl From<KeystoreVersion> for Derivation {
    fn from(version: KeystoreVersion) -> Self {
        match version {
            KeystoreVersion::Legacy => Derivation::V1,
            KeystoreVersion::DirectIkm => Derivation::V2,
        }
    }
}

impl fmt::Display for Derivation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The unencrypted values of a v3 keystore. They are only authenticated when
/// the keystore is decrypted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundleHeader {
    pub scrypt_log_n: u8,
    pub salt: [u8; SALT_LEN],
    pub secp_derivation: Derivation,
    pub secp_pubkey: [u8; SECP_PUBKEY_LEN],
    pub bls_derivation: Derivation,
    pub bls_pubkey: [u8; BLS_PUBKEY_LEN],
}

impl BundleHeader {
    /// The associated data for AES-SIV: one piece for each value in the file
    /// other than the ciphertext. The order is fixed, so each piece's position
    /// says which value it is.
    pub fn associated_data(&self) -> [&[u8]; 7] {
        [
            AD_DOMAIN,
            std::slice::from_ref(&self.scrypt_log_n),
            &self.salt,
            self.secp_derivation.as_str().as_bytes(),
            &self.secp_pubkey,
            self.bls_derivation.as_str().as_bytes(),
            &self.bls_pubkey,
        ]
    }

    fn derive_key(&self, password: &str) -> Result<Zeroizing<[u8; KEY_LEN]>, KeystoreError> {
        let password = Zeroizing::new(normalize_password(password));
        let params = scrypt::Params::new(self.scrypt_log_n, SCRYPT_R, SCRYPT_P, KEY_LEN)
            .map_err(|_| KeystoreError::KDFError(KDFError::InvalidParams))?;
        let mut key = Zeroizing::new([0_u8; KEY_LEN]);
        scrypt::scrypt(password.as_bytes(), &self.salt, &params, key.as_mut_slice())
            .map_err(|_| KeystoreError::KDFError(KDFError::InvalidOutputLen))?;
        Ok(key)
    }
}

/// The json form of a v3 keystore.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BundleFile {
    version: u32,
    scrypt_log_n: u8,
    #[serde(
        serialize_with = "serialize_bytes_to_hex_string",
        deserialize_with = "deserialize_bytes_from_hex_string"
    )]
    salt: Vec<u8>,
    secp256k1: PublicKeyEntry,
    bls12_381: PublicKeyEntry,
    #[serde(
        serialize_with = "serialize_bytes_to_hex_string",
        deserialize_with = "deserialize_bytes_from_hex_string"
    )]
    ciphertext: Vec<u8>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PublicKeyEntry {
    derivation: Derivation,
    #[serde(
        serialize_with = "serialize_bytes_to_hex_string",
        deserialize_with = "deserialize_bytes_from_hex_string"
    )]
    pubkey: Vec<u8>,
}

fn fixed<const N: usize>(bytes: &[u8], field: &'static str) -> Result<[u8; N], KeystoreError> {
    bytes
        .try_into()
        .map_err(|_| KeystoreError::InvalidBundle(field))
}

/// Parses a v3 keystore and checks its structure. Nothing is decrypted, so
/// the header is not yet authenticated.
fn parse(contents: &str) -> Result<(BundleHeader, Vec<u8>), KeystoreError> {
    let file: BundleFile = serde_json::from_str(contents)?;
    if file.version != BUNDLE_VERSION {
        return Err(KeystoreError::InvalidBundle("version"));
    }
    if !(MIN_SCRYPT_LOG_N..=MAX_SCRYPT_LOG_N).contains(&file.scrypt_log_n) {
        return Err(KeystoreError::InvalidBundle("scrypt_log_n"));
    }
    let header = BundleHeader {
        scrypt_log_n: file.scrypt_log_n,
        salt: fixed(&file.salt, "salt")?,
        secp_derivation: file.secp256k1.derivation,
        secp_pubkey: fixed(&file.secp256k1.pubkey, "secp256k1.pubkey")?,
        bls_derivation: file.bls12_381.derivation,
        bls_pubkey: fixed(&file.bls12_381.pubkey, "bls12_381.pubkey")?,
    };
    let ciphertext_lens = SIV_TAG_LEN + MIN_PAYLOAD_LEN..=SIV_TAG_LEN + MAX_PAYLOAD_LEN;
    if !ciphertext_lens.contains(&file.ciphertext.len()) {
        return Err(KeystoreError::InvalidBundle("ciphertext"));
    }
    Ok((header, file.ciphertext))
}

/// Reads the header of a v3 keystore without the password.
pub fn read_header(contents: &str) -> Result<BundleHeader, KeystoreError> {
    parse(contents).map(|(header, _)| header)
}

/// Decrypts a v3 keystore, and checks that its secrets give the public keys
/// in its header.
pub fn decode(contents: &str, password: &str) -> Result<KeyBundle, KeystoreError> {
    let (header, ciphertext) = parse(contents)?;
    let key = header.derive_key(password)?;
    let mut siv = Aes256Siv::new(Key::<Aes256Siv>::from_slice(key.as_slice()));
    let mut payload = Zeroizing::new(ciphertext);
    siv.decrypt_in_place(header.associated_data(), &mut *payload)
        .map_err(|_| KeystoreError::DecryptionFailed)?;

    // authentic, so only a faulty writer could have made a payload that
    // does not split
    let (secp_secret, bls_secret, pq_root) =
        split_payload(&payload).ok_or(KeystoreError::InvalidBundle("payload"))?;
    let bundle = KeyBundle {
        header,
        secp_secret: secp_secret.to_vec(),
        bls_secret: bls_secret.to_vec(),
        pq_root: *pq_root,
    };
    let (secp_pubkey, bls_pubkey) = bundle.derive_pubkeys()?;
    if secp_pubkey != bundle.header.secp_pubkey || bls_pubkey != bundle.header.bls_pubkey {
        return Err(KeystoreError::PubkeyMismatch);
    }
    Ok(bundle)
}

/// Splits a payload into the secp256k1 secret, the BLS secret and the
/// post-quantum root.
fn split_payload(payload: &[u8]) -> Option<(&[u8], &[u8], &[u8; PQ_ROOT_LEN])> {
    fn take_secret(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
        let (&len, rest) = bytes.split_first()?;
        let len = usize::from(len);
        (MIN_SECRET_LEN..=rest.len())
            .contains(&len)
            .then(|| rest.split_at(len))
    }
    let (secp_secret, rest) = take_secret(payload)?;
    let (bls_secret, rest) = take_secret(rest)?;
    Some((secp_secret, bls_secret, rest.try_into().ok()?))
}

/// Names one of a node's post-quantum keys, and so the seed it is made from:
/// see [KeyBundle::derive_pq_seed]. Every field changes the seed, so two keys
/// that differ in any of them, such as two roles using the same scheme, are
/// unrelated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PqKeyId {
    /// The signature or KEM scheme, e.g. `ML-DSA`.
    pub algorithm: &'static str,
    /// The scheme's parameter set, e.g. `ML-DSA-65`.
    pub parameter_set: &'static str,
    /// What the node uses the key for.
    pub role: &'static str,
    /// Counts the role's keys, from 0, so that a key can be replaced.
    pub generation: u32,
}

impl PqKeyId {
    /// The HKDF info for this key's seed of `seed_len` bytes:
    ///
    /// ```text
    /// "monad-keystore/pq-key/v1" || len(algorithm) || algorithm
    ///     || len(parameter_set) || parameter_set || len(role) || role
    ///     || generation || seed_len
    /// ```
    ///
    /// Each len is one byte, `generation` is 4 bytes and `seed_len` is 2
    /// bytes, both big-endian. The fields are ASCII, 1 to 255 bytes each.
    /// `seed_len` is there because HKDF outputs of different lengths for the
    /// same info share a prefix.
    fn hkdf_info(&self, seed_len: usize) -> Result<Vec<u8>, KeystoreError> {
        if seed_len == 0 || seed_len > MAX_PQ_SEED_LEN {
            return Err(KeystoreError::InvalidPqKeyId("seed length"));
        }
        let mut info = PQ_INFO_DOMAIN.to_vec();
        for (value, field) in [
            (self.algorithm, "algorithm"),
            (self.parameter_set, "parameter_set"),
            (self.role, "role"),
        ] {
            let len =
                u8::try_from(value.len()).map_err(|_| KeystoreError::InvalidPqKeyId(field))?;
            if len == 0 || !value.is_ascii() {
                return Err(KeystoreError::InvalidPqKeyId(field));
            }
            info.push(len);
            info.extend_from_slice(value.as_bytes());
        }
        info.extend_from_slice(&self.generation.to_be_bytes());
        info.extend_from_slice(&(seed_len as u16).to_be_bytes());
        Ok(info)
    }
}

/// The decrypted contents of a v3 keystore: the node's secp256k1 secret, BLS
/// secret and post-quantum root.
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct KeyBundle {
    #[zeroize(skip)]
    header: BundleHeader,
    secp_secret: Vec<u8>,
    bls_secret: Vec<u8>,
    pq_root: [u8; PQ_ROOT_LEN],
}

impl KeyBundle {
    /// Builds a bundle from its secrets, deriving the public keys for its
    /// header.
    pub(crate) fn assemble(
        scrypt_log_n: u8,
        salt: [u8; SALT_LEN],
        secp: (Derivation, &[u8]),
        bls: (Derivation, &[u8]),
        pq_root: &[u8; PQ_ROOT_LEN],
    ) -> Result<Self, KeystoreError> {
        if !(MIN_SCRYPT_LOG_N..=MAX_SCRYPT_LOG_N).contains(&scrypt_log_n) {
            return Err(KeystoreError::InvalidBundle("scrypt_log_n"));
        }
        for (key, secret) in [("secp256k1", secp.1), ("BLS", bls.1)] {
            if !(MIN_SECRET_LEN..=MAX_SECRET_LEN).contains(&secret.len()) {
                return Err(KeystoreError::InvalidSecretLength {
                    key,
                    len: secret.len(),
                });
            }
        }
        let mut bundle = KeyBundle {
            header: BundleHeader {
                scrypt_log_n,
                salt,
                secp_derivation: secp.0,
                secp_pubkey: [0; SECP_PUBKEY_LEN],
                bls_derivation: bls.0,
                bls_pubkey: [0; BLS_PUBKEY_LEN],
            },
            secp_secret: secp.1.to_vec(),
            bls_secret: bls.1.to_vec(),
            pq_root: *pq_root,
        };
        let (secp_pubkey, bls_pubkey) = bundle.derive_pubkeys()?;
        bundle.header.secp_pubkey = secp_pubkey;
        bundle.header.bls_pubkey = bls_pubkey;
        Ok(bundle)
    }

    /// A bundle for a new node: random 32-byte secrets, with the keys derived
    /// the v2 way, a random post-quantum root and a random salt.
    pub(crate) fn generate<R: RngCore + CryptoRng>(
        rng: &mut R,
        scrypt_log_n: u8,
    ) -> Result<Self, KeystoreError> {
        let mut secp_secret = Zeroizing::new([0_u8; NEW_SECRET_LEN]);
        let mut bls_secret = Zeroizing::new([0_u8; NEW_SECRET_LEN]);
        let mut pq_root = Zeroizing::new([0_u8; PQ_ROOT_LEN]);
        rng.fill_bytes(secp_secret.as_mut_slice());
        rng.fill_bytes(bls_secret.as_mut_slice());
        rng.fill_bytes(pq_root.as_mut_slice());
        Self::assemble(
            scrypt_log_n,
            crate::keystore::public_random(rng),
            (Derivation::V2, secp_secret.as_slice()),
            (Derivation::V2, bls_secret.as_slice()),
            &pq_root,
        )
    }

    /// Encrypts the bundle under `password` and serializes the keystore json.
    pub(crate) fn encode(&self, password: &str) -> Result<String, KeystoreError> {
        let key = self.header.derive_key(password)?;
        let mut siv = Aes256Siv::new(Key::<Aes256Siv>::from_slice(key.as_slice()));
        // sized for the longest payload, so that it is never reallocated and
        // there is only the one copy of the secrets to zeroize
        let mut payload = Zeroizing::new(Vec::with_capacity(MAX_PAYLOAD_LEN));
        for secret in [&self.secp_secret, &self.bls_secret] {
            // assemble and decode only accept secrets of at most 255 bytes
            payload.push(secret.len() as u8);
            payload.extend_from_slice(secret);
        }
        payload.extend_from_slice(&self.pq_root);
        let ciphertext = siv
            .encrypt(self.header.associated_data(), payload.as_slice())
            .expect("AES-SIV accepts 7 pieces of associated data");

        let file = BundleFile {
            version: BUNDLE_VERSION,
            scrypt_log_n: self.header.scrypt_log_n,
            salt: self.header.salt.to_vec(),
            secp256k1: PublicKeyEntry {
                derivation: self.header.secp_derivation,
                pubkey: self.header.secp_pubkey.to_vec(),
            },
            bls12_381: PublicKeyEntry {
                derivation: self.header.bls_derivation,
                pubkey: self.header.bls_pubkey.to_vec(),
            },
            ciphertext,
        };
        Ok(serde_json::to_string_pretty(&file)?)
    }

    fn derive_pubkeys(
        &self,
    ) -> Result<([u8; SECP_PUBKEY_LEN], [u8; BLS_PUBKEY_LEN]), KeystoreError> {
        let secp_pubkey = self.secp_keypair()?.pubkey().bytes_compressed();
        let bls_pubkey = self.bls_keypair()?.pubkey().compress();
        Ok((secp_pubkey, bls_pubkey))
    }

    /// Whether two bundles hold the same header and secrets. The header is
    /// public and the secrets' lengths say little (the ciphertext shows their
    /// total), so those are compared first. The secrets themselves are
    /// compared in constant time, every one of them even when an earlier one
    /// differs.
    pub(crate) fn same_as(&self, other: &KeyBundle) -> bool {
        if self.header != other.header
            || self.secp_secret.len() != other.secp_secret.len()
            || self.bls_secret.len() != other.bls_secret.len()
        {
            return false;
        }
        let same = self.secp_secret.ct_eq(&other.secp_secret)
            & self.bls_secret.ct_eq(&other.bls_secret)
            & self.pq_root.ct_eq(&other.pq_root);
        same.into()
    }

    pub fn header(&self) -> &BundleHeader {
        &self.header
    }

    /// The secp256k1 secret, as its single-key keystore held it.
    pub fn secp_secret(&self) -> &[u8] {
        &self.secp_secret
    }

    /// The BLS secret, as its single-key keystore held it.
    pub fn bls_secret(&self) -> &[u8] {
        &self.bls_secret
    }

    /// The root itself, for `recover --all-secrets` only. Keys are made from
    /// [KeyBundle::derive_pq_seed], never from the root.
    #[cfg_attr(not(test), allow(dead_code))] // used by the binary, not the library
    pub(crate) fn pq_root(&self) -> &[u8; PQ_ROOT_LEN] {
        &self.pq_root
    }

    pub fn secp_keypair(&self) -> Result<KeyPair, KeystoreError> {
        KeystoreSecret::new(self.secp_secret.clone())
            .to_secp(self.header.secp_derivation.single_key_version())
    }

    pub fn bls_keypair(&self) -> Result<BlsKeyPair, KeystoreError> {
        KeystoreSecret::new(self.bls_secret.clone())
            .to_bls(self.header.bls_derivation.single_key_version())
    }

    /// The `N`-byte seed for the post-quantum key `id`: HKDF-SHA256 with the
    /// post-quantum root as IKM, no salt, and the info that
    /// [PqKeyId::hkdf_info] describes.
    ///
    /// Each key's seed depends only on the root and its own identifier, so
    /// adding, removing or reordering other keys never changes it, and neither
    /// does re-encrypting the keystore under another password or salt. The
    /// scheme decides how its key is made from the seed, and how long the seed
    /// is: one 32-byte seed for ML-DSA (FIPS 204), d and z, 64 bytes, for
    /// ML-KEM (FIPS 203).
    pub fn derive_pq_seed<const N: usize>(
        &self,
        id: &PqKeyId,
    ) -> Result<Zeroizing<[u8; N]>, KeystoreError> {
        let mut seed = Zeroizing::new([0_u8; N]);
        self.fill_pq_seed(id, seed.as_mut_slice())?;
        Ok(seed)
    }

    /// Fills `seed` with the seed for the post-quantum key `id`, as
    /// [KeyBundle::derive_pq_seed] makes it, for a length known only at run
    /// time.
    pub(crate) fn fill_pq_seed(&self, id: &PqKeyId, seed: &mut [u8]) -> Result<(), KeystoreError> {
        let info = id.hkdf_info(seed.len())?;
        Hkdf::<Sha256>::new(None, &self.pq_root)
            .expand(&info, seed)
            .map_err(|_| KeystoreError::InvalidPqKeyId("seed length"))
    }
}

#[cfg(test)]
mod test {
    use rand::rngs::OsRng;
    use serde_json::{json, Value};
    use sha2::Digest;

    use super::*;
    use crate::test_utils::{random_bytes, random_password, random_secret, test_password};

    /// scrypt cost for tests, to keep them fast
    const TEST_LOG_N: u8 = MIN_SCRYPT_LOG_N;
    const TEST_PQ_KEY: PqKeyId = PqKeyId {
        algorithm: "ML-DSA",
        parameter_set: "ML-DSA-65",
        role: "test",
        generation: 0,
    };

    fn generate() -> KeyBundle {
        KeyBundle::generate(&mut OsRng, TEST_LOG_N).unwrap()
    }

    fn with_secrets(secp: (Derivation, &[u8]), bls: (Derivation, &[u8])) -> KeyBundle {
        KeyBundle::assemble(TEST_LOG_N, random_bytes(), secp, bls, &random_bytes()).unwrap()
    }

    fn with_derivations(secp: Derivation, bls: Derivation) -> KeyBundle {
        // a random 32-byte string is a valid secp256k1 scalar with
        // overwhelming probability, so v1 needs no special case
        with_secrets((secp, &random_secret(32)), (bls, &random_secret(32)))
    }

    fn edit(contents: &str, f: impl FnOnce(&mut Value)) -> String {
        let mut value: Value = serde_json::from_str(contents).unwrap();
        f(&mut value);
        value.to_string()
    }

    fn flip_hex_byte(value: &mut Value, index: usize) {
        let mut bytes = hex::decode(value.as_str().unwrap()).unwrap();
        bytes[index] ^= 1;
        *value = json!(hex::encode(bytes));
    }

    /// Encrypts `payload` as the payload of `bundle`'s keystore, whatever it
    /// holds.
    fn encode_raw_payload(bundle: &KeyBundle, payload: &[u8]) -> String {
        let key = bundle.header().derive_key(test_password()).unwrap();
        let mut siv = Aes256Siv::new(Key::<Aes256Siv>::from_slice(key.as_slice()));
        let ciphertext = siv
            .encrypt(bundle.header().associated_data(), payload)
            .unwrap();
        edit(&bundle.encode(test_password()).unwrap(), |v| {
            v["ciphertext"] = json!(hex::encode(ciphertext))
        })
    }

    // Computed independently of this crate: scrypt from Python's hashlib,
    // AES-SIV from Python's cryptography (AESSIV with a list of associated
    // data), HKDF from Python's hmac, the secp256k1 public key with plain EC
    // arithmetic. The BLS secret is a 64-byte IKM, as `import` can write; its
    // secret key was checked against KeyGen in Python, and its public key
    // came from blst. The password exercises normalization: NFKD splits the
    // umlauts and the BEL is removed.
    #[test]
    fn test_known_answer() {
        let contents = json!({
            "version": 3,
            "scrypt_log_n": 10,
            "salt": "7bc17162e8ce0722ea494eac22b5ceb051b197712b3175196a583b73c2376f25",
            "secp256k1": {
                "derivation": "v1",
                "pubkey": "02ad3cdbbda5321c20d140b4fe72fdef839984f76285cbd910592fe5df57d7a65d"
            },
            "bls12_381": {
                "derivation": "v2",
                "pubkey": "955731d4339f8cd390f16e9c3702f6138b5d003e3735ef56a37765daab26f8ea\
                           ea04c378179ad753f37e2b48c5135f2c"
            },
            "ciphertext": "cf0a4c6f29942ee350b65e2c9a620712b7616528cc480792740a0ebb0d9657b8\
                           6e7bacd165626ea6c027ede561c2a4baac4d1dd014c092c60fb4f15868eddd7f\
                           4685ebc90c9a1b4518ebd85eb01c937666fb0e68dd90c21e38599218ac3d0898\
                           ed46425132a3e6fc222d88a5477be7964ce4712c987717cf74573d180048c3cf\
                           f2aaf8a225649c4a44989bf00b78e3e8514d"
        })
        .to_string();

        let bundle = decode(&contents, "P\u{e4}ssw\u{f6}rd\u{7}").unwrap();
        assert_eq!(
            hex::encode(bundle.secp_secret()),
            "6dd19c802af753f5b89d11becba0aeafe91493e14ade082c3af4e5797cae29b5"
        );
        assert_eq!(
            hex::encode(bundle.bls_secret()),
            "3a5e1f0c9b7d2468ace013579bdf02468ace13579bdf0246813579bdf02468ac\
             c3a8f2e7d1b6904c5a3e8f17d2c6b0e49f8a7d3c2b1e0f9a8d7c6b5a4f3e2d1c"
        );
        assert_eq!(
            hex::encode(bundle.pq_root()),
            "f6724ad91bd44a25be5ebdb7c60697f0633025ebafcde0486bd8d0782821875a"
        );
        assert_eq!(bundle.header().secp_derivation, Derivation::V1);
        assert_eq!(bundle.header().bls_derivation, Derivation::V2);
        assert_eq!(
            hex::encode(*bundle.derive_pq_seed::<32>(&TEST_PQ_KEY).unwrap()),
            "d3935225f6b3e5f2967d93f9850f908e9821a4905bee29420de3a5c1fa611e76"
        );
        assert_eq!(
            hex::encode(*bundle.derive_pq_seed::<64>(&TEST_PQ_KEY).unwrap()),
            "310b2527488c3dad312c135c40a76c6c606dc127ce44b721a0e02be54b5f27a8\
             9ec8afae670389e844e16fb652fdc55428c99cbbe4c77001279ce5fd43929ae3"
        );

        // encoding is deterministic given the salt, so it reproduces the file
        let reencoded = bundle.encode("P\u{e4}ssw\u{f6}rd\u{7}").unwrap();
        let reencoded: Value = serde_json::from_str(&reencoded).unwrap();
        assert_eq!(reencoded, serde_json::from_str::<Value>(&contents).unwrap());
    }

    #[test]
    fn test_round_trip_every_derivation() {
        for secp in [Derivation::V1, Derivation::V2] {
            for bls in [Derivation::V1, Derivation::V2] {
                let bundle = with_derivations(secp, bls);
                let decoded =
                    decode(&bundle.encode(test_password()).unwrap(), test_password()).unwrap();
                assert!(decoded.same_as(&bundle));
                assert_eq!(
                    decoded.secp_keypair().unwrap().pubkey().bytes_compressed(),
                    bundle.header().secp_pubkey
                );
                assert_eq!(
                    decoded.bls_keypair().unwrap().pubkey().compress(),
                    bundle.header().bls_pubkey
                );
            }
        }
    }

    #[test]
    fn test_round_trip_every_secret_length() {
        // a v1 secp256k1 secret is a secret key, so always 32 bytes
        let secp_v1 = random_secret(32);
        for len in [MIN_SECRET_LEN, 33, 64, MAX_SECRET_LEN] {
            let secret = random_secret(len);
            for bundle in [
                with_secrets((Derivation::V1, &secp_v1), (Derivation::V2, &secret)),
                with_secrets((Derivation::V2, &secret), (Derivation::V1, &secret)),
            ] {
                let decoded =
                    decode(&bundle.encode(test_password()).unwrap(), test_password()).unwrap();
                assert!(decoded.same_as(&bundle), "length {len}");
            }
        }

        for len in [MIN_SECRET_LEN - 1, MAX_SECRET_LEN + 1] {
            let secret = random_secret(len);
            assert!(matches!(
                KeyBundle::assemble(
                    TEST_LOG_N,
                    random_bytes(),
                    (Derivation::V2, &secret),
                    (Derivation::V2, &random_secret(32)),
                    &random_bytes(),
                ),
                Err(KeystoreError::InvalidSecretLength { key: "secp256k1", len: l }) if l == len
            ));
        }
    }

    #[test]
    fn test_same_as_compares_everything() {
        let bundle = with_derivations(Derivation::V2, Derivation::V2);
        let copy = || KeyBundle {
            header: bundle.header.clone(),
            secp_secret: bundle.secp_secret.clone(),
            bls_secret: bundle.bls_secret.clone(),
            pq_root: bundle.pq_root,
        };
        assert!(copy().same_as(&bundle));

        // same_as does not check that the header matches the secrets, so
        // each change reaches the comparison of the value it changes
        let changes: [fn(&mut KeyBundle); 7] = [
            |b| b.header.salt[0] ^= 1,
            |b| b.secp_secret[0] ^= 1,
            |b| b.secp_secret.push(0),
            |b| *b.bls_secret.last_mut().unwrap() ^= 1,
            |b| {
                b.bls_secret.pop();
            },
            |b| b.pq_root[0] ^= 1,
            |b| b.pq_root[PQ_ROOT_LEN - 1] ^= 1,
        ];
        for (i, change) in changes.iter().enumerate() {
            let mut changed = copy();
            change(&mut changed);
            assert!(!changed.same_as(&bundle), "change {i}");
            assert!(!bundle.same_as(&changed), "change {i}");
        }
    }

    #[test]
    fn test_derivations_match_single_key_keystores() {
        let bundle = with_derivations(Derivation::V1, Derivation::V2);
        let secp = KeystoreSecret::new(bundle.secp_secret().to_vec())
            .to_secp(KeystoreVersion::Legacy)
            .unwrap();
        let bls = KeystoreSecret::new(bundle.bls_secret().to_vec())
            .to_bls(KeystoreVersion::DirectIkm)
            .unwrap();
        assert_eq!(
            secp.pubkey().bytes_compressed(),
            bundle.header().secp_pubkey
        );
        assert_eq!(bls.pubkey().compress(), bundle.header().bls_pubkey);
    }

    #[test]
    fn test_derivation_names() {
        for derivation in [Derivation::V1, Derivation::V2] {
            assert_eq!(
                serde_json::to_value(derivation).unwrap(),
                json!(derivation.as_str())
            );
        }
    }

    #[test]
    fn test_reformatting_is_harmless() {
        let bundle = generate();
        let contents = bundle.encode(test_password()).unwrap();

        // serde_json sorts the keys, and the output is compact
        let mut value: Value = serde_json::from_str(&contents).unwrap();
        let pubkey = value["secp256k1"]["pubkey"]
            .as_str()
            .unwrap()
            .to_uppercase();
        value["secp256k1"]["pubkey"] = json!(pubkey);
        let reformatted = value.to_string();
        assert_ne!(reformatted, contents);

        assert!(decode(&reformatted, test_password())
            .unwrap()
            .same_as(&bundle));
    }

    #[test]
    fn test_wrong_password() {
        let contents = generate().encode(test_password()).unwrap();
        assert!(matches!(
            decode(&contents, &random_password()),
            Err(KeystoreError::DecryptionFailed)
        ));
    }

    #[test]
    fn test_changing_any_value_fails_decryption() {
        let other = generate();
        let bundle = with_derivations(Derivation::V1, Derivation::V2);
        let contents = bundle.encode(test_password()).unwrap();
        let other_secp = hex::encode(other.header().secp_pubkey);
        let other_bls = hex::encode(other.header().bls_pubkey);

        let edits: Vec<(&str, Box<dyn FnOnce(&mut Value)>)> = vec![
            ("salt", Box::new(|v| flip_hex_byte(&mut v["salt"], 0))),
            (
                "scrypt_log_n",
                Box::new(|v| v["scrypt_log_n"] = json!(TEST_LOG_N + 1)),
            ),
            (
                "secp256k1.derivation",
                Box::new(|v| v["secp256k1"]["derivation"] = json!("v2")),
            ),
            (
                "bls12_381.derivation",
                Box::new(|v| v["bls12_381"]["derivation"] = json!("v1")),
            ),
            (
                "derivations swapped",
                Box::new(|v| {
                    v["secp256k1"]["derivation"] = json!("v2");
                    v["bls12_381"]["derivation"] = json!("v1");
                }),
            ),
            (
                "secp256k1.pubkey",
                Box::new(move |v| v["secp256k1"]["pubkey"] = json!(other_secp)),
            ),
            (
                "bls12_381.pubkey",
                Box::new(move |v| v["bls12_381"]["pubkey"] = json!(other_bls)),
            ),
            (
                "SIV tag",
                Box::new(|v| flip_hex_byte(&mut v["ciphertext"], 0)),
            ),
            (
                "a secret's length",
                Box::new(|v| flip_hex_byte(&mut v["ciphertext"], SIV_TAG_LEN)),
            ),
            (
                "encrypted payload",
                Box::new(|v| flip_hex_byte(&mut v["ciphertext"], SIV_TAG_LEN + 40)),
            ),
        ];

        for (name, f) in edits {
            let result = decode(&edit(&contents, f), test_password());
            assert!(
                matches!(result, Err(KeystoreError::DecryptionFailed)),
                "changing {name} did not fail decryption"
            );
        }
    }

    #[test]
    fn test_header_pubkeys_must_match_secrets() {
        let other = generate();
        for change_secp in [true, false] {
            let mut bundle = generate();
            if change_secp {
                bundle.header.secp_pubkey = other.header().secp_pubkey;
            } else {
                bundle.header.bls_pubkey = other.header().bls_pubkey;
            }
            // authenticated, but written with the wrong public key
            let contents = bundle.encode(test_password()).unwrap();
            assert!(matches!(
                decode(&contents, test_password()),
                Err(KeystoreError::PubkeyMismatch)
            ));
        }
    }

    #[test]
    fn test_authentic_payload_that_does_not_split() {
        // a 33-byte secret keeps every payload below long enough to parse
        let bundle = with_secrets(
            (Derivation::V2, &random_secret(33)),
            (Derivation::V2, &random_secret(32)),
        );
        let payload = |secp_len: u8, bls_len: u8| {
            let mut payload = vec![secp_len];
            payload.extend_from_slice(bundle.secp_secret());
            payload.push(bls_len);
            payload.extend_from_slice(bundle.bls_secret());
            payload.extend_from_slice(bundle.pq_root());
            payload
        };
        assert!(decode(
            &encode_raw_payload(&bundle, &payload(33, 32)),
            test_password()
        )
        .unwrap()
        .same_as(&bundle));

        let mut short_root = payload(33, 32);
        short_root.pop();
        let mut long_root = payload(33, 32);
        long_root.push(0);
        let short_secret = payload(31, 32);
        // the BLS secret takes the first byte of the root
        let long_secret = payload(33, 33);
        for payload in [short_root, long_root, short_secret, long_secret] {
            assert!(matches!(
                decode(&encode_raw_payload(&bundle, &payload), test_password()),
                Err(KeystoreError::InvalidBundle("payload"))
            ));
        }
    }

    #[test]
    fn test_structure_is_checked_before_decryption() {
        let contents = generate().encode(test_password()).unwrap();
        let invalid_bundle =
            |f: Box<dyn FnOnce(&mut Value)>| match decode(&edit(&contents, f), test_password()) {
                Err(KeystoreError::InvalidBundle(field)) => field,
                other => panic!("expected InvalidBundle, got {:?}", other.err()),
            };

        assert_eq!(
            invalid_bundle(Box::new(|v| v["version"] = json!(4))),
            "version"
        );
        // checked before scrypt runs: 2^21 at r = 8 would need 2 GiB
        assert_eq!(
            invalid_bundle(Box::new(|v| v["scrypt_log_n"] = json!(MAX_SCRYPT_LOG_N + 1))),
            "scrypt_log_n"
        );
        assert_eq!(
            invalid_bundle(Box::new(|v| v["scrypt_log_n"] = json!(MIN_SCRYPT_LOG_N - 1))),
            "scrypt_log_n"
        );
        assert_eq!(
            invalid_bundle(Box::new(|v| v["salt"] = json!("00"))),
            "salt"
        );
        assert_eq!(
            invalid_bundle(Box::new(|v| v["secp256k1"]["pubkey"] = json!("00"))),
            "secp256k1.pubkey"
        );
        assert_eq!(
            invalid_bundle(Box::new(|v| v["bls12_381"]["pubkey"] = json!("00"))),
            "bls12_381.pubkey"
        );
        for len in [
            SIV_TAG_LEN + MIN_PAYLOAD_LEN - 1,
            SIV_TAG_LEN + MAX_PAYLOAD_LEN + 1,
        ] {
            assert_eq!(
                invalid_bundle(Box::new(
                    move |v| v["ciphertext"] = json!(hex::encode(vec![0_u8; len]))
                )),
                "ciphertext"
            );
        }

        let invalid_json: [Box<dyn FnOnce(&mut Value)>; 5] = [
            Box::new(|v| v["comment"] = json!("unknown field")),
            Box::new(|v| v["secp256k1"]["comment"] = json!("unknown field")),
            Box::new(|v| v["bls12_381"]["derivation"] = json!("v9")),
            Box::new(|v| v["scrypt_log_n"] = json!(256)),
            Box::new(|v| {
                v.as_object_mut().unwrap().remove("salt");
            }),
        ];
        for f in invalid_json {
            assert!(matches!(
                decode(&edit(&contents, f), test_password()),
                Err(KeystoreError::InvalidJSONFormat)
            ));
        }
    }

    #[test]
    fn test_read_header_needs_no_password() {
        let bundle = generate();
        let header = read_header(&bundle.encode(test_password()).unwrap()).unwrap();
        assert_eq!(&header, bundle.header());
    }

    #[test]
    fn test_salt_is_a_hash_of_random_bytes() {
        use rand::{rngs::StdRng, SeedableRng};

        let bundle = KeyBundle::generate(&mut StdRng::seed_from_u64(7), TEST_LOG_N).unwrap();
        // the same generator, drawing what generate drew
        let mut rng = StdRng::seed_from_u64(7);
        let mut draws = [[0_u8; 32]; 4];
        for draw in draws.iter_mut() {
            rng.fill_bytes(draw);
        }
        let [secp_secret, bls_secret, pq_root, salt_seed] = draws;
        assert_eq!(bundle.secp_secret(), secp_secret);
        assert_eq!(bundle.bls_secret(), bls_secret);
        assert_eq!(bundle.pq_root(), &pq_root);
        assert_eq!(
            bundle.header().salt,
            <[u8; 32]>::from(Sha256::digest(salt_seed))
        );
        assert_ne!(bundle.header().salt, salt_seed);
    }

    #[test]
    fn test_pq_seed_depends_only_on_root_and_id() {
        let bundle = generate();
        let seed = bundle.derive_pq_seed::<32>(&TEST_PQ_KEY).unwrap();

        // re-encrypted under another password and salt, with the same root
        let mut reencrypted = KeyBundle::assemble(
            TEST_LOG_N + 1,
            random_bytes(),
            (bundle.header().secp_derivation, bundle.secp_secret()),
            (bundle.header().bls_derivation, bundle.bls_secret()),
            bundle.pq_root(),
        )
        .unwrap();
        let password = random_password();
        let contents = reencrypted.encode(&password).unwrap();
        reencrypted = decode(&contents, &password).unwrap();
        assert_eq!(
            *reencrypted.derive_pq_seed::<32>(&TEST_PQ_KEY).unwrap(),
            *seed
        );

        // the same identifiers under another root
        assert_ne!(
            *generate().derive_pq_seed::<32>(&TEST_PQ_KEY).unwrap(),
            *seed
        );
    }

    #[test]
    fn test_pq_seeds_are_independent() {
        let bundle = generate();
        let ids = [
            TEST_PQ_KEY,
            PqKeyId {
                algorithm: "SLH-DSA",
                ..TEST_PQ_KEY
            },
            PqKeyId {
                parameter_set: "ML-DSA-87",
                ..TEST_PQ_KEY
            },
            PqKeyId {
                role: "other",
                ..TEST_PQ_KEY
            },
            PqKeyId {
                generation: 1,
                ..TEST_PQ_KEY
            },
            // the same bytes split differently between fields
            PqKeyId {
                algorithm: "ML-DSAM",
                parameter_set: "L-DSA-65",
                ..TEST_PQ_KEY
            },
        ];
        let mut seeds: Vec<[u8; 32]> = ids
            .iter()
            .map(|id| *bundle.derive_pq_seed::<32>(id).unwrap())
            .collect();
        // a longer seed for the same key does not start with the shorter one
        let long_seed = bundle.derive_pq_seed::<64>(&TEST_PQ_KEY).unwrap();
        seeds.push(long_seed[..32].try_into().unwrap());

        let count = seeds.len();
        seeds.sort();
        seeds.dedup();
        assert_eq!(seeds.len(), count);
    }

    #[test]
    fn test_invalid_pq_key_ids() {
        let bundle = generate();
        let too_long: &'static str = Box::leak("a".repeat(256).into_boxed_str());
        let invalid = [
            (
                PqKeyId {
                    algorithm: "",
                    ..TEST_PQ_KEY
                },
                "algorithm",
            ),
            (
                PqKeyId {
                    parameter_set: too_long,
                    ..TEST_PQ_KEY
                },
                "parameter_set",
            ),
            (
                PqKeyId {
                    role: "r\u{f4}le",
                    ..TEST_PQ_KEY
                },
                "role",
            ),
        ];
        for (id, field) in invalid {
            assert!(matches!(
                bundle.derive_pq_seed::<32>(&id),
                Err(KeystoreError::InvalidPqKeyId(f)) if f == field
            ));
        }
        assert!(matches!(
            bundle.derive_pq_seed::<0>(&TEST_PQ_KEY),
            Err(KeystoreError::InvalidPqKeyId("seed length"))
        ));
        assert!(bundle
            .derive_pq_seed::<MAX_PQ_SEED_LEN>(&TEST_PQ_KEY)
            .is_ok());
        assert!(matches!(
            bundle.derive_pq_seed::<{ MAX_PQ_SEED_LEN + 1 }>(&TEST_PQ_KEY),
            Err(KeystoreError::InvalidPqKeyId("seed length"))
        ));
    }
}
