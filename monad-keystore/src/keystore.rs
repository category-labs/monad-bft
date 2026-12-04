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

use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

use monad_bls::BlsKeyPair;
use monad_secp::KeyPair;
use rand::{rngs::OsRng, CryptoRng, RngCore};
use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::{
    checksum_module::{ChecksumError, ChecksumHash},
    cipher_module::{Aes128Params, CipherModule, CipherParams},
    hex_string::{deserialize_bytes_from_hex_string, serialize_bytes_to_hex_string},
    kdf_module::{KDFError, KDFModule, KDFParams, ScryptParams},
};

/// Length of the secret key in a v1 keystore, which v3 keeps as its first part.
pub const LEGACY_SECRET_LEN: usize = 32;
/// Length of the post-quantum seed that v3 appends to the v1 secret key.
pub const PQ_SEED_LEN: usize = 32;

/// Hashed before the key and ciphertext in a v3 checksum, so a v3 file
/// relabeled as v1 or v2 (or the reverse) fails the checksum.
const V3_CHECKSUM_DOMAIN: &[u8] = b"monad-keystore/v3/checksum\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(try_from = "u32", into = "u32")]
pub enum KeystoreVersion {
    /// The secret is the secret key itself.
    #[default]
    Legacy = 1,
    /// The secret is an IKM that the secret key is derived from.
    DirectIkm = 2,
    /// The secret is a v1 secret key followed by a random post-quantum seed.
    /// Only produced by upgrading a v1 keystore.
    LegacyWithPqSeed = 3,
}

impl KeystoreVersion {
    fn checksum_domain(self) -> &'static [u8] {
        match self {
            KeystoreVersion::Legacy | KeystoreVersion::DirectIkm => &[],
            KeystoreVersion::LegacyWithPqSeed => V3_CHECKSUM_DOMAIN,
        }
    }

    /// v1 and v2 have never enforced a length here, and still do not.
    fn check_secret_len(self, actual: usize) -> Result<(), KeystoreError> {
        let expected = match self {
            KeystoreVersion::Legacy | KeystoreVersion::DirectIkm => return Ok(()),
            KeystoreVersion::LegacyWithPqSeed => LEGACY_SECRET_LEN + PQ_SEED_LEN,
        };
        if actual == expected {
            Ok(())
        } else {
            Err(KeystoreError::InvalidSecretLength {
                version: self,
                expected,
                actual,
            })
        }
    }
}

impl TryFrom<u32> for KeystoreVersion {
    type Error = String;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(KeystoreVersion::Legacy),
            2 => Ok(KeystoreVersion::DirectIkm),
            3 => Ok(KeystoreVersion::LegacyWithPqSeed),
            _ => Err(format!("Unknown keystore version: {}", value)),
        }
    }
}

impl From<KeystoreVersion> for u32 {
    fn from(version: KeystoreVersion) -> Self {
        version as u32
    }
}

impl std::fmt::Display for KeystoreVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KeystoreVersion::Legacy => write!(f, "v1 (Legacy)"),
            KeystoreVersion::DirectIkm => write!(f, "v2 (Direct IKM)"),
            KeystoreVersion::LegacyWithPqSeed => write!(f, "v3 (Legacy with PQ seed)"),
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Keystore {
    #[serde(default)]
    pub version: KeystoreVersion,
    #[serde(
        serialize_with = "serialize_bytes_to_hex_string",
        deserialize_with = "deserialize_bytes_from_hex_string"
    )]
    pub ciphertext: Vec<u8>,
    #[serde(
        serialize_with = "serialize_bytes_to_hex_string",
        deserialize_with = "deserialize_bytes_from_hex_string"
    )]
    pub checksum: Vec<u8>,
    #[serde(flatten)]
    pub crypto: CryptoModules,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CryptoModules {
    pub cipher: CipherModule,
    pub kdf: KDFModule,
    pub hash: ChecksumHash,
}

#[derive(Debug)]
pub enum KeystoreError {
    InvalidJSONFormat,
    KDFError(KDFError),
    ChecksumError(ChecksumError),
    FileIOError(std::io::Error),
    InvalidSecretLength {
        version: KeystoreVersion,
        expected: usize,
        actual: usize,
    },
    /// This version cannot be written directly; v3 comes only from upgrading v1.
    CannotCreateVersion(KeystoreVersion),
    /// Only v1 keystores can be upgraded.
    NotUpgradable(KeystoreVersion),
    /// The upgraded keystore did not read back as written.
    UpgradeVerificationFailed,
}

impl From<serde_json::Error> for KeystoreError {
    fn from(_err: serde_json::Error) -> KeystoreError {
        KeystoreError::InvalidJSONFormat
    }
}

impl From<std::io::Error> for KeystoreError {
    fn from(err: std::io::Error) -> KeystoreError {
        KeystoreError::FileIOError(err)
    }
}

#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct KeystoreSecret(Vec<u8>);

impl KeystoreSecret {
    pub fn new(data: Vec<u8>) -> Self {
        Self(data)
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn to_bls(mut self, version: KeystoreVersion) -> Result<BlsKeyPair, KeystoreError> {
        match version {
            KeystoreVersion::Legacy => {
                BlsKeyPair::from_bytes(self.as_mut()).map_err(|_| KeystoreError::InvalidJSONFormat)
            }
            KeystoreVersion::DirectIkm => {
                BlsKeyPair::from_ikm(self.as_mut()).map_err(|_| KeystoreError::InvalidJSONFormat)
            }
            KeystoreVersion::LegacyWithPqSeed => BlsKeyPair::from_bytes(self.legacy_secret_mut()?)
                .map_err(|_| KeystoreError::InvalidJSONFormat),
        }
    }

    pub fn to_secp(mut self, version: KeystoreVersion) -> Result<KeyPair, KeystoreError> {
        match version {
            KeystoreVersion::Legacy => {
                KeyPair::from_bytes(self.as_mut()).map_err(|_| KeystoreError::InvalidJSONFormat)
            }
            KeystoreVersion::DirectIkm => {
                KeyPair::from_ikm(self.as_ref()).map_err(|_| KeystoreError::InvalidJSONFormat)
            }
            KeystoreVersion::LegacyWithPqSeed => KeyPair::from_bytes(self.legacy_secret_mut()?)
                .map_err(|_| KeystoreError::InvalidJSONFormat),
        }
    }

    /// For a v3 secret, the v1 secret key and the post-quantum seed.
    /// `None` for other versions, or if the secret has the wrong length.
    pub fn split_pq_seed(&self, version: KeystoreVersion) -> Option<(&[u8], &[u8])> {
        (version == KeystoreVersion::LegacyWithPqSeed
            && self.0.len() == LEGACY_SECRET_LEN + PQ_SEED_LEN)
            .then(|| self.0.split_at(LEGACY_SECRET_LEN))
    }

    /// The v1 secret key at the start of a v3 secret.
    fn legacy_secret_mut(&mut self) -> Result<&mut [u8], KeystoreError> {
        KeystoreVersion::LegacyWithPqSeed.check_secret_len(self.0.len())?;
        Ok(&mut self.0[..LEGACY_SECRET_LEN])
    }
}

impl From<Vec<u8>> for KeystoreSecret {
    fn from(data: Vec<u8>) -> Self {
        Self::new(data)
    }
}

impl AsRef<[u8]> for KeystoreSecret {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl AsMut<[u8]> for KeystoreSecret {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.0
    }
}

impl CryptoModules {
    pub fn new(str: &str) -> Result<Self, KeystoreError> {
        serde_json::from_str(str).map_err(|_| KeystoreError::InvalidJSONFormat)
    }

    // Default parameters if cryptographic modules not provided
    pub fn create_default<R: RngCore + CryptoRng>(rng: &mut R) -> Self {
        // create parameters
        let mut iv = vec![0u8; 16];
        rng.fill_bytes(&mut iv);
        let mut salt = vec![0u8; 32];
        rng.fill_bytes(&mut salt);

        CryptoModules {
            cipher: CipherModule {
                cipher_function: String::from("AES_128_CTR"),
                params: CipherParams::Aes128Params(Aes128Params { iv }),
            },
            kdf: KDFModule {
                kdf_name: String::from("scrypt"),
                params: KDFParams::Scrypt(ScryptParams {
                    salt,
                    key_len: 32,
                    n: 262144,
                    r: 8,
                    p: 1,
                }),
            },
            hash: ChecksumHash::SHA256,
        }
    }

    /// Encrypt the secret with a passphrase Returns the corresponding
    /// ciphertext and checksum
    ///
    /// Password normalization
    /// https://eips.ethereum.org/EIPS/eip-2335#password-requirements
    /// > The password is a string of arbitrary unicode characters. The password
    /// > is first converted to its NFKD representation, then the control codes
    /// > (specified below) are stripped from the password and finally it is
    /// > UTF-8 encoded.
    pub fn encrypt(
        &self,
        secret: &[u8],
        password: &str,
    ) -> Result<(Vec<u8>, Vec<u8>), KeystoreError> {
        self.encrypt_with_checksum_domain(secret, password, &[])
    }

    /// Decrypt the ciphertext with the passphrase
    /// Returns the corresponding secret
    ///
    /// See [CryptoModules::encrypt] for password normalization
    pub fn decrypt(
        &self,
        ciphertext: &[u8],
        password: &str,
        checksum: &[u8],
    ) -> Result<KeystoreSecret, KeystoreError> {
        self.decrypt_with_checksum_domain(ciphertext, password, checksum, &[])
    }

    fn encrypt_with_checksum_domain(
        &self,
        secret: &[u8],
        password: &str,
        checksum_domain: &[u8],
    ) -> Result<(Vec<u8>, Vec<u8>), KeystoreError> {
        let mut encryption_key = self.derive_key(password)?;

        let ciphertext = self.cipher.encrypt(secret, &encryption_key);
        let checksum =
            self.hash
                .generate_checksum_with_domain(checksum_domain, &encryption_key, &ciphertext);

        encryption_key.zeroize();

        Ok((ciphertext, checksum))
    }

    fn decrypt_with_checksum_domain(
        &self,
        ciphertext: &[u8],
        password: &str,
        checksum: &[u8],
        checksum_domain: &[u8],
    ) -> Result<KeystoreSecret, KeystoreError> {
        let mut decryption_key = self.derive_key(password)?;

        let verified = self.hash.verify_checksum_with_domain(
            checksum_domain,
            &decryption_key,
            ciphertext,
            checksum,
        );
        if let Err(err) = verified {
            decryption_key.zeroize();
            return Err(KeystoreError::ChecksumError(err));
        }

        let result = self.cipher.decrypt(ciphertext, &decryption_key);
        decryption_key.zeroize();

        Ok(KeystoreSecret::new(result))
    }

    fn derive_key(&self, password: &str) -> Result<Vec<u8>, KeystoreError> {
        let password_nfkd = password
            .nfkd()
            .filter(|&c| !c.is_control())
            .collect::<String>();

        self.kdf
            .derive_key(password_nfkd.as_bytes())
            .map_err(KeystoreError::KDFError)
    }
}

impl Keystore {
    // Creates a new keystore json file by providing a secret
    pub fn create_keystore_json(
        keystore_secret: &[u8],
        password: &str,
        path: &Path,
    ) -> Result<(), KeystoreError> {
        Self::create_keystore_json_with_version(
            keystore_secret,
            password,
            path,
            KeystoreVersion::Legacy,
        )
    }

    // Creates a new keystore json file with specified version.
    // v3 keystores can only be created by upgrading a v1 keystore.
    pub fn create_keystore_json_with_version(
        keystore_secret: &[u8],
        password: &str,
        path: &Path,
        version: KeystoreVersion,
    ) -> Result<(), KeystoreError> {
        if version == KeystoreVersion::LegacyWithPqSeed {
            return Err(KeystoreError::CannotCreateVersion(version));
        }

        let contents = Self::encode(
            CryptoModules::create_default(&mut OsRng),
            keystore_secret,
            password,
            version,
        )?;

        let mut file = File::create(path)?;
        file.write_all(contents.as_bytes())?;
        Ok(())
    }

    /// Encrypts `keystore_secret` and serializes the keystore json.
    pub(crate) fn encode(
        crypto_modules: CryptoModules,
        keystore_secret: &[u8],
        password: &str,
        version: KeystoreVersion,
    ) -> Result<String, KeystoreError> {
        version.check_secret_len(keystore_secret.len())?;

        let (ciphertext, checksum) = crypto_modules.encrypt_with_checksum_domain(
            keystore_secret,
            password,
            version.checksum_domain(),
        )?;

        let keystore = Keystore {
            version,
            ciphertext,
            checksum,
            crypto: crypto_modules,
        };
        Ok(serde_json::to_string(&keystore)?)
    }

    // Reads a keystore json file and obtain the corresponding keystore secret and version
    pub fn load_key_with_version(
        path: &Path,
        password: &str,
    ) -> Result<(KeystoreSecret, KeystoreVersion), KeystoreError> {
        let mut file = File::open(path)?;
        let mut contents = String::new();
        file.read_to_string(&mut contents)?;

        let keystore: Keystore = serde_json::from_str(&contents)?;
        let keystore_secret = keystore.crypto.decrypt_with_checksum_domain(
            &keystore.ciphertext,
            password,
            &keystore.checksum,
            keystore.version.checksum_domain(),
        )?;
        keystore.version.check_secret_len(keystore_secret.len())?;

        Ok((keystore_secret, keystore.version))
    }

    /// Upgrades a v1 keystore to v3 by appending a fresh random post-quantum
    /// seed to its secret key. The secret key, and so the node ID, is unchanged.
    ///
    /// Writes a new keystore at `output_path` with the permissions of
    /// `input_path`, using the same password. Never modifies `input_path`,
    /// and refuses to overwrite an existing file. On success the new file and
    /// its directory entry have been synced to disk.
    ///
    /// The seed is random: upgrading two copies of the same v1 keystore gives
    /// two different seeds for one identity. Upgrade once, then replace every
    /// copy of the v1 keystore with the result.
    #[cfg(feature = "pq-seed-upgrade")]
    pub fn upgrade_legacy_with_pq_seed<R: RngCore + CryptoRng>(
        rng: &mut R,
        input_path: &Path,
        output_path: &Path,
        password: &str,
    ) -> Result<(), KeystoreError> {
        let target = KeystoreVersion::LegacyWithPqSeed;

        let (legacy_secret, version) = Self::load_key_with_version(input_path, password)?;
        if version != KeystoreVersion::Legacy {
            return Err(KeystoreError::NotUpgradable(version));
        }
        if legacy_secret.len() != LEGACY_SECRET_LEN {
            return Err(KeystoreError::InvalidSecretLength {
                version,
                expected: LEGACY_SECRET_LEN,
                actual: legacy_secret.len(),
            });
        }

        let mut upgraded = KeystoreSecret::new(vec![0; LEGACY_SECRET_LEN + PQ_SEED_LEN]);
        upgraded.as_mut()[..LEGACY_SECRET_LEN].copy_from_slice(legacy_secret.as_ref());
        rng.fill_bytes(&mut upgraded.as_mut()[LEGACY_SECRET_LEN..]);

        let contents = Self::encode(
            CryptoModules::create_default(rng),
            upgraded.as_ref(),
            password,
            target,
        )?;

        let permissions = std::fs::metadata(input_path)?.permissions();
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        // Create the file private to its owner. Permissions are checked only at
        // open, so anyone who opened it before a later chmod could read the seed
        // once it is written.
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(output_path)?;

        let written = (|| -> Result<(), KeystoreError> {
            file.set_permissions(permissions)?;
            file.write_all(contents.as_bytes())?;
            file.sync_all()?;
            // the new directory entry is not durable until its directory is synced
            #[cfg(unix)]
            sync_parent_dir(output_path)?;

            let (reloaded, reloaded_version) = Self::load_key_with_version(output_path, password)?;
            if reloaded_version == target && reloaded.as_ref() == upgraded.as_ref() {
                Ok(())
            } else {
                Err(KeystoreError::UpgradeVerificationFailed)
            }
        })();

        if written.is_err() {
            // created above with create_new, so this file is ours to remove
            let _ = std::fs::remove_file(output_path);
        }
        written
    }

    pub fn load_bls_key(path: &Path, password: &str) -> Result<BlsKeyPair, KeystoreError> {
        let (keystore_secret, version) = Keystore::load_key_with_version(path, password)?;
        keystore_secret.to_bls(version)
    }

    pub fn load_secp_key(path: &Path, password: &str) -> Result<KeyPair, KeystoreError> {
        let (keystore_secret, version) = Keystore::load_key_with_version(path, password)?;
        keystore_secret.to_secp(version)
    }
}

#[cfg(all(unix, feature = "pq-seed-upgrade"))]
fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    File::open(parent)?.sync_all()
}

#[cfg(test)]
mod test {
    use std::path::Path;

    use monad_bls::BlsKeyPair;
    use monad_secp::KeyPair;
    use rand::rngs::OsRng;
    use serde_json::{json, Value};
    use tempfile::TempDir;

    use crate::{
        checksum_module::ChecksumError,
        kdf_module::KDFParams,
        keystore::{
            CryptoModules, Keystore, KeystoreError, KeystoreSecret, KeystoreVersion,
            LEGACY_SECRET_LEN, V3_CHECKSUM_DOMAIN,
        },
    };

    // valid as both a secp256k1 and a BLS secret
    const LEGACY_SK: &str = "6dd19c802af753f5b89d11becba0aeafe91493e14ade082c3af4e5797cae29b5";
    const PQ_SEED: &str = "f6724ad91bd44a25be5ebdb7c60697f0633025ebafcde0486bd8d0782821875a";
    const PASSWORD: &str = "testing";

    /// scrypt with N = 2^10 instead of 2^18, to keep tests fast
    fn fast_crypto_modules() -> CryptoModules {
        let mut crypto_modules = CryptoModules::create_default(&mut OsRng);
        let KDFParams::Scrypt(params) = &mut crypto_modules.kdf.params else {
            unreachable!("default kdf is scrypt");
        };
        params.n = 1024;
        crypto_modules
    }

    fn write_keystore(path: &Path, secret: &[u8], version: KeystoreVersion) {
        let contents = Keystore::encode(fast_crypto_modules(), secret, PASSWORD, version).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    fn v3_secret() -> Vec<u8> {
        [
            hex::decode(LEGACY_SK).unwrap(),
            hex::decode(PQ_SEED).unwrap(),
        ]
        .concat()
    }

    fn set_version(path: &Path, version: u32) {
        let mut keystore: Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        keystore["version"] = json!(version);
        std::fs::write(path, keystore.to_string()).unwrap();
    }

    fn legacy_secp_pubkey() -> monad_secp::PubKey {
        KeyPair::from_bytes(&mut hex::decode(LEGACY_SK).unwrap())
            .unwrap()
            .pubkey()
    }

    // Computed independently of this crate: scrypt from Python's hashlib,
    // AES-128-CTR from openssl, checksum = SHA-256(domain || key[16..] || ciphertext).
    #[test]
    fn test_v3_known_answer() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("v3.json");
        let keystore_json = json!({
            "version": 3,
            "ciphertext": "d214831b177b885278813770d325d09ccfa209d00dab968163e08a1646f14ce3\
                           8e8120d58d793954c42d0abd8b4cbf5cc72428912624aae4a4afb866dd4032b7",
            "checksum": "c63591bf05faf24f5b50f37e9dcddf2314a114f02e878f5d6ef27ad41b8a200f",
            "kdf": {
                "kdf_name": "scrypt",
                "params": {
                    "salt": "7bc17162e8ce0722ea494eac22b5ceb051b197712b3175196a583b73c2376f25",
                    "key_len": 32,
                    "N": 1024,
                    "r": 8,
                    "p": 1
                }
            },
            "hash": "SHA256",
            "cipher": {
                "cipher_function": "AES_128_CTR",
                "params": {
                    "iv": "325ef944f98c04a7c936cd516e7b742f"
                }
            }
        });
        std::fs::write(&path, keystore_json.to_string()).unwrap();

        let (secret, version) = Keystore::load_key_with_version(&path, PASSWORD).unwrap();
        assert_eq!(version, KeystoreVersion::LegacyWithPqSeed);
        let (legacy_secret, pq_seed) = secret.split_pq_seed(version).unwrap();
        assert_eq!(hex::encode(legacy_secret), LEGACY_SK);
        assert_eq!(hex::encode(pq_seed), PQ_SEED);

        let keypair = Keystore::load_secp_key(&path, PASSWORD).unwrap();
        assert_eq!(keypair.pubkey(), legacy_secp_pubkey());
    }

    #[test]
    fn test_v3_version_number() {
        assert_eq!(
            KeystoreVersion::try_from(3),
            Ok(KeystoreVersion::LegacyWithPqSeed)
        );
        assert_eq!(u32::from(KeystoreVersion::LegacyWithPqSeed), 3);
        assert!(KeystoreVersion::try_from(4).is_err());
    }

    #[test]
    fn test_v3_loads_the_v1_secret_key() {
        let temp_dir = TempDir::new().unwrap();
        let v1_path = temp_dir.path().join("v1.json");
        let v3_path = temp_dir.path().join("v3.json");
        write_keystore(
            &v1_path,
            &hex::decode(LEGACY_SK).unwrap(),
            KeystoreVersion::Legacy,
        );
        write_keystore(&v3_path, &v3_secret(), KeystoreVersion::LegacyWithPqSeed);

        let v1_secp = Keystore::load_secp_key(&v1_path, PASSWORD).unwrap();
        let v3_secp = Keystore::load_secp_key(&v3_path, PASSWORD).unwrap();
        assert_eq!(v1_secp.pubkey(), v3_secp.pubkey());
        assert_eq!(v3_secp.pubkey(), legacy_secp_pubkey());

        let v1_bls = Keystore::load_bls_key(&v1_path, PASSWORD).unwrap();
        let v3_bls = Keystore::load_bls_key(&v3_path, PASSWORD).unwrap();
        assert_eq!(v1_bls.pubkey(), v3_bls.pubkey());
        assert_eq!(
            v3_bls.pubkey(),
            BlsKeyPair::from_bytes(hex::decode(LEGACY_SK).unwrap())
                .unwrap()
                .pubkey()
        );
    }

    #[test]
    fn test_relabeled_version_fails_checksum() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("keystore.json");
        let is_checksum_error = |result: Result<_, KeystoreError>| {
            matches!(
                result,
                Err(KeystoreError::ChecksumError(
                    ChecksumError::FailedChecksumVerification
                ))
            )
        };

        // v3 passed off as v1 or v2: v2 would otherwise load a different secp key
        for relabeled in [1, 2] {
            write_keystore(&path, &v3_secret(), KeystoreVersion::LegacyWithPqSeed);
            set_version(&path, relabeled);
            assert!(is_checksum_error(Keystore::load_key_with_version(
                &path, PASSWORD
            )));
        }

        // v1 or v2 passed off as v3, even with a 64-byte secret
        for version in [KeystoreVersion::Legacy, KeystoreVersion::DirectIkm] {
            write_keystore(&path, &v3_secret(), version);
            set_version(&path, 3);
            assert!(is_checksum_error(Keystore::load_key_with_version(
                &path, PASSWORD
            )));
        }
    }

    #[test]
    fn test_v3_requires_exact_secret_length() {
        fn is_length_error<T>(result: Result<T, KeystoreError>, actual: usize) -> bool {
            matches!(
                result,
                Err(KeystoreError::InvalidSecretLength {
                    version: KeystoreVersion::LegacyWithPqSeed,
                    expected: 64,
                    actual: a,
                }) if a == actual
            )
        }

        // writing
        for len in [LEGACY_SECRET_LEN, 63, 65] {
            let result = Keystore::encode(
                fast_crypto_modules(),
                &vec![1; len],
                PASSWORD,
                KeystoreVersion::LegacyWithPqSeed,
            );
            assert!(is_length_error(result, len));
        }

        // reading: a v3 label and checksum over a 32-byte secret
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("short.json");
        let crypto = fast_crypto_modules();
        let (ciphertext, checksum) = crypto
            .encrypt_with_checksum_domain(
                &hex::decode(LEGACY_SK).unwrap(),
                PASSWORD,
                V3_CHECKSUM_DOMAIN,
            )
            .unwrap();
        let keystore = Keystore {
            version: KeystoreVersion::LegacyWithPqSeed,
            ciphertext,
            checksum,
            crypto,
        };
        std::fs::write(&path, serde_json::to_string(&keystore).unwrap()).unwrap();
        assert!(is_length_error(
            Keystore::load_key_with_version(&path, PASSWORD),
            LEGACY_SECRET_LEN
        ));

        // converting a secret that did not come from a keystore file
        let short = KeystoreSecret::new(hex::decode(LEGACY_SK).unwrap());
        assert!(short
            .split_pq_seed(KeystoreVersion::LegacyWithPqSeed)
            .is_none());
        assert!(is_length_error(
            short.clone().to_secp(KeystoreVersion::LegacyWithPqSeed),
            LEGACY_SECRET_LEN
        ));
        assert!(is_length_error(
            short.to_bls(KeystoreVersion::LegacyWithPqSeed),
            LEGACY_SECRET_LEN
        ));

        // only v3 splits
        let full = KeystoreSecret::new(v3_secret());
        assert!(full.split_pq_seed(KeystoreVersion::Legacy).is_none());
        assert!(full.split_pq_seed(KeystoreVersion::DirectIkm).is_none());
    }

    #[test]
    fn test_create_keystore_json_rejects_v3() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("v3.json");
        let result = Keystore::create_keystore_json_with_version(
            &v3_secret(),
            PASSWORD,
            &path,
            KeystoreVersion::LegacyWithPqSeed,
        );
        assert!(matches!(
            result,
            Err(KeystoreError::CannotCreateVersion(
                KeystoreVersion::LegacyWithPqSeed
            ))
        ));
        assert!(!path.exists());
    }

    #[cfg(feature = "pq-seed-upgrade")]
    mod upgrade {
        use super::*;

        #[test]
        fn test_upgrade_v1_to_v3() {
            let temp_dir = TempDir::new().unwrap();
            let input = temp_dir.path().join("v1.json");
            let output = temp_dir.path().join("v3.json");
            write_keystore(
                &input,
                &hex::decode(LEGACY_SK).unwrap(),
                KeystoreVersion::Legacy,
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&input, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            let input_before = std::fs::read(&input).unwrap();

            Keystore::upgrade_legacy_with_pq_seed(&mut OsRng, &input, &output, PASSWORD).unwrap();

            assert_eq!(std::fs::read(&input).unwrap(), input_before);

            let (secret, version) = Keystore::load_key_with_version(&output, PASSWORD).unwrap();
            assert_eq!(version, KeystoreVersion::LegacyWithPqSeed);
            let (legacy_secret, pq_seed) = secret.split_pq_seed(version).unwrap();
            assert_eq!(hex::encode(legacy_secret), LEGACY_SK);
            assert_ne!(pq_seed, [0u8; 32].as_slice());
            assert_eq!(
                secret.to_secp(version).unwrap().pubkey(),
                legacy_secp_pubkey()
            );

            // the output uses the default KDF strength, not the input's
            let keystore: Value =
                serde_json::from_str(&std::fs::read_to_string(&output).unwrap()).unwrap();
            assert_eq!(keystore["kdf"]["params"]["n"], json!(262144));

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = std::fs::metadata(&output).unwrap().permissions().mode();
                assert_eq!(mode & 0o777, 0o600);
            }
        }

        #[test]
        fn test_upgrade_refuses_existing_output() {
            let temp_dir = TempDir::new().unwrap();
            let input = temp_dir.path().join("v1.json");
            let output = temp_dir.path().join("existing.json");
            write_keystore(
                &input,
                &hex::decode(LEGACY_SK).unwrap(),
                KeystoreVersion::Legacy,
            );
            std::fs::write(&output, "do not touch").unwrap();

            let result =
                Keystore::upgrade_legacy_with_pq_seed(&mut OsRng, &input, &output, PASSWORD);
            assert!(matches!(
                result,
                Err(KeystoreError::FileIOError(e)) if e.kind() == std::io::ErrorKind::AlreadyExists
            ));
            assert_eq!(std::fs::read_to_string(&output).unwrap(), "do not touch");

            // upgrading in place is the same case
            let result =
                Keystore::upgrade_legacy_with_pq_seed(&mut OsRng, &input, &input, PASSWORD);
            assert!(matches!(result, Err(KeystoreError::FileIOError(_))));
        }

        #[test]
        fn test_upgrade_requires_valid_v1_input() {
            let temp_dir = TempDir::new().unwrap();
            let input = temp_dir.path().join("input.json");
            let output = temp_dir.path().join("output.json");
            let upgrade = |password: &str| {
                Keystore::upgrade_legacy_with_pq_seed(&mut OsRng, &input, &output, password)
            };

            write_keystore(
                &input,
                &hex::decode(LEGACY_SK).unwrap(),
                KeystoreVersion::DirectIkm,
            );
            assert!(matches!(
                upgrade(PASSWORD),
                Err(KeystoreError::NotUpgradable(KeystoreVersion::DirectIkm))
            ));

            // upgrading again would create a second seed for the same identity
            write_keystore(&input, &v3_secret(), KeystoreVersion::LegacyWithPqSeed);
            assert!(matches!(
                upgrade(PASSWORD),
                Err(KeystoreError::NotUpgradable(
                    KeystoreVersion::LegacyWithPqSeed
                ))
            ));

            write_keystore(&input, &[1; 31], KeystoreVersion::Legacy);
            assert!(matches!(
                upgrade(PASSWORD),
                Err(KeystoreError::InvalidSecretLength {
                    version: KeystoreVersion::Legacy,
                    expected: 32,
                    actual: 31,
                })
            ));

            write_keystore(
                &input,
                &hex::decode(LEGACY_SK).unwrap(),
                KeystoreVersion::Legacy,
            );
            assert!(matches!(
                upgrade("wrong password"),
                Err(KeystoreError::ChecksumError(_))
            ));

            assert!(!output.exists());
        }
    }

    #[test]
    fn test_keystore_encrypt() {
        let keystore_json = json!({
            "kdf": {
                "kdf_name": "scrypt",
                "params": {
                    "salt": "563198eb58ea328782ae76a9127b3e58e7af73f93387d77a31d4322b45ba91be",
                    "key_len": 32,
                    "N": 262144,
                    "r": 8,
                    "p": 1
                }
            },
            "hash": "SHA256",
            "cipher": {
                "cipher_function": "AES_128_CTR",
                "params": {
                    "iv": "af29e87a9fd4699e335f718d03e30ed9"
                }
            }
        });
        let sk = "6dd19c802af753f5b89d11becba0aeafe91493e14ade082c3af4e5797cae29b5";
        let password = "".to_owned();

        let serialized_json = keystore_json.to_string();
        let crypto_params = CryptoModules::new(&serialized_json).expect("invalid json format");

        let result = crypto_params
            .encrypt(&hex::decode(sk).unwrap(), &password)
            .expect("encryption failed");
        let expected_ciphertext =
            "c2755caf2c080f939f2b23ce55e6dfbf7430ac36593d778206a60f968baa7055";
        let expected_checksum = "fc52d979838891dbb18fb42e116403582b20dc4c40169d5ceec99419079eb6c4";

        assert!(hex::encode(result.0) == expected_ciphertext);
        assert!(hex::encode(result.1) == expected_checksum);
    }

    #[test]
    fn test_keystore_decrypt() {
        let keystore_json = json!({
            "kdf": {
                "kdf_name": "scrypt",
                "params": {
                    "salt": "563198eb58ea328782ae76a9127b3e58e7af73f93387d77a31d4322b45ba91be",
                    "key_len": 32,
                    "N": 262144,
                    "r": 8,
                    "p": 1
                }
            },
            "hash": "SHA256",
            "cipher": {
                "cipher_function": "AES_128_CTR",
                "params": {
                    "iv": "af29e87a9fd4699e335f718d03e30ed9"
                }
            }
        });

        let password = "".to_owned();
        let ciphertext = "c2755caf2c080f939f2b23ce55e6dfbf7430ac36593d778206a60f968baa7055";
        let checksum = "fc52d979838891dbb18fb42e116403582b20dc4c40169d5ceec99419079eb6c4";
        let expected_sk = "6dd19c802af753f5b89d11becba0aeafe91493e14ade082c3af4e5797cae29b5";

        let serialized_json = keystore_json.to_string();
        let crypto_params = CryptoModules::new(&serialized_json).expect("invalid json format");

        let sk = crypto_params
            .decrypt(
                &hex::decode(ciphertext).unwrap(),
                &password,
                &hex::decode(checksum).unwrap(),
            )
            .expect("decryption failed");

        assert!(hex::encode(sk) == expected_sk);
    }

    #[test]
    fn test_keystore_file() {
        let file_path = Path::new("./test-keys");
        let secret = "6dd19c802af753f5b89d11becba0aeafe91493e14ade082c3af4e5797cae29b5";
        let password = "testing";

        // create keystore json file
        let result =
            Keystore::create_keystore_json(&hex::decode(secret).unwrap(), password, file_path);
        assert!(result.is_ok());

        // decrypt keystore json file and verify version
        let (retrieved_secret, version) =
            Keystore::load_key_with_version(file_path, password).unwrap();
        assert!(hex::encode(retrieved_secret) == secret);
        assert_eq!(version, crate::keystore::KeystoreVersion::Legacy);
    }
}
