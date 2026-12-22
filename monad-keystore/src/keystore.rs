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
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

use monad_bls::BlsKeyPair;
use monad_secp::KeyPair;
use rand::{rngs::OsRng, CryptoRng, RngCore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use unicode_normalization::UnicodeNormalization;
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::{
    bundle::{self, BundleHeader, KeyBundle, BUNDLE_VERSION},
    checksum_module::{ChecksumError, ChecksumHash},
    cipher_module::{Aes128Params, CipherModule, CipherParams},
    hex_string::{deserialize_bytes_from_hex_string, serialize_bytes_to_hex_string},
    kdf_module::{KDFError, KDFModule, KDFParams, ScryptParams},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(try_from = "u32", into = "u32")]
pub enum KeystoreVersion {
    #[default]
    Legacy = 1,
    DirectIkm = 2,
}

impl TryFrom<u32> for KeystoreVersion {
    type Error = String;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(KeystoreVersion::Legacy),
            2 => Ok(KeystoreVersion::DirectIkm),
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
    /// A v3 keystore whose named value is invalid.
    InvalidBundle(&'static str),
    /// A v3 keystore did not decrypt: the password is wrong, or the file was
    /// changed.
    DecryptionFailed,
    /// A v3 keystore decrypted, but its secrets do not give the public keys in
    /// its header.
    PubkeyMismatch,
    /// A v3 keystore was given where a single-key keystore was expected.
    UnexpectedBundle,
    /// A single-key keystore was given where a v3 keystore was expected.
    NotABundle,
    /// A single-key keystore to merge has a parameter that no release of this
    /// tool writes; the value names it.
    NonStandardKeystore(&'static str),
    /// A secret to put in a v3 keystore is not 32 to 255 bytes long.
    InvalidSecretLength {
        /// `secp256k1` or `BLS`
        key: &'static str,
        len: usize,
    },
    /// The merged keystore's secp256k1 public key is not the expected one.
    UnexpectedSecpPubkey,
    /// The merged keystore's BLS public key is not the expected one.
    UnexpectedBlsPubkey,
    /// A keystore just written did not read back as written.
    WriteVerificationFailed,
    /// A new v3 keystore is complete and in place at its path, but syncing
    /// its directory failed, so it may not survive a crash.
    InstalledNotDurable(std::io::Error),
    /// A post-quantum key identifier, or the seed length asked for, is
    /// invalid; the value names the field.
    InvalidPqKeyId(&'static str),
    /// A selection lists a generation more than once for the same role.
    DuplicatePqGeneration {
        role: &'static str,
        generation: u32,
    },
    /// A post-quantum key could not be made from its seed.
    PqKey(monad_pq::PqError),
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

/// Password normalization
/// https://eips.ethereum.org/EIPS/eip-2335#password-requirements
/// > The password is a string of arbitrary unicode characters. The password
/// > is first converted to its NFKD representation, then the control codes
/// > (specified below) are stripped from the password and finally it is
/// > UTF-8 encoded.
pub(crate) fn normalize_password(password: &str) -> String {
    password
        .nfkd()
        .filter(|&c| !c.is_control())
        .collect::<String>()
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
        }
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
        // The IV and the salt are written in the clear: see public_random
        let iv = public_random(rng)[..16].to_vec();
        let salt = public_random(rng).to_vec();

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
    /// See `normalize_password` for password normalization
    pub fn encrypt(
        &self,
        secret: &[u8],
        password: &str,
    ) -> Result<(Vec<u8>, Vec<u8>), KeystoreError> {
        let password_nfkd = normalize_password(password);

        let mut encryption_key = self
            .kdf
            .derive_key(password_nfkd.as_bytes())
            .map_err(KeystoreError::KDFError)?;

        let ciphertext = self.cipher.encrypt(secret, &encryption_key);
        let checksum = self.hash.generate_checksum(&encryption_key, &ciphertext);

        encryption_key.zeroize();

        Ok((ciphertext, checksum))
    }

    /// Decrypt the ciphertext with the passphrase
    /// Returns the corresponding secret
    ///
    /// See `normalize_password` for password normalization
    pub fn decrypt(
        &self,
        ciphertext: &[u8],
        password: &str,
        checksum: &[u8],
    ) -> Result<KeystoreSecret, KeystoreError> {
        let password_nfkd = normalize_password(password);

        let mut decryption_key = self
            .kdf
            .derive_key(password_nfkd.as_bytes())
            .map_err(KeystoreError::KDFError)?;

        self.hash
            .verify_checksum(&decryption_key, ciphertext, checksum)
            .map_err(KeystoreError::ChecksumError)?;

        let result = self.cipher.decrypt(ciphertext, &decryption_key);
        decryption_key.zeroize();

        Ok(KeystoreSecret::new(result))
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

    /// Creates a new keystore json file with the specified version. Never
    /// overwrites an existing file.
    pub fn create_keystore_json_with_version(
        keystore_secret: &[u8],
        password: &str,
        path: &Path,
        version: KeystoreVersion,
    ) -> Result<(), KeystoreError> {
        // before scrypt runs; opening with create_new below is what makes
        // sure nothing is replaced
        refuse_existing(path)?;
        let crypto_modules = CryptoModules::create_default(&mut OsRng);
        let (ciphertext, checksum) = crypto_modules.encrypt(keystore_secret, password)?;

        let keystore = Keystore {
            version,
            ciphertext,
            checksum,
            crypto: crypto_modules,
        };
        let contents = serde_json::to_string(&keystore)?;

        let mut file = create_private_file(path)?;
        file.write_all(contents.as_bytes())?;
        Ok(())
    }

    /// Reads and decrypts a keystore of any version.
    pub fn load(path: &Path, password: &str) -> Result<LoadedKeystore, KeystoreError> {
        let contents = read_file(path)?;
        if is_bundle(&contents)? {
            return Ok(LoadedKeystore::Bundle(bundle::decode(&contents, password)?));
        }
        let (secret, version) = decrypt_single_key(&contents, password)?;
        Ok(LoadedKeystore::SingleKey { secret, version })
    }

    /// Reads what a keystore shows without its password.
    pub fn inspect(path: &Path) -> Result<KeystoreInfo, KeystoreError> {
        let contents = read_file(path)?;
        if is_bundle(&contents)? {
            return Ok(KeystoreInfo::Bundle(bundle::read_header(&contents)?));
        }
        let keystore: Keystore = serde_json::from_str(&contents)?;
        Ok(KeystoreInfo::SingleKey(keystore.version))
    }

    /// Reads a v1 or v2 keystore json file and obtains the corresponding
    /// keystore secret and version. A v3 keystore is refused with
    /// [KeystoreError::UnexpectedBundle].
    pub fn load_key_with_version(
        path: &Path,
        password: &str,
    ) -> Result<(KeystoreSecret, KeystoreVersion), KeystoreError> {
        let contents = read_file(path)?;
        if is_bundle(&contents)? {
            return Err(KeystoreError::UnexpectedBundle);
        }
        decrypt_single_key(&contents, password)
    }

    /// Reads and decrypts a v3 keystore.
    pub fn load_bundle(path: &Path, password: &str) -> Result<KeyBundle, KeystoreError> {
        let contents = read_file(path)?;
        if !is_bundle(&contents)? {
            return Err(KeystoreError::NotABundle);
        }
        bundle::decode(&contents, password)
    }

    /// The BLS key of a v1 or v2 keystore. A v3 keystore is refused with
    /// [KeystoreError::UnexpectedBundle]: its keys come from
    /// [Keystore::load_bundle], so that it is decrypted once for all of them.
    pub fn load_bls_key(path: &Path, password: &str) -> Result<BlsKeyPair, KeystoreError> {
        let (keystore_secret, version) = Keystore::load_key_with_version(path, password)?;
        keystore_secret.to_bls(version)
    }

    /// The secp256k1 key of a v1 or v2 keystore. A v3 keystore is refused with
    /// [KeystoreError::UnexpectedBundle], as for [Keystore::load_bls_key].
    pub fn load_secp_key(path: &Path, password: &str) -> Result<KeyPair, KeystoreError> {
        let (keystore_secret, version) = Keystore::load_key_with_version(path, password)?;
        keystore_secret.to_secp(version)
    }
}

/// A decrypted keystore of any version.
pub enum LoadedKeystore {
    /// A v1 or v2 keystore: one secret, for whichever key the file is used for.
    SingleKey {
        secret: KeystoreSecret,
        version: KeystoreVersion,
    },
    /// A v3 keystore: all of a node's secrets.
    Bundle(KeyBundle),
}

/// What a keystore shows without its password.
pub enum KeystoreInfo {
    /// A v1 or v2 keystore, which holds no public information.
    SingleKey(KeystoreVersion),
    /// A v3 keystore's header. Its values are not authenticated until the
    /// keystore is decrypted.
    Bundle(BundleHeader),
}

/// Reads only the `version` field, to tell v3 keystores from v1 and v2 ones.
#[derive(Deserialize)]
struct VersionProbe {
    #[serde(default)]
    version: Option<u32>,
}

pub(crate) fn is_bundle(contents: &str) -> Result<bool, KeystoreError> {
    let probe: VersionProbe = serde_json::from_str(contents)?;
    Ok(probe.version == Some(BUNDLE_VERSION))
}

/// 32 bytes for a value that is written in the clear, such as a salt or an
/// IV: SHA-256 of 32 fresh random bytes. Should the generator be weak, its
/// raw output next to the secrets it made could help find them; a hash of it
/// gives nothing to work from.
pub(crate) fn public_random<R: RngCore + CryptoRng>(rng: &mut R) -> [u8; 32] {
    let mut random = Zeroizing::new([0_u8; 32]);
    rng.fill_bytes(random.as_mut_slice());
    Sha256::digest(random.as_slice()).into()
}

/// Fails if there is anything at `path`, even a dangling symlink.
pub(crate) fn refuse_existing(path: &Path) -> Result<(), KeystoreError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{} already exists", path.display()),
        )
        .into()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

/// Creates a new file that only its owner can read or write, failing if
/// anything is at `path`. The file is created private rather than restricted
/// later: permissions are checked only at open, so anyone who opened it before
/// a chmod could still read it.
pub(crate) fn create_private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

pub(crate) fn read_file(path: &Path) -> Result<String, KeystoreError> {
    let mut file = File::open(path)?;
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok(contents)
}

/// Decrypts a v1 or v2 keystore.
fn decrypt_single_key(
    contents: &str,
    password: &str,
) -> Result<(KeystoreSecret, KeystoreVersion), KeystoreError> {
    let keystore: Keystore = serde_json::from_str(contents)?;
    let keystore_secret =
        keystore
            .crypto
            .decrypt(&keystore.ciphertext, password, &keystore.checksum)?;

    Ok((keystore_secret, keystore.version))
}

#[cfg(test)]
mod test {
    use serde_json::json;
    use tempfile::TempDir;

    use crate::{
        keystore::{CryptoModules, Keystore, KeystoreError},
        test_utils::{random_bytes, test_password},
    };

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
        let dir = TempDir::new().unwrap();
        let file_path = &dir.path().join("test-keys");
        let secret = random_bytes::<32>();
        let password = test_password();

        // create keystore json file
        let result = Keystore::create_keystore_json(&secret, password, file_path);
        assert!(result.is_ok());

        // decrypt keystore json file and verify version
        let (retrieved_secret, version) =
            Keystore::load_key_with_version(file_path, password).unwrap();
        assert_eq!(hex::encode(retrieved_secret), hex::encode(secret));
        assert_eq!(version, crate::keystore::KeystoreVersion::Legacy);
    }

    #[test]
    fn test_create_keystore_json_never_overwrites() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("id");
        std::fs::write(&path, "do not touch").unwrap();
        assert!(matches!(
            Keystore::create_keystore_json(&random_bytes::<32>(), test_password(), &path),
            Err(KeystoreError::FileIOError(e)) if e.kind() == std::io::ErrorKind::AlreadyExists
        ));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "do not touch");
    }

    #[cfg(unix)]
    #[test]
    fn test_create_keystore_json_is_private() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("id");
        Keystore::create_keystore_json(&random_bytes::<32>(), test_password(), &path).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn test_iv_and_salt_are_hashes_of_random_bytes() {
        use rand::{rngs::StdRng, RngCore, SeedableRng};
        use sha2::{Digest, Sha256};

        use crate::{cipher_module::CipherParams, kdf_module::KDFParams};

        let modules = CryptoModules::create_default(&mut StdRng::seed_from_u64(7));

        let mut rng = StdRng::seed_from_u64(7);
        let mut draws = [[0_u8; 32]; 2];
        for draw in &mut draws {
            rng.fill_bytes(draw);
        }
        let [iv_seed, salt_seed] = draws;

        let CipherParams::Aes128Params(cipher) = &modules.cipher.params;
        assert_eq!(cipher.iv, Sha256::digest(iv_seed)[..16]);
        assert_ne!(cipher.iv, iv_seed[..16]);
        let KDFParams::Scrypt(scrypt) = &modules.kdf.params else {
            panic!("the default KDF is scrypt");
        };
        assert_eq!(scrypt.salt, Sha256::digest(salt_seed)[..]);
        assert_ne!(scrypt.salt, salt_seed);
    }
}
