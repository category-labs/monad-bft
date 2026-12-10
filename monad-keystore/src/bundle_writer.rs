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

//! Writing v3 keystores: [Keystore::create_bundle_json] for a new node, and
//! [Keystore::merge_into_bundle] for a node's v1 or v2 keystores. Built only
//! with the `v3-write` feature, so that a release without it reads v3
//! keystores but never makes one.

use std::{
    ffi::OsString,
    fs::{File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

use rand::{rngs::OsRng, CryptoRng, RngCore};
use zeroize::Zeroizing;

use crate::{
    bundle::{
        KeyBundle, BLS_PUBKEY_LEN, DEFAULT_SCRYPT_LOG_N, MAX_SECRET_LEN, MIN_SECRET_LEN,
        PQ_ROOT_LEN, SECP_PUBKEY_LEN,
    },
    cipher_module::CipherParams,
    kdf_module::KDFParams,
    keystore::{is_bundle, public_random, read_file, refuse_existing, Keystore, KeystoreError},
};

impl Keystore {
    /// Creates a v3 keystore for a new node: random 32-byte secp256k1 and BLS
    /// IKMs and a random post-quantum root. The file is written as
    /// [Keystore::merge_into_bundle] describes.
    pub fn create_bundle_json(path: &Path, password: &str) -> Result<KeyBundle, KeystoreError> {
        refuse_existing(path)?;
        let bundle = KeyBundle::generate(&mut OsRng, DEFAULT_SCRYPT_LOG_N)?;
        write_bundle(&mut OsRng, &bundle, password, path)?;
        Ok(bundle)
    }

    /// Merges a node's v1 or v2 secp256k1 and BLS keystores into one v3
    /// keystore at `output_path`, adding a random post-quantum root. The keys
    /// are unchanged: each secret is kept exactly as its keystore held it.
    ///
    /// Both inputs must use the parameters every release of this tool has
    /// written and have the same password, which is also the new file's.
    /// Each must hold a secret of 32 to 255 bytes: otherwise the merge fails
    /// with [KeystoreError::InvalidSecretLength], naming the key, before
    /// anything is decrypted. Nothing in the input files says which key each
    /// one holds: given the node's registered public keys as
    /// `expected_secp_pubkey` and `expected_bls_pubkey`, the merge fails
    /// unless the keys are those.
    ///
    /// The directory of `output_path` is opened first, so that it can be
    /// synced later; that needs read permission on it. The keystore is then
    /// written under a temporary name in that directory,
    /// `.<name>.<random>.tmp`, synced, read back and checked, and only then
    /// linked to `output_path`. The link fails if `output_path` exists, so an
    /// existing file is never replaced, and an interrupted merge leaves
    /// nothing at `output_path`, though it can leave the temporary file. The
    /// new file is readable only by its owner, whatever the permissions of
    /// the inputs, and the inputs are never modified. On success the file and
    /// its directory have been synced to disk.
    ///
    /// Every error leaves nothing at `output_path` except
    /// [KeystoreError::InstalledNotDurable]: the keystore is complete and in
    /// place, but syncing the directory failed. Use that file rather than
    /// merging again elsewhere, which would give the node a different root.
    ///
    /// The post-quantum root is random: merging another copy of the same
    /// keystores gives the node a second, different root, with the same
    /// secp256k1 and BLS keys.
    pub fn merge_into_bundle(
        secp_keystore: &Path,
        bls_keystore: &Path,
        output_path: &Path,
        password: &str,
        expected_secp_pubkey: Option<&[u8; SECP_PUBKEY_LEN]>,
        expected_bls_pubkey: Option<&[u8; BLS_PUBKEY_LEN]>,
    ) -> Result<KeyBundle, KeystoreError> {
        Merge {
            secp_keystore,
            bls_keystore,
            output_path,
            password,
            expected_secp_pubkey,
            expected_bls_pubkey,
        }
        .run(&mut OsRng, MergeScryptCosts::STANDARD)
    }
}

/// scrypt costs for a merge: of the single-key keystores read, and of the v3
/// keystore written.
#[derive(Clone, Copy)]
struct MergeScryptCosts {
    single_key_log_n: u8,
    bundle_log_n: u8,
}

impl MergeScryptCosts {
    /// Every single-key keystore this tool has written uses N = 2^18.
    const STANDARD: Self = Self {
        single_key_log_n: 18,
        bundle_log_n: DEFAULT_SCRYPT_LOG_N,
    };
}

/// The arguments of [Keystore::merge_into_bundle].
struct Merge<'a> {
    secp_keystore: &'a Path,
    bls_keystore: &'a Path,
    output_path: &'a Path,
    password: &'a str,
    expected_secp_pubkey: Option<&'a [u8; SECP_PUBKEY_LEN]>,
    expected_bls_pubkey: Option<&'a [u8; BLS_PUBKEY_LEN]>,
}

impl Merge<'_> {
    fn run<R: RngCore + CryptoRng>(
        &self,
        rng: &mut R,
        costs: MergeScryptCosts,
    ) -> Result<KeyBundle, KeystoreError> {
        // before scrypt runs for the inputs
        refuse_existing(self.output_path)?;
        // both inputs are checked before scrypt runs for either
        let secp_keystore =
            read_standard_single_key(self.secp_keystore, "secp256k1", costs.single_key_log_n)?;
        let bls_keystore =
            read_standard_single_key(self.bls_keystore, "BLS", costs.single_key_log_n)?;
        let secp_secret = secp_keystore.crypto.decrypt(
            &secp_keystore.ciphertext,
            self.password,
            &secp_keystore.checksum,
        )?;
        let bls_secret = bls_keystore.crypto.decrypt(
            &bls_keystore.ciphertext,
            self.password,
            &bls_keystore.checksum,
        )?;
        let (secp_version, bls_version) = (secp_keystore.version, bls_keystore.version);

        let mut pq_root = Zeroizing::new([0_u8; PQ_ROOT_LEN]);
        rng.fill_bytes(pq_root.as_mut_slice());
        let bundle = KeyBundle::assemble(
            costs.bundle_log_n,
            public_random(rng),
            (secp_version.into(), secp_secret.as_ref()),
            (bls_version.into(), bls_secret.as_ref()),
            &pq_root,
        )?;
        let header = bundle.header();
        if self
            .expected_secp_pubkey
            .is_some_and(|expected| *expected != header.secp_pubkey)
        {
            return Err(KeystoreError::UnexpectedSecpPubkey);
        }
        if self
            .expected_bls_pubkey
            .is_some_and(|expected| *expected != header.bls_pubkey)
        {
            return Err(KeystoreError::UnexpectedBlsPubkey);
        }

        write_bundle(rng, &bundle, self.password, self.output_path)?;
        Ok(bundle)
    }
}

/// Reads the v1 or v2 keystore of `key` for merging and checks it, without
/// decrypting it: see [Keystore::merge_into_bundle].
fn read_standard_single_key(
    path: &Path,
    key: &'static str,
    scrypt_log_n: u8,
) -> Result<Keystore, KeystoreError> {
    let contents = read_file(path)?;
    if is_bundle(&contents)? {
        return Err(KeystoreError::UnexpectedBundle);
    }
    let keystore: Keystore = serde_json::from_str(&contents)?;
    check_standard_params(&keystore, scrypt_log_n)?;
    // AES-CTR, so the ciphertext is as long as the secret
    let len = keystore.ciphertext.len();
    if !(MIN_SECRET_LEN..=MAX_SECRET_LEN).contains(&len) {
        return Err(KeystoreError::InvalidSecretLength { key, len });
    }
    Ok(keystore)
}

/// Checks that a single-key keystore uses exactly the parameters every
/// release of this tool has written, with scrypt N = 2^`scrypt_log_n`. The
/// value in an error names the first parameter that differs.
fn check_standard_params(keystore: &Keystore, scrypt_log_n: u8) -> Result<(), KeystoreError> {
    let crypto = &keystore.crypto;
    if crypto.kdf.kdf_name != "scrypt" {
        return Err(KeystoreError::NonStandardKeystore("kdf.kdf_name"));
    }
    let KDFParams::Scrypt(scrypt) = &crypto.kdf.params else {
        return Err(KeystoreError::NonStandardKeystore("kdf.params"));
    };
    let CipherParams::Aes128Params(aes) = &crypto.cipher.params;
    // the checksum hash can only be SHA256
    let checks = [
        (scrypt.salt.len() == 32, "kdf.params.salt"),
        (scrypt.key_len == 32, "kdf.params.key_len"),
        (scrypt.n == 1 << scrypt_log_n, "kdf.params.n"),
        (scrypt.r == 8, "kdf.params.r"),
        (scrypt.p == 1, "kdf.params.p"),
        (
            crypto.cipher.cipher_function == "AES_128_CTR",
            "cipher.cipher_function",
        ),
        (aes.iv.len() == 16, "cipher.params.iv"),
        (keystore.checksum.len() == 32, "checksum"),
    ];
    match checks.into_iter().find(|(ok, _)| !ok) {
        Some((_, param)) => Err(KeystoreError::NonStandardKeystore(param)),
        None => Ok(()),
    }
}

/// Writes `bundle`, encrypted under `password`, to a new file at `path`, as
/// [Keystore::merge_into_bundle] describes.
fn write_bundle<R: RngCore + CryptoRng>(
    rng: &mut R,
    bundle: &KeyBundle,
    password: &str,
    path: &Path,
) -> Result<(), KeystoreError> {
    refuse_existing(path)?;
    // Opened before anything is written: once the keystore is linked into
    // place, the only step left is to sync this directory, so a missing
    // permission must stop the write before then.
    #[cfg(unix)]
    let dir = {
        let dir = parent_dir(path);
        File::open(dir).map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("cannot open {} to sync it: {}", dir.display(), err),
            )
        })?
    };
    let contents = bundle.encode(password)?;

    let temp_path = temp_path(rng, path)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    // Create the file private to its owner rather than restricting it later:
    // permissions are checked only at open, so anyone who opened it before a
    // chmod could still read it.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temp_path)?;

    let installed = (|| -> Result<(), KeystoreError> {
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        let reloaded = Keystore::load_bundle(&temp_path, password)?;
        if !reloaded.same_as(bundle) {
            return Err(KeystoreError::WriteVerificationFailed);
        }
        // fails if `path` exists, so this never replaces a file, even one
        // created since refuse_existing
        std::fs::hard_link(&temp_path, path)?;
        Ok(())
    })();
    // On success `path` names the same file, so this removes only a name.
    // A failure here leaves the temporary file, which is no more exposed
    // than `path` itself.
    let _ = std::fs::remove_file(&temp_path);
    installed?;

    // makes the new name, and the removal of the temporary one, durable
    #[cfg(unix)]
    dir.sync_all().map_err(KeystoreError::InstalledNotDurable)?;
    Ok(())
}

/// An unused name in the directory of `path`: `.<name>.<random>.tmp`.
fn temp_path<R: RngCore + CryptoRng>(rng: &mut R, path: &Path) -> Result<PathBuf, KeystoreError> {
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} has no file name", path.display()),
        )
    })?;
    let mut temp_name = OsString::from(".");
    temp_name.push(name);
    temp_name.push(format!(".{}.tmp", hex::encode(&public_random(rng)[..8])));
    Ok(path.with_file_name(temp_name))
}

#[cfg(unix)]
fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

#[cfg(test)]
mod test {
    use std::path::{Path, PathBuf};

    use rand::{rngs::OsRng, RngCore};
    use serde_json::{json, Value};
    use tempfile::TempDir;

    use super::{Merge, MergeScryptCosts};
    use crate::{
        bundle::{Derivation, KeyBundle, BLS_PUBKEY_LEN, DEFAULT_SCRYPT_LOG_N, SECP_PUBKEY_LEN},
        keystore::{
            CryptoModules, Keystore, KeystoreError, KeystoreInfo, KeystoreSecret, KeystoreVersion,
            LoadedKeystore,
        },
    };

    /// scrypt cost for tests, to keep them fast
    const TEST_LOG_N: u8 = 10;
    const COSTS: MergeScryptCosts = MergeScryptCosts {
        single_key_log_n: TEST_LOG_N,
        bundle_log_n: TEST_LOG_N,
    };
    const PASSWORD: &str = "testing";
    // valid as a secp256k1 secret key
    const SECP_SK: &str = "6dd19c802af753f5b89d11becba0aeafe91493e14ade082c3af4e5797cae29b5";

    fn write_single_key(path: &Path, secret: &[u8], version: KeystoreVersion) {
        let mut crypto = CryptoModules::create_default(&mut OsRng);
        let crate::kdf_module::KDFParams::Scrypt(params) = &mut crypto.kdf.params else {
            unreachable!("default kdf is scrypt");
        };
        params.n = 1 << TEST_LOG_N;
        let (ciphertext, checksum) = crypto.encrypt(secret, PASSWORD).unwrap();
        let keystore = Keystore {
            version,
            ciphertext,
            checksum,
            crypto,
        };
        std::fs::write(path, serde_json::to_string(&keystore).unwrap()).unwrap();
    }

    fn random_secret(len: usize) -> Vec<u8> {
        let mut secret = vec![0_u8; len];
        OsRng.fill_bytes(&mut secret);
        secret
    }

    fn edit_json(path: &Path, f: impl FnOnce(&mut Value)) {
        let mut value: Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        f(&mut value);
        std::fs::write(path, value.to_string()).unwrap();
    }

    fn dir_entries(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn secp_pubkey(path: &Path) -> [u8; SECP_PUBKEY_LEN] {
        Keystore::load_secp_key(path, PASSWORD)
            .unwrap()
            .pubkey()
            .bytes_compressed()
    }

    fn bls_pubkey(path: &Path) -> [u8; BLS_PUBKEY_LEN] {
        Keystore::load_bls_key(path, PASSWORD)
            .unwrap()
            .pubkey()
            .compress()
    }

    /// A node's two single-key keystores, in a directory of their own.
    struct Node {
        dir: TempDir,
        secp: PathBuf,
        bls: PathBuf,
    }

    impl Node {
        fn new(secp_version: KeystoreVersion, bls_version: KeystoreVersion) -> Self {
            Self::with_bls_secret(secp_version, bls_version, &random_secret(32))
        }

        fn with_bls_secret(
            secp_version: KeystoreVersion,
            bls_version: KeystoreVersion,
            bls_secret: &[u8],
        ) -> Self {
            Self::with_secrets(
                (secp_version, &hex::decode(SECP_SK).unwrap()),
                (bls_version, bls_secret),
            )
        }

        fn with_secrets(secp: (KeystoreVersion, &[u8]), bls: (KeystoreVersion, &[u8])) -> Self {
            let dir = TempDir::new().unwrap();
            let secp_path = dir.path().join("id-secp");
            let bls_path = dir.path().join("id-bls");
            write_single_key(&secp_path, secp.1, secp.0);
            write_single_key(&bls_path, bls.1, bls.0);
            Self {
                dir,
                secp: secp_path,
                bls: bls_path,
            }
        }

        fn output(&self) -> PathBuf {
            self.dir.path().join("id")
        }

        fn merge_files(
            &self,
            secp: &Path,
            bls: &Path,
            password: &str,
            expected_secp_pubkey: Option<&[u8; SECP_PUBKEY_LEN]>,
            expected_bls_pubkey: Option<&[u8; BLS_PUBKEY_LEN]>,
        ) -> Result<KeyBundle, KeystoreError> {
            Merge {
                secp_keystore: secp,
                bls_keystore: bls,
                output_path: &self.output(),
                password,
                expected_secp_pubkey,
                expected_bls_pubkey,
            }
            .run(&mut OsRng, COSTS)
        }

        fn merge(&self) -> Result<KeyBundle, KeystoreError> {
            self.merge_files(&self.secp, &self.bls, PASSWORD, None, None)
        }
    }

    #[test]
    fn test_merge_keeps_both_keys() {
        for secp_version in [KeystoreVersion::Legacy, KeystoreVersion::DirectIkm] {
            for bls_version in [KeystoreVersion::Legacy, KeystoreVersion::DirectIkm] {
                let node = Node::new(secp_version, bls_version);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&node.secp, std::fs::Permissions::from_mode(0o644))
                        .unwrap();
                }
                let inputs_before = [
                    std::fs::read(&node.secp).unwrap(),
                    std::fs::read(&node.bls).unwrap(),
                ];

                let bundle = node.merge().unwrap();

                assert_eq!(
                    bundle.header().secp_derivation,
                    Derivation::from(secp_version)
                );
                assert_eq!(
                    bundle.header().bls_derivation,
                    Derivation::from(bls_version)
                );
                assert_ne!(bundle.pq_root(), &[0; 32]);

                let loaded = Keystore::load_bundle(&node.output(), PASSWORD).unwrap();
                assert!(loaded.same_as(&bundle));
                assert_eq!(
                    loaded.secp_keypair().unwrap().pubkey().bytes_compressed(),
                    secp_pubkey(&node.secp)
                );
                assert_eq!(
                    loaded.bls_keypair().unwrap().pubkey().compress(),
                    bls_pubkey(&node.bls)
                );

                let inputs_after = [
                    std::fs::read(&node.secp).unwrap(),
                    std::fs::read(&node.bls).unwrap(),
                ];
                assert_eq!(inputs_before, inputs_after);
                // the temporary file is gone
                assert_eq!(dir_entries(node.dir.path()), ["id", "id-bls", "id-secp"]);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::{MetadataExt, PermissionsExt};
                    // private, whatever the permissions of the inputs
                    let metadata = std::fs::metadata(node.output()).unwrap();
                    assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
                    assert_eq!(metadata.nlink(), 1);
                }
            }
        }
    }

    #[test]
    fn test_merge_keeps_secrets_of_any_supported_length() {
        // `import` writes whatever IKM it is given, such as a 64-byte seed
        for len in [64, 255] {
            let ikm = random_secret(len);
            let node =
                Node::with_bls_secret(KeystoreVersion::Legacy, KeystoreVersion::DirectIkm, &ikm);
            let expected_bls_pubkey = bls_pubkey(&node.bls);

            let bundle = node.merge().unwrap();
            assert_eq!(bundle.bls_secret(), ikm.as_slice());
            let loaded = Keystore::load_bundle(&node.output(), PASSWORD).unwrap();
            assert_eq!(
                loaded.bls_keypair().unwrap().pubkey().compress(),
                expected_bls_pubkey
            );
            assert_eq!(loaded.bls_secret(), ikm.as_slice());
        }
    }

    #[test]
    fn test_merge_refuses_nonstandard_keystores() {
        let edits: Vec<(&str, Box<dyn FnOnce(&mut Value)>)> = vec![
            (
                "kdf.kdf_name",
                Box::new(|v| v["kdf"]["kdf_name"] = json!("pbkdf2")),
            ),
            (
                "kdf.params.salt",
                Box::new(|v| v["kdf"]["params"]["salt"] = json!("00")),
            ),
            (
                "kdf.params.key_len",
                Box::new(|v| v["kdf"]["params"]["key_len"] = json!(64)),
            ),
            (
                "kdf.params.n",
                Box::new(|v| v["kdf"]["params"]["n"] = json!(2 << TEST_LOG_N)),
            ),
            (
                "kdf.params.r",
                Box::new(|v| v["kdf"]["params"]["r"] = json!(16)),
            ),
            (
                "kdf.params.p",
                Box::new(|v| v["kdf"]["params"]["p"] = json!(2)),
            ),
            (
                "cipher.cipher_function",
                Box::new(|v| v["cipher"]["cipher_function"] = json!("ROT13")),
            ),
            (
                "cipher.params.iv",
                Box::new(|v| v["cipher"]["params"]["iv"] = json!("0011")),
            ),
        ];
        for (param, edit) in edits {
            let node = Node::new(KeystoreVersion::Legacy, KeystoreVersion::Legacy);
            edit_json(&node.bls, edit);
            match node.merge() {
                Err(KeystoreError::NonStandardKeystore(p)) => assert_eq!(p, param),
                other => panic!(
                    "{param}: expected NonStandardKeystore, got {:?}",
                    other.err()
                ),
            }
            assert!(!node.output().exists());
        }

        // secrets too short or too long for a v3 keystore, such as `import`
        // used to write, are named before anything is decrypted
        let v1 = KeystoreVersion::Legacy;
        let v2 = KeystoreVersion::DirectIkm;
        for (secp, bls, key, len) in [
            (
                (v2, random_secret(31)),
                (v1, random_secret(32)),
                "secp256k1",
                31,
            ),
            (
                (v1, hex::decode(SECP_SK).unwrap()),
                (v2, random_secret(256)),
                "BLS",
                256,
            ),
        ] {
            let node = Node::with_secrets((secp.0, &secp.1), (bls.0, &bls.1));
            let wrong_password = node.merge_files(&node.secp, &node.bls, "wrong", None, None);
            assert!(
                matches!(
                    wrong_password,
                    Err(KeystoreError::InvalidSecretLength { key: k, len: l }) if k == key && l == len
                ),
                "{key}: {:?}",
                wrong_password.err()
            );
            assert!(!node.output().exists());
        }

        // a v3 keystore
        let node = Node::new(KeystoreVersion::Legacy, KeystoreVersion::Legacy);
        node.merge().unwrap();
        let again = Merge {
            secp_keystore: &node.output(),
            bls_keystore: &node.bls,
            output_path: &node.dir.path().join("again"),
            password: PASSWORD,
            expected_secp_pubkey: None,
            expected_bls_pubkey: None,
        }
        .run(&mut OsRng, COSTS);
        assert!(matches!(again, Err(KeystoreError::UnexpectedBundle)));
    }

    #[test]
    fn test_merge_checks_expected_pubkeys() {
        let node = Node::new(KeystoreVersion::Legacy, KeystoreVersion::Legacy);
        let secp = secp_pubkey(&node.secp);
        let bls = bls_pubkey(&node.bls);

        // with the two files swapped, the secp256k1 key would be the BLS file's
        let swapped = node.merge_files(&node.bls, &node.secp, PASSWORD, Some(&secp), None);
        assert!(matches!(swapped, Err(KeystoreError::UnexpectedSecpPubkey)));

        // another node's BLS keystore with the same password: the secp256k1
        // check alone does not notice
        let other = Node::new(KeystoreVersion::Legacy, KeystoreVersion::Legacy);
        let other_bls = node.merge_files(&node.secp, &other.bls, PASSWORD, Some(&secp), Some(&bls));
        assert!(matches!(other_bls, Err(KeystoreError::UnexpectedBlsPubkey)));
        assert_eq!(dir_entries(node.dir.path()), ["id-bls", "id-secp"]);

        let bundle = node
            .merge_files(&node.secp, &node.bls, PASSWORD, Some(&secp), Some(&bls))
            .unwrap();
        assert_eq!(bundle.header().secp_pubkey, secp);
        assert_eq!(bundle.header().bls_pubkey, bls);
    }

    #[test]
    fn test_merge_failures_write_nothing() {
        // refused before the inputs are even read
        let node = Node::new(KeystoreVersion::Legacy, KeystoreVersion::Legacy);
        std::fs::write(node.output(), "do not touch").unwrap();
        std::fs::write(&node.bls, "not a keystore").unwrap();
        assert!(matches!(
            node.merge(),
            Err(KeystoreError::FileIOError(e)) if e.kind() == std::io::ErrorKind::AlreadyExists
        ));
        assert_eq!(
            std::fs::read_to_string(node.output()).unwrap(),
            "do not touch"
        );

        // a dangling symlink counts as an existing file
        #[cfg(unix)]
        {
            let node = Node::new(KeystoreVersion::Legacy, KeystoreVersion::Legacy);
            let target = node.dir.path().join("elsewhere");
            std::os::unix::fs::symlink(&target, node.output()).unwrap();
            assert!(matches!(
                node.merge(),
                Err(KeystoreError::FileIOError(e)) if e.kind() == std::io::ErrorKind::AlreadyExists
            ));
            assert!(!target.exists());
        }

        let node = Node::new(KeystoreVersion::Legacy, KeystoreVersion::Legacy);
        let wrong_password = node.merge_files(&node.secp, &node.bls, "wrong password", None, None);
        assert!(matches!(
            wrong_password,
            Err(KeystoreError::ChecksumError(_))
        ));
        assert_eq!(dir_entries(node.dir.path()), ["id-bls", "id-secp"]);
    }

    #[cfg(unix)]
    #[test]
    fn test_merge_needs_to_sync_the_directory_before_installing() {
        use std::os::unix::fs::PermissionsExt;

        let node = Node::new(KeystoreVersion::Legacy, KeystoreVersion::Legacy);
        // files can be created and linked in this directory, but it cannot be
        // opened, so it could not be synced after the link
        let dir = node.dir.path().join("write-only");
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o300)).unwrap();
        if std::fs::File::open(&dir).is_ok() {
            // permissions do not apply, as for root
            return;
        }
        let output = dir.join("id");
        let result = Merge {
            secp_keystore: &node.secp,
            bls_keystore: &node.bls,
            output_path: &output,
            password: PASSWORD,
            expected_secp_pubkey: None,
            expected_bls_pubkey: None,
        }
        .run(&mut OsRng, COSTS);
        assert!(matches!(
            result,
            Err(KeystoreError::FileIOError(e)) if e.kind() == std::io::ErrorKind::PermissionDenied
        ));
        assert!(!output.exists());
        // create stops at the same point
        assert!(matches!(
            Keystore::create_bundle_json(&output, PASSWORD),
            Err(KeystoreError::FileIOError(e)) if e.kind() == std::io::ErrorKind::PermissionDenied
        ));
        assert!(!output.exists());
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(dir_entries(&dir).is_empty());
    }

    #[test]
    fn test_loaders_by_version() {
        let node = Node::new(KeystoreVersion::Legacy, KeystoreVersion::DirectIkm);
        let bundle = node.merge().unwrap();
        let output = node.output();

        // a v3 keystore's keys come only from load_bundle
        assert!(matches!(
            Keystore::load_key_with_version(&output, PASSWORD),
            Err(KeystoreError::UnexpectedBundle)
        ));
        assert!(matches!(
            Keystore::load_secp_key(&output, PASSWORD),
            Err(KeystoreError::UnexpectedBundle)
        ));
        assert!(matches!(
            Keystore::load_bls_key(&output, PASSWORD),
            Err(KeystoreError::UnexpectedBundle)
        ));
        assert!(matches!(
            Keystore::load_bundle(&node.secp, PASSWORD),
            Err(KeystoreError::NotABundle)
        ));
        match Keystore::load(&output, PASSWORD).unwrap() {
            LoadedKeystore::Bundle(loaded) => assert!(loaded.same_as(&bundle)),
            LoadedKeystore::SingleKey { .. } => panic!("expected a v3 keystore"),
        }
        match Keystore::load(&node.bls, PASSWORD).unwrap() {
            LoadedKeystore::SingleKey { version, .. } => {
                assert_eq!(version, KeystoreVersion::DirectIkm)
            }
            LoadedKeystore::Bundle(_) => panic!("expected a single-key keystore"),
        }
        match Keystore::inspect(&output).unwrap() {
            KeystoreInfo::Bundle(header) => assert_eq!(&header, bundle.header()),
            KeystoreInfo::SingleKey(_) => panic!("expected a v3 keystore"),
        }
        match Keystore::inspect(&node.secp).unwrap() {
            KeystoreInfo::SingleKey(version) => assert_eq!(version, KeystoreVersion::Legacy),
            KeystoreInfo::Bundle(_) => panic!("expected a single-key keystore"),
        }

        // relabeled as v2, it does not parse as a single-key keystore either
        edit_json(&output, |v| v["version"] = json!(2));
        assert!(matches!(
            Keystore::load_secp_key(&output, PASSWORD),
            Err(KeystoreError::InvalidJSONFormat)
        ));
    }

    #[test]
    fn test_create_bundle_json() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("id");
        let bundle = Keystore::create_bundle_json(&path, PASSWORD).unwrap();

        let header = bundle.header();
        assert_eq!(header.scrypt_log_n, DEFAULT_SCRYPT_LOG_N);
        assert_eq!(header.secp_derivation, Derivation::V2);
        assert_eq!(header.bls_derivation, Derivation::V2);
        assert_eq!(bundle.secp_secret().len(), 32);
        assert_eq!(bundle.bls_secret().len(), 32);
        assert_ne!(bundle.secp_secret(), bundle.bls_secret());
        assert_ne!(bundle.bls_secret(), bundle.pq_root());
        assert_eq!(
            KeystoreSecret::new(bundle.bls_secret().to_vec())
                .to_bls(KeystoreVersion::DirectIkm)
                .unwrap()
                .pubkey()
                .compress(),
            header.bls_pubkey
        );
        assert_eq!(dir_entries(dir.path()), ["id"]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }

        // never overwrites, and refuses before running scrypt
        assert!(matches!(
            Keystore::create_bundle_json(&path, PASSWORD),
            Err(KeystoreError::FileIOError(e)) if e.kind() == std::io::ErrorKind::AlreadyExists
        ));
        assert!(Keystore::load_bundle(&path, PASSWORD)
            .unwrap()
            .same_as(&bundle));
    }
}
