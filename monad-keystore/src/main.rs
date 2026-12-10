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

/// A placeholder CLI tool to generate the keystore json file
/// The key generation tool is unaudited
/// DO NOT USE IN PRODUCTION YET
/// `cargo run -- --mode create --key-type [bls|secp] --keystore-path <path_for_file_to_be_created>`
use std::{io::Write, path::PathBuf};

use clap::{Parser, Subcommand, ValueEnum};
use monad_bls::BlsKeyPair;
use monad_secp::KeyPair;
#[cfg(not(feature = "v3-write"))]
use rand::{rngs::OsRng, RngCore};

#[cfg(feature = "v3-write")]
use crate::keystore::KeystoreError;
use crate::{
    bundle::{BundleHeader, KeyBundle, MAX_SECRET_LEN, MIN_SECRET_LEN},
    keystore::{
        refuse_existing, Keystore, KeystoreInfo, KeystoreSecret, KeystoreVersion, LoadedKeystore,
    },
};

pub mod bundle;
#[cfg(any(test, feature = "v3-write"))]
mod bundle_writer;
pub mod checksum_module;
pub mod cipher_module;
pub mod hex_string;
pub mod kdf_module;
pub mod keystore;

#[derive(Parser)]
#[command(name = "monad-keystore", about, long_about = None, version = monad_version::version!())]
struct Args {
    #[command(subcommand)]
    mode: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Create new random key
    #[cfg(not(feature = "v3-write"))]
    Create {
        /// Path to write keystore file
        #[arg(long)]
        keystore_path: PathBuf,

        /// Keystore password
        #[arg(long)]
        password: String,

        /// Optionally print private and public key
        #[arg(long)]
        key_type: Option<KeyType>,
    },
    /// Create a v3 keystore holding a new node's secp256k1 key, BLS key and
    /// post-quantum root
    #[cfg(feature = "v3-write")]
    Create {
        /// Path to write keystore file; must not exist
        #[arg(long)]
        keystore_path: PathBuf,

        /// Keystore password
        #[arg(long)]
        password: String,
    },
    /// Recovers key from keystore
    Recover {
        /// Path to read keystore file
        #[arg(long)]
        keystore_path: PathBuf,

        /// Keystore password
        #[arg(long)]
        password: String,

        /// Optionally print private and public key. For a v3 keystore, show
        /// only this key's secrets.
        #[arg(long)]
        key_type: Option<KeyType>,

        /// For a v3 keystore, show every secret it holds, including the
        /// post-quantum root
        #[arg(long, conflicts_with = "key_type")]
        all_secrets: bool,
    },
    /// Regenerate keystore from IKM
    Import {
        /// IKM in hex
        #[arg(long)]
        ikm: String,

        /// Path to write keystore file
        #[arg(long)]
        keystore_path: PathBuf,

        /// Keystore password
        #[arg(long)]
        password: String,

        /// Optionally print private and public key
        #[arg(long)]
        key_type: Option<KeyType>,
    },
    /// Show what a keystore holds without its password: for a v3 keystore,
    /// the node's public keys
    Inspect {
        /// Path to read keystore file
        #[arg(long)]
        keystore_path: PathBuf,
    },
    /// Merge a node's secp256k1 and BLS keystores into one v3 keystore with a
    /// new post-quantum root. Writes a new file and leaves the originals
    /// unchanged.
    #[cfg(feature = "v3-write")]
    Merge {
        /// Path to read the secp256k1 keystore file (the node's
        /// --secp-identity)
        #[arg(long)]
        secp_keystore_path: PathBuf,

        /// Path to read the BLS keystore file (the node's --bls-identity)
        #[arg(long)]
        bls_keystore_path: PathBuf,

        /// Path to write the v3 keystore file; must not exist
        #[arg(long)]
        output_path: PathBuf,

        /// Keystore password, used for all three files
        #[arg(long)]
        password: String,

        /// The node's secp256k1 public key (its node ID), compressed, in hex.
        /// The merge fails if the secp256k1 keystore holds a different key.
        #[arg(long)]
        expected_secp_pubkey: Option<String>,

        /// The node's registered BLS public key, compressed, in hex. The merge
        /// fails if the BLS keystore holds a different key.
        #[arg(long)]
        expected_bls_pubkey: Option<String>,
    },
}

const V3_DESCRIPTION: &str = "v3 (secp256k1 key, BLS key and post-quantum root)";

/// `writeln!` to the command's output, returning any error as the command's.
macro_rules! say {
    ($out:expr, $($arg:tt)*) => {
        writeln!($out, $($arg)*).map_err(|e| format!("failed to write output: {}", e))?
    };
}

fn print_secp_keypair(out: &mut dyn Write, keypair: &KeyPair) -> Result<(), String> {
    say!(out, "Secp private key: {}", keypair.privkey_view());
    say!(out, "Secp public key: {:?}", keypair.pubkey());
    Ok(())
}

fn print_bls_keypair(out: &mut dyn Write, keypair: &BlsKeyPair) -> Result<(), String> {
    say!(out, "BLS private key: {}", keypair.privkey_view());
    say!(out, "BLS public key: {:?}", keypair.pubkey());
    Ok(())
}

fn print_bundle_pubkeys(out: &mut dyn Write, header: &BundleHeader) -> Result<(), String> {
    say!(
        out,
        "Secp public key: {} ({} derivation)",
        hex::encode(header.secp_pubkey),
        header.secp_derivation
    );
    say!(
        out,
        "BLS public key: {} ({} derivation)",
        hex::encode(header.bls_pubkey),
        header.bls_derivation
    );
    Ok(())
}

/// `recover` for a v3 keystore: only the secrets asked for.
fn recover_bundle(
    out: &mut dyn Write,
    bundle: &KeyBundle,
    key_type: Option<KeyType>,
    all_secrets: bool,
) -> Result<(), String> {
    let header = bundle.header();
    say!(out, "Keystore version: {}", V3_DESCRIPTION);
    match key_type {
        Some(KeyType::Secp) => {
            say!(
                out,
                "Secp secret ({} derivation): {}",
                header.secp_derivation,
                hex::encode(bundle.secp_secret())
            );
            let keypair = bundle
                .secp_keypair()
                .map_err(|e| format!("failed to create secp keypair: {:?}", e))?;
            print_secp_keypair(out, &keypair)?;
        }
        Some(KeyType::Bls) => {
            say!(
                out,
                "BLS secret ({} derivation): {}",
                header.bls_derivation,
                hex::encode(bundle.bls_secret())
            );
            let keypair = bundle
                .bls_keypair()
                .map_err(|e| format!("failed to create bls keypair: {:?}", e))?;
            print_bls_keypair(out, &keypair)?;
        }
        None if all_secrets => {
            say!(
                out,
                "Anyone with this output has all of the node's keys, including every \
                 post-quantum key it will derive."
            );
            say!(
                out,
                "Secp secret ({} derivation): {}",
                header.secp_derivation,
                hex::encode(bundle.secp_secret())
            );
            say!(
                out,
                "BLS secret ({} derivation): {}",
                header.bls_derivation,
                hex::encode(bundle.bls_secret())
            );
            say!(out, "Post-quantum root: {}", hex::encode(bundle.pq_root()));
            print_bundle_pubkeys(out, header)?;
        }
        None => {
            print_bundle_pubkeys(out, header)?;
            say!(
                out,
                "This keystore holds the node's secp and BLS secrets and its post-quantum \
                 root. Pass --key-type to show one key's secrets, or --all-secrets to show \
                 all of them."
            );
        }
    }
    Ok(())
}

/// Describes an error from writing a v3 keystore to `path`, after `failure`.
#[cfg(feature = "v3-write")]
fn describe_write_error(failure: &str, path: &std::path::Path, err: KeystoreError) -> String {
    match err {
        KeystoreError::InstalledNotDurable(err) => format!(
            "the v3 keystore is installed at {}, but syncing its directory failed, so its \
             durability is unconfirmed: {}. The file is complete and was checked: keep it, run \
             sync, and check it with inspect. Do not create or merge another one elsewhere: its \
             post-quantum root would differ.",
            path.display(),
            err
        ),
        KeystoreError::InvalidSecretLength { key, len } => format!(
            "{}: the {} keystore holds a {}-byte secret, but a v3 keystore holds secrets of {} to \
             {} bytes. Keep using the original keystores with --secp-identity and --bls-identity.",
            failure, key, len, MIN_SECRET_LEN, MAX_SECRET_LEN
        ),
        err => format!("{}: {:?}", failure, err),
    }
}

/// Fails before anything is generated or printed if there is a file at
/// `path`. The writers check again when they create the file.
fn refuse_existing_output(path: &std::path::Path) -> Result<(), String> {
    refuse_existing(path).map_err(|e| format!("refusing to write the keystore: {:?}", e))
}

#[cfg(feature = "v3-write")]
fn parse_pubkey<const N: usize>(pubkey: &str, key: &str) -> Result<[u8; N], String> {
    let pubkey = pubkey.strip_prefix("0x").unwrap_or(pubkey);
    let bytes = hex::decode(pubkey)
        .map_err(|e| format!("failed to parse {} public key as hex: {}", key, e))?;
    bytes
        .try_into()
        .map_err(|_| format!("{} public key must be {} bytes, compressed", key, N))
}

#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, ValueEnum)]
enum KeyType {
    Secp,
    Bls,
}

fn run(args: Args, out: &mut dyn Write) -> Result<(), String> {
    match args.mode {
        #[cfg(not(feature = "v3-write"))]
        Commands::Create {
            keystore_path,
            password,
            key_type,
        } => {
            refuse_existing_output(&keystore_path)?;
            say!(
                out,
                "It is recommended to generate key in air-gapped machine to be secure."
            );
            say!(out, "This tool is currently not fit for production use.");

            let mut ikm = vec![0_u8; 32];
            OsRng.fill_bytes(&mut ikm);
            say!(out, "Keep your IKM secure: {}", hex::encode(&ikm));

            let keystore_secret = KeystoreSecret::new(ikm);

            if let Some(key_type) = key_type {
                // print private and public key using version 2 approach
                match key_type {
                    KeyType::Bls => {
                        let bls_keypair = keystore_secret
                            .clone()
                            .to_bls(KeystoreVersion::DirectIkm)
                            .map_err(|e| format!("failed to create bls keypair: {:?}", e))?;
                        print_bls_keypair(out, &bls_keypair)?;
                    }
                    KeyType::Secp => {
                        let secp_keypair = keystore_secret
                            .clone()
                            .to_secp(KeystoreVersion::DirectIkm)
                            .map_err(|e| format!("failed to create secp keypair: {:?}", e))?;
                        print_secp_keypair(out, &secp_keypair)?;
                    }
                }
            }

            // generate keystore json file with version 2
            Keystore::create_keystore_json_with_version(
                keystore_secret.as_ref(),
                &password,
                &keystore_path,
                KeystoreVersion::DirectIkm,
            )
            .map_err(|e| format!("keystore file generation failed: {:?}", e))?;

            say!(out, "Successfully generated keystore file.");
            Ok(())
        }
        #[cfg(feature = "v3-write")]
        Commands::Create {
            keystore_path,
            password,
        } => {
            say!(
                out,
                "It is recommended to generate key in air-gapped machine to be secure."
            );
            say!(out, "This tool is currently not fit for production use.");

            let bundle = Keystore::create_bundle_json(&keystore_path, &password).map_err(|e| {
                describe_write_error("keystore file generation failed", &keystore_path, e)
            })?;
            print_bundle_pubkeys(out, bundle.header())?;

            say!(out, "Successfully generated keystore file.");
            say!(
                out,
                "It holds all of the node's secrets: start monad-node with --identity {}.",
                keystore_path.display()
            );
            say!(
                out,
                "Back up this file itself. It is the only copy of the node's post-quantum \
                 root, which nothing can recreate."
            );
            Ok(())
        }
        Commands::Recover {
            keystore_path,
            password,
            key_type,
            all_secrets,
        } => {
            say!(out, "Recovering secret from keystore file...");

            // recover keystore secret with version
            let loaded = Keystore::load(&keystore_path, &password)
                .map_err(|err| format!("unable to recover keystore secret: {:?}", err))?;
            let (keystore_secret, version) = match loaded {
                LoadedKeystore::SingleKey { secret, version } => (secret, version),
                LoadedKeystore::Bundle(bundle) => {
                    return recover_bundle(out, &bundle, key_type, all_secrets)
                }
            };

            // a single-key keystore's one secret is all of its secrets
            say!(out, "Keystore version: {}", version);
            say!(
                out,
                "Keystore secret: {}",
                hex::encode(keystore_secret.as_ref())
            );

            if let Some(key_type) = key_type {
                // print public key based on key type and version
                match key_type {
                    KeyType::Bls => print_bls_keypair(
                        out,
                        &keystore_secret
                            .to_bls(version)
                            .map_err(|e| format!("failed to create bls keypair: {:?}", e))?,
                    )?,
                    KeyType::Secp => print_secp_keypair(
                        out,
                        &keystore_secret
                            .to_secp(version)
                            .map_err(|e| format!("failed to create secp keypair: {:?}", e))?,
                    )?,
                }
            }
            Ok(())
        }
        Commands::Import {
            ikm,
            keystore_path,
            password,
            key_type,
        } => {
            let ikm_hex = match ikm.strip_prefix("0x") {
                Some(hex) => hex,
                None => &ikm,
            };
            let ikm_vec =
                hex::decode(ikm_hex).map_err(|e| format!("failed to parse ikm as hex: {}", e))?;
            let keystore_secret = KeystoreSecret::new(ikm_vec);
            // a v3 keystore holds only secrets of these lengths, so a keystore
            // imported from another could never be merged into one
            if !(MIN_SECRET_LEN..=MAX_SECRET_LEN).contains(&keystore_secret.len()) {
                return Err(format!(
                    "the IKM must be {} to {} bytes, not {}",
                    MIN_SECRET_LEN,
                    MAX_SECRET_LEN,
                    keystore_secret.len()
                ));
            }
            refuse_existing_output(&keystore_path)?;

            if let Some(key_type) = key_type {
                match key_type {
                    KeyType::Bls => {
                        let bls_keypair = keystore_secret
                            .clone()
                            .to_bls(KeystoreVersion::DirectIkm)
                            .map_err(|e| format!("failed to create bls keypair: {:?}", e))?;
                        print_bls_keypair(out, &bls_keypair)?;
                    }
                    KeyType::Secp => {
                        let secp_keypair = keystore_secret
                            .clone()
                            .to_secp(KeystoreVersion::DirectIkm)
                            .map_err(|e| format!("failed to create secp keypair: {:?}", e))?;
                        print_secp_keypair(out, &secp_keypair)?;
                    }
                }
            }

            Keystore::create_keystore_json_with_version(
                keystore_secret.as_ref(),
                &password,
                &keystore_path,
                KeystoreVersion::DirectIkm,
            )
            .map_err(|e| format!("keystore file generation failed: {:?}", e))?;

            say!(out, "Successfully generated keystore file.");
            Ok(())
        }
        Commands::Inspect { keystore_path } => {
            let info = Keystore::inspect(&keystore_path)
                .map_err(|err| format!("unable to read keystore file: {:?}", err))?;
            match info {
                KeystoreInfo::SingleKey(version) => {
                    say!(out, "Keystore version: {}", version);
                    say!(
                        out,
                        "This keystore holds one secret and no public information. Recover it \
                         with its password and key type to see its public key."
                    );
                }
                KeystoreInfo::Bundle(header) => {
                    say!(out, "Keystore version: {}", V3_DESCRIPTION);
                    say!(out, "scrypt cost: N = 2^{}", header.scrypt_log_n);
                    print_bundle_pubkeys(out, &header)?;
                    say!(
                        out,
                        "These values are not authenticated until the keystore is decrypted \
                         with its password."
                    );
                }
            }
            Ok(())
        }
        #[cfg(feature = "v3-write")]
        Commands::Merge {
            secp_keystore_path,
            bls_keystore_path,
            output_path,
            password,
            expected_secp_pubkey,
            expected_bls_pubkey,
        } => {
            let expected_secp_pubkey = expected_secp_pubkey
                .as_deref()
                .map(|pubkey| parse_pubkey(pubkey, "secp"))
                .transpose()?;
            let expected_bls_pubkey = expected_bls_pubkey
                .as_deref()
                .map(|pubkey| parse_pubkey(pubkey, "BLS"))
                .transpose()?;

            let bundle = Keystore::merge_into_bundle(
                &secp_keystore_path,
                &bls_keystore_path,
                &output_path,
                &password,
                expected_secp_pubkey.as_ref(),
                expected_bls_pubkey.as_ref(),
            )
            .map_err(|e| describe_write_error("keystore merge failed", &output_path, e))?;

            say!(out, "Wrote v3 keystore to {}", output_path.display());
            print_bundle_pubkeys(out, bundle.header())?;
            if expected_secp_pubkey.is_none() {
                say!(
                    out,
                    "Not checked: compare the secp public key with the node's ID before \
                     retiring the original keystores, which do not record which key they hold."
                );
            }
            if expected_bls_pubkey.is_none() {
                say!(
                    out,
                    "Not checked: compare the BLS public key with the node's registered BLS \
                     key before retiring the original keystores, which do not record which key \
                     they hold."
                );
            }
            say!(
                out,
                "The original keystores were not modified, and the keys are unchanged."
            );
            say!(
                out,
                "Start monad-node with --identity {} instead of --secp-identity and \
                 --bls-identity.",
                output_path.display()
            );
            say!(
                out,
                "Back up the new file itself, and replace every copy and backup of the \
                 original keystores with it. It is the only copy of the node's post-quantum \
                 root: import writes only single-key keystores, and merging the originals \
                 again would create a different root with the same secp and BLS keys."
            );
            Ok(())
        }
    }
}

fn main() {
    let args = Args::parse();
    if let Err(e) = run(args, &mut std::io::stdout().lock()) {
        eprintln!("error: {}", e);
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use monad_crypto::signing_domain;
    #[cfg(not(feature = "v3-write"))]
    use rstest::rstest;
    use tempfile::TempDir;

    use super::*;

    const TEST_PASSWORD: &str = "test_password";

    type TestSigningDomain = signing_domain::Tip;

    /// Runs a command, returning what it printed.
    fn run_captured(args: Args) -> Result<String, String> {
        let mut out = Vec::new();
        run(args, &mut out)?;
        Ok(String::from_utf8(out).unwrap())
    }

    #[cfg(not(feature = "v3-write"))]
    #[rstest]
    #[case::no_key_type(None)]
    #[case::bls_key_type(Some(KeyType::Bls))]
    #[case::secp_key_type(Some(KeyType::Secp))]
    fn test_create_keystore_contains_valid_key(#[case] key_type: Option<KeyType>) {
        let temp_dir = TempDir::new().unwrap();
        let keystore_path = temp_dir.path().join("test_keystore.json");

        let create_args = Args {
            mode: Commands::Create {
                keystore_path: keystore_path.clone(),
                password: TEST_PASSWORD.to_string(),
                key_type,
            },
        };
        run_captured(create_args).unwrap();

        assert!(keystore_path.exists());

        let (keystore_secret, version) =
            Keystore::load_key_with_version(&keystore_path, TEST_PASSWORD).unwrap();

        if let Some(kt) = key_type {
            let test_message = b"test message";
            match kt {
                KeyType::Bls => {
                    let keypair = keystore_secret.to_bls(version).unwrap();
                    assert!(!keypair.privkey_view().to_string().is_empty());

                    let signature = keypair.sign::<TestSigningDomain>(test_message);
                    let pubkey = keypair.pubkey();
                    assert!(signature
                        .verify::<TestSigningDomain>(test_message, &pubkey)
                        .is_ok());
                }
                KeyType::Secp => {
                    let keypair = keystore_secret.to_secp(version).unwrap();
                    assert!(!keypair.privkey_view().to_string().is_empty());

                    let signature = keypair.sign::<TestSigningDomain>(test_message);
                    let pubkey = keypair.pubkey();
                    assert!(pubkey
                        .verify::<TestSigningDomain>(test_message, &signature)
                        .is_ok());
                }
            }
        }
    }

    #[cfg(not(feature = "v3-write"))]
    #[rstest]
    #[case::no_key_type(None)]
    #[case::bls_key_type(Some(KeyType::Bls))]
    #[case::secp_key_type(Some(KeyType::Secp))]
    fn test_import_keystore_matches_created(#[case] key_type: Option<KeyType>) {
        let temp_dir = TempDir::new().unwrap();
        let created_path = temp_dir.path().join("created.json");
        let imported_path = temp_dir.path().join("imported.json");

        let create_args = Args {
            mode: Commands::Create {
                keystore_path: created_path.clone(),
                password: TEST_PASSWORD.to_string(),
                key_type,
            },
        };
        run_captured(create_args).unwrap();

        let (secret, _) = Keystore::load_key_with_version(&created_path, TEST_PASSWORD).unwrap();
        let ikm_hex = hex::encode(secret.as_ref());

        let import_args = Args {
            mode: Commands::Import {
                ikm: ikm_hex,
                keystore_path: imported_path.clone(),
                password: TEST_PASSWORD.to_string(),
                key_type,
            },
        };
        run_captured(import_args).unwrap();

        let (created_secret, _) =
            Keystore::load_key_with_version(&created_path, TEST_PASSWORD).unwrap();
        let (imported_secret, _) =
            Keystore::load_key_with_version(&imported_path, TEST_PASSWORD).unwrap();

        assert_eq!(created_secret.as_ref(), imported_secret.as_ref());
    }

    #[cfg(not(feature = "v3-write"))]
    #[rstest]
    #[case::no_key_type(None)]
    #[case::bls_key_type(Some(KeyType::Bls))]
    #[case::secp_key_type(Some(KeyType::Secp))]
    fn test_recover_on_created_keystore(#[case] key_type: Option<KeyType>) {
        let temp_dir = TempDir::new().unwrap();
        let keystore_path = temp_dir.path().join("test_keystore.json");

        let create_args = Args {
            mode: Commands::Create {
                keystore_path: keystore_path.clone(),
                password: TEST_PASSWORD.to_string(),
                key_type: None,
            },
        };
        run_captured(create_args).unwrap();

        let recover_args = Args {
            mode: Commands::Recover {
                keystore_path,
                password: TEST_PASSWORD.to_string(),
                key_type,
                all_secrets: false,
            },
        };

        let result = run_captured(recover_args);
        assert!(result.is_ok());
    }

    /// A v3 keystore with a cheap scrypt cost, to keep tests fast.
    fn write_fast_bundle(path: &std::path::Path) -> KeyBundle {
        let bundle = KeyBundle::generate(&mut rand::rngs::OsRng, 10).unwrap();
        std::fs::write(path, bundle.encode(TEST_PASSWORD).unwrap()).unwrap();
        bundle
    }

    #[test]
    fn test_recover_on_v3_keystore_shows_only_what_is_asked() {
        let temp_dir = TempDir::new().unwrap();
        let keystore_path = temp_dir.path().join("v3.json");
        let bundle = write_fast_bundle(&keystore_path);
        let header = bundle.header();
        let secp = bundle.secp_keypair().unwrap();
        let bls = bundle.bls_keypair().unwrap();
        // v2 derivations, so each secret differs from its private key
        let secrets = [
            ("secp secret", hex::encode(bundle.secp_secret())),
            ("secp private key", secp.privkey_view().to_string()),
            ("BLS secret", hex::encode(bundle.bls_secret())),
            ("BLS private key", bls.privkey_view().to_string()),
            ("post-quantum root", hex::encode(bundle.pq_root())),
        ];
        let recover = |key_type, all_secrets| {
            run_captured(Args {
                mode: Commands::Recover {
                    keystore_path: keystore_path.clone(),
                    password: TEST_PASSWORD.to_string(),
                    key_type,
                    all_secrets,
                },
            })
            .unwrap()
        };

        let cases = [
            ("no key type", recover(None, false), &[][..]),
            (
                "secp",
                recover(Some(KeyType::Secp), false),
                &["secp secret", "secp private key"][..],
            ),
            (
                "BLS",
                recover(Some(KeyType::Bls), false),
                &["BLS secret", "BLS private key"][..],
            ),
            (
                "all secrets",
                recover(None, true),
                &["secp secret", "BLS secret", "post-quantum root"][..],
            ),
        ];
        for (case, output, shown) in cases {
            for (name, secret) in &secrets {
                assert_eq!(
                    output.contains(secret.as_str()),
                    shown.contains(name),
                    "{case}: {name} shown wrongly in\n{output}"
                );
            }
            if case == "no key type" || case == "all secrets" {
                assert!(output.contains(&hex::encode(header.secp_pubkey)));
                assert!(output.contains(&hex::encode(header.bls_pubkey)));
            }
        }

        let wrong_password = run_captured(Args {
            mode: Commands::Recover {
                keystore_path,
                password: "wrong password".to_string(),
                key_type: None,
                all_secrets: true,
            },
        });
        assert!(wrong_password.is_err());
    }

    #[test]
    fn test_import_never_overwrites() {
        let temp_dir = TempDir::new().unwrap();
        let keystore_path = temp_dir.path().join("id");
        write_fast_bundle(&keystore_path);
        let before = std::fs::read(&keystore_path).unwrap();

        for key_type in [None, Some(KeyType::Secp), Some(KeyType::Bls)] {
            let import = run_captured(Args {
                mode: Commands::Import {
                    ikm: hex::encode([1_u8; 32]),
                    keystore_path: keystore_path.clone(),
                    password: TEST_PASSWORD.to_string(),
                    key_type,
                },
            });
            assert!(import.unwrap_err().contains("AlreadyExists"));
            assert_eq!(std::fs::read(&keystore_path).unwrap(), before);
        }
    }

    #[test]
    fn test_import_refuses_secrets_a_v3_keystore_cannot_hold() {
        let temp_dir = TempDir::new().unwrap();
        let keystore_path = temp_dir.path().join("id");
        for (len, key_type) in [
            (31, Some(KeyType::Secp)),
            (256, Some(KeyType::Bls)),
            (16, None),
        ] {
            let import = run_captured(Args {
                mode: Commands::Import {
                    ikm: hex::encode(vec![1_u8; len]),
                    keystore_path: keystore_path.clone(),
                    password: TEST_PASSWORD.to_string(),
                    key_type,
                },
            });
            assert!(import
                .unwrap_err()
                .contains(&format!("32 to 255 bytes, not {len}")));
            assert!(!keystore_path.exists());
        }
    }

    #[cfg(not(feature = "v3-write"))]
    #[test]
    fn test_create_never_overwrites() {
        let temp_dir = TempDir::new().unwrap();
        let keystore_path = temp_dir.path().join("id");
        write_fast_bundle(&keystore_path);
        let before = std::fs::read(&keystore_path).unwrap();

        let create = run_captured(Args {
            mode: Commands::Create {
                keystore_path: keystore_path.clone(),
                password: TEST_PASSWORD.to_string(),
                key_type: Some(KeyType::Secp),
            },
        });
        assert!(create.unwrap_err().contains("AlreadyExists"));
        assert_eq!(std::fs::read(&keystore_path).unwrap(), before);
    }

    #[test]
    fn test_recover_flags() {
        let parse = |flags: &[&str]| {
            Args::try_parse_from(
                [
                    "monad-keystore",
                    "recover",
                    "--keystore-path",
                    "id",
                    "--password",
                    "",
                ]
                .iter()
                .chain(flags),
            )
        };
        assert!(parse(&["--key-type", "bls"]).is_ok());
        assert!(parse(&["--all-secrets"]).is_ok());
        assert!(parse(&["--key-type", "bls", "--all-secrets"]).is_err());
    }

    #[test]
    fn test_inspect() {
        let temp_dir = TempDir::new().unwrap();
        let inspect = |keystore_path| {
            run_captured(Args {
                mode: Commands::Inspect { keystore_path },
            })
        };

        let v3_path = temp_dir.path().join("v3.json");
        let bundle = write_fast_bundle(&v3_path);
        let output = inspect(v3_path).unwrap();
        assert!(output.contains(&hex::encode(bundle.header().secp_pubkey)));
        assert!(output.contains(&hex::encode(bundle.header().bls_pubkey)));

        let v2_path = temp_dir.path().join("v2.json");
        Keystore::create_keystore_json_with_version(
            &[1; 32],
            TEST_PASSWORD,
            &v2_path,
            KeystoreVersion::DirectIkm,
        )
        .unwrap();
        assert!(inspect(v2_path).is_ok());

        let not_a_keystore = temp_dir.path().join("empty.json");
        std::fs::write(&not_a_keystore, "{}").unwrap();
        assert!(inspect(not_a_keystore).is_err());
    }

    #[cfg(feature = "v3-write")]
    #[test]
    fn test_create_v3_keystore() {
        let temp_dir = TempDir::new().unwrap();
        let keystore_path = temp_dir.path().join("id");
        let create = || {
            run_captured(Args {
                mode: Commands::Create {
                    keystore_path: keystore_path.clone(),
                    password: TEST_PASSWORD.to_string(),
                },
            })
        };
        let output = create().unwrap();

        // the node gets both of its keys from the one file
        let bundle = Keystore::load_bundle(&keystore_path, TEST_PASSWORD).unwrap();
        let test_message = b"test message";
        let secp = bundle.secp_keypair().unwrap();
        let signature = secp.sign::<TestSigningDomain>(test_message);
        assert!(secp
            .pubkey()
            .verify::<TestSigningDomain>(test_message, &signature)
            .is_ok());
        let bls = bundle.bls_keypair().unwrap();
        assert!(bls
            .sign::<TestSigningDomain>(test_message)
            .verify::<TestSigningDomain>(test_message, &bls.pubkey())
            .is_ok());

        // public keys only
        assert!(output.contains(&hex::encode(secp.pubkey().bytes_compressed())));
        for secret in [bundle.secp_secret(), bundle.bls_secret(), bundle.pq_root()] {
            assert!(!output.contains(&hex::encode(secret)));
        }

        // creating it again must not replace it
        let before = std::fs::read(&keystore_path).unwrap();
        assert!(create().is_err());
        assert_eq!(std::fs::read(&keystore_path).unwrap(), before);
    }

    #[cfg(feature = "v3-write")]
    #[test]
    fn test_merge_command() {
        use rand::{rngs::OsRng, RngCore};

        let temp_dir = TempDir::new().unwrap();
        let secp_path = temp_dir.path().join("id-secp");
        let bls_path = temp_dir.path().join("id-bls");
        let mut secp_ikm = [0_u8; 32];
        OsRng.fill_bytes(&mut secp_ikm);
        Keystore::create_keystore_json_with_version(
            &secp_ikm,
            TEST_PASSWORD,
            &secp_path,
            KeystoreVersion::DirectIkm,
        )
        .unwrap();
        // a BLS keystore imported from a 64-byte IKM
        let mut bls_ikm = [0_u8; 64];
        OsRng.fill_bytes(&mut bls_ikm);
        run_captured(Args {
            mode: Commands::Import {
                ikm: hex::encode(bls_ikm),
                keystore_path: bls_path.clone(),
                password: TEST_PASSWORD.to_string(),
                key_type: Some(KeyType::Bls),
            },
        })
        .unwrap();

        let secp_pubkey = Keystore::load_secp_key(&secp_path, TEST_PASSWORD)
            .unwrap()
            .pubkey()
            .bytes_compressed();
        let bls_pubkey = Keystore::load_bls_key(&bls_path, TEST_PASSWORD)
            .unwrap()
            .pubkey()
            .compress();
        let merge = |output: &str, expected_secp_pubkey: &str, expected_bls_pubkey: &str| {
            run_captured(Args {
                mode: Commands::Merge {
                    secp_keystore_path: secp_path.clone(),
                    bls_keystore_path: bls_path.clone(),
                    output_path: temp_dir.path().join(output),
                    password: TEST_PASSWORD.to_string(),
                    expected_secp_pubkey: Some(expected_secp_pubkey.to_string()),
                    expected_bls_pubkey: Some(expected_bls_pubkey.to_string()),
                },
            })
        };
        let secp_hex = format!("0x{}", hex::encode(secp_pubkey));
        let bls_hex = hex::encode(bls_pubkey);

        assert!(merge("bad-hex", "0xzz", &bls_hex).is_err());
        assert!(merge("short", &secp_hex, "0x0011").is_err());
        // the secp256k1 public key where the BLS one should be
        assert!(merge("swapped", &bls_hex, &secp_hex).is_err());
        let other_bls = hex::encode(
            BlsKeyPair::from_ikm([7_u8; 32])
                .unwrap()
                .pubkey()
                .compress(),
        );
        assert!(merge("other-bls", &secp_hex, &other_bls).is_err());
        for name in ["bad-hex", "short", "swapped", "other-bls"] {
            assert!(!temp_dir.path().join(name).exists());
        }

        let output = merge("id", &secp_hex, &bls_hex).unwrap();
        assert!(!output.contains("Not checked"));

        let merged = Keystore::load_bundle(&temp_dir.path().join("id"), TEST_PASSWORD).unwrap();
        assert_eq!(
            merged.secp_keypair().unwrap().pubkey().bytes_compressed(),
            secp_pubkey
        );
        assert_eq!(
            merged.bls_keypair().unwrap().pubkey().compress(),
            bls_pubkey
        );
        assert_eq!(merged.bls_secret(), bls_ikm.as_slice());
    }
}
