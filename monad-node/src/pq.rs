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

//! Local PQ key selection. The operator supplies the desired generations on
//! disk. Reloads run serially off the consensus loop and publish a complete
//! snapshot only after both roles have been checked.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use monad_keystore::{
    bundle::{BundleHeader, KeyBundle},
    keystore::{Keystore, KeystoreError},
    pq_keys::{PqGenerations, PqKeyConfig, PqKeys, NODE_SIGNING, WIREAUTH},
};
use tokio::{
    signal::unix::{signal, SignalKind},
    sync::watch,
};
use tracing::{info, warn};
use zeroize::Zeroizing;

pub struct NodePqKeys {
    pub keys: PqKeys,
    reload: Option<Reload>,
}

struct Reload {
    config: PathBuf,
    keystore: PathBuf,
    password_file: Option<PathBuf>,
    header: BundleHeader,
}

impl NodePqKeys {
    pub fn load(
        bundle: &KeyBundle,
        keystore: &Path,
        config: Option<PathBuf>,
        password_file: Option<PathBuf>,
    ) -> Result<Self, String> {
        let selection = config
            .as_deref()
            .map(PqKeyConfig::load)
            .transpose()?
            .unwrap_or_default();
        let keys = bundle
            .pq_keys_for(&selection)
            .map_err(|e| format!("failed to derive PQ keys: {e:?}"))?;
        let reload = config.map(|config| Reload {
            config,
            keystore: keystore.to_owned(),
            password_file,
            header: bundle.header().clone(),
        });
        Ok(Self { keys, reload })
    }

    pub fn log_public_keys(&self) {
        log_keys(&self.keys);
    }

    pub fn start(self) -> std::io::Result<watch::Receiver<Arc<PqKeys>>> {
        let (tx, rx) = watch::channel(Arc::new(self.keys));
        if let Some(reload) = self.reload {
            let mut hup = signal(SignalKind::hangup())?;
            let reload = Arc::new(reload);
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = tx.closed() => break,
                        Some(()) = hup.recv() => {}
                    }
                    // File I/O and, for new generations, scrypt can be slow.
                    let current = Arc::clone(&tx.borrow());
                    let reload = Arc::clone(&reload);
                    match tokio::task::spawn_blocking(move || reload.read(&current)).await {
                        Ok(Ok(next)) => {
                            tx.send_replace(Arc::new(next));
                            log_keys(&tx.borrow());
                        }
                        Ok(Err(e)) => warn!(%e, "keeping current PQ keys after failed reload"),
                        Err(e) => warn!(%e, "PQ key reload task failed"),
                    }
                }
            });
        }
        Ok(rx)
    }
}

fn log_keys(keys: &PqKeys) {
    for key in keys.public_keys() {
        info!(
            "Post-quantum {} key ({}, generation {}, {}), SHA-256 {}",
            key.role,
            key.parameter_set,
            key.generation,
            key.status,
            key.fingerprint()
        );
    }
}

impl Reload {
    fn read(&self, current: &PqKeys) -> Result<PqKeys, String> {
        let next = PqKeyConfig::load(&self.config)?;
        let old = current.config();
        check_transition(NODE_SIGNING.role, &old.node_signing, &next.node_signing)?;
        check_transition(WIREAUTH.role, &old.wireauth, &next.wireauth)?;

        // Activation and retirement alone require no password or root.
        if let Some(keys) = current.select_loaded(&next) {
            return Ok(keys);
        }

        let password = match &self.password_file {
            Some(path) => Zeroizing::new(
                std::fs::read_to_string(path)
                    .map_err(|e| format!("cannot read --keystore-password-file: {e}"))?,
            ),
            None => Zeroizing::new(String::new()),
        };
        let bundle = Keystore::load_bundle(&self.keystore, &password).map_err(|e| match e {
            KeystoreError::DecryptionFailed if self.password_file.is_none() => {
                "cannot decrypt --identity with the empty password. Use --keystore-password-file to stage new keys online".to_owned()
            }
            e => format!("cannot reopen --identity to stage new keys: {e:?}"),
        })?;
        drop(password);
        let header = bundle.header();
        if header.secp_pubkey != self.header.secp_pubkey
            || header.bls_pubkey != self.header.bls_pubkey
        {
            return Err("reloaded keystore has different secp256k1 or BLS keys".into());
        }
        // Re-merging the same legacy keys would pass both checks above.
        // The next active signing key must already be loaded, so use its
        // public key to check that the PQ root is also unchanged.
        let signing = current
            .signing_key(&NODE_SIGNING.generation(next.node_signing.active))
            .ok_or("missing previously loaded signing key")?;
        let keys = bundle
            .pq_keys_for(&next)
            .map_err(|e| format!("failed to derive PQ keys: {e:?}"))?;
        if keys.node_signing().verifying_key() != signing.verifying_key() {
            return Err("reloaded keystore has a different post-quantum root".into());
        }
        Ok(keys)
    }
}

fn check_transition(role: &str, old: &PqGenerations, next: &PqGenerations) -> Result<(), String> {
    if next.active != old.active && !old.staged.contains(&next.active) {
        return Err(format!(
            "{role} generation {} must be staged before activation",
            next.active
        ));
    }
    for &generation in &next.retained {
        if generation != old.active && !old.retained.contains(&generation) {
            return Err(format!(
                "{role} generation {generation} was never active or retained"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn rotate_without_retaining_the_bundle_or_password() {
        let dir = TempDir::new().unwrap();
        let identity = dir.path().join("id");
        let config = dir.path().join("pq.toml");
        let password_file = dir.path().join("password");
        let password = hex::encode(rand::random::<[u8; 16]>());
        let bundle = Keystore::create_bundle_json(&identity, &password).unwrap();
        fs::write(
            &config,
            "[node-signing]\nactive = 7\n[wireauth]\nactive = 0",
        )
        .unwrap();
        let NodePqKeys { keys, reload } = NodePqKeys::load(
            &bundle,
            &identity,
            Some(config.clone()),
            Some(password_file.clone()),
        )
        .unwrap();
        drop(bundle);
        let reload = reload.unwrap();
        assert_eq!(keys.config().node_signing.active, 7);

        // No new active key until it has been staged. Failure for either
        // role leaves both roles undisturbed.
        fs::write(
            &config,
            "[node-signing]\nactive = 8\n[wireauth]\nactive = 0",
        )
        .unwrap();
        assert!(reload.read(&keys).unwrap_err().contains("must be staged"));
        fs::write(
            &config,
            "[node-signing]\nactive = 7\n[wireauth]\nactive = 0\nstaged = [1]",
        )
        .unwrap();
        assert!(reload.read(&keys).is_err()); // password file still missing
        fs::write(&password_file, format!("{password}\n")).unwrap();
        let staged = reload.read(&keys).unwrap();
        assert_eq!(
            staged.wireauth().encapsulation_key(),
            keys.wireauth().encapsulation_key()
        );
        let staged_key = staged.decapsulation_key(&WIREAUTH.generation(1)).unwrap();
        assert_ne!(
            staged_key.encapsulation_key(),
            keys.wireauth().encapsulation_key()
        );

        // Take the keystore and password offline before activation.
        fs::rename(&identity, dir.path().join("offline")).unwrap();
        fs::rename(&password_file, dir.path().join("offline-password")).unwrap();
        fs::write(
            &config,
            "[node-signing]\nactive = 7\n[wireauth]\nactive = 1\nretained = [0]",
        )
        .unwrap();
        let active = reload.read(&staged).unwrap();
        assert!(std::ptr::eq(active.wireauth(), staged_key));
        assert!(std::ptr::eq(active.node_signing(), staged.node_signing()));
        assert!(active.decapsulation_key(&WIREAUTH).is_some());

        fs::write(
            &config,
            "[node-signing]\nactive = 7\n[wireauth]\nactive = 1",
        )
        .unwrap();
        let retired = reload.read(&active).unwrap();
        assert!(retired.decapsulation_key(&WIREAUTH).is_none());
        assert!(active.decapsulation_key(&WIREAUTH).is_some()); // in-flight snapshot
        fs::write(&config, "[wireauth]").unwrap();
        assert!(reload.read(&retired).is_err());
        assert_eq!(retired.config().wireauth.active, 1);
    }

    #[test]
    fn refuse_changed_identity_or_root_on_reload() {
        let dir = TempDir::new().unwrap();
        let identity = dir.path().join("id");
        let config = dir.path().join("pq.toml");
        let password_file = dir.path().join("password");
        let password = hex::encode(rand::random::<[u8; 16]>());
        fs::write(&password_file, &password).unwrap();
        let first = Keystore::create_bundle_json(&dir.path().join("first"), &password).unwrap();
        let second = Keystore::create_bundle_json(&identity, &password).unwrap();
        let current = first.pq_keys().unwrap();
        fs::write(
            &config,
            "[node-signing]\nactive = 0\nstaged = [1]\n[wireauth]\nactive = 0",
        )
        .unwrap();
        let mut reload = Reload {
            config,
            keystore: identity,
            password_file: Some(password_file),
            header: first.header().clone(),
        };
        assert!(reload
            .read(&current)
            .unwrap_err()
            .contains("secp256k1 or BLS"));
        // Even when both legacy public keys match, the loaded PQ signing
        // credential must still agree with the keys from the new file.
        reload.header = second.header().clone();
        assert!(reload
            .read(&current)
            .unwrap_err()
            .contains("different post-quantum root"));
    }
}
