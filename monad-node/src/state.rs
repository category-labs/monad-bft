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
    collections::BTreeMap,
    env,
    ffi::OsStr,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use agent::AgentBuilder;
use clap::{error::ErrorKind, FromArgMatches};
use monad_bls::BlsKeyPair;
use monad_chain_config::MonadChainConfig;
use monad_consensus_types::validator_data::ValidatorsConfigFile;
use monad_control_panel::TracingReload;
use monad_keystore::keystore::{Keystore, KeystoreError};
use monad_node_config::{
    ForkpointConfig, MetricsConfig as NodeMetricsConfig, MonadNodeConfig, ValidatorsConfigType,
};
use monad_peer_discovery::{
    name_record::{self, Mode, NAME_RECORD_FILE},
    MonadNameRecord,
};
use monad_secp::{KeyPair, SecpSignature};
use monad_types::Round;
use reqwest::{blocking::Client, Url};
use tracing::{info, warn};
use tracing_manytrace::{ManytraceLayer, TracingExtension};
use tracing_subscriber::{
    fmt::{format::FmtSpan, Layer as FmtLayer},
    layer::SubscriberExt,
    Layer,
};
use zeroize::Zeroizing;

use crate::{cli::Cli, error::NodeSetupError, pq::NodePqKeys};

const REMOTE_FORKPOINT_URL_ENV: &str = "REMOTE_FORKPOINT_URL";
const REMOTE_VALIDATORS_URL_ENV: &str = "REMOTE_VALIDATORS_URL";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricsConfig {
    pub addr: String,
    pub labels: BTreeMap<String, String>,
}

pub struct NodeState {
    pub node_config: MonadNodeConfig,
    pub node_config_path: PathBuf,
    pub forkpoint_config: ForkpointConfig,
    pub validators_config: ValidatorsConfigType,
    pub chain_config: MonadChainConfig,

    pub secp256k1_identity: KeyPair,
    pub router_identity: KeyPair,
    pub bls12_381_identity: BlsKeyPair,
    /// Only a node started from a v3 keystore has post-quantum keys.
    pub pq_keys: Option<NodePqKeys>,

    pub forkpoint_path: PathBuf,
    pub validators_path: PathBuf,
    pub wal_path: PathBuf,
    pub wal_chunks: u64,
    pub wal_chunk_size_bytes: u64,
    pub ledger_path: PathBuf,
    pub mempool_ipc_path: PathBuf,
    pub control_panel_ipc_path: PathBuf,
    pub statesync_ipc_path: PathBuf,
    pub statesync_sq_thread_cpu: Option<u32>,
    pub triedb_path: PathBuf,
    pub triedb_stats_path: Option<PathBuf>,
    pub persisted_peers_path: PathBuf,
    pub name_record: MonadNameRecord<SecpSignature>,

    pub metrics: Option<MetricsConfig>,
    pub otel_endpoint_interval: Option<(String, Duration)>,
    pub pprof: String,
    pub reload_handle: Box<dyn TracingReload>,
    // should be kept as long as node is alive, tracing listener is stopped when handle is dropped
    #[allow(unused)]
    manytrace_agent: Option<agent::Agent>,
}

impl NodeState {
    pub fn setup(cmd: &mut clap::Command) -> Result<Self, NodeSetupError> {
        let Cli {
            identity,
            pq_key_config,
            bls_identity,
            secp_identity,
            node_config: node_config_path,
            forkpoint_config: forkpoint_config_path,
            validators_path: validators_config_path,
            devnet_chain_config_override: maybe_devnet_chain_config_override_path,
            wal_path,
            wal_chunks,
            wal_chunk_size_bytes,
            ledger_path,
            mempool_ipc_path,
            triedb_path,
            triedb_stats_path,
            control_panel_ipc_path,
            statesync_ipc_path,
            statesync_sq_thread_cpu,
            otel_endpoint,
            keystore_password,
            keystore_password_file,
            record_metrics_interval_seconds,
            pprof,
            manytrace_socket,
            persisted_peers_path,
            name_record_path,
            read_only_name_record,
        } = Cli::from_arg_matches_mut(&mut cmd.get_matches_mut())?;

        let directory = match name_record_path {
            Some(directory) => std::path::absolute(directory)?,
            None => {
                let mut directory = std::path::absolute(&persisted_peers_path)?;
                // persisted_peers_path includes a filename; use its parent directory.
                directory.pop();
                directory
            }
        };
        let (reload_handle, agent) = NodeState::setup_tracing(manytrace_socket)?;

        let keystore_password = match &keystore_password_file {
            Some(path) => Zeroizing::new(std::fs::read_to_string(path)?),
            None => Zeroizing::new(keystore_password.unwrap_or_default()),
        };

        let identity = Identity::from_cli(identity, secp_identity, bls_identity)?;
        let NodeKeys {
            secp: secp_key,
            router: router_key,
            bls: bls_key,
            pq: pq_keys,
        } = identity.load_keys(&keystore_password, pq_key_config, keystore_password_file)?;
        drop(keystore_password);
        let node_config: MonadNodeConfig =
            toml::from_str(&std::fs::read_to_string(&node_config_path)?)?;
        let config = &node_config.peer_discovery;
        let configured_record = name_record::from_config(config)?;
        let name_record = name_record::load_or_create(
            &directory.join(NAME_RECORD_FILE),
            configured_record,
            config.self_name_record_sig,
            &secp_key,
            if read_only_name_record {
                Mode::ReadOnly
            } else {
                Mode::ReadWrite
            },
        )?;
        let secp_pubkey = secp_key.pubkey();
        info!(
            "Loaded secp256k1 key from {:?}, pubkey=0x{}",
            identity.secp_path(),
            hex::encode(secp_pubkey.bytes_compressed())
        );
        info!(
            "Loaded router key from {:?}, pubkey=0x{}",
            identity.secp_path(),
            hex::encode(router_key.pubkey().bytes_compressed())
        );
        info!(
            "Loaded bls12_381 key from {:?}, pubkey=0x{}",
            identity.bls_path(),
            hex::encode(bls_key.pubkey().compress())
        );
        match &pq_keys {
            Some(keys) => keys.log_public_keys(),
            None => info!("No post-quantum keys: they need a v3 keystore, passed with --identity"),
        }

        let metrics = parse_metrics_config(&node_config.metrics)?;

        if !matches!(
            forkpoint_config_path.extension().and_then(OsStr::to_str),
            Some("toml" | "rlp")
        ) {
            return Err(NodeSetupError::Custom {
                kind: ErrorKind::InvalidValue,
                msg: "forkpoint must have .toml or .rlp extension".to_owned(),
            });
        }

        let (forkpoint_config, validators_config) = get_latest_configs(
            &forkpoint_config_path,
            &validators_config_path,
            Round(node_config.statesync_threshold as u64),
        )?;

        let devnet_chain_config_override =
            if let Some(devnet_override_path) = maybe_devnet_chain_config_override_path {
                Some(toml::from_str(&std::fs::read_to_string(
                    &devnet_override_path,
                )?)?)
            } else {
                None
            };
        let chain_config =
            MonadChainConfig::new(node_config.chain_id, devnet_chain_config_override)?;

        let otel_endpoint_interval = match (otel_endpoint, record_metrics_interval_seconds) {
            (Some(otel_endpoint), Some(record_metrics_interval_seconds)) => Some((
                otel_endpoint,
                Duration::from_secs(record_metrics_interval_seconds),
            )),
            (None, None) => None,
            _ => panic!("cli accepted otel_endpoint without record_metrics_interval_seconds"),
        };

        Ok(Self {
            node_config,
            node_config_path,
            forkpoint_config,
            validators_config,
            chain_config,

            secp256k1_identity: secp_key,
            router_identity: router_key,
            bls12_381_identity: bls_key,
            pq_keys,

            forkpoint_path: forkpoint_config_path,
            validators_path: validators_config_path,
            wal_path,
            wal_chunks,
            wal_chunk_size_bytes,
            ledger_path,
            triedb_path,
            triedb_stats_path,
            mempool_ipc_path,
            control_panel_ipc_path,
            statesync_ipc_path,
            statesync_sq_thread_cpu,

            metrics,
            otel_endpoint_interval,
            pprof,
            reload_handle,
            manytrace_agent: agent,
            persisted_peers_path,
            name_record,
        })
    }

    fn setup_tracing(
        manytrace_socket: Option<String>,
    ) -> Result<(Box<dyn TracingReload>, Option<agent::Agent>), NodeSetupError> {
        if let Some(socket_path) = manytrace_socket {
            let extension = std::sync::Arc::new(TracingExtension::new());
            let agent = AgentBuilder::new(socket_path)
                .register_tracing(Box::new((*extension).clone()))
                .build()
                .map_err(|e| NodeSetupError::Custom {
                    kind: clap::error::ErrorKind::Io,
                    msg: format!("failed to build manytrace agent: {}", e),
                })?;
            let (filter, reload_handle) = tracing_subscriber::reload::Layer::new(
                tracing_subscriber::EnvFilter::from_default_env(),
            );
            let subscriber = tracing_subscriber::Registry::default()
                .with(ManytraceLayer::new(extension))
                .with(
                    FmtLayer::default()
                        .json()
                        .with_span_events(FmtSpan::NONE)
                        .with_current_span(false)
                        .with_span_list(false)
                        .with_writer(std::io::stdout)
                        .with_ansi(false)
                        .with_filter(filter),
                );

            tracing::subscriber::set_global_default(subscriber)?;
            info!("manytrace tracing enabled");
            Ok((Box::new(reload_handle), Some(agent)))
        } else {
            let (filter, reload_handle) = tracing_subscriber::reload::Layer::new(
                tracing_subscriber::EnvFilter::from_default_env(),
            );

            let subscriber = tracing_subscriber::Registry::default().with(filter).with(
                FmtLayer::default()
                    .json()
                    .with_span_events(FmtSpan::NONE)
                    .with_current_span(false)
                    .with_span_list(false)
                    .with_writer(std::io::stdout)
                    .with_ansi(false),
            );

            tracing::subscriber::set_global_default(subscriber)?;
            Ok((Box::new(reload_handle), None))
        }
    }
}

fn parse_metrics_config(
    config: &NodeMetricsConfig,
) -> Result<Option<MetricsConfig>, NodeSetupError> {
    for key in config.labels.keys() {
        if !is_valid_label_key(key) {
            return Err(NodeSetupError::Custom {
                kind: ErrorKind::InvalidValue,
                msg: format!(
                    "invalid prometheus label key {key:?}; expected [a-zA-Z_][a-zA-Z0-9_]*"
                ),
            });
        }
    }

    if !config.enabled {
        return Ok(None);
    }

    Ok(Some(MetricsConfig {
        addr: config.listen_addr.clone(),
        labels: config.labels.clone(),
    }))
}

fn is_valid_label_key(key: &str) -> bool {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };

    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

fn fetch_local_configs(
    forkpoint_config_path: &Path,
    validators_config_path: &Path,
) -> Result<(ForkpointConfig, ValidatorsConfigType), Box<dyn std::error::Error>> {
    let local_forkpoint_bytes = std::fs::read(forkpoint_config_path)
        .map_err(|err| format!("failed to read local forkpoint, err={}", err))?;
    let local_forkpoint_config = ForkpointConfig::try_parse_bytes(
        &forkpoint_config_path.to_string_lossy(),
        &local_forkpoint_bytes,
    )
    .map_err(|err| format!("failed to parse local forkpoint bytes (hint: if it's toml, file extension must be .toml) err={:?}", err))?;
    let local_validators_config = ValidatorsConfigType::read_from_path(validators_config_path)
        .map_err(|_| "failed to read local validators.toml file".to_owned())?;

    Ok((local_forkpoint_config, local_validators_config))
}

fn fetch_remote_configs() -> Result<(ForkpointConfig, ValidatorsConfigType), String> {
    let forkpoint_url_str = env::var(REMOTE_FORKPOINT_URL_ENV)
        .map_err(|_| format!("{REMOTE_FORKPOINT_URL_ENV} env variable unset"))?;
    let remote_forkpoint_url = Url::from_str(&forkpoint_url_str)
        .map_err(|err| format!("failed to parse remote forkpoint url: {err}"))?;

    let validators_url_str = env::var(REMOTE_VALIDATORS_URL_ENV)
        .map_err(|_| format!("{REMOTE_VALIDATORS_URL_ENV} env variable unset"))?;
    let remote_validators_url = Url::from_str(&validators_url_str)
        .map_err(|err| format!("failed to parse remote validators url: {err}"))?;

    let client = Client::new();

    let forkpoint_bytes = client
        .get(remote_forkpoint_url.clone())
        .send()
        .and_then(|forkpoint_response| forkpoint_response.error_for_status())
        .and_then(|valid_forkpoint_response| valid_forkpoint_response.bytes())
        .map_err(|err| format!("error fetching remote forkpoint config: {err}"))?;
    let forkpoint_config =
        ForkpointConfig::try_parse_bytes(remote_forkpoint_url.path(), &forkpoint_bytes)
            .map_err(|err| format!("failed to parse remote forkpoint bytes (hint: if it's toml, file extension must be .toml), err={err}"))?;

    let validators_str = client
        .get(remote_validators_url)
        .send()
        .and_then(|validators_response| validators_response.error_for_status())
        .and_then(|valid_validators_response| valid_validators_response.text())
        .map_err(|err| format!("error fetching remote validators config: {err}"))?;
    let validators_config = ValidatorsConfigType::read_from_str(&validators_str)
        .map_err(|err| format!("failed to parse remote validators config: {err}"))?;

    Ok((forkpoint_config, validators_config))
}

fn get_latest_configs(
    forkpoint_config_path: &Path,
    validators_config_path: &Path,
    remote_configs_threshold: Round,
) -> Result<(ForkpointConfig, ValidatorsConfigType), NodeSetupError> {
    let local_configs = fetch_local_configs(forkpoint_config_path, validators_config_path);
    let remote_configs = fetch_remote_configs();

    let replace_local_configs =
        |remote_forkpoint: &ForkpointConfig, remote_validators: &ValidatorsConfigType| {
            // can fail if local forkpoint doesn't exist
            let _ = std::fs::rename(
                forkpoint_config_path,
                format!("{}.local", forkpoint_config_path.to_string_lossy()),
            );

            let forkpoint_toml_path = forkpoint_config_path.with_extension("toml");
            match remote_forkpoint.try_to_toml_string() {
                Ok(remote_forkpoint_toml) => {
                    std::fs::write(&forkpoint_toml_path, remote_forkpoint_toml).expect(
                        "failed to overwrite local forkpoint config toml with remote config",
                    );
                }
                Err(err) => {
                    warn!(?err, "failed to write remote forkpoint to toml string");
                    let _ = std::fs::remove_file(&forkpoint_toml_path);
                }
            }
            std::fs::write(
                forkpoint_config_path.with_extension("rlp"),
                remote_forkpoint.to_rlp_bytes(),
            )
            .expect("failed to overwrite local forkpoint config rlp with remote config");

            // can fail if local validators doesn't exist
            let _ = std::fs::rename(
                validators_config_path,
                format!("{}.local", validators_config_path.to_string_lossy()),
            );

            let remote_validators_str =
                toml::to_string_pretty(&ValidatorsConfigFile::from(remote_validators))
                    .expect("failed to re-serialize remote validators config");
            std::fs::write(validators_config_path, remote_validators_str)
                .expect("failed to overwrite local validators config with remote config");

            info!("replaced local configs with remote configs");
        };

    match (local_configs, remote_configs) {
        (Err(local_err), Err(remote_err)) => Err(NodeSetupError::Custom {
            kind: ErrorKind::MissingRequiredArgument,
            msg: format!(
                "failed to fetch local and remote configs, local_err={:?}, remote_err={:?}",
                local_err, remote_err
            ),
        }),
        (
            Ok((local_forkpoint_config, local_validators_config)),
            Ok((remote_forkpoint_config, remote_validators_config)),
        ) => {
            let local_forkpoint_round = local_forkpoint_config.high_certificate.round();
            let remote_forkpoint_round = remote_forkpoint_config.high_certificate.round();

            // if remote config is more recent, use that over local config
            if remote_forkpoint_round > local_forkpoint_round + remote_configs_threshold {
                let maybe_missing_epoch =
                    remote_forkpoint_config
                        .validator_sets
                        .iter()
                        .find_map(|locked_epoch| {
                            remote_validators_config
                                .get_validator_set(&locked_epoch.epoch)
                                .is_none()
                                .then_some(locked_epoch.epoch)
                        });
                if let Some(epoch) = maybe_missing_epoch {
                    info!(
                        "remote validators config missing validator set for remote forkpoint at epoch {}, using local configs",
                        epoch
                    );
                    return Ok((local_forkpoint_config, local_validators_config));
                } else {
                    info!(
                        ?remote_forkpoint_round,
                        ?local_forkpoint_round,
                        "local forkpoint over {} rounds older than remote forkpoint, using remote configs",
                        remote_configs_threshold
                    );

                    replace_local_configs(&remote_forkpoint_config, &remote_validators_config);
                    return Ok((remote_forkpoint_config, remote_validators_config));
                }
            }

            info!(
                ?remote_forkpoint_round,
                ?local_forkpoint_round,
                "local forkpoint within {} rounds of remote forkpoint, using local configs",
                remote_configs_threshold.0
            );

            if remote_forkpoint_round + remote_configs_threshold < local_forkpoint_round {
                // warn user if remote configs are stale
                warn!(
                    ?remote_forkpoint_round,
                    ?local_forkpoint_round,
                    "remote forkpoint over {} rounds older than local forkpoint",
                    remote_configs_threshold.0
                );
            }
            Ok((local_forkpoint_config, local_validators_config))
        }
        (Ok((local_forkpoint_config, local_validators_config)), Err(fetch_err)) => {
            info!(
                fetch_err,
                "failed to fetch remote configs, using local forkpoint and validators config"
            );

            Ok((local_forkpoint_config, local_validators_config))
        }
        (Err(fetch_err), Ok((remote_forkpoint_config, remote_validators_config))) => {
            info!(
                fetch_err,
                "failed to fetch local configs, using remote forkpoint and validators config"
            );

            replace_local_configs(&remote_forkpoint_config, &remote_validators_config);
            Ok((remote_forkpoint_config, remote_validators_config))
        }
    }
}

/// Where the node's keys come from: `--identity`, or `--secp-identity` and
/// `--bls-identity`.
enum Identity {
    /// A v3 keystore, holding all of the node's secrets.
    Bundle(PathBuf),
    /// A v1 or v2 keystore for each key.
    Separate { secp: PathBuf, bls: PathBuf },
}

/// The node's keys. The router key is a second copy of the secp256k1 key.
struct NodeKeys {
    secp: KeyPair,
    router: KeyPair,
    bls: BlsKeyPair,
    /// Only a v3 keystore holds the post-quantum root they are made from.
    pq: Option<NodePqKeys>,
}

impl Identity {
    fn from_cli(
        identity: Option<PathBuf>,
        secp_identity: Option<PathBuf>,
        bls_identity: Option<PathBuf>,
    ) -> Result<Self, NodeSetupError> {
        // clap already allows only these two combinations
        match (identity, secp_identity, bls_identity) {
            (Some(bundle), None, None) => Ok(Self::Bundle(bundle)),
            (None, Some(secp), Some(bls)) => Ok(Self::Separate { secp, bls }),
            _ => Err(NodeSetupError::Custom {
                kind: ErrorKind::ArgumentConflict,
                msg: "pass either --identity, or both --secp-identity and --bls-identity"
                    .to_owned(),
            }),
        }
    }

    fn secp_path(&self) -> &Path {
        match self {
            Self::Bundle(path) => path,
            Self::Separate { secp, .. } => secp,
        }
    }

    fn bls_path(&self) -> &Path {
        match self {
            Self::Bundle(path) => path,
            Self::Separate { bls, .. } => bls,
        }
    }

    /// Decrypts each keystore once.
    fn load_keys(
        &self,
        keystore_password: &str,
        pq_key_config: Option<PathBuf>,
        password_file: Option<PathBuf>,
    ) -> Result<NodeKeys, NodeSetupError> {
        match self {
            Self::Bundle(path) => {
                let error = |err| keystore_error("--identity", err);
                let bundle = Keystore::load_bundle(path, keystore_password).map_err(error)?;
                // dropping the bundle zeroizes its secrets, the post-quantum
                // root included
                Ok(NodeKeys {
                    secp: bundle.secp_keypair().map_err(error)?,
                    router: bundle.secp_keypair().map_err(error)?,
                    bls: bundle.bls_keypair().map_err(error)?,
                    pq: Some(
                        NodePqKeys::load(&bundle, path, pq_key_config, password_file).map_err(
                            |msg| NodeSetupError::Custom {
                                kind: ErrorKind::ValueValidation,
                                msg,
                            },
                        )?,
                    ),
                })
            }
            Self::Separate { secp, bls } => {
                let secp_error = |err| keystore_error("--secp-identity", err);
                let (secp_secret, version) =
                    Keystore::load_key_with_version(secp, keystore_password).map_err(secp_error)?;
                Ok(NodeKeys {
                    secp: secp_secret.clone().to_secp(version).map_err(secp_error)?,
                    router: secp_secret.to_secp(version).map_err(secp_error)?,
                    bls: Keystore::load_bls_key(bls, keystore_password)
                        .map_err(|err| keystore_error("--bls-identity", err))?,
                    pq: None,
                })
            }
        }
    }
}

fn keystore_error(flag: &str, err: KeystoreError) -> NodeSetupError {
    let msg = match err {
        KeystoreError::UnexpectedBundle => format!(
            "{flag} is a v3 keystore, which holds all of the node's keys: pass it with \
             --identity instead of --secp-identity and --bls-identity"
        ),
        KeystoreError::NotABundle => format!(
            "{flag} must be a v3 keystore: pass v1 or v2 keystores with --secp-identity and \
             --bls-identity"
        ),
        err => format!("unable to load the keystore given by {flag}: {err:?}"),
    };
    NodeSetupError::Custom {
        kind: ErrorKind::ValueValidation,
        msg,
    }
}

#[cfg(test)]
mod tests {
    use monad_keystore::keystore::{KeystoreSecret, KeystoreVersion};
    use tempfile::TempDir;

    use super::*;

    // A node's v2 keystores, and the v3 keystore merged from them: the node
    // gets the same secp256k1 and BLS keys from either, and post-quantum keys
    // only from the v3 keystore.
    #[test]
    fn test_only_a_v3_keystore_gives_post_quantum_keys() {
        let dir = TempDir::new().unwrap();
        let password = hex::encode(rand::random::<[u8; 16]>());
        let secp_path = dir.path().join("id-secp");
        let bls_path = dir.path().join("id-bls");
        let v3_path = dir.path().join("id");

        let secp_secret = rand::random::<[u8; 32]>();
        let bls_secret = rand::random::<[u8; 32]>();
        for (secret, path) in [(&secp_secret, &secp_path), (&bls_secret, &bls_path)] {
            Keystore::create_keystore_json_with_version(
                secret,
                &password,
                path,
                KeystoreVersion::DirectIkm,
            )
            .unwrap();
        }
        let secp_pubkey = KeystoreSecret::new(secp_secret.to_vec())
            .to_secp(KeystoreVersion::DirectIkm)
            .unwrap()
            .pubkey()
            .bytes_compressed();
        let bls_pubkey = KeystoreSecret::new(bls_secret.to_vec())
            .to_bls(KeystoreVersion::DirectIkm)
            .unwrap()
            .pubkey()
            .compress();
        let bundle = Keystore::merge_into_bundle(
            &secp_path,
            &bls_path,
            &v3_path,
            &password,
            &secp_pubkey,
            &bls_pubkey,
        )
        .unwrap();

        let separate = Identity::from_cli(None, Some(secp_path), Some(bls_path))
            .unwrap()
            .load_keys(&password, None, None)
            .unwrap();
        let v3 = Identity::from_cli(Some(v3_path), None, None)
            .unwrap()
            .load_keys(&password, None, None)
            .unwrap();
        for keys in [&separate, &v3] {
            assert_eq!(keys.secp.pubkey().bytes_compressed(), secp_pubkey);
            assert_eq!(keys.router.pubkey().bytes_compressed(), secp_pubkey);
            assert_eq!(keys.bls.pubkey().compress(), bls_pubkey);
        }
        assert!(separate.pq.is_none());
        assert_eq!(
            v3.pq
                .expect("a v3 keystore gives post-quantum keys")
                .keys
                .public_keys(),
            bundle.pq_keys().unwrap().public_keys()
        );
    }
}
