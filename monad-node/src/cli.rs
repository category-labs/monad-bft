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

use std::{ffi::OsStr, path::PathBuf};

use clap::{
    builder::{PathBufValueParser, TypedValueParser},
    Parser,
};
use monad_peer_discovery::name_record::NAME_RECORD_FILE;

const DEFAULT_WAL_CHUNKS: u64 = 8;
const DEFAULT_WAL_CHUNK_SIZE_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Parser)]
#[command(name = "monad-node", about, long_about = None, version = monad_version::version!())]
pub struct Cli {
    /// Set the path of the v3 keystore holding all of the node's secrets, in
    /// place of --secp-identity and --bls-identity
    #[arg(
        long,
        conflicts_with_all = ["secp_identity", "bls_identity"],
        required_unless_present_all = ["secp_identity", "bls_identity"]
    )]
    pub identity: Option<PathBuf>,

    /// Select active, staged and retained post-quantum keys from a TOML file.
    /// Send SIGHUP to reload the selection without restarting the node.
    #[arg(long, conflicts_with_all = ["secp_identity", "bls_identity"])]
    pub pq_key_config: Option<PathBuf>,

    /// Set the bls12_381 secret key path: a v1 or v2 keystore. Needs
    /// --secp-identity.
    #[arg(long, requires = "secp_identity")]
    pub bls_identity: Option<PathBuf>,

    /// Set the secp256k1 key path: a v1 or v2 keystore. Needs --bls-identity.
    #[arg(long, requires = "bls_identity")]
    pub secp_identity: Option<PathBuf>,

    /// Set the node config path
    #[arg(long)]
    pub node_config: PathBuf,

    /// Set the forkpoint config path
    #[arg(long)]
    pub forkpoint_config: PathBuf,

    /// Set the validators config path
    #[arg(long)]
    pub validators_path: PathBuf,

    /// Set devnet chain config override path
    #[arg(long)]
    pub devnet_chain_config_override: Option<PathBuf>,

    /// Set the directory where WAL chunks will be stored
    #[arg(long)]
    pub wal_path: PathBuf,

    /// Set the maximum number of WAL chunks to retain. Set to 0 to disable WAL.
    #[arg(long, default_value_t = DEFAULT_WAL_CHUNKS)]
    pub wal_chunks: u64,

    /// Set the WAL chunk size in bytes
    #[arg(long, default_value_t = DEFAULT_WAL_CHUNK_SIZE_BYTES)]
    pub wal_chunk_size_bytes: u64,

    /// Set the path where consensus blocks will be stored
    #[arg(long)]
    pub ledger_path: PathBuf,

    /// Set a custom monad mempool ipc path
    #[arg(long)]
    pub mempool_ipc_path: PathBuf,

    /// Set the monad triedb path
    #[arg(long)]
    pub triedb_path: PathBuf,

    /// Set the path of the triedb statistics sidecar, which must be the same
    /// file execution is given with --db-stats-file. Without it the triedb
    /// update counters are not exported.
    #[arg(long)]
    pub triedb_stats_path: Option<PathBuf>,

    /// Set a custom monad control panel ipc path
    #[arg(long)]
    pub control_panel_ipc_path: PathBuf,

    /// Set a custom monad statesync ipc path
    #[arg(long)]
    pub statesync_ipc_path: PathBuf,

    /// Set the sq_thread_cpu for statesync client. None means SQPOLL mode is
    /// disabled
    #[arg(long)]
    pub statesync_sq_thread_cpu: Option<u32>,

    /// Set the opentelemetry OTLP exporter endpoint
    #[arg(long)]
    pub otel_endpoint: Option<String>,

    /// Decrypt the keystore at startup. Defaults to an empty password.
    /// Use --keystore-password-file to stage new keys online with a password.
    #[arg(long)]
    pub keystore_password: Option<String>,

    /// Read the v3 keystore password from this file at startup and when
    /// staging new post-quantum keys. The password is never cached for reload.
    #[arg(long, conflicts_with_all = ["keystore_password", "secp_identity", "bls_identity"])]
    pub keystore_password_file: Option<PathBuf>,

    /// Set the time interval for metrics collection
    #[arg(long, requires = "otel_endpoint")]
    pub record_metrics_interval_seconds: Option<u64>,

    #[arg(
        long,
        help = "listen address for pprof server. pprof server won't be enabled if address is empty",
        default_value = ""
    )]
    pub pprof: String,

    #[arg(long)]
    pub manytrace_socket: Option<String>,

    #[arg(
        long,
        value_parser = persisted_peers_path_parser(),
        help = "Set the path for the file that will persist peer discovery records across restarts. \
                The filename self.toml is reserved for the node's signed name record."
    )]
    pub persisted_peers_path: PathBuf,

    #[arg(
        long,
        value_name = "DIRECTORY",
        help = "Directory for current and previous signed name records (self.toml and self.toml.bak; \
                default: directory of --persisted-peers-path). Omit self_name_record_sig for automatic \
                signing. Increase self_record_seq_num for migration or recovery; record_revision \
                increments automatically on content changes."
    )]
    pub name_record_path: Option<PathBuf>,

    #[arg(
        long,
        help = "Require an existing signed self.toml matching this node's identity and configuration. \
                Disable automatic signing and all writes to the name record."
    )]
    pub read_only_name_record: bool,
}

fn persisted_peers_path_parser() -> impl TypedValueParser<Value = PathBuf> {
    PathBufValueParser::new().try_map(|path| {
        if path.file_name() == Some(OsStr::new(NAME_RECORD_FILE)) {
            return Err(format!("the filename {NAME_RECORD_FILE} is reserved"));
        }
        Ok(path)
    })
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use clap::Parser;

    use super::Cli;

    const REQUIRED: &[&str] = &[
        "--node-config",
        "node.toml",
        "--forkpoint-config",
        "forkpoint.toml",
        "--validators-path",
        "validators.toml",
        "--wal-path",
        "wal",
        "--ledger-path",
        "ledger",
        "--mempool-ipc-path",
        "mempool.sock",
        "--triedb-path",
        "triedb",
        "--control-panel-ipc-path",
        "controlpanel.sock",
        "--statesync-ipc-path",
        "statesync.sock",
        "--persisted-peers-path",
        "peers.toml",
    ];

    fn parse(identity_flags: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(["monad-node"].iter().chain(REQUIRED).chain(identity_flags))
    }

    #[test]
    fn pq_rotation_requires_a_bundle() {
        let flags = [
            "--identity",
            "id",
            "--pq-key-config",
            "pq.toml",
            "--keystore-password-file",
            "password",
        ];
        let cli = parse(&flags).unwrap();
        assert_eq!(cli.pq_key_config.as_deref(), Some(Path::new("pq.toml")));
        assert_eq!(
            cli.keystore_password_file.as_deref(),
            Some(Path::new("password"))
        );
        assert!(parse(&[&flags[..], &["--keystore-password", ""]].concat()).is_err());
        for option in ["--pq-key-config", "--keystore-password-file"] {
            assert!(parse(&[
                "--secp-identity",
                "id-secp",
                "--bls-identity",
                "id-bls",
                option,
                "path"
            ])
            .is_err());
        }
    }

    #[test]
    fn test_identity_flags() {
        let cli = parse(&["--identity", "id"]).unwrap();
        assert_eq!(cli.identity.as_deref(), Some(Path::new("id")));
        assert!(cli.secp_identity.is_none());
        assert!(cli.bls_identity.is_none());

        let cli = parse(&["--secp-identity", "id-secp", "--bls-identity", "id-bls"]).unwrap();
        assert!(cli.identity.is_none());
        assert_eq!(cli.secp_identity.as_deref(), Some(Path::new("id-secp")));
        assert_eq!(cli.bls_identity.as_deref(), Some(Path::new("id-bls")));

        let invalid: [&[&str]; 5] = [
            &[],
            &["--secp-identity", "id-secp"],
            &["--bls-identity", "id-bls"],
            &["--identity", "id", "--secp-identity", "id-secp"],
            &[
                "--identity",
                "id",
                "--secp-identity",
                "id-secp",
                "--bls-identity",
                "id-bls",
            ],
        ];
        for flags in invalid {
            assert!(parse(flags).is_err(), "{flags:?} parsed");
        }
    }
}
