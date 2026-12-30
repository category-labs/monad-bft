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

//! The validator's configuration: the mcp `NodeConfig` toml, unchanged, so
//! that monad-mcp-rpc (`--node-config`) and monad-mcp-explorer read the same
//! file and the same proposer schedule, plus an optional `[pq]` table that
//! the mcp parser ignores.
//!
//! deviation(F-config-unused): of the mcp tables, `cadence.lag_threshold`
//! (no peer-trusted CapAdvance, F-conductor-cap) and
//! `repeater.certificate_retention` (no certificates, F-repeat) and
//! `da.completed_slot_retention` (a constant, F-da-keep) are unused.

use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use monad_mcp_node::config::NodeConfig;
use monad_pq_api::{
    TimestampDelta,
    chain_sync::ChainSyncConfig,
    da::Scheme,
    state_sync::StateSyncConfig,
    transport::{NameRecord, PeerTable},
};
use monad_pq_cadence::{
    CadenceConfig,
    conductor::{ConductorConfig, InvalidConductorConfig},
};
use monad_pq_coda::VIEW_TIMEOUT;
use monad_pq_da::MAX_PROPOSAL_LEN;
use monad_pq_net::{
    network::RepeaterConfig,
    transport::{NetworkConfig, dataplane::DataplaneVariant},
};
use serde::Deserialize;

pub type ConfigError = Box<dyn std::error::Error + Send + Sync>;

// [proposal].encoding_scheme when the toml has none; "d33_secp" selects secp
pub const DEFAULT_SCHEME: Scheme = Scheme::D33LeanSig;

pub struct Config {
    pub node: NodeConfig,
    pub pq: PqSection,
}

impl Config {
    // one toml for both parsers: NodeConfig ignores the [pq] table
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        #[derive(Deserialize)]
        struct Top {
            #[serde(default)]
            pq: PqSection,
            #[serde(default)]
            proposal: ProposalProbe,
        }

        #[derive(Default, Deserialize)]
        struct ProposalProbe {
            encoding_scheme: Option<String>,
        }

        let mut node: NodeConfig = toml::from_str(text)?;
        let Top { pq, proposal } = toml::from_str(text)?;
        // the mcp default is d33_secp; a PQ node proposes under leanSig unless set
        if proposal.encoding_scheme.is_none() {
            node.proposal.encoding_scheme = DEFAULT_SCHEME;
        }
        Ok(Self { node, pq })
    }

    // the binary's config: a relative persist_dir is relative to the file
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let mut config = Self::from_toml(&fs::read_to_string(path)?)?;
        if let Some(dir) = &config.pq.persist_dir
            && dir.is_relative()
        {
            let base = path.parent().unwrap_or(Path::new("."));
            config.pq.persist_dir = Some(base.join(dir));
        }
        config.validate()?;
        Ok(config)
    }

    // what the binary requires beyond the parse; the sim's in-memory
    // configs skip it
    pub fn validate(&self) -> Result<(), ConfigError> {
        match (&self.pq.persist_dir, self.pq.ephemeral) {
            (None, false) => {
                return Err("set [pq].persist_dir, or [pq].ephemeral = true to run \
                            without persistence"
                    .into());
            }
            (Some(_), true) => return Err("[pq].ephemeral excludes [pq].persist_dir".into()),
            (None, true) => tracing::warn!(
                "[pq].ephemeral: nothing is persisted, a restarted validator may equivocate"
            ),
            (Some(_), false) => {}
        }
        if self.pq.repeater_first_gap_ms == Some(0) {
            return Err("[pq].repeater_first_gap_ms must be positive".into());
        }
        let repeater = self.repeater();
        if repeater.max_gap < repeater.first_gap {
            return Err("[pq].repeater_max_gap_ms must be at least the first gap".into());
        }
        let chain_sync = self.chain_sync();
        let counts = [
            chain_sync.keep,
            chain_sync.recent_votes,
            chain_sync.max_proposal_requests,
        ];
        let durations = [
            chain_sync.vote_refresh,
            chain_sync.pull_after,
            chain_sync.request_timeout,
        ];
        let zero = TimestampDelta::from_millis(0);
        if counts.contains(&0) || durations.contains(&zero) {
            return Err(
                "[pq.chain_sync] keep, recent_votes, max_proposal_requests and \
                        the durations must be positive"
                    .into(),
            );
        }
        let state_sync = self.state_sync();
        let durations = [state_sync.vote_refresh, state_sync.request_timeout];
        if state_sync.recent_votes == 0 || durations.contains(&zero) {
            return Err("[pq.state_sync] recent_votes and the durations must be positive".into());
        }
        let view_timeout = self
            .node
            .cadence
            .delta
            .checked_mul(VIEW_TIMEOUT)
            .expect("in range");
        if repeater.first_gap > view_timeout {
            tracing::warn!(
                first_gap_ms = repeater.first_gap.as_millis(),
                "[pq].repeater_first_gap_ms exceeds Coda's view timeout"
            );
        }
        if let Some(bytes) = self.node.proposal.max_payload_bytes
            && bytes > MAX_PROPOSAL_LEN
        {
            return Err(format!(
                "proposal.max_payload_bytes {bytes} exceeds the largest valid proposal \
                 ({MAX_PROPOSAL_LEN}, F-proposal-size)"
            )
            .into());
        }
        Ok(())
    }

    // keeps `node`'s scheme as given; only `from_toml` defaults it to leanSig
    pub fn new(node: NodeConfig) -> Self {
        Self {
            node,
            pq: PqSection::default(),
        }
    }

    pub fn cadence(&self) -> Result<CadenceConfig, InvalidConductorConfig> {
        Ok(CadenceConfig {
            credential: self.node.credential(),
            delta: self.node.cadence.delta,
            conductor: self.conductor()?,
        })
    }

    pub fn conductor(&self) -> Result<ConductorConfig, InvalidConductorConfig> {
        let cadence = &self.node.cadence;
        ConductorConfig::new(
            cadence.slots_per_window,
            cadence.sync_boundary_slots,
            cadence.slot_interval,
            self.node.genesis_deadline,
        )
    }

    // deviation(F-coda-repeat-interval): the repeater is always on, and its
    // first gap must stay well below Coda's view timeout; the mcp
    // [repeater] default (5 s) is far above it, so it is not the fallback
    pub fn repeater(&self) -> RepeaterConfig {
        let mut config = RepeaterConfig::new(self.node.cadence.delta);
        set_ms(&mut config.first_gap, self.pq.repeater_first_gap_ms);
        set_ms(&mut config.max_gap, self.pq.repeater_max_gap_ms);
        config
    }

    pub fn chain_sync(&self) -> ChainSyncConfig {
        let section = &self.pq.chain_sync;
        let mut config = ChainSyncConfig::new(self.node.cadence.delta);
        set(&mut config.keep, section.keep);
        set_ms(&mut config.vote_refresh, section.vote_refresh_ms);
        set(&mut config.recent_votes, section.recent_votes);
        set_ms(&mut config.pull_after, section.pull_after_ms);
        set_ms(&mut config.request_timeout, section.request_timeout_ms);
        set(
            &mut config.max_proposal_requests,
            section.max_proposal_requests,
        );
        config
    }

    pub fn state_sync(&self) -> StateSyncConfig {
        let section = &self.pq.state_sync;
        let mut config = StateSyncConfig::new(self.node.cadence.delta);
        set_ms(&mut config.vote_refresh, section.vote_refresh_ms);
        set(&mut config.recent_votes, section.recent_votes);
        set_ms(&mut config.request_timeout, section.request_timeout_ms);
        config
    }

    // The sessions accept at most 8 peers at one IP address by default. A
    // swarm on one host has all its validators there, and the peer table
    // names them, so the limit is at least their count.
    pub fn network(&self) -> NetworkConfig {
        let mut network = NetworkConfig::new(self.node.network.port);
        let section = &self.pq.network;
        set(&mut network.dataplane_variant, section.dataplane);
        set(&mut network.uplink_mbps, section.uplink_mbps);
        let sessions = &mut network.wireauth_config;
        let validators = self.node.validators.len();
        sessions.max_established_peers_per_ip =
            sessions.max_established_peers_per_ip.max(validators);
        network
    }

    // Where the mempool of this node takes transactions. None: it has no
    // input, and a mempool proposer seals empty batches.
    pub fn tx_address(&self) -> Option<SocketAddr> {
        let me = self.node.node_id;
        let mut validators = self.node.validators.iter();
        validators
            .find(|validator| validator.node_id == me)?
            .tx_address
    }

    // from the validator list, not NodeConfig::peers (a HashMap)
    pub fn peers(&self) -> PeerTable {
        self.node
            .validators
            .iter()
            .map(|validator| {
                let address = validator.address;
                (validator.node_id, NameRecord { address })
            })
            .collect()
    }
}

fn set<T>(field: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *field = value;
    }
}

fn set_ms(field: &mut TimestampDelta, value: Option<u64>) {
    set(field, value.map(TimestampDelta::from_millis));
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PqSection {
    // from a send to its first repeat; absent: twice the cadence delta
    pub repeater_first_gap_ms: Option<u64>,
    // the longest gap between two repeats, up to which the gap doubles;
    // absent: 8 delta; equal to the first gap: no back-off
    pub repeater_max_gap_ms: Option<u64>,
    // where each component's persist log lives, relative to the config
    // file; the binary requires it unless `ephemeral`
    pub persist_dir: Option<PathBuf>,
    // in memory only: a restart starts from genesis and may equivocate
    pub ephemeral: bool,
    pub chain_sync: ChainSyncSection,
    pub state_sync: StateSyncSection,
    pub network: NetworkSection,
}

// the transport beyond the port of the mcp [network] table
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NetworkSection {
    // "monad-udp", which needs linux, or "tokio-udp"; absent: "monad-udp" on
    // linux and "tokio-udp" elsewhere
    pub dataplane: Option<DataplaneVariant>,
    // the uplink of the host, for a dataplane that paces; absent: 1000
    pub uplink_mbps: Option<u64>,
}

// absent fields keep the component's defaults, which scale with the delta
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChainSyncSection {
    pub keep: Option<usize>,
    pub vote_refresh_ms: Option<u64>,
    pub recent_votes: Option<usize>,
    pub pull_after_ms: Option<u64>,
    pub request_timeout_ms: Option<u64>,
    pub max_proposal_requests: Option<usize>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StateSyncSection {
    pub vote_refresh_ms: Option<u64>,
    pub recent_votes: Option<usize>,
    pub request_timeout_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = r#"
node_id = 1
proposal_key_pair = 1
cadence_key_pair = 1
genesis_deadline = 1000

[[validators]]
node_id = 1
stake = 1
chorus_pubkey = 1
address = "127.0.0.1:9001"

[[validators]]
node_id = 2
stake = 1
chorus_pubkey = 2
address = "127.0.0.1:9002"

[network]
port = 9001

[ledger]
dir = "/tmp/ledger"

[pq]
repeater_first_gap_ms = 120
persist_dir = "/tmp/persist"

[pq.chain_sync]
keep = 32

[pq.state_sync]
vote_refresh_ms = 700
"#;

    // the rpc reads this file with the mcp parser alone
    #[test]
    fn one_toml_parses_as_the_mcp_config_and_the_pq_table() {
        let mcp: NodeConfig = toml::from_str(CONFIG).expect("mcp parses with [pq]");
        assert_eq!(mcp.validators.len(), 2);
        let config = Config::from_toml(CONFIG).expect("parses");
        assert_eq!(config.node.node_id, mcp.node_id);
        assert_eq!(
            config.repeater().first_gap,
            TimestampDelta::from_millis(120)
        );
        // 8 delta unless set
        let delta = config.node.cadence.delta;
        assert_eq!(config.repeater().max_gap, delta.checked_mul(8).unwrap());
        assert_eq!(config.pq.persist_dir, Some(PathBuf::from("/tmp/persist")));
        assert_eq!(config.chain_sync().keep, 32);
        assert_eq!(
            config.chain_sync().pull_after,
            ChainSyncConfig::new(delta).pull_after
        );
        assert_eq!(
            config.state_sync().vote_refresh,
            TimestampDelta::from_millis(700)
        );
        assert_eq!(config.peers().iter().count(), 2);
        config.cadence().expect("a valid conductor");
    }

    #[test]
    fn the_pq_table_is_optional_and_strict() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let config = Config::from_toml(without).expect("parses without [pq]");
        let delta = config.node.cadence.delta;
        assert_eq!(config.repeater().first_gap, delta.checked_mul(2).unwrap());
        assert_eq!(config.repeater().max_gap, delta.checked_mul(8).unwrap());
        assert!(config.pq.persist_dir.is_none());

        let typo = format!("{without}\n[pq]\nrepeater_first_gap = 5\n");
        assert!(Config::from_toml(&typo).is_err());
    }

    // leanSig unless [proposal].encoding_scheme names a scheme
    #[test]
    fn the_proposal_scheme_defaults_to_leansig() {
        let config = Config::from_toml(CONFIG).expect("parses");
        assert_eq!(config.node.proposal.encoding_scheme, Scheme::D33LeanSig);

        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let with = |scheme: &str| {
            let text = format!("{without}\n[proposal]\nencoding_scheme = \"{scheme}\"\n");
            Config::from_toml(&text).map(|config| config.node.proposal.encoding_scheme)
        };
        assert_eq!(with("d33_secp").expect("parses"), Scheme::D33Secp);
        assert_eq!(with("d33_leansig").expect("parses"), Scheme::D33LeanSig);
        assert!(with("d33").is_err());
    }

    // the binary runs only with persistence, or with it disowned explicitly
    #[test]
    fn the_binary_requires_a_persist_dir_relative_to_its_file() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.toml");
        let load = |pq: &str| {
            fs::write(&path, format!("{without}\n[pq]\n{pq}\n")).unwrap();
            Config::load(&path)
        };
        assert!(load("").is_err());
        assert!(load("ephemeral = true\npersist_dir = \"p\"").is_err());
        assert!(load("persist_dir = \"p\"\nrepeater_first_gap_ms = 0").is_err());
        let ephemeral = load("ephemeral = true").expect("loads");
        assert!(ephemeral.pq.persist_dir.is_none());
        let relative = load("persist_dir = \"p\"").expect("loads");
        assert_eq!(relative.pq.persist_dir, Some(dir.path().join("p")));
        let absolute = load("persist_dir = \"/abs/p\"").expect("loads");
        assert_eq!(absolute.pq.persist_dir, Some(PathBuf::from("/abs/p")));
    }

    // the defaults scale with the delta; zero counts or durations are refused
    #[test]
    fn the_state_sync_bounds_are_checked() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let load = |pq: &str| {
            let config = Config::from_toml(&format!("{without}\n[pq]\nephemeral = true\n{pq}\n"))?;
            config.validate().map(|()| config)
        };
        let defaults = load("").expect("valid defaults");
        let state_sync = defaults.state_sync();
        let delta = defaults.node.cadence.delta;
        assert_eq!(state_sync.vote_refresh, delta.checked_mul(2).unwrap());
        assert_eq!(state_sync.request_timeout, delta.checked_mul(10).unwrap());
        assert_eq!(state_sync.recent_votes, 32);
        for zero in [
            "recent_votes = 0",
            "vote_refresh_ms = 0",
            "request_timeout_ms = 0",
        ] {
            assert!(load(&format!("[pq.state_sync]\n{zero}")).is_err(), "{zero}");
        }
        let set =
            load("[pq.state_sync]\nrecent_votes = 8\nrequest_timeout_ms = 900").expect("valid");
        assert_eq!(set.state_sync().recent_votes, 8);
        assert_eq!(
            set.state_sync().request_timeout,
            TimestampDelta::from_millis(900)
        );
        assert!(load("[pq.state_sync]\nrequest_retry_ms = 500").is_err());
    }

    // the defaults scale with the delta; zero counts or durations are refused
    #[test]
    fn the_chain_sync_bounds_are_checked() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let load = |pq: &str| {
            let config = Config::from_toml(&format!("{without}\n[pq]\nephemeral = true\n{pq}\n"))?;
            config.validate().map(|()| config)
        };
        let defaults = load("").expect("valid defaults");
        let chain_sync = defaults.chain_sync();
        let delta = defaults.node.cadence.delta;
        assert_eq!(chain_sync.keep, 4000);
        assert_eq!(chain_sync.pull_after, delta.checked_mul(10).unwrap());
        for zero in [
            "keep = 0",
            "recent_votes = 0",
            "max_proposal_requests = 0",
            "request_timeout_ms = 0",
        ] {
            assert!(load(&format!("[pq.chain_sync]\n{zero}")).is_err(), "{zero}");
        }
        let set = load("[pq.chain_sync]\nkeep = 1\npull_after_ms = 900").expect("valid");
        assert_eq!(set.chain_sync().keep, 1);
        assert_eq!(
            set.chain_sync().pull_after,
            TimestampDelta::from_millis(900)
        );
    }

    // the max gap: at least the first gap, which turns the back-off off
    #[test]
    fn the_repeater_max_gap_is_checked() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let load = |pq: &str| {
            let config = Config::from_toml(&format!("{without}\n[pq]\nephemeral = true\n{pq}\n"))?;
            config.validate().map(|()| config)
        };
        let max_gap = |config: Config| config.repeater().max_gap.as_millis();
        let set = load("repeater_first_gap_ms = 100\nrepeater_max_gap_ms = 300");
        assert_eq!(max_gap(set.expect("valid")), 300);
        let off = load("repeater_first_gap_ms = 100\nrepeater_max_gap_ms = 100");
        assert_eq!(max_gap(off.expect("valid")), 100);
        assert!(load("repeater_first_gap_ms = 100\nrepeater_max_gap_ms = 99").is_err());
        // below the default first gap of twice the delta
        assert!(load("repeater_max_gap_ms = 1").is_err());
        // above the default max gap of 8 delta
        assert!(load("repeater_first_gap_ms = 100000").is_err());
    }

    // a ProposalResp carries one whole proposal (F-proposal-size)
    #[test]
    fn a_payload_limit_above_the_largest_valid_proposal_is_refused() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let load = |bytes: usize| {
            let proposal = format!("[proposal]\nmax_payload_bytes = {bytes}");
            let config =
                Config::from_toml(&format!("{without}\n{proposal}\n[pq]\nephemeral = true\n"))?;
            config.validate().map(|()| config)
        };
        assert!(load(MAX_PROPOSAL_LEN).is_ok());
        assert!(load(MAX_PROPOSAL_LEN + 1).is_err());
    }

    #[test]
    fn the_transport_is_the_port_of_the_node_and_the_pq_network_table() {
        let config = Config::from_toml(CONFIG).expect("parses");
        let network = config.network();
        assert_eq!(network.port, 9001);
        let on_linux = cfg!(target_os = "linux");
        let monad_udp = network.dataplane_variant == DataplaneVariant::MonadUdp;
        assert_eq!(monad_udp, on_linux);
        assert_eq!(network.uplink_mbps, 1_000);
        // the default limit of the sessions holds two validators at one address
        assert_eq!(network.wireauth_config.max_established_peers_per_ip, 8);
        assert_eq!(config.tx_address(), None);

        let text = CONFIG.replace(
            "address = \"127.0.0.1:9001\"",
            "address = \"127.0.0.1:9001\"\ntx_address = \"127.0.0.1:9101\"",
        );
        let text = format!("{text}\n[pq.network]\ndataplane = \"tokio-udp\"\nuplink_mbps = 250\n");
        let config = Config::from_toml(&text).expect("parses");
        assert_eq!(config.network().uplink_mbps, 250);
        assert_eq!(config.tx_address(), Some("127.0.0.1:9101".parse().unwrap()));
        let rpc_target = config.node.tx_peers()[&config.node.node_id];
        assert_eq!(Some(rpc_target), config.tx_address());

        let monad = format!("{CONFIG}\n[pq.network]\ndataplane = \"monad-udp\"\n");
        let config = Config::from_toml(&monad).expect("parses");
        let variant = config.network().dataplane_variant;
        assert_eq!(variant, DataplaneVariant::MonadUdp);
        let unknown = format!("{CONFIG}\n[pq.network]\ndataplane = \"quic\"\n");
        assert!(Config::from_toml(&unknown).is_err());
    }
}
