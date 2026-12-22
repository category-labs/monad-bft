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
    fmt,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use monad_mcp_common::spec::KeyPair as _;
use monad_mcp_node::config::{
    CadenceConfig, DAConfig, LeaderElectionConfig, LedgerConfig, NetworkConfig, NodeConfig,
    ProposalConfig, ProposalKeyPairs, SourceKind, ValidatorConfig,
};
use monad_pq_api::{NodeId, Timestamp, TimestampDelta, da::Scheme};
use monad_pq_node::config::{Config, DEFAULT_SCHEME, PqSection};
use rapidhash::v3::rapidhash_v3;
use serde::Serialize;

use crate::files::node_dir;

pub const SIM_SCHEME_ENV: &str = "PQ_SIM_SCHEME";

pub(crate) const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
pub(crate) const LATE_TOLERANCE: Duration = Duration::from_nanos(SLOT_INTERVAL.as_nanos() * 2);
pub const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(200);

pub fn deadline_of_slot(slot: u64) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(SLOT_INTERVAL, slot)
        .expect("in range")
}

// small proposals keep the runs fast; d33 chunks them as any other
pub(crate) const MAX_PROPOSAL_LEN: usize = 4 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timing {
    pub delta: TimestampDelta,
    pub slot_interval: TimestampDelta,
    pub propose_before_deadline: TimestampDelta,
    pub withhold_before_deadline: TimestampDelta,
    // None: the [pq] defaults
    pub repeater_interval_ms: Option<u64>,
    pub repeater_backoff_limit_ms: Option<u64>,
}

impl Timing {
    pub fn sim() -> Self {
        let cadence = CadenceConfig::default();
        let proposal = ProposalConfig::default();
        Self {
            delta: cadence.delta,
            slot_interval: SLOT_INTERVAL,
            propose_before_deadline: proposal.propose_before_deadline,
            withhold_before_deadline: proposal.withhold_before_deadline,
            repeater_interval_ms: None,
            repeater_backoff_limit_ms: None,
        }
    }

    pub(crate) const SCRIPTS: Self = Self {
        delta: TimestampDelta::from_millis(50),
        slot_interval: TimestampDelta::from_millis(100),
        propose_before_deadline: TimestampDelta::from_millis(200),
        withhold_before_deadline: TimestampDelta::ZERO,
        repeater_interval_ms: Some(100),
        repeater_backoff_limit_ms: None,
    };

    pub fn wan(delta: TimestampDelta) -> Self {
        Self {
            delta,
            propose_before_deadline: delta,
            ..Self::sim()
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncProfile {
    #[default]
    Default,
    Small,
}

impl fmt::Display for SyncProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Default => "default",
            Self::Small => "small",
        })
    }
}

impl SyncProfile {
    pub fn live_to_statesync(self) -> u64 {
        ConfigGen::sim_with(1, 0, DEFAULT_SCHEME)
            .sync_profile(self)
            .node(0)
            .state_sync()
            .live_to_statesync
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Storage {
    Memory,
    RunDir(PathBuf),
    NodeDirs(PathBuf),
}

pub(crate) type ConfigTweak = Arc<dyn Fn(&mut Config) + Send + Sync>;

#[derive(Clone, Default)]
struct NodeTweaks(BTreeMap<u64, Vec<ConfigTweak>>);

impl fmt::Debug for NodeTweaks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

#[derive(Clone, Debug)]
pub struct ConfigGen {
    seed: u64,
    validators: u64,
    addresses: Option<Vec<SocketAddr>>,
    genesis_deadline: Timestamp,
    timing: Timing,
    source: SourceKind,
    node_sources: BTreeMap<u64, SourceKind>,
    max_payload_bytes: Option<usize>,
    scheme: Scheme,
    sync: SyncProfile,
    storage: Storage,
    tweaks: NodeTweaks,
}

impl ConfigGen {
    pub(crate) fn sim_with(validators: u64, seed: u64, scheme: Scheme) -> Self {
        Self {
            seed,
            validators,
            addresses: None,
            genesis_deadline: GENESIS_DEADLINE,
            timing: Timing::sim(),
            source: SourceKind::Random,
            node_sources: BTreeMap::new(),
            max_payload_bytes: Some(MAX_PROPOSAL_LEN),
            scheme,
            sync: SyncProfile::Default,
            storage: Storage::Memory,
            tweaks: NodeTweaks::default(),
        }
    }

    pub fn sim(validators: u64, seed: u64) -> Self {
        Self::sim_with(validators, seed, scheme_from_env(SIM_SCHEME_ENV))
    }

    pub fn scripts(
        addresses: Vec<SocketAddr>,
        run_dir: PathBuf,
        genesis_deadline: Timestamp,
        seed: u64,
    ) -> Self {
        Self {
            validators: addresses.len() as u64,
            addresses: Some(addresses),
            genesis_deadline,
            timing: Timing::SCRIPTS,
            source: SourceKind::Mempool,
            max_payload_bytes: None,
            storage: Storage::RunDir(run_dir),
            ..Self::sim_with(0, seed, DEFAULT_SCHEME)
        }
    }

    pub(crate) fn persist_under(mut self, run_dir: &Path) -> Self {
        self.storage = Storage::NodeDirs(run_dir.to_path_buf());
        self
    }

    pub(crate) fn genesis_deadline(mut self, at: Timestamp) -> Self {
        self.genesis_deadline = at;
        self
    }

    pub(crate) fn addresses(mut self, addresses: Vec<SocketAddr>) -> Self {
        assert_eq!(
            addresses.len() as u64,
            self.validators,
            "one address per validator"
        );
        self.addresses = Some(addresses);
        self
    }

    pub fn synthetic_addresses(mut self) -> Self {
        self.addresses = Some((0..self.validators).map(synthetic_address).collect());
        self
    }

    pub fn timing(mut self, timing: Timing) -> Self {
        self.timing = timing;
        self
    }

    pub fn source(mut self, source: SourceKind) -> Self {
        self.source = source;
        self
    }

    pub fn node_source(mut self, id: u64, source: SourceKind) -> Self {
        self.node_sources.insert(id, source);
        self
    }

    pub fn max_payload_bytes(mut self, bytes: usize) -> Self {
        self.max_payload_bytes = Some(bytes);
        self
    }

    pub fn scheme(mut self, scheme: Scheme) -> Self {
        self.scheme = scheme;
        self
    }

    pub fn sync_profile(mut self, sync: SyncProfile) -> Self {
        self.sync = sync;
        self
    }

    pub(crate) fn node_config(mut self, id: u64, tweak: ConfigTweak) -> Self {
        self.tweaks.0.entry(id).or_default().push(tweak);
        self
    }

    pub fn node(&self, id: u64) -> Config {
        self.node_incarnation(id, 0)
    }

    pub(crate) fn node_incarnation(&self, id: u64, incarnation: u32) -> Config {
        let node_id = NodeId::dummy(id);
        let address_of = |id: u64| match &self.addresses {
            Some(addresses) => addresses[id as usize],
            None => "127.0.0.1:0".parse().expect("valid"),
        };
        let validators = (0..self.validators)
            .map(|id| ValidatorConfig {
                node_id: NodeId::dummy(id),
                stake: 1,
                chorus_pubkey: NodeId::dummy(id).keypair().pubkey(),
                address: address_of(id),
            })
            .collect();
        let port = self.addresses.as_ref().map_or(0, |_| address_of(id).port());
        let (ledger_dir, persist_dir) = match &self.storage {
            Storage::Memory => ("unused-ledger".into(), None),
            Storage::RunDir(dir) => (
                dir.join(format!("ledger-{id}")),
                Some(dir.join(format!("persist-{id}"))),
            ),
            Storage::NodeDirs(dir) => {
                let node_dir = node_dir(dir, id);
                (node_dir.join("ledger"), Some(node_dir))
            }
        };
        let ephemeral = persist_dir.is_none();
        let timing = self.timing;
        let node = NodeConfig {
            node_id,
            proposal_key_pairs: ProposalKeyPairs::dummy(node_id),
            cadence_key_pair: node_id.keypair(),
            validators,
            genesis_deadline: self.genesis_deadline,
            network: NetworkConfig { port },
            cadence: CadenceConfig {
                delta: timing.delta,
                slot_interval: timing.slot_interval,
                ..CadenceConfig::default()
            },
            da: DAConfig::default(),
            proposal: ProposalConfig {
                source: self.node_sources.get(&id).copied().unwrap_or(self.source),
                max_payload_bytes: self.max_payload_bytes,
                propose_before_deadline: timing.propose_before_deadline,
                withhold_before_deadline: timing.withhold_before_deadline,
                encoding_scheme: self.scheme,
                ..ProposalConfig::default()
            },
            leader_election: LeaderElectionConfig::default(),
            // unused: the [pq] repeater interval applies
            repeater: None,
            mempool: Default::default(),
            ledger: LedgerConfig { dir: ledger_dir },
            seed: Some(node_seed(self.seed, id, incarnation)),
        };
        let mut pq = PqSection {
            repeater_interval_ms: timing.repeater_interval_ms,
            repeater_backoff_limit_ms: timing.repeater_backoff_limit_ms,
            persist_dir,
            ephemeral,
            ..PqSection::default()
        };
        if self.sync == SyncProfile::Small {
            pq.state_sync.live_to_statesync = Some(300);
            pq.state_sync.statesync_to_live = Some(200);
            pq.chain_sync.max_catch_up = Some(300);
            pq.chain_sync.retention = Some(1_200);
        }
        let mut config = Config { node, pq };
        for tweak in self.tweaks.0.get(&id).into_iter().flatten() {
            tweak(&mut config);
        }
        config
    }
}

pub fn synthetic_address(id: u64) -> SocketAddr {
    let host = u32::try_from(id + 1)
        .ok()
        .filter(|host| *host < 1 << 24)
        .expect("under 2^24 nodes");
    SocketAddr::from((Ipv4Addr::from(0x0a00_0000 | host), 9_000))
}

// a node's seed: a function of the simulation seed, the node id and its
// incarnation
pub(crate) fn node_seed(seed: u64, id: u64, incarnation: u32) -> u64 {
    let mut bytes = [seed.to_le_bytes(), id.to_le_bytes()].concat();
    if incarnation > 0 {
        bytes.extend_from_slice(&incarnation.to_le_bytes());
    }
    rapidhash_v3(&bytes)
}

const SCHEME_NAMES: &[(&str, Scheme)] = &[
    ("d33_leansig", Scheme::D33LeanSig),
    ("d33_secp", Scheme::D33Secp),
    #[cfg(feature = "hollow")]
    ("d33_hollow_leansig", Scheme::D33HollowLeanSig),
    #[cfg(feature = "hollow")]
    ("d33_hollow_secp", Scheme::D33HollowSecp),
];

const SCHEME_ALIASES: &[(&str, Scheme)] = &[
    ("d33", Scheme::D33LeanSig),
    #[cfg(feature = "hollow")]
    ("d33_hollow", Scheme::D33HollowLeanSig),
];

const HOLLOW_SPELLINGS: &[&str] = if cfg!(feature = "hollow") {
    &[]
} else {
    &["d33_hollow", "d33_hollow_leansig", "d33_hollow_secp"]
};

// the scheme from the environment variable `var`: `d33` (default, leanSig) or
// `d33_secp`; `d33_hollow` and `d33_hollow_secp` send the same sizes without the
// data. The config spellings (`d33_leansig`, `d33_hollow_leansig`) work too.
pub fn scheme_from_env(var: &str) -> Scheme {
    match std::env::var(var) {
        Err(_) => Scheme::D33LeanSig,
        Ok(name) => parse_scheme(&name).unwrap_or_else(|| {
            if needs_hollow(&name) {
                panic!("{var}={name} needs monad-pq-harness's `hollow` feature");
            }
            panic!(
                "{var} names no scheme: {name}; one of {}",
                scheme_spellings()
            )
        }),
    }
}

pub(crate) fn parse_scheme(name: &str) -> Option<Scheme> {
    SCHEME_NAMES
        .iter()
        .chain(SCHEME_ALIASES)
        .find(|(spelling, _)| *spelling == name)
        .map(|(_, scheme)| *scheme)
}

pub(crate) fn needs_hollow(name: &str) -> bool {
    HOLLOW_SPELLINGS.contains(&name)
}

pub(crate) fn scheme_name(scheme: Scheme) -> &'static str {
    SCHEME_NAMES
        .iter()
        .find(|(_, each)| *each == scheme)
        .map(|(name, _)| *name)
        .expect("every scheme is named")
}

pub(crate) fn scheme_spellings() -> String {
    let names: Vec<&str> = SCHEME_NAMES
        .iter()
        .chain(SCHEME_ALIASES)
        .map(|(name, _)| *name)
        .collect();
    names.join(", ")
}

pub(crate) fn schemes() -> impl Iterator<Item = Scheme> {
    SCHEME_NAMES.iter().map(|(_, scheme)| *scheme)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scripts() -> ConfigGen {
        let addresses = (0..4)
            .map(|i| SocketAddr::from(([127, 0, 0, 1], 20_000 + i)))
            .collect();
        ConfigGen::scripts(addresses, "/run".into(), Timestamp::from_millis(1_000), 1)
    }

    #[test]
    fn sim_keeps_the_harness_values() {
        let config = ConfigGen::sim(4, 7).node(2);
        config.validate().expect("valid");
        let node = &config.node;
        assert_eq!(node.cadence.delta, TimestampDelta::from_millis(150));
        assert_eq!(node.cadence.slot_interval, SLOT_INTERVAL);
        assert_eq!(
            node.proposal.propose_before_deadline,
            TimestampDelta::from_millis(500)
        );
        assert_eq!(node.proposal.source, SourceKind::Random);
        assert_eq!(node.proposal.max_payload_bytes, Some(MAX_PROPOSAL_LEN));
        assert_eq!(node.genesis_deadline, GENESIS_DEADLINE);
        assert_eq!(
            node.seed,
            Some(rapidhash_v3(
                &[7u64.to_le_bytes(), 2u64.to_le_bytes()].concat()
            ))
        );
        assert_eq!(node.validators.len(), 4);
        assert!(config.pq.persist_dir.is_none());
        assert_eq!(config.repeater().interval, TimestampDelta::from_millis(300));
    }

    #[test]
    fn scripts_preset_validates() {
        let generator = scripts().node_source(3, SourceKind::Random);
        let config = generator.node(1);
        config.validate().expect("valid");
        config.node.validate().expect("valid");
        let node = &config.node;
        assert_eq!(node.cadence.delta, TimestampDelta::from_millis(50));
        assert_eq!(
            node.proposal.propose_before_deadline,
            TimestampDelta::from_millis(200)
        );
        assert_eq!(node.proposal.source, SourceKind::Mempool);
        assert_eq!(node.proposal.encoding_scheme, DEFAULT_SCHEME);
        assert_eq!(node.network.port, 20_001);
        assert_eq!(node.ledger.dir, PathBuf::from("/run/ledger-1"));
        assert_eq!(config.pq.persist_dir, Some(PathBuf::from("/run/persist-1")));
        assert_eq!(config.repeater().interval, TimestampDelta::from_millis(100));
        assert_eq!(generator.node(3).node.proposal.source, SourceKind::Random);
    }

    #[test]
    fn persist_under_gives_each_node_a_dir_with_its_ledger_inside() {
        let config = ConfigGen::sim(4, 7)
            .persist_under(Path::new("/run"))
            .node(2);
        config.validate().expect("valid");
        assert_eq!(config.pq.persist_dir, Some(PathBuf::from("/run/node-2")));
        assert_eq!(config.node.ledger.dir, PathBuf::from("/run/node-2/ledger"));
        assert!(!config.pq.ephemeral);
    }

    #[test]
    fn small_sync_profile_validates() {
        let generator = scripts().sync_profile(SyncProfile::Small);
        let config = generator.node(0);
        config.validate().expect("valid");
        assert_eq!(config.state_sync().live_to_statesync, 300);
        assert_eq!(config.chain_sync().retention, 1_200);
        assert_eq!(SyncProfile::Small.live_to_statesync(), 300);
        assert_eq!(SyncProfile::Default.live_to_statesync(), 3_000);
    }

    #[test]
    fn wan_timing_and_seeds() {
        let delta = TimestampDelta::from_millis(400);
        let generator = ConfigGen::sim(4, 7).timing(Timing::wan(delta));
        let a = generator.node(0);
        let b = generator.node(1);
        a.validate().expect("valid");
        b.validate().expect("valid");
        assert_eq!(a.node.cadence.delta, delta);
        assert_eq!(a.node.proposal.propose_before_deadline, delta);
        assert_eq!(a.node.cadence.slot_interval, SLOT_INTERVAL);
        assert_ne!(a.node.seed, b.node.seed);
        let reborn = generator.node_incarnation(0, 1);
        assert_ne!(reborn.node.seed, a.node.seed);
        assert_eq!(generator.node_incarnation(0, 0).node.seed, a.node.seed);
    }

    #[test]
    fn synthetic_addresses_are_the_validator_addresses() {
        let generator = ConfigGen::sim(4, 7).synthetic_addresses();
        let config = generator.node(2);
        config.validate().expect("valid");
        let addresses: Vec<SocketAddr> = config
            .node
            .validators
            .iter()
            .map(|validator| validator.address)
            .collect();
        assert_eq!(addresses, (0..4).map(synthetic_address).collect::<Vec<_>>());
        assert_eq!(addresses[2], "10.0.0.3:9000".parse().expect("valid"));
        assert_eq!(config.node.network.port, 9_000);
        let reborn = generator.node_incarnation(2, 1);
        assert_eq!(reborn.node.validators[3].address, addresses[3]);
    }

    #[test]
    fn every_scheme_has_one_name() {
        for scheme in schemes() {
            assert_eq!(parse_scheme(scheme_name(scheme)), Some(scheme));
        }
        assert_eq!(schemes().count(), 4);
        assert_eq!(parse_scheme("d33"), Some(Scheme::D33LeanSig));
        assert_eq!(parse_scheme("rot13"), None);
    }
}
