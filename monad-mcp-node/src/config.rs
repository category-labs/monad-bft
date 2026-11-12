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

use std::{collections::HashMap, fmt, net::SocketAddr, num::NonZeroU64, path::PathBuf, sync::Arc};

use alloy_rlp::Encodable as _;
use monad_mcp_common::{Timestamp, TimestampDelta, spec::KeyPair as _};
use monad_mcp_ledger::BatchBuilder;
use rand::SeedableRng as _;
use rand_chacha::ChaCha8Rng;
use serde::Deserialize;

use crate::{
    cadence::{
        conductor::{ConductorConfig, ConductorError},
        env::Scheme,
        slot::chorus::ChorusConfig,
        types::HeaderAuth,
    },
    common::{
        KeyPair, LeanSigProposalKeyPair, NodeCredential, NodeId, PubKey, SecpProposalKeyPair,
        Stake, ValidatorData,
    },
    da,
    election::{
        ProposerScheduleConfig, RotatingProposerSchedule, RoundRobinLeaderSchedule, ScheduleError,
    },
    epoch::{EpochHandle, EpochManager},
    network::RepeaterConfig,
    proposing::{
        self, AdaptiveSetup, FixedLeadConfig, FixedLeadPlanner,
        planner::adaptive_lead::AdaptiveConfig, source::mempool,
    },
};

/// The node's proposer schedule: the real rotating schedule over the
/// round-robin leader sequence, which keeps devnet assignments predictable.
pub type NodeProposerSchedule = RotatingProposerSchedule<RoundRobinLeaderSchedule>;

#[derive(Deserialize)]
pub struct NodeConfig {
    #[serde(deserialize_with = "de::node_id")]
    pub node_id: NodeId,
    #[serde(
        rename = "proposal_key_pair",
        deserialize_with = "de::proposal_key_pairs"
    )]
    pub proposal_key_pairs: ProposalKeyPairs,
    #[serde(deserialize_with = "de::key_pair")]
    pub cadence_key_pair: KeyPair,
    pub validators: Vec<ValidatorConfig>,

    // todo: move this into cadence config.
    #[serde(deserialize_with = "de::unix_millis")]
    pub genesis_deadline: Timestamp,
    pub network: NetworkConfig,
    #[serde(default)]
    pub cadence: CadenceConfig,
    #[serde(default)]
    pub da: DAConfig,
    #[serde(default)]
    pub proposal: ProposalConfig,
    #[serde(default)]
    pub leader_election: LeaderElectionConfig,
    // Absent table: outbound slot messages are never re-sent.
    pub repeater: Option<RepeaterSection>,
    #[serde(default)]
    pub mempool: MempoolConfig,
    pub ledger: LedgerConfig,
    // seeds the node's randomness (random payloads); absent: OS entropy.
    // A simulation sets it so that a run is a function of its seeds.
    #[serde(default)]
    pub seed: Option<u64>,
}

impl NodeConfig {
    // a lone validator on localhost with the 100 ms local-demo parameters of
    // config.example.toml and the mempool source
    pub fn single_node(
        port: u16,
        genesis_deadline: Timestamp,
        ledger_dir: impl Into<PathBuf>,
    ) -> Self {
        let id = 0;
        Self {
            node_id: NodeId::dummy(id),
            proposal_key_pairs: ProposalKeyPairs::dummy(NodeId::dummy(id)),
            cadence_key_pair: KeyPair::dummy(id),
            validators: vec![ValidatorConfig {
                node_id: NodeId::dummy(id),
                stake: 1,
                chorus_pubkey: KeyPair::dummy(id).pubkey(),
                address: SocketAddr::from(([127, 0, 0, 1], port)),
            }],
            genesis_deadline,
            network: NetworkConfig { port },
            cadence: CadenceConfig::local_demo(),
            da: DAConfig::default(),
            proposal: ProposalConfig {
                source: SourceKind::Mempool,
                ..ProposalConfig::local_demo()
            },
            leader_election: LeaderElectionConfig::default(),
            repeater: None,
            mempool: MempoolConfig::default(),
            ledger: LedgerConfig {
                dir: ledger_dir.into(),
            },
            seed: None,
        }
    }

    // the generator behind the node's randomness, from the seed if set
    pub fn rng(&self) -> ChaCha8Rng {
        match self.seed {
            Some(seed) => ChaCha8Rng::seed_from_u64(seed),
            None => ChaCha8Rng::from_entropy(),
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let proposal_size_limit = self.proposal.proposal_size_limit();
        if proposal_size_limit == 0 || proposal_size_limit > ProposalConfig::MAX_PROPOSAL_SIZE_LIMIT
        {
            return Err(ConfigError(format!(
                "proposal.max_payload_bytes must be in 1..={}",
                ProposalConfig::MAX_PROPOSAL_SIZE_LIMIT
            )));
        }
        if self.proposal.source == SourceKind::Mempool {
            let largest = mempool::largest_tx();
            if !BatchBuilder::new(proposal_size_limit).fits(&largest) {
                return Err(ConfigError(format!(
                    "proposal.max_payload_bytes {proposal_size_limit} cannot hold the largest tx"
                )));
            }
            let largest = largest.length();
            if self.mempool.max_txs == 0 || self.mempool.max_bytes < largest {
                return Err(ConfigError(format!(
                    "mempool must hold at least one {largest}-byte tx"
                )));
            }
        }
        Ok(())
    }

    pub fn repeater(&self) -> Option<RepeaterConfig> {
        self.repeater.map(|section| RepeaterConfig {
            interval: section.interval,
            certificate_retention: section.certificate_retention,
        })
    }

    pub fn credential(&self) -> NodeCredential {
        NodeCredential {
            node_id: self.node_id,
            vote_key: Arc::new(self.cadence_key_pair.clone()),
            secp_proposal_key: Arc::new(self.proposal_key_pairs.secp.clone()),
            leansig_proposal_key: Arc::new(self.proposal_key_pairs.leansig.clone()),
        }
    }

    // the validators of the config, in one epoch that never ends
    pub fn epoch_manager(&self) -> Result<EpochManager, ScheduleError> {
        let validators = self.validator_data();
        let election = self.proposal.schedule(&self.leader_election, &validators)?;
        Ok(EpochManager::new_fixed(validators, election))
    }

    pub fn planner(&self, epoch_handle: EpochHandle) -> FixedLeadPlanner {
        let config = self.proposal.planner(&self.leader_election);
        let planner = FixedLeadPlanner::new(self.node_id, epoch_handle, config);
        // with the adaptive lead when the config turns it on
        match self.proposal.adaptive() {
            Some(setup) => planner.with_adaptive(setup),
            None => planner,
        }
    }

    // the schedule itself, for a reader that follows its rotations
    pub fn proposer_schedule(&self) -> Result<NodeProposerSchedule, ScheduleError> {
        let validators = self.validator_data();
        self.proposal.schedule(&self.leader_election, &validators)
    }

    pub fn peers(&self) -> HashMap<NodeId, SocketAddr> {
        let mut peers = HashMap::new();
        for validator in &self.validators {
            peers.insert(validator.node_id, validator.address);
        }
        peers
    }

    fn validator_data(&self) -> ValidatorData {
        let mut valset = HashMap::new();
        let mut mapping = HashMap::new();
        for validator in &self.validators {
            valset.insert(validator.node_id, Stake::from(validator.stake));
            mapping.insert(validator.node_id, validator.chorus_pubkey);
        }
        // todo: the seed of the epoch, once epochs exist
        ValidatorData::with_seed(valset, mapping, 0)
    }
}

// The proposal key pair of each signature scheme.
// todo: one config value per scheme. The stub env derives both from one node id.
pub struct ProposalKeyPairs {
    pub secp: SecpProposalKeyPair,
    pub leansig: LeanSigProposalKeyPair,
}

impl ProposalKeyPairs {
    pub fn dummy(node_id: NodeId) -> Self {
        Self {
            secp: SecpProposalKeyPair::dummy(node_id),
            leansig: LeanSigProposalKeyPair::dummy(node_id),
        }
    }
}

// todo: the proposal pubkeys. The stub env derives them from the NodeId, so
// it has no key to configure yet.
#[derive(Deserialize)]
pub struct ValidatorConfig {
    #[serde(deserialize_with = "de::node_id")]
    pub node_id: NodeId,
    pub stake: u64,
    #[serde(deserialize_with = "de::pubkey")]
    pub chorus_pubkey: PubKey,
    pub address: SocketAddr,
}

#[derive(Clone, Copy, Deserialize)]
pub struct NetworkConfig {
    pub port: u16,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default)]
pub struct CadenceConfig {
    #[serde(deserialize_with = "de::millis")]
    pub delta: TimestampDelta,
    #[serde(deserialize_with = "de::millis")]
    pub slot_interval: TimestampDelta,
    pub slots_per_window: NonZeroU64,
    pub sync_boundary_slots: NonZeroU64,
    // How far a peer's announced cap must lead the local one before it is
    // trusted as a jump; one window by default.
    pub lag_threshold: NonZeroU64,
}

impl Default for CadenceConfig {
    fn default() -> Self {
        Self {
            // todo: set proper default parameters
            delta: TimestampDelta::from_millis(150),
            slot_interval: TimestampDelta::from_millis(100),
            slots_per_window: NonZeroU64::new(100).expect("nonzero"),
            sync_boundary_slots: NonZeroU64::new(80).expect("nonzero"),
            lag_threshold: NonZeroU64::new(20).expect("nonzero"),
        }
    }
}

impl CadenceConfig {
    // single node on localhost, 100 ms slots; see config.example.toml
    pub fn local_demo() -> Self {
        Self {
            delta: TimestampDelta::from_millis(DEMO_DELTA_MS),
            slot_interval: TimestampDelta::from_millis(100),
            ..Self::default()
        }
    }

    pub fn conductor(
        &self,
        genesis_deadline: Timestamp,
    ) -> Result<ConductorConfig, ConductorError> {
        ConductorConfig::new(
            self.slots_per_window,
            self.sync_boundary_slots,
            self.slot_interval,
            genesis_deadline,
            self.lag_threshold,
        )
    }

    pub fn chorus(
        &self,
        credential: &NodeCredential,
        header_auth: Arc<HeaderAuth>,
    ) -> ChorusConfig {
        ChorusConfig {
            delta: self.delta,
            credential: credential.clone(),
            header_auth,
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default)]
pub struct RepeaterSection {
    #[serde(deserialize_with = "de::millis")]
    pub interval: TimestampDelta,
    pub certificate_retention: u64,
}

impl Default for RepeaterSection {
    fn default() -> Self {
        Self {
            interval: TimestampDelta::from_millis(5_000),
            // matches the DA layer's completed_slot_retention
            certificate_retention: 50,
        }
    }
}

// every validator must carry the same values: they shape the proposer schedule
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeaderElectionConfig {
    // `z`: a lane rotates every y + z slots and stays vacant for y of them,
    // so a proposer holds its lane for K · (y + z) slots
    pub rotation_slack: u64,
}

impl Default for LeaderElectionConfig {
    fn default() -> Self {
        Self { rotation_slack: 3 }
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default)]
pub struct DAConfig {
    pub completed_slot_retention: u64,
}

impl Default for DAConfig {
    fn default() -> Self {
        Self {
            completed_slot_retention: 50,
        }
    }
}

impl DAConfig {
    pub fn runtime(&self, delta: TimestampDelta) -> da::DAConfig {
        da::DAConfig {
            completed_slot_retention: self.completed_slot_retention,
            delta,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKind {
    // random bytes, for load tests without clients
    #[default]
    Random,
    // random bytes, every proposal exactly the size limit: a fixed load
    Fixed,
    // txs sent to this node over udp
    Mempool,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default)]
pub struct ProposalConfig {
    pub num_lanes: usize,
    pub source: SourceKind,
    // proposal size limit in bytes; absent: 1 MiB for random, 64 KiB for mempool
    pub max_payload_bytes: Option<usize>,
    // how long before the slot's deadline we propose
    #[serde(deserialize_with = "de::millis")]
    pub propose_before_deadline: TimestampDelta,
    // a seal with less lead than this is withheld instead of disseminated;
    // 0 disables the gate. Set it to the cadence delta to withhold every
    // proposal that cannot arrive before the deadline.
    #[serde(deserialize_with = "de::millis")]
    pub withhold_before_deadline: TimestampDelta,
    // "d33_secp" or "d33_leansig". A node built with enable_hollow also takes
    // "d33_hollow_secp" and "d33_hollow_leansig".
    #[serde(deserialize_with = "de::proposal_scheme")]
    pub encoding_scheme: Scheme,
    // the adaptive lead (docs/0005), experimental and off by default
    pub adaptive: AdaptiveSection,
}

// `[proposal.adaptive]`. Off, the planner uses the static lead above and
// the node behaves exactly as without the section; on, the static lead is
// the cold-start value
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default)]
pub struct AdaptiveSection {
    pub enabled: bool,
    // θ: bound on the negative stake on the own lane, below 1/3
    pub theta: f64,
    // ε: accepted risk per own slot of exceeding θ
    pub epsilon: f64,
    // ε_w: accepted split risk of sending a late seal
    pub withhold_epsilon: f64,
    // ρ: negative stake held back for unpredictable no-voters
    pub reserve: f64,
    // clamps on the lead; the max is the protocol delta when deployed
    pub min_lead_ms: f64,
    pub max_lead_ms: f64,
    // first-hop bytes on the wire per payload byte
    pub wire_ratio: f64,
    // the node's uplink
    pub uplink_mbps: f64,
    // slots with batch-vote arrivals before the static lead is replaced
    pub warmup_slots: u32,
    // width of the latency blocks the risk rule treats as correlated, ms;
    // 0: independent votes
    pub block_ms: f64,
    // own slots whose residuals set the self-calibrating margin; 0: off
    pub calib_window: usize,
    // the spread of clock offsets, ms: before own slots calibrate the model,
    // the risk rule allows a shift of all thresholds of 3 spreads (the
    // proposer's own clock enters the passive estimate with the wrong
    // sign); 0: off
    pub clock_sd_ms: f64,
    // own slots whose residuals the margin leaves out (warm-up)
    pub calib_skip: usize,
    // re-plan waiting seals on every own-slot vote, not only per cap advance
    pub refresh_on_vote: bool,
}

impl Default for AdaptiveSection {
    fn default() -> Self {
        let model = AdaptiveConfig::default();
        let setup = AdaptiveSetup::default();
        Self {
            enabled: false,
            theta: model.theta,
            epsilon: model.epsilon,
            withhold_epsilon: model.withhold_epsilon,
            reserve: model.reserve,
            min_lead_ms: model.min_lead,
            max_lead_ms: model.max_lead,
            wire_ratio: model.wire_ratio,
            uplink_mbps: model.uplink_bytes_per_ms * 8.0 / 1000.0,
            warmup_slots: setup.warmup_slots,
            block_ms: model.block_ms,
            calib_window: model.calib_window,
            clock_sd_ms: model.common_sd / 3.0,
            calib_skip: model.calib_skip,
            refresh_on_vote: setup.refresh_on_vote,
        }
    }
}

impl ProposalConfig {
    // TODO: observation_cutoff is a Cadence deployment constant and must be
    // the same value every consumer sees; derive it from the conductor
    // configuration once that carries the parameter.
    const OBSERVATION_CUTOFF: u64 = 5;
    const MIN_SLOTS_PER_EPOCH: u64 = 400;

    // the largest message d33 encodes, which monad-mcp-da keeps private
    pub const MAX_PROPOSAL_SIZE_LIMIT: usize = 1 << 20;
    pub const RANDOM_PROPOSAL_SIZE_LIMIT: usize = Self::MAX_PROPOSAL_SIZE_LIMIT;
    pub const MEMPOOL_PROPOSAL_SIZE_LIMIT: usize = 64 << 10;

    // single node on localhost, 100 ms slots; see config.example.toml
    pub fn local_demo() -> Self {
        Self {
            propose_before_deadline: TimestampDelta::from_millis(DEMO_PROPOSE_BEFORE_MS),
            ..Self::default()
        }
    }

    pub fn proposal_size_limit(&self) -> usize {
        self.max_payload_bytes.unwrap_or(match self.source {
            SourceKind::Random | SourceKind::Fixed => Self::RANDOM_PROPOSAL_SIZE_LIMIT,
            SourceKind::Mempool => Self::MEMPOOL_PROPOSAL_SIZE_LIMIT,
        })
    }

    // the epoch is the smallest whole number of rotations covering both
    // MIN_SLOTS_PER_EPOCH and the K rotations the schedule requires
    fn proposer_config(&self, election: &LeaderElectionConfig) -> ProposerScheduleConfig {
        let rotation = Self::OBSERVATION_CUTOFF.saturating_add(election.rotation_slack);
        let rotations = Self::MIN_SLOTS_PER_EPOCH
            .div_ceil(rotation)
            .max(self.num_lanes as u64);
        ProposerScheduleConfig {
            concurrent_proposers: self.num_lanes,
            observation_cutoff: Self::OBSERVATION_CUTOFF,
            rotation_slack: election.rotation_slack,
            slots_per_epoch: rotation.saturating_mul(rotations),
        }
    }

    fn schedule(
        &self,
        election: &LeaderElectionConfig,
        validator_data: &ValidatorData,
    ) -> Result<NodeProposerSchedule, ScheduleError> {
        let cfg = self.proposer_config(election);
        let algorithm = RoundRobinLeaderSchedule::new(&cfg);
        RotatingProposerSchedule::new(cfg, algorithm, validator_data)
    }

    // the adaptive lead's setup, planned for this source's size limit; None
    // when off
    pub fn adaptive(&self) -> Option<AdaptiveSetup> {
        let section = &self.adaptive;
        if !section.enabled {
            return None;
        }
        let model = AdaptiveConfig {
            theta: section.theta,
            epsilon: section.epsilon,
            withhold_epsilon: section.withhold_epsilon,
            reserve: section.reserve,
            min_lead: section.min_lead_ms,
            max_lead: section.max_lead_ms,
            wire_ratio: section.wire_ratio,
            uplink_bytes_per_ms: section.uplink_mbps * 1000.0 / 8.0,
            block_ms: section.block_ms,
            calib_window: section.calib_window,
            common_sd: 3.0 * section.clock_sd_ms,
            calib_skip: section.calib_skip,
            ..AdaptiveConfig::default()
        };
        Some(AdaptiveSetup {
            model,
            payload_bytes: self.proposal_size_limit(),
            warmup_slots: section.warmup_slots,
            refresh_on_vote: section.refresh_on_vote,
            ..AdaptiveSetup::default()
        })
    }

    // the gate's cutoff is the schedule's own: the two cannot disagree
    pub fn planner(&self, election: &LeaderElectionConfig) -> FixedLeadConfig {
        FixedLeadConfig {
            lead: self.propose_before_deadline,
            min_lead: self.withhold_before_deadline,
            observation_cutoff: self.proposer_config(election).observation_cutoff,
        }
    }
}

impl Default for ProposalConfig {
    fn default() -> Self {
        Self {
            num_lanes: 5,
            source: SourceKind::Random,
            max_payload_bytes: None,
            propose_before_deadline: TimestampDelta::from_millis(500),
            withhold_before_deadline: TimestampDelta::ZERO,
            encoding_scheme: Scheme::D33Secp,
            adaptive: AdaptiveSection::default(),
        }
    }
}

const DEMO_DELTA_MS: u64 = 50;
const DEMO_PROPOSE_BEFORE_MS: u64 = 200;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default)]
pub struct MempoolConfig {
    pub max_txs: usize,
    // total rlp bytes of the queued txs
    pub max_bytes: usize,
    // committed tx hashes remembered to reject re-sends as duplicates
    pub recent_txs: usize,
}

impl From<MempoolConfig> for proposing::MempoolConfig {
    fn from(config: MempoolConfig) -> Self {
        Self {
            max_txs: config.max_txs,
            max_bytes: config.max_bytes,
            recent_txs: config.recent_txs,
        }
    }
}

impl Default for MempoolConfig {
    fn default() -> Self {
        Self {
            max_txs: 10_000,
            max_bytes: 16 << 20,
            recent_txs: 100_000,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct LedgerConfig {
    pub dir: PathBuf,
}

#[derive(Debug)]
pub struct ConfigError(String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid config: {}", self.0)
    }
}

impl std::error::Error for ConfigError {}

// the stub env derives every key from a u64
mod de {
    use monad_mcp_common::{Timestamp, TimestampDelta, spec::KeyPair as _};
    use serde::{Deserialize, Deserializer};

    use super::ProposalKeyPairs;
    use crate::{
        cadence::env::Scheme,
        common::{KeyPair, NodeId, PubKey},
    };

    pub fn node_id<'de, D: Deserializer<'de>>(d: D) -> Result<NodeId, D::Error> {
        u64::deserialize(d).map(NodeId::dummy)
    }

    pub fn key_pair<'de, D: Deserializer<'de>>(d: D) -> Result<KeyPair, D::Error> {
        u64::deserialize(d).map(KeyPair::dummy)
    }

    pub fn pubkey<'de, D: Deserializer<'de>>(d: D) -> Result<PubKey, D::Error> {
        let key_pair = key_pair(d)?;
        Ok(key_pair.pubkey())
    }

    pub fn proposal_key_pairs<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<ProposalKeyPairs, D::Error> {
        node_id(d).map(ProposalKeyPairs::dummy)
    }

    pub fn millis<'de, D: Deserializer<'de>>(d: D) -> Result<TimestampDelta, D::Error> {
        u64::deserialize(d).map(TimestampDelta::from_millis)
    }

    pub fn unix_millis<'de, D: Deserializer<'de>>(d: D) -> Result<Timestamp, D::Error> {
        u64::deserialize(d).map(Timestamp::from_millis)
    }

    pub fn proposal_scheme<'de, D: Deserializer<'de>>(d: D) -> Result<Scheme, D::Error> {
        const NAMES: &[&str] = &[
            "d33_secp",
            "d33_leansig",
            #[cfg(feature = "enable_hollow")]
            "d33_hollow_secp",
            #[cfg(feature = "enable_hollow")]
            "d33_hollow_leansig",
        ];
        let name = String::deserialize(d)?;
        match name.as_str() {
            "d33_secp" => Ok(Scheme::D33Secp),
            "d33_leansig" => Ok(Scheme::D33LeanSig),
            #[cfg(feature = "enable_hollow")]
            "d33_hollow_secp" => Ok(Scheme::D33HollowSecp),
            #[cfg(feature = "enable_hollow")]
            "d33_hollow_leansig" => Ok(Scheme::D33HollowLeanSig),
            other => Err(serde::de::Error::unknown_variant(other, NAMES)),
        }
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::Slot;

    use super::*;
    use crate::election::Election as _;

    fn validator_data(n: u64) -> ValidatorData {
        let valset = (0..n)
            .map(|id| (NodeId::dummy(id), Stake::from(1)))
            .collect();
        let mapping = (0..n)
            .map(|id| (NodeId::dummy(id), NodeId::dummy(id).keypair().pubkey()))
            .collect();
        ValidatorData::new(valset, mapping)
    }

    // the default K exceeds a small devnet's validator count; the effective
    // window clamps to the stake set rather than failing at startup
    #[test]
    fn the_default_schedule_builds_for_any_validator_count() {
        for n in 1..=7 {
            let schedule = ProposalConfig::default()
                .schedule(&LeaderElectionConfig::default(), &validator_data(n))
                .unwrap_or_else(|err| panic!("{n} validators: {err}"));
            let set = schedule.proposers_at(Slot(0)).expect("genesis epoch");
            assert!(set.iter().any(|(_, proposer)| proposer.is_some()));
        }
    }

    // absent: z = 3 and a 400-slot epoch; z = 95 rotates every 100 slots,
    // so the epoch grows to K rotations
    #[test]
    fn the_leader_election_table_sets_the_rotation() {
        #[derive(Deserialize)]
        struct Top {
            #[serde(default)]
            leader_election: LeaderElectionConfig,
        }
        let proposal = ProposalConfig::default();

        let without: Top = toml::from_str("").unwrap();
        let cfg = proposal.proposer_config(&without.leader_election);
        assert_eq!((cfg.rotation_slack, cfg.slots_per_epoch), (3, 400));

        let with: Top = toml::from_str("[leader_election]\nrotation_slack = 95").unwrap();
        let cfg = proposal.proposer_config(&with.leader_election);
        assert_eq!((cfg.rotation_slack, cfg.slots_per_epoch), (95, 500));
        for n in [4, 8] {
            proposal
                .schedule(&with.leader_election, &validator_data(n))
                .unwrap_or_else(|err| panic!("{n} validators: {err}"));
        }

        assert!(toml::from_str::<Top>("[leader_election]\nslack = 1").is_err());
    }

    // an absent [repeater] table leaves the node without a repeater; a
    // present one overrides the defaults field by field
    #[test]
    fn the_repeater_table_is_optional() {
        #[derive(Deserialize)]
        struct Top {
            repeater: Option<RepeaterSection>,
        }

        let without: Top = toml::from_str("").unwrap();
        assert!(without.repeater.is_none());

        let with: Top = toml::from_str("[repeater]\ninterval = 1000").unwrap();
        let repeater = with.repeater.expect("the table is present");
        assert_eq!(repeater.interval, TimestampDelta::from_millis(1_000));
        assert_eq!(
            repeater.certificate_retention,
            RepeaterSection::default().certificate_retention
        );
    }

    // the gate and the rotation vacancy mirror the same deployment constant
    #[test]
    fn the_planner_takes_its_cutoff_from_the_schedule() {
        let config = ProposalConfig::default();
        let election = LeaderElectionConfig::default();
        let schedule = config.schedule(&election, &validator_data(4)).unwrap();
        let planner = config.planner(&election);
        assert_eq!(
            planner.observation_cutoff,
            schedule.config().observation_cutoff
        );
        assert_eq!(planner.lead, config.propose_before_deadline);
        assert_eq!(planner.min_lead, config.withhold_before_deadline);
    }

    // the adaptive lead is off unless the section turns it on; on, it plans
    // for the source's size limit with the section's parameters
    #[test]
    fn the_adaptive_section_defaults_off() {
        assert!(ProposalConfig::default().adaptive().is_none());
        let off: ProposalConfig = toml::from_str("[adaptive]\ntheta = 0.2").unwrap();
        assert!(off.adaptive().is_none());

        let toml = "max_payload_bytes = 65536\n[adaptive]\nenabled = true\ntheta = 0.2\n\
                    clock_sd_ms = 0\ncalib_skip = 3";
        let on: ProposalConfig = toml::from_str(toml).unwrap();
        let setup = on.adaptive().expect("on");
        assert_eq!(setup.payload_bytes, 65536);
        assert_eq!(setup.model.theta, 0.2);
        assert_eq!(setup.model.common_sd, 0.0);
        assert_eq!(setup.model.calib_skip, 3);
        let defaults = AdaptiveConfig::default();
        assert_eq!(setup.model.epsilon, defaults.epsilon);
        assert_eq!(setup.model.block_ms, defaults.block_ms);
        assert_eq!(setup.model.common_k0, defaults.common_k0);
        assert!(setup.refresh_on_vote);
    }

    // the gate is off unless the deployment asks for it
    #[test]
    fn the_withhold_floor_defaults_off_and_reaches_the_planner() {
        assert_eq!(
            ProposalConfig::default().withhold_before_deadline,
            TimestampDelta::ZERO
        );

        let config: ProposalConfig = toml::from_str("withhold_before_deadline = 150").unwrap();
        let planner = config.planner(&LeaderElectionConfig::default());
        assert_eq!(planner.min_lead, TimestampDelta::from_millis(150));
    }

    const MINIMAL: &str = r#"
node_id = 0
proposal_key_pair = 0
cadence_key_pair = 0
genesis_deadline = 1789412000000

[[validators]]
node_id = 0
stake = 1
chorus_pubkey = 0
address = "127.0.0.1:9000"

[network]
port = 9000
"#;

    #[test]
    fn the_example_config_parses_and_validates() {
        let config: NodeConfig = toml::from_str(include_str!("../config.example.toml")).unwrap();
        config.validate().unwrap();
        assert_eq!(config.proposal.source, SourceKind::Random);
        assert_eq!(config.mempool.max_txs, MempoolConfig::default().max_txs);
    }

    const LEDGER: &str = "
[ledger]
dir = \"/var/mcp/ledger\"
";

    // a config with only the required sections proposes random payloads
    #[test]
    fn the_optional_sections_default_to_random_payloads() {
        let config: NodeConfig = toml::from_str(&format!("{MINIMAL}{LEDGER}")).unwrap();
        assert_eq!(config.proposal.source, SourceKind::Random);
        assert_eq!(
            config.proposal.proposal_size_limit(),
            ProposalConfig::RANDOM_PROPOSAL_SIZE_LIMIT
        );
        assert_eq!(config.ledger.dir, PathBuf::from("/var/mcp/ledger"));
        config.validate().unwrap();
    }

    #[test]
    fn a_config_without_a_ledger_is_rejected() {
        let Err(error) = toml::from_str::<NodeConfig>(MINIMAL) else {
            panic!("a config without [ledger] parsed");
        };
        assert!(
            error.to_string().contains("missing field `ledger`"),
            "{error}"
        );
    }

    #[test]
    fn the_demo_sections_parse() {
        let text = format!(
            "{MINIMAL}{LEDGER}
[proposal]
source = \"mempool\"
max_payload_bytes = 4096

[mempool]
max_txs = 7
"
        );
        let config: NodeConfig = toml::from_str(&text).unwrap();
        assert_eq!(config.proposal.source, SourceKind::Mempool);
        assert_eq!(config.proposal.proposal_size_limit(), 4096);
        assert_eq!(config.mempool.max_txs, 7);
        assert_eq!(config.mempool.max_bytes, MempoolConfig::default().max_bytes);
        config.validate().unwrap();
    }

    #[test]
    fn an_unknown_source_is_rejected() {
        let text = format!("{MINIMAL}{LEDGER}\n[proposal]\nsource = \"file\"\n");
        assert!(toml::from_str::<NodeConfig>(&text).is_err());
    }

    #[test]
    fn a_mempool_proposal_size_limit_must_hold_the_largest_tx() {
        let mut config =
            NodeConfig::single_node(9000, Timestamp::from_millis(0), "/var/mcp/ledger");
        config.validate().unwrap();
        let largest = mempool::largest_tx().length();
        config.proposal.max_payload_bytes = Some(largest);
        assert!(config.validate().is_err());
        // demo(tx-timeline): the lane header (outer list + 8-byte seal time) counts too
        let fits = largest + 3 + 3 + 9;
        config.proposal.max_payload_bytes = Some(fits - 1);
        assert!(config.validate().is_err());
        config.proposal.max_payload_bytes = Some(fits);
        config.validate().unwrap();
        // end demo(tx-timeline)
        // a proposal size limit beyond the d33 bound drains batches that never encode
        config.proposal.max_payload_bytes = Some(ProposalConfig::MAX_PROPOSAL_SIZE_LIMIT);
        config.validate().unwrap();
        config.proposal.max_payload_bytes = Some(ProposalConfig::MAX_PROPOSAL_SIZE_LIMIT + 1);
        assert!(config.validate().is_err());
        config.proposal.max_payload_bytes = Some(fits); // demo(tx-timeline)

        config.mempool.max_bytes = largest - 1;
        assert!(config.validate().is_err());
        config.mempool.max_bytes = largest;
        config.mempool.max_txs = 0;
        assert!(config.validate().is_err());

        // a random source only needs a positive proposal size limit
        config.proposal.source = SourceKind::Random;
        config.proposal.max_payload_bytes = Some(1);
        config.validate().unwrap();
        config.proposal.max_payload_bytes = Some(0);
        assert!(config.validate().is_err());
        config.proposal.max_payload_bytes = Some(ProposalConfig::MAX_PROPOSAL_SIZE_LIMIT + 1);
        assert!(config.validate().is_err());
    }

    #[test]
    fn the_single_node_config_uses_the_demo_parameters() {
        let config = NodeConfig::single_node(9000, Timestamp::from_millis(0), "/var/mcp/ledger");
        assert_eq!(
            config.cadence.slot_interval,
            TimestampDelta::from_millis(100)
        );
        assert_eq!(
            config.cadence.delta,
            TimestampDelta::from_millis(DEMO_DELTA_MS)
        );
        assert_eq!(
            config.proposal.propose_before_deadline,
            TimestampDelta::from_millis(DEMO_PROPOSE_BEFORE_MS)
        );
        assert_eq!(config.proposal.source, SourceKind::Mempool);
        assert_eq!(
            config.proposal.proposal_size_limit(),
            ProposalConfig::MEMPOOL_PROPOSAL_SIZE_LIMIT
        );
        assert_eq!(config.peers().len(), 1);
    }
}
