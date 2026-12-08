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

//! `node.toml` for the pq node (§12): a strict superset of monad-mcp-node's
//! `NodeConfig`, so the unchanged rpc reads the same file. Every pq
//! parameter lives in the `[quantum]` table.

use std::{
    collections::{BTreeSet, HashSet},
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;
use monad_mcp_common::{Lane, MAX_PROPOSER_SET_SIZE, Proposal, Slot, Timestamp, TimestampDelta};
use monad_mcp_node::{
    EpochHandle,
    config::{CadenceConfig, LeaderElectionConfig, NodeConfig, ProposalConfig, SourceKind},
    da::ProposalScheme as McpProposalScheme,
};
use monad_pq_chorus::{
    PqSlotConfig, QuantumConfig, QuantumContext,
    config::{RETRANSMIT_BACKOFF_FACTOR, ReleaseChunks},
    schedule::ScheduleConfig,
    sig::{
        ML_DSA_44_SIGNATURE_LEN, ML_DSA_SEED_LEN, MlDsa44PublicKey, MlDsa44Signer, MlDsa44Verifier,
        PqSigner, PqVerifier, STUB_SIGNATURE_LEN, StubPq,
    },
};
use serde::Deserialize;

use crate::{
    common::{NodeCredential, NodeId, ProposalKeyPair},
    da::{self, AuthoredProposal, ProposalScheme},
    forward::ForwardConfig,
    wire::{self, Fragmenting, MAX_MESSAGE_LEN, MAX_PAYLOAD_LEN, SlotWire, Unfragmented},
};

pub struct PqNodeConfig {
    pub base: NodeConfig,
    pub quantum: QuantumSection,
    // the proposal key's id, read again: monad-mcp-da's key pair hides it
    pub proposal_key: u64,
    // the file carries an [rpc] table, so the rpc routes txs here
    pub has_rpc: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SignatureKind {
    #[default]
    Stub,
    // FIPS 204; messages over one frame are fragmented
    #[serde(rename = "ml-dsa-44")]
    MlDsa44,
}

// a validator's ML-DSA-44 public key, hex encoded
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuantumValidator {
    pub node_id: u64,
    pub public_key: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReleaseChunksKind {
    #[default]
    Vote,
    Receipt,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LedgerProof {
    Metablock,
    #[default]
    PathVotes,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QuantumSection {
    pub signature: SignatureKind,
    pub stub_signature_len: usize,
    // ml-dsa-44: the hex FIPS 204 seed, with every validator's key in
    // `validators`; both absent: keys derived from node ids (test networks)
    pub secret_key_file: Option<PathBuf>,
    pub validators: Vec<QuantumValidator>,
    // ms; absent: cadence.delta
    pub retransmit_interval: Option<u64>,
    // ms; the longest retransmission gap of a slot without progress;
    // absent: 2 × the retransmit interval; equal to it: no backoff
    pub retransmit_backoff_limit: Option<u64>,
    // ms; absent: cadence.delta / 2; at most cadence.delta / 2
    pub decode_grace: Option<u64>,
    pub coda_timeout_deltas: u32,
    pub release_chunks: ReleaseChunksKind,
    pub early_vote: bool,
    pub ledger_proof: LedgerProof,
    // write evidence files under <ledger.dir>/evidence
    pub evidence: bool,
    // evidence files more than this many slots behind the newest are pruned
    pub evidence_retention_slots: u64,
    // a client tx committed less than this many slots ago is dropped on
    // arrival; covers the rpc's re-sends (5 × 3 s)
    pub committed_retention_slots: u64,
    // the fixed slot schedule (docs/pq-fixed-schedule.md §8)
    pub schedule: ScheduleSection,
}

// every key optional: absent, the runtime's default
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScheduleSection {
    // ms before its deadline a slot opens; default max(delta,
    // propose_before_deadline + clock_skew), and never below
    // propose_before_deadline
    pub lead: Option<u64>,
    // B: opened, unhalted slots at most; default from the slot parameters
    pub concurrency: Option<u64>,
    // ms; default delta
    pub clock_skew: Option<u64>,
    // ms; default 2 delta
    pub status_interval: Option<u64>,
    // ms; default 2 delta
    pub serve_interval: Option<u64>,
    // slots per serving (W); default max(2B, 1024)
    pub serve_window: Option<u64>,
    // finalized slots kept to serve; default max(W, 4096)
    pub finalized_retention: Option<u64>,
    // ms: Status goes out only while the cap's deadline is this far past;
    // default 2 delta
    pub status_lag: Option<u64>,
    // Status every status_interval even in steady state; default false
    pub status_always: bool,
    // ms past its deadline before a slot is served; default 0
    pub serve_delay: Option<u64>,
    // re-broadcasts of the own Finalized after a halt; default 0
    pub finalized_repeats: Option<u32>,
}

impl Default for QuantumSection {
    fn default() -> Self {
        Self {
            signature: SignatureKind::Stub,
            stub_signature_len: STUB_SIGNATURE_LEN,
            secret_key_file: None,
            validators: Vec::new(),
            retransmit_interval: None,
            retransmit_backoff_limit: None,
            decode_grace: None,
            coda_timeout_deltas: 5,
            release_chunks: ReleaseChunksKind::Vote,
            early_vote: true,
            ledger_proof: LedgerProof::PathVotes,
            evidence: true,
            evidence_retention_slots: 1_000,
            committed_retention_slots: 1_000,
            schedule: ScheduleSection::default(),
        }
    }
}

// the second pass over the file: what NodeConfig ignores
#[derive(Deserialize)]
struct PqFile {
    proposal_key_pair: u64,
    #[serde(default)]
    quantum: QuantumSection,
    rpc: Option<toml::Table>,
}

#[derive(Debug)]
pub struct PqConfigError(pub String);

impl fmt::Display for PqConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid pq config: {}", self.0)
    }
}

impl std::error::Error for PqConfigError {}

fn invalid(what: impl fmt::Display) -> PqConfigError {
    PqConfigError(what.to_string())
}

// the identities and schedule of the running epoch, in the shapes cadence,
// DA and the slots take. The prototype runs this one epoch only.
pub struct PqEpoch {
    pub handle: EpochHandle,
    pub credential: NodeCredential,
    pub da: da::DAContext,
    pub context: QuantumContext,
}

// local demo values (§8.3): Δ 50, 100 ms slots, seal 100 ms ahead and
// withhold a seal with less than 90 ms lead
pub const DEMO_DELTA_MS: u64 = 50;
pub const DEMO_PROPOSE_BEFORE_MS: u64 = 100;
pub const DEMO_WITHHOLD_BEFORE_MS: u64 = 90;
// a lane rotates every 100 slots and is vacant for 5 of them
pub const DEMO_ROTATION_SLACK: u64 = 95;
// a repeater interval past this many deltas draws a warning
// the next seal after Δ, and one more in case the planner withholds it
pub const FORWARD_HORIZON_SLOTS: u64 = 2;

impl PqNodeConfig {
    pub fn parse(text: &str) -> Result<Self, PqConfigError> {
        let base: NodeConfig = toml::from_str(text).map_err(invalid)?;
        let file: PqFile = toml::from_str(text).map_err(invalid)?;
        Ok(Self {
            base,
            quantum: file.quantum,
            proposal_key: file.proposal_key_pair,
            has_rpc: file.rpc.is_some(),
        })
    }

    pub fn load(path: impl Into<PathBuf>) -> Result<Self, PqConfigError> {
        let path = path.into();
        let text = std::fs::read_to_string(&path)
            .map_err(|error| invalid(format!("read {}: {error}", path.display())))?;
        Self::parse(&text)
    }

    // a lone validator on localhost with the local demo values and the
    // mempool source
    pub fn single_node(
        port: u16,
        genesis_deadline: Timestamp,
        ledger_dir: impl Into<PathBuf>,
    ) -> Self {
        let mut base = NodeConfig::single_node(port, genesis_deadline, ledger_dir);
        base.cadence = CadenceConfig {
            delta: TimestampDelta::from_millis(DEMO_DELTA_MS),
            slot_interval: TimestampDelta::from_millis(100),
            ..CadenceConfig::default()
        };
        base.proposal = ProposalConfig {
            source: SourceKind::Mempool,
            propose_before_deadline: TimestampDelta::from_millis(DEMO_PROPOSE_BEFORE_MS),
            withhold_before_deadline: TimestampDelta::from_millis(DEMO_WITHHOLD_BEFORE_MS),
            ..ProposalConfig::default()
        };
        base.leader_election = LeaderElectionConfig {
            rotation_slack: DEMO_ROTATION_SLACK,
        };
        // the runtime retransmits; the network repeats nothing
        base.repeater = None;
        Self {
            base,
            quantum: QuantumSection::default(),
            proposal_key: 0,
            has_rpc: false,
        }
    }

    pub fn quantum_config(&self) -> QuantumConfig {
        let delta = self.base.cadence.delta;
        let mut config = QuantumConfig::with_delta(delta);
        if let Some(ms) = self.quantum.retransmit_interval {
            config.retransmit_interval = TimestampDelta::from_millis(ms);
            config.retransmit_backoff_limit =
                config.retransmit_interval * RETRANSMIT_BACKOFF_FACTOR;
        }
        if let Some(ms) = self.quantum.retransmit_backoff_limit {
            config.retransmit_backoff_limit = TimestampDelta::from_millis(ms);
        }
        if let Some(ms) = self.quantum.decode_grace {
            config.decode_grace = TimestampDelta::from_millis(ms);
        }
        config.coda_timeout_deltas = self.quantum.coda_timeout_deltas;
        config.release_chunks = match self.quantum.release_chunks {
            ReleaseChunksKind::Vote => ReleaseChunks::Vote,
            ReleaseChunksKind::Receipt => ReleaseChunks::Receipt,
        };
        config.early_vote = self.quantum.early_vote;
        config
    }

    // the slot schedule: deadlines from base.genesis_deadline every
    // cadence.slot_interval, opened `lead` before; the cadence window keys
    // (slots_per_window, sync_boundary_slots, lag_threshold) and [repeater]
    // are not used
    pub fn schedule_config(&self) -> ScheduleConfig {
        let base = &self.base;
        let section = &self.quantum.schedule;
        let quantum = self.quantum_config();
        let lead = match section.lead {
            Some(ms) => TimestampDelta::from_millis(ms),
            None => self.default_lead(),
        };
        let concurrency = section.concurrency.and_then(std::num::NonZeroU64::new);
        let mut config = ScheduleConfig::with_lead(
            base.genesis_deadline,
            base.cadence.slot_interval,
            &quantum,
            base.validators.len(),
            lead,
            concurrency,
        );
        let ms = TimestampDelta::from_millis;
        config.clock_skew = self.clock_skew();
        if let Some(interval) = section.status_interval {
            config.status_interval = ms(interval);
        }
        if let Some(interval) = section.serve_interval {
            config.serve_interval = ms(interval);
        }
        if let Some(window) = section.serve_window {
            config.serve_window = window;
            config.limits.finalized_per_sender = (2 * window) as usize;
            config.limits.window = window;
        }
        if let Some(lag) = section.status_lag {
            config.status_lag = Some(ms(lag));
        }
        if section.status_always {
            config.status_lag = None;
        }
        if let Some(delay) = section.serve_delay {
            config.serve_delay = ms(delay);
        }
        if let Some(repeats) = section.finalized_repeats {
            config.finalized_repeats = repeats;
        }
        if let Some(retention) = section.finalized_retention {
            config.finalized_retention = retention;
        } else {
            config.finalized_retention = config.finalized_retention.max(config.serve_window);
        }
        config
    }

    // the bound on the clock difference of two correct validators
    fn clock_skew(&self) -> TimestampDelta {
        let section = &self.quantum.schedule;
        section
            .clock_skew
            .map_or(self.base.cadence.delta, TimestampDelta::from_millis)
    }

    // max(Δ, L + clock_skew): a proposer whose clock runs ahead seals up to
    // the skew earlier than L before the deadline by its peers' clocks; a
    // peer whose slot is not open yet drops the chunks (DA keeps no slot it
    // has not opened) and votes ⊥ on the lane
    fn default_lead(&self) -> TimestampDelta {
        let base = &self.base;
        base.cadence
            .delta
            .max(base.proposal.propose_before_deadline + self.clock_skew())
    }

    // DA keeps a closed slot's proposals (and serves their chunks) this
    // many slots below the cap: at least `[da] completed_slot_retention`,
    // and never less than the schedule's `finalized_retention`, so a peer
    // that can serve a slot's Finalized can serve its payloads too (FS-23).
    // Memory: about 4.3 x the committed payload bytes per retained slot
    // (the d33 encoding, redundancy 3 x 1.1, plus the decoded message)
    pub fn da_retention(&self) -> u64 {
        let finalized = self.schedule_config().finalized_retention;
        self.base.da.completed_slot_retention.max(finalized)
    }

    pub fn validate(&self) -> Result<(), PqConfigError> {
        self.base.validate().map_err(invalid)?;
        self.quantum_config().validate().map_err(invalid)?;
        if self.quantum.schedule.concurrency == Some(0) {
            return Err(invalid("quantum.schedule.concurrency must be positive"));
        }
        let schedule = self.schedule_config();
        schedule
            .validate()
            .map_err(|e| invalid(format!("quantum.schedule: {e}")))?;
        // the planner seals at deadline - propose_before_deadline: the slot
        // must be open by then
        let seal = self.base.proposal.propose_before_deadline;
        if schedule.schedule.lead < seal {
            return Err(invalid(format!(
                "quantum.schedule.lead {} ms is below proposal.propose_before_deadline {} ms",
                schedule.schedule.lead.as_nanos() / 1_000_000,
                seal.as_nanos() / 1_000_000
            )));
        }
        // a peer whose clock runs ahead by up to the skew seals before a
        // slot opened only L before the deadline is open here
        if schedule.schedule.lead < seal + schedule.clock_skew {
            tracing::warn!(
                lead_ms = schedule.schedule.lead.as_nanos() / 1_000_000,
                "quantum.schedule.lead is below proposal.propose_before_deadline + clock_skew: \
                 chunks of a proposer whose clock runs ahead can arrive before the slot opens"
            );
        }
        // FS-18: below lead + Δ a slot halting at its deadline (an empty
        // one) opens its successor B slots on too late to seal in it: once
        // a slot is empty every later one is
        let reach = u128::from(schedule.schedule.slot_interval.as_nanos())
            * u128::from(schedule.concurrency.get());
        let need = (schedule.schedule.lead + self.base.cadence.delta).as_nanos();
        if reach < u128::from(need) {
            tracing::warn!(
                concurrency = schedule.concurrency.get(),
                "quantum.schedule.concurrency * slot_interval is below lead + delta: \
                 slots after an empty one open too late for proposals"
            );
        }
        if self.base.repeater.is_some() {
            tracing::warn!("[repeater] is ignored: the fixed-schedule runtime retransmits");
        }
        let stakes: HashSet<u64> = self.base.validators.iter().map(|v| v.stake).collect();
        if stakes.len() != 1 {
            return Err(invalid("every validator must have the same stake"));
        }
        if self.has_rpc && self.base.proposal.source != SourceKind::Mempool {
            return Err(invalid("[rpc] needs [proposal] source = \"mempool\""));
        }
        let lanes = self.base.proposal.num_lanes;
        if !(1..=MAX_PROPOSER_SET_SIZE).contains(&lanes) {
            return Err(invalid(format!(
                "proposal.num_lanes {lanes} must be in 1..={MAX_PROPOSER_SET_SIZE}"
            )));
        }
        // monad-pq-da encodes d33 only
        if self.base.proposal.encoding_scheme != McpProposalScheme::D33 {
            return Err(invalid("proposal.encoding_scheme must be \"d33\""));
        }
        self.check_every_validator_owed()?;
        self.check_message_sizes()?;
        self.check_signature_keys()?;
        if self.quantum.evidence_retention_slots == 0 {
            return Err(invalid("quantum.evidence_retention_slots must be positive"));
        }
        if self.quantum.committed_retention_slots == 0 {
            return Err(invalid(
                "quantum.committed_retention_slots must be positive",
            ));
        }

        let proposal = &self.base.proposal;
        let lead = proposal.propose_before_deadline.as_nanos();
        let floor = lead.saturating_sub(TimestampDelta::from_millis(10).as_nanos());
        if proposal.withhold_before_deadline.as_nanos() < floor {
            tracing::warn!(
                withhold_ms = proposal.withhold_before_deadline.as_nanos() / 1_000_000,
                propose_ms = lead / 1_000_000,
                "withhold_before_deadline below propose_before_deadline - 10 may split late seals"
            );
        }
        if self.base.validators.len().is_multiple_of(3) {
            tracing::warn!(
                n = self.base.validators.len(),
                "n divisible by 3: f+1 holders do not guarantee decoding"
            );
        }
        Ok(())
    }

    // stub signatures send one frame per message, ml-dsa-44 fragments
    fn check_message_sizes(&self) -> Result<(), PqConfigError> {
        let k = self.base.proposal.num_lanes;
        match self.quantum.signature {
            SignatureKind::Stub => {
                let sig_len = self.quantum.stub_signature_len;
                if let Some((kind, len)) = wire::first_misfit(k, sig_len) {
                    return Err(invalid(format!(
                        "a {kind} of {len} bytes exceeds the {MAX_PAYLOAD_LEN}-byte frame at num_lanes {k} and stub_signature_len {sig_len}; stub signatures do not fragment"
                    )));
                }
            }
            SignatureKind::MlDsa44 => {
                if let Some((kind, len)) = wire::first_unfragmentable(k, ML_DSA_44_SIGNATURE_LEN) {
                    return Err(invalid(format!(
                        "a {kind} of {len} bytes exceeds the {MAX_MESSAGE_LEN}-byte fragmented message at num_lanes {k}"
                    )));
                }
            }
        }
        if let Some(len) = wire::finalized_misfit(k) {
            return Err(invalid(format!(
                "a finalized of {len} bytes exceeds the {MAX_PAYLOAD_LEN}-byte frame at num_lanes {k}; Finalized is served one frame per slot"
            )));
        }
        Ok(())
    }

    // the listed keys, without reading the secret key file
    fn check_signature_keys(&self) -> Result<(), PqConfigError> {
        let quantum = &self.quantum;
        let listed = !quantum.validators.is_empty();
        match quantum.signature {
            SignatureKind::Stub if quantum.secret_key_file.is_some() || listed => Err(invalid(
                "quantum.secret_key_file and [[quantum.validators]] need signature = \"ml-dsa-44\"",
            )),
            SignatureKind::Stub => Ok(()),
            SignatureKind::MlDsa44 if quantum.secret_key_file.is_some() != listed => Err(invalid(
                "ml-dsa-44 needs both quantum.secret_key_file and [[quantum.validators]], or neither for keys derived from node ids",
            )),
            SignatureKind::MlDsa44 if listed => self.ml_dsa_public_keys().map(|_| ()),
            SignatureKind::MlDsa44 => Ok(()),
        }
    }

    // exactly one valid key per validator
    fn ml_dsa_public_keys(&self) -> Result<Vec<(NodeId, MlDsa44PublicKey)>, PqConfigError> {
        let validators: BTreeSet<NodeId> = self.base.validators.iter().map(|v| v.node_id).collect();
        let mut seen = BTreeSet::new();
        let mut keys = Vec::with_capacity(self.quantum.validators.len());
        for listed in &self.quantum.validators {
            let id = NodeId::dummy(listed.node_id);
            if !validators.contains(&id) {
                return Err(invalid(format!(
                    "quantum.validators lists {} outside [[validators]]",
                    listed.node_id
                )));
            }
            if !seen.insert(id) {
                return Err(invalid(format!(
                    "quantum.validators lists {} twice",
                    listed.node_id
                )));
            }
            let key = hex::decode(listed.public_key.trim())
                .ok()
                .and_then(|bytes| MlDsa44PublicKey::from_bytes(&bytes))
                .ok_or_else(|| {
                    invalid(format!(
                        "quantum.validators {}: public_key is not a hex ML-DSA-44 key",
                        listed.node_id
                    ))
                })?;
            keys.push((id, key));
        }
        if let Some(missing) = validators.iter().find(|id| !seen.contains(id)) {
            return Err(invalid(format!(
                "quantum.validators has no key for {}",
                u64::from(*missing)
            )));
        }
        Ok(keys)
    }

    fn signature_scheme(
        &self,
        self_id: NodeId,
    ) -> Result<(Arc<dyn PqSigner>, Arc<dyn PqVerifier>), PqConfigError> {
        if self.quantum.signature == SignatureKind::Stub {
            let scheme = StubPq::new(self.quantum.stub_signature_len);
            return Ok((Arc::new(scheme.signer(self_id)), Arc::new(scheme)));
        }
        let Some(path) = &self.quantum.secret_key_file else {
            tracing::warn!("ml-dsa-44 keys derived from node ids: for test networks only");
            let validators = self.base.validators.iter().map(|v| v.node_id);
            let verifier = MlDsa44Verifier::dev(validators);
            return Ok((Arc::new(MlDsa44Signer::dev(self_id)), Arc::new(verifier)));
        };
        let signer = MlDsa44Signer::from_seed(&load_ml_dsa_seed(path)?);
        let verifier = MlDsa44Verifier::new(self.ml_dsa_public_keys()?);
        if verifier.public_key(&self_id) != Some(&signer.public_key()) {
            return Err(invalid(format!(
                "{} is not the secret key of node {}'s listed public key",
                path.display(),
                u64::from(self_id)
            )));
        }
        Ok((Arc::new(signer), Arc::new(verifier)))
    }

    pub fn slot_wire(&self) -> Box<dyn SlotWire> {
        match self.quantum.signature {
            SignatureKind::Stub => Box::<Unfragmented>::default(),
            SignatureKind::MlDsa44 => {
                let ttl = self.base.cadence.delta.as_nanos().saturating_mul(2);
                let ttl = TimestampDelta::from_nanos(ttl);
                let first_id = wire::boot_msg_id(self.base.seed);
                Box::new(Fragmenting::starting_at(ttl, first_id))
            }
        }
    }

    // §4.2: with equal stake every validator holds a chunk of every
    // proposal, or the early vote waits on chunks that never come
    fn check_every_validator_owed(&self) -> Result<(), PqConfigError> {
        let handle = self.epoch_handle()?;
        let proposal = Proposal {
            slot: Slot(0),
            lane: Lane::new_unchecked(0),
            payload: Bytes::from_static(&[0]),
        };
        for author in &self.base.validators {
            let mut da = self.da_context(&handle)?;
            da.self_id = author.node_id;
            let mut authored = AuthoredProposal::build(ProposalScheme::D33, &da, &proposal, 0)
                .ok_or_else(|| invalid("the d33 scheme cannot encode a proposal"))?;
            for validator in &self.base.validators {
                if validator.node_id == author.node_id {
                    continue;
                }
                let owned = authored
                    .split_off(&validator.node_id)
                    .map_or(0, |envelope| envelope.num_chunks());
                if owned == 0 {
                    return Err(invalid(format!(
                        "validator {} owns no d33 chunk of {}'s proposals",
                        u64::from(validator.node_id),
                        u64::from(author.node_id)
                    )));
                }
            }
        }
        Ok(())
    }

    // the one epoch: the config's validators under its proposer schedule
    fn epoch_handle(&self) -> Result<EpochHandle, PqConfigError> {
        let manager = self
            .base
            .epoch_manager()
            .map_err(|e| invalid(format!("{e:?}")))?;
        Ok(manager.genesis())
    }

    // the base credential, with the proposal key read from the file
    pub fn credential(&self) -> NodeCredential {
        let key = ProposalKeyPair::dummy(NodeId::dummy(self.proposal_key));
        NodeCredential {
            proposal_key: Arc::new(key),
            ..self.base.credential()
        }
    }

    fn da_context(&self, handle: &EpochHandle) -> Result<da::DAContext, PqConfigError> {
        let credential = self.credential();
        let validator_data = handle
            .validators_at(Slot::FIRST)
            .map_err(|_| invalid("no validators at the first slot"))?;
        Ok(da::DAContext {
            self_id: credential.node_id,
            key_pair: credential.proposal_key,
            validator_data,
        })
    }

    // client txs are pooled only by a node sealing the next
    // FORWARD_HORIZON_SLOTS slots a forward could still reach
    pub fn forward_config(&self) -> ForwardConfig {
        ForwardConfig {
            slot_interval: self.base.cadence.slot_interval,
            lead: self.base.proposal.propose_before_deadline,
            transit: self.base.cadence.delta,
            horizon_slots: FORWARD_HORIZON_SLOTS,
            memory: self.base.mempool.recent_txs,
            committed_retention_slots: self.quantum.committed_retention_slots,
        }
    }

    // the scheme our proposals go to DA under; validate admits d33 only
    pub fn proposal_scheme(&self) -> ProposalScheme {
        ProposalScheme::D33
    }

    pub fn epoch(&self) -> Result<PqEpoch, PqConfigError> {
        let handle = self.epoch_handle()?;
        let credential = self.credential();
        let da = self.da_context(&handle)?;
        let (signer, verifier) = self.signature_scheme(credential.node_id)?;
        let context = QuantumContext::new(
            credential.node_id,
            signer,
            verifier,
            da.validator_data.clone(),
            Arc::new(da::validate_header),
        )
        .map_err(invalid)?;
        Ok(PqEpoch {
            handle,
            credential,
            da,
            context,
        })
    }

    // what every slot instance shares
    pub fn slot_config(&self, context: QuantumContext) -> PqSlotConfig {
        PqSlotConfig::new(self.quantum_config(), context)
    }

    pub fn evidence_dir(&self) -> Option<PathBuf> {
        self.quantum
            .evidence
            .then(|| self.base.ledger.dir.join("evidence"))
    }
}

/// An ML-DSA-44 secret key file: the 32-byte FIPS 204 seed in hex.
pub fn load_ml_dsa_seed(path: &Path) -> Result<[u8; ML_DSA_SEED_LEN], PqConfigError> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| invalid(format!("read {}: {error}", path.display())))?;
    hex::decode(text.trim())
        .ok()
        .and_then(|bytes| <[u8; ML_DSA_SEED_LEN]>::try_from(bytes).ok())
        .ok_or_else(|| {
            invalid(format!(
                "{} must hold a {ML_DSA_SEED_LEN}-byte hex seed",
                path.display()
            ))
        })
}

#[cfg(test)]
mod tests {
    use monad_mcp_rpc::config::RpcSection;

    use super::*;

    const EXAMPLE: &str = include_str!("../config.example.toml");

    #[test]
    fn the_example_config_parses_and_validates() {
        let config = PqNodeConfig::parse(EXAMPLE).unwrap();
        config.validate().unwrap();
        assert_eq!(config.base.proposal.source, SourceKind::Mempool);
        assert_eq!(config.base.cadence.delta, TimestampDelta::from_millis(50));
        assert_eq!(
            config.base.proposal.withhold_before_deadline,
            TimestampDelta::from_millis(90)
        );
        let quantum = config.quantum_config();
        assert_eq!(quantum.decode_grace, TimestampDelta::from_millis(25));
        assert_eq!(quantum.retransmit_interval, TimestampDelta::from_millis(50));
        assert_eq!(config.quantum.ledger_proof, LedgerProof::PathVotes);
        config.epoch().unwrap();
    }

    // §5.1: the unchanged rpc parses the node file as NodeConfig and its
    // own [rpc] table separately; both ignore [quantum]
    #[test]
    fn the_example_config_is_a_node_config() {
        let text = format!("{EXAMPLE}\n[rpc]\nlead_margin_ms = 50\n");
        let node: NodeConfig = toml::from_str(&text).unwrap();
        node.validate().unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.toml");
        std::fs::write(&path, &text).unwrap();
        let mut rpc = RpcSection::parse(&text).unwrap();
        assert_eq!(rpc.lead_margin_ms, Some(50));
        rpc.node_config = Some(path);
        let rpc = rpc.build().unwrap();
        assert_eq!(rpc.node_id, node.node_id);
        assert_eq!(rpc.ledger_dir, node.ledger.dir);

        let config = PqNodeConfig::parse(&text).unwrap();
        assert!(config.has_rpc);
        config.validate().unwrap();
    }

    #[test]
    fn an_unknown_quantum_key_is_rejected() {
        let text = format!("{EXAMPLE}\n[quantum]\nearly = true\n");
        assert!(PqNodeConfig::parse(&text).is_err());
    }

    #[test]
    fn the_quantum_table_overrides_the_defaults() {
        assert!(QuantumSection::default().early_vote);
        let mut config = PqNodeConfig::parse(EXAMPLE).unwrap();
        assert!(config.quantum_config().early_vote);
        config.quantum.retransmit_interval = Some(30);
        config.quantum.decode_grace = Some(10);
        config.quantum.release_chunks = ReleaseChunksKind::Receipt;
        config.quantum.early_vote = false;
        let quantum = config.quantum_config();
        assert_eq!(quantum.retransmit_interval, TimestampDelta::from_millis(30));
        assert_eq!(
            quantum.retransmit_backoff_limit,
            TimestampDelta::from_millis(60)
        );
        assert_eq!(quantum.decode_grace, TimestampDelta::from_millis(10));
        assert_eq!(quantum.release_chunks, ReleaseChunks::Receipt);
        assert!(!quantum.early_vote);
    }

    #[test]
    fn the_pq_checks_reject_bad_configs() {
        let base = || PqNodeConfig::parse(EXAMPLE).unwrap();

        let mut config = base();
        config.quantum.decode_grace = Some(26);
        assert!(config.validate().is_err());

        let mut config = base();
        config.has_rpc = true;
        config.base.proposal.source = SourceKind::Random;
        assert!(config.validate().is_err());

        let mut config = base();
        config.quantum.evidence_retention_slots = 0;
        assert!(config.validate().is_err());

        let mut config = base();
        config.quantum.committed_retention_slots = 0;
        assert!(config.validate().is_err());
    }

    // the slot must be open when the planner seals
    #[test]
    fn the_schedule_lead_covers_the_seal() {
        let mut config = PqNodeConfig::parse(EXAMPLE).unwrap();
        let seal = config.base.proposal.propose_before_deadline;
        let delta = config.base.cadence.delta;
        config.quantum.schedule.lead = None;
        assert_eq!(
            config.schedule_config().schedule.lead,
            (seal + delta).max(delta)
        );
        config.quantum.schedule.clock_skew = Some(5);
        assert_eq!(
            config.schedule_config().schedule.lead,
            (seal + TimestampDelta::from_millis(5)).max(delta)
        );
        config.quantum.schedule.lead = Some(seal.as_nanos() / 1_000_000 - 1);
        assert!(config.validate().is_err());
        config.quantum.schedule.lead = Some(seal.as_nanos() / 1_000_000);
        config.validate().unwrap();
        config.quantum.schedule.concurrency = Some(0);
        assert!(config.validate().is_err());
        config.quantum.schedule.concurrency = Some(4);
        config.validate().unwrap();
        assert_eq!(config.schedule_config().concurrency.get(), 4);
        assert_eq!(config.schedule_config().serve_window, 1_024);
        config.quantum.schedule.serve_window = Some(7);
        assert!(config.validate().is_err(), "W below 2B");
    }

    // FS-23: a peer that serves a slot's Finalized keeps its payloads
    #[test]
    fn da_retention_covers_the_finalized_retention() {
        let mut config = PqNodeConfig::parse(EXAMPLE).unwrap();
        assert_eq!(config.da_retention(), 4_096);
        config.quantum.schedule.finalized_retention = Some(2_000);
        assert_eq!(config.da_retention(), 2_000);
        config.base.da.completed_slot_retention = 5_000;
        assert_eq!(config.da_retention(), 5_000);
    }

    #[test]
    fn slot_messages_that_cannot_fit_a_frame_are_rejected() {
        let mut config = PqNodeConfig::parse(EXAMPLE).unwrap();
        config.quantum.stub_signature_len = 2420;
        assert!(config.validate().is_err());

        // more lanes than a slot has are rejected before any size check
        let mut config = PqNodeConfig::parse(EXAMPLE).unwrap();
        config.base.proposal.num_lanes = MAX_PROPOSER_SET_SIZE + 1;
        let error = config.validate().unwrap_err().0;
        assert!(error.contains("num_lanes"), "{error}");
        config.base.proposal.num_lanes = 64;
        let error = config.check_message_sizes().unwrap_err().0;
        assert!(error.contains("stub signatures do not fragment"), "{error}");
    }

    // [quantum] is the example's last table: `extra` may add key tables
    fn ml_dsa(extra: &str) -> Result<PqNodeConfig, PqConfigError> {
        let text = EXAMPLE.replace("signature = \"stub\"", "signature = \"ml-dsa-44\"");
        let config = PqNodeConfig::parse(&format!("{text}{extra}"))?;
        config.validate()?;
        Ok(config)
    }

    fn key_table(id: u64, key: &MlDsa44PublicKey) -> String {
        format!(
            "\n[[quantum.validators]]\nnode_id = {id}\npublic_key = \"{}\"\n",
            hex::encode(key.to_bytes())
        )
    }

    // stubs default; ml-dsa-44 messages take more than one frame and pass
    #[test]
    fn ml_dsa_44_dev_keys_validate_and_fragment() {
        assert_eq!(
            PqNodeConfig::parse(EXAMPLE).unwrap().quantum.signature,
            SignatureKind::Stub
        );
        let mut config = ml_dsa("").unwrap();
        assert_eq!(config.quantum.signature, SignatureKind::MlDsa44);
        assert!(wire::first_misfit(5, ML_DSA_44_SIGNATURE_LEN).is_some());
        let epoch = config.epoch().unwrap();
        assert_eq!(
            epoch.context.verifier.max_sig_len(),
            ML_DSA_44_SIGNATURE_LEN
        );

        // the size check alone: num_lanes is capped at MAX_PROPOSER_SET_SIZE.
        // Votes fragment, but Finalized must fit one frame for the repeater.
        let widest = (1..=64)
            .take_while(|k| wire::finalized_misfit(*k).is_none())
            .last()
            .unwrap();
        assert!((MAX_PROPOSER_SET_SIZE..64).contains(&widest), "{widest}");
        config.base.proposal.num_lanes = widest;
        config.check_message_sizes().unwrap();
        config.base.proposal.num_lanes = widest + 1;
        let error = config.check_message_sizes().unwrap_err().0;
        assert!(error.contains("a finalized of"), "{error}");
        config.base.proposal.num_lanes = 400;
        let error = config.check_message_sizes().unwrap_err().0;
        assert!(error.contains("fragmented message"), "{error}");
    }

    #[test]
    fn ml_dsa_44_keys_load_from_a_seed_file() {
        let dir = tempfile::tempdir().unwrap();
        let seed = [3u8; ML_DSA_SEED_LEN];
        let path = dir.path().join("node.key");
        std::fs::write(&path, format!("{}\n", hex::encode(seed))).unwrap();
        let own = MlDsa44Signer::from_seed(&seed).public_key();
        let file = format!("secret_key_file = \"{}\"", path.display());

        let config = ml_dsa(&format!("{file}{}", key_table(0, &own))).unwrap();
        let epoch = config.epoch().unwrap();
        let sig = epoch.context.signer.sign(b"m");
        assert!(epoch.context.verifier.verify(NodeId::dummy(0), b"m", &sig));

        // the listed key is not the file's
        let other = MlDsa44Signer::dev(NodeId::dummy(0)).public_key();
        let config = ml_dsa(&format!("{file}{}", key_table(0, &other))).unwrap();
        assert!(config.epoch().is_err());

        // a file that is not a seed
        std::fs::write(&path, "abcd").unwrap();
        let config = ml_dsa(&format!("{file}{}", key_table(0, &own))).unwrap();
        assert!(config.epoch().is_err());
        assert!(load_ml_dsa_seed(&dir.path().join("absent")).is_err());
    }

    #[test]
    fn ml_dsa_44_key_lists_are_checked() {
        let key = MlDsa44Signer::dev(NodeId::dummy(0)).public_key();
        let file = "secret_key_file = \"/unused\"";
        // only one of the two
        assert!(ml_dsa(file).is_err());
        assert!(ml_dsa(&key_table(0, &key)).is_err());
        // a key outside the set, twice, or malformed
        assert!(ml_dsa(&format!("{file}{}", key_table(1, &key))).is_err());
        let twice = format!("{file}{}{}", key_table(0, &key), key_table(0, &key));
        assert!(ml_dsa(&twice).is_err());
        let malformed =
            format!("{file}\n[[quantum.validators]]\nnode_id = 0\npublic_key = \"00\"\n");
        assert!(ml_dsa(&malformed).is_err());
        assert!(ml_dsa(&format!("{file}{}", key_table(0, &key))).is_ok());

        // the keys need ml-dsa-44
        let text = format!("{EXAMPLE}{}", key_table(0, &key));
        let config = PqNodeConfig::parse(&text).unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn unequal_stakes_are_rejected() {
        let mut config = PqNodeConfig::parse(EXAMPLE).unwrap();
        let mut second = toml::from_str::<NodeConfig>(EXAMPLE).unwrap().validators;
        let mut extra = second.remove(0);
        extra.node_id = NodeId::dummy(1);
        extra.stake = 2;
        config.base.validators.push(extra);
        assert!(config.validate().is_err());
    }

    #[test]
    fn the_single_node_config_validates() {
        let config = PqNodeConfig::single_node(9300, Timestamp::from_millis(0), "/tmp/unused");
        config.validate().unwrap();
        assert_eq!(config.base.proposal.source, SourceKind::Mempool);
    }
}
