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

use std::sync::Arc;

use monad_mcp_cadence::stub::types::{HeaderAuth, ProposerSet};
use monad_mcp_common::{spec::ValidatorData as _, stub::ValidatorData};

use crate::{
    quorum::{Quorum, QuorumError},
    sig::{PqSigner, PqVerifier},
    types::{NodeId, Slot, TimestampDelta},
};

/// When this validator forwards its owned chunks (§4.4).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReleaseChunks {
    /// at its vote, the DA image of attaching chunks to the vote
    Vote,
    /// on the first DA event of the slot (paper §7 evaluation variant)
    Receipt,
}

/// Per-slot parameters, handed to every slot instance.
#[derive(Clone, Debug)]
pub struct QuantumConfig {
    pub delta: TimestampDelta,
    /// How long the path vote waits past `D + Δ` for an unresolved root
    /// with `f+1` positive votes before voting `⟨fallback, ⊥⟩` (D1).
    pub decode_grace: TimestampDelta,
    pub retransmit_interval: TimestampDelta,
    /// The longest gap between two retransmissions of a slot that makes no
    /// progress. A slot retransmits every `retransmit_interval` until
    /// [`RETRANSMIT_BACKOFF_AFTER`] firings pass without progress (a new
    /// vote, path vote or Finalized from a peer, or a new own broadcast),
    /// then doubles the gap up to this limit; progress resets it.
    /// `retransmit_interval` itself turns the backoff off.
    pub retransmit_backoff_limit: TimestampDelta,
    /// The Coda view timeout, in multiples of `delta`; the paper's proofs need at least 5.
    pub coda_timeout_deltas: u32,
    pub release_chunks: ReleaseChunks,
    /// Vote before `D` once every proposer's chunk arrived (Alg. 1, step 2).
    pub early_vote: bool,
}

/// Retransmissions at the base interval before a slot without progress
/// starts backing off.
pub const RETRANSMIT_BACKOFF_AFTER: u32 = 3;

/// The default `retransmit_backoff_limit`, in multiples of
/// `retransmit_interval`.
pub const RETRANSMIT_BACKOFF_FACTOR: usize = 2;

/// Alg. 2's view timeout, `5Δ`.
pub const MIN_CODA_TIMEOUT_DELTAS: u32 = 5;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ConfigError {
    DecodeGraceTooLong,
    ZeroRetransmitInterval,
    BackoffLimitBelowInterval,
    ShortCodaTimeout,
    Quorum(QuorumError),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DecodeGraceTooLong => write!(f, "decode_grace must be at most delta / 2"),
            Self::ZeroRetransmitInterval => write!(f, "retransmit_interval must be positive"),
            Self::BackoffLimitBelowInterval => write!(
                f,
                "retransmit_backoff_limit must be at least retransmit_interval"
            ),
            Self::ShortCodaTimeout => write!(
                f,
                "coda_timeout_deltas must be at least {MIN_CODA_TIMEOUT_DELTAS}"
            ),
            Self::Quorum(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ConfigError {}

impl QuantumConfig {
    /// The defaults of §8.3 for a given `delta`.
    pub fn with_delta(delta: TimestampDelta) -> Self {
        Self {
            delta,
            decode_grace: TimestampDelta::from_nanos(delta.as_nanos() / 2),
            retransmit_interval: delta,
            retransmit_backoff_limit: delta * RETRANSMIT_BACKOFF_FACTOR,
            coda_timeout_deltas: MIN_CODA_TIMEOUT_DELTAS,
            release_chunks: ReleaseChunks::Vote,
            early_vote: true,
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.decode_grace.as_nanos() > self.delta.as_nanos() / 2 {
            return Err(ConfigError::DecodeGraceTooLong);
        }
        if self.retransmit_interval == TimestampDelta::ZERO {
            return Err(ConfigError::ZeroRetransmitInterval);
        }
        if self.retransmit_backoff_limit < self.retransmit_interval {
            return Err(ConfigError::BackoffLimitBelowInterval);
        }
        if self.coda_timeout_deltas < MIN_CODA_TIMEOUT_DELTAS {
            return Err(ConfigError::ShortCodaTimeout);
        }
        Ok(())
    }

    pub fn coda_timeout(&self) -> TimestampDelta {
        self.delta * self.coda_timeout_deltas as usize
    }
}

/// State shared by every slot instance of a node.
///
/// The PQ prototype runs one epoch: the validators here are the epoch's,
/// and the proposers of each slot come from the epoch handle the slot
/// manager holds (see [`PqSlotConfig`]).
pub struct QuantumContext {
    pub node_id: NodeId,
    pub signer: Arc<dyn PqSigner>,
    pub verifier: Arc<dyn PqVerifier>,
    pub validator_data: Arc<ValidatorData>,
    pub header_auth: Arc<HeaderAuth>,
    quorum: Quorum,
    validators: Arc<[NodeId]>,
}

impl QuantumContext {
    /// Fails unless every validator has the same stake (D8).
    pub fn new(
        node_id: NodeId,
        signer: Arc<dyn PqSigner>,
        verifier: Arc<dyn PqVerifier>,
        validator_data: Arc<ValidatorData>,
        header_auth: Arc<HeaderAuth>,
    ) -> Result<Self, ConfigError> {
        let quorum = Quorum::from_validators(&validator_data).map_err(ConfigError::Quorum)?;
        let mut validators: Vec<NodeId> = validator_data
            .indices()
            .map(|index| *validator_data.node_id(index))
            .collect();
        // index order is an epoch's shuffle, not NodeId order
        validators.sort();
        let validators = validators.into();
        Ok(Self {
            node_id,
            signer,
            verifier,
            validator_data,
            header_auth,
            quorum,
            validators,
        })
    }

    pub fn quorum(&self) -> Quorum {
        self.quorum
    }

    /// The validators in their canonical (sorted) order.
    pub fn validators(&self) -> &Arc<[NodeId]> {
        &self.validators
    }
}

/// What every slot instance of a node shares: `SlotConsensus::Config`.
#[derive(Clone)]
pub struct PqSlotConfig {
    pub quantum: QuantumConfig,
    pub context: Arc<QuantumContext>,
}

impl PqSlotConfig {
    pub fn new(quantum: QuantumConfig, context: QuantumContext) -> Self {
        Self {
            quantum,
            context: Arc::new(context),
        }
    }
}

/// What one slot instance knows: `SlotConsensus::Context`.
pub struct PqSlotContext {
    pub slot: Slot,
    pub quantum: QuantumConfig,
    pub context: Arc<QuantumContext>,
    /// None: the epoch could not name the slot's proposers; the slot is inert
    pub proposers: Option<ProposerSet>,
    /// The fixed schedule (`docs/pq-fixed-schedule.md` §5): the instance's
    /// all-⊥ vote, all-fast-⊥ path vote and `Finalized(empty)`, cast at or
    /// after the deadline, travel in the runtime's range messages, not per
    /// slot ([`crate::slot::BotCast`]). False for a standalone instance.
    pub bot_in_ranges: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_validate() {
        let config = QuantumConfig::with_delta(TimestampDelta::from_millis(150));
        assert_eq!(config.decode_grace, TimestampDelta::from_millis(75));
        assert_eq!(config.coda_timeout(), TimestampDelta::from_millis(750));
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn invalid_configs_rejected() {
        let base = QuantumConfig::with_delta(TimestampDelta::from_millis(150));

        let mut config = base.clone();
        config.decode_grace = TimestampDelta::from_millis(76);
        assert_eq!(config.validate(), Err(ConfigError::DecodeGraceTooLong));

        let mut config = base.clone();
        config.retransmit_interval = TimestampDelta::ZERO;
        assert_eq!(config.validate(), Err(ConfigError::ZeroRetransmitInterval));

        let mut config = base.clone();
        config.retransmit_backoff_limit = TimestampDelta::from_millis(149);
        assert_eq!(
            config.validate(),
            Err(ConfigError::BackoffLimitBelowInterval)
        );

        let mut config = base;
        config.coda_timeout_deltas = MIN_CODA_TIMEOUT_DELTAS - 1;
        assert_eq!(config.validate(), Err(ConfigError::ShortCodaTimeout));
    }
}
