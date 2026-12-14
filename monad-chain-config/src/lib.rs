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

use execution_revision::MonadExecutionRevision;
use monad_types::{Epoch, Round, SeqNum};
use revision::{
    ChainParams, ChainRevision, MockChainRevision, MonadChainRevision, CHAIN_PARAMS_LATEST,
};
use serde::Deserialize;
use staking_config::{
    MonadStakingConfig, MONAD_DEVNET_STAKING_CONFIG, MONAD_MAINNET_STAKING_CONFIG,
    MONAD_TESTNET_STAKING_CONFIG,
};
use thiserror::Error;
use tracing::{info, warn};

pub mod execution_revision;
pub mod revision;
mod staking_config;

/// CHAIN_ID
pub const ETHEREUM_MAINNET_CHAIN_ID: u64 = 1;
pub const MONAD_MAINNET_CHAIN_ID: u64 = 143;
pub const MONAD_TESTNET_CHAIN_ID: u64 = 10143;
pub const MONAD_DEVNET_CHAIN_ID: u64 = 20143;
// Chain id used by hive: https://github.com/ethereum/execution-apis/blob/main/tests/genesis.json
pub const HIVE_CHAIN_ID: u64 = 3503995874084926;

pub trait ChainConfig<CR: ChainRevision>: Copy + Clone {
    fn chain_id(&self) -> u64;
    fn get_epoch_length(&self) -> SeqNum;
    fn get_epoch_start_delay(&self) -> Round;
    fn get_staking_activation(&self) -> Epoch;
    fn get_block_reward_mon(&self, epoch: Epoch, round: Round) -> u64;
    fn get_chain_revision(&self, round: Round) -> CR;
    fn get_execution_chain_revision(&self, execution_timestamp_s: u64) -> MonadExecutionRevision;
}

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MonadChainConfig {
    pub chain_id: u64,
    pub epoch_length: SeqNum,
    pub epoch_start_delay: Round,

    pub v_0_7_0_activation: Round,
    pub v_0_8_0_activation: Round,
    pub v_0_10_0_activation: Round,
    pub v_0_11_0_activation: Round,
    pub v_0_12_0_activation: Round,

    pub staking_config: MonadStakingConfig,

    pub execution_v_one_activation: u64,
    pub execution_v_two_activation: u64,
    pub execution_v_four_activation: u64,
    /// Unix timestamp in seconds. An omitted schedule keeps the revision disabled.
    #[serde(default)]
    pub execution_v_next_activation: Option<u64>,
}

#[derive(Debug, Error)]
pub enum ChainConfigError {
    WrongOverrideChainId(u64),
    UnsupportedChainId(u64),
    VNextBeforeVFour { v_next: u64, v_four: u64 },
}

impl std::fmt::Display for ChainConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl MonadChainConfig {
    pub fn new(
        chain_id: u64,
        devnet_override: Option<MonadChainConfig>,
    ) -> Result<Self, ChainConfigError> {
        if chain_id == MONAD_MAINNET_CHAIN_ID {
            if devnet_override.is_some() {
                warn!("Ignoring chain config from file in mainnet");
            }
            Ok(MONAD_MAINNET_CHAIN_CONFIG)
        } else if chain_id == MONAD_TESTNET_CHAIN_ID {
            if devnet_override.is_some() {
                warn!("Ignoring chain config from file in testnet");
            }
            Ok(MONAD_TESTNET_CHAIN_CONFIG)
        } else if chain_id == MONAD_DEVNET_CHAIN_ID {
            let Some(override_config) = devnet_override else {
                info!("Using default devnet chain config");
                return Ok(MONAD_DEVNET_CHAIN_CONFIG);
            };

            if override_config.chain_id != MONAD_DEVNET_CHAIN_ID {
                return Err(ChainConfigError::WrongOverrideChainId(
                    override_config.chain_id,
                ));
            }
            if let Some(v_next) = override_config.execution_v_next_activation {
                let v_four = override_config.execution_v_four_activation;
                if v_next < v_four {
                    return Err(ChainConfigError::VNextBeforeVFour { v_next, v_four });
                }
            }

            info!("Using override devnet chain config");
            Ok(override_config)
        } else if chain_id == HIVE_CHAIN_ID {
            if devnet_override.is_some() {
                warn!("Ignoring chain config from file in hive");
            }
            Ok(MONAD_HIVE_CHAIN_CONFIG)
        } else {
            Err(ChainConfigError::UnsupportedChainId(chain_id))
        }
    }
}

impl ChainConfig<MonadChainRevision> for MonadChainConfig {
    fn chain_id(&self) -> u64 {
        self.chain_id
    }

    fn get_epoch_length(&self) -> SeqNum {
        self.epoch_length
    }

    fn get_epoch_start_delay(&self) -> Round {
        self.epoch_start_delay
    }

    fn get_staking_activation(&self) -> Epoch {
        self.staking_config.get_staking_activation()
    }

    fn get_block_reward_mon(&self, epoch: Epoch, round: Round) -> u64 {
        self.staking_config.get_block_reward_mon(epoch, round)
    }

    #[allow(clippy::if_same_then_else)]
    fn get_chain_revision(&self, round: Round) -> MonadChainRevision {
        if round >= self.v_0_12_0_activation {
            MonadChainRevision::V_0_12_0
        } else if round >= self.v_0_11_0_activation {
            MonadChainRevision::V_0_11_0
        } else if round >= self.v_0_10_0_activation {
            MonadChainRevision::V_0_10_0
        } else if round >= self.v_0_8_0_activation {
            MonadChainRevision::V_0_8_0
        } else if round >= self.v_0_7_0_activation {
            MonadChainRevision::V_0_7_0
        } else {
            MonadChainRevision::V_0_7_0
        }
    }

    fn get_execution_chain_revision(&self, execution_timestamp_s: u64) -> MonadExecutionRevision {
        if self
            .execution_v_next_activation
            .is_some_and(|at| execution_timestamp_s >= at)
        {
            MonadExecutionRevision::V_NEXT
        } else if execution_timestamp_s >= self.execution_v_four_activation {
            MonadExecutionRevision::V_FOUR
        } else if execution_timestamp_s >= self.execution_v_two_activation {
            MonadExecutionRevision::V_TWO
        } else if execution_timestamp_s >= self.execution_v_one_activation {
            MonadExecutionRevision::V_ONE
        } else {
            MonadExecutionRevision::V_ZERO
        }
    }
}

const MONAD_DEVNET_CHAIN_CONFIG: MonadChainConfig = MonadChainConfig {
    chain_id: MONAD_DEVNET_CHAIN_ID,
    epoch_length: SeqNum(10_000),
    epoch_start_delay: Round(1_000),

    v_0_7_0_activation: Round::MIN,
    v_0_8_0_activation: Round::MIN,
    v_0_10_0_activation: Round::MIN,
    v_0_11_0_activation: Round::MIN,
    v_0_12_0_activation: Round::MIN,

    staking_config: MONAD_DEVNET_STAKING_CONFIG,

    execution_v_one_activation: 0,
    execution_v_two_activation: 0,
    execution_v_four_activation: 0,
    execution_v_next_activation: Some(0),
};

const MONAD_HIVE_CHAIN_CONFIG: MonadChainConfig = MonadChainConfig {
    chain_id: HIVE_CHAIN_ID,
    execution_v_next_activation: None,
    ..MONAD_DEVNET_CHAIN_CONFIG
};

const MONAD_TESTNET_CHAIN_CONFIG: MonadChainConfig = MonadChainConfig {
    chain_id: MONAD_TESTNET_CHAIN_ID,
    epoch_length: SeqNum(50_000),
    epoch_start_delay: Round(5_000),

    v_0_7_0_activation: Round::MIN,
    v_0_8_0_activation: Round::MIN,
    v_0_10_0_activation: Round::MIN,
    v_0_11_0_activation: Round::MIN,
    v_0_12_0_activation: Round(43_821_000),

    staking_config: MONAD_TESTNET_STAKING_CONFIG,

    execution_v_one_activation: 0,
    execution_v_two_activation: 0,
    execution_v_four_activation: 0,
    execution_v_next_activation: None,
};

// Mainnet uses latest version of testnet from genesis
const MONAD_MAINNET_CHAIN_CONFIG: MonadChainConfig = MonadChainConfig {
    chain_id: MONAD_MAINNET_CHAIN_ID,
    epoch_length: SeqNum(50_000),
    epoch_start_delay: Round(5_000),

    v_0_7_0_activation: Round::MIN,
    v_0_8_0_activation: Round::MIN,
    v_0_10_0_activation: Round(15_643_179), // 2025-08-13T13:30:00.000Z
    v_0_11_0_activation: Round(33_493_399), // Approx 2025-11-04T14:00:00.000Z
    v_0_12_0_activation: Round(89_758_000), // Approx 2026-07-23T14:30:00.000Z

    staking_config: MONAD_MAINNET_STAKING_CONFIG,

    execution_v_one_activation: 0,
    execution_v_two_activation: 0,
    execution_v_four_activation: 1762266600, // 2025-11-04T14:30:00.000Z
    execution_v_next_activation: None,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MockChainConfig {
    chain_id: u64,
    execution_revision: MonadExecutionRevision,
    chain_params: &'static ChainParams,
    epoch_length: SeqNum,
    epoch_start_delay: Round,
}

impl Default for MockChainConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl MockChainConfig {
    pub const DEFAULT: Self = Self {
        chain_id: 1337,
        execution_revision: MonadExecutionRevision::LATEST,
        chain_params: &CHAIN_PARAMS_LATEST,
        epoch_length: SeqNum::MAX,
        epoch_start_delay: Round::MAX,
    };

    pub const fn new(chain_params: &'static ChainParams) -> Self {
        Self {
            chain_params,
            ..Self::DEFAULT
        }
    }

    pub const fn new_with_epoch_params(
        chain_params: &'static ChainParams,
        epoch_length: SeqNum,
        epoch_start_delay: Round,
    ) -> Self {
        Self {
            chain_params,
            epoch_length,
            epoch_start_delay,
            ..Self::DEFAULT
        }
    }

    pub const fn with_execution_revision(mut self, revision: MonadExecutionRevision) -> Self {
        self.execution_revision = revision;
        self
    }

    pub const fn with_chain_id(mut self, chain_id: u64) -> Self {
        self.chain_id = chain_id;
        self
    }
}

impl ChainConfig<MockChainRevision> for MockChainConfig {
    fn chain_id(&self) -> u64 {
        self.chain_id
    }

    fn get_epoch_length(&self) -> SeqNum {
        self.epoch_length
    }

    fn get_epoch_start_delay(&self) -> Round {
        self.epoch_start_delay
    }

    fn get_staking_activation(&self) -> Epoch {
        Epoch::MAX
    }

    fn get_block_reward_mon(&self, _epoch: Epoch, _round: Round) -> u64 {
        0
    }

    fn get_chain_revision(&self, _round: Round) -> MockChainRevision {
        MockChainRevision {
            chain_params: self.chain_params,
        }
    }

    fn get_execution_chain_revision(&self, _execution_timestamp_s: u64) -> MonadExecutionRevision {
        self.execution_revision
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ChainConfigError, MonadChainConfig, HIVE_CHAIN_ID, MONAD_DEVNET_CHAIN_CONFIG,
        MONAD_DEVNET_CHAIN_ID, MONAD_MAINNET_CHAIN_ID, MONAD_TESTNET_CHAIN_ID,
    };

    #[test]
    fn legacy_devnet_override_keeps_native_transactions_disabled() {
        let config: MonadChainConfig = toml::from_str(
            r#"
            chain_id = 20143
            epoch_length = 10000
            epoch_start_delay = 1000
            v_0_7_0_activation = 0
            v_0_8_0_activation = 0
            v_0_10_0_activation = 0
            v_0_11_0_activation = 0
            v_0_12_0_activation = 0
            execution_v_one_activation = 0
            execution_v_two_activation = 0
            execution_v_four_activation = 0
            [staking_config]
            staking_activation = 2
            block_reward_v_one = { block_reward_activation = {Epoch = 2}, block_reward_mon = 10 }
            block_reward_v_two = { block_reward_activation = {Epoch = 2}, block_reward_mon = 10 }
        "#,
        )
        .unwrap();
        assert_eq!(
            MonadChainConfig::new(MONAD_DEVNET_CHAIN_ID, Some(config))
                .unwrap()
                .execution_v_next_activation,
            None
        );
    }

    #[test]
    fn devnet_override_requires_v_four_before_or_at_v_next() {
        let mut config = MONAD_DEVNET_CHAIN_CONFIG;
        config.execution_v_four_activation = 42;
        config.execution_v_next_activation = Some(41);
        assert!(matches!(
            MonadChainConfig::new(MONAD_DEVNET_CHAIN_ID, Some(config)),
            Err(ChainConfigError::VNextBeforeVFour {
                v_next: 41,
                v_four: 42
            })
        ));
        for activation in [None, Some(42), Some(43)] {
            config.execution_v_next_activation = activation;
            assert_eq!(
                MonadChainConfig::new(MONAD_DEVNET_CHAIN_ID, Some(config)).unwrap(),
                config
            );
        }
    }

    #[test]
    fn native_transactions_follow_the_execution_timestamp() {
        use super::{execution_revision::MonadExecutionRevision, ChainConfig};
        for id in [
            HIVE_CHAIN_ID,
            MONAD_MAINNET_CHAIN_ID,
            MONAD_TESTNET_CHAIN_ID,
        ] {
            let config = MonadChainConfig::new(id, None).unwrap();
            for time in [0, u64::MAX] {
                assert!(
                    !config
                        .get_execution_chain_revision(time)
                        .execution_chain_params()
                        .monad_tx_enabled
                );
            }
        }
        let mut devnet = MONAD_DEVNET_CHAIN_CONFIG;
        assert_eq!(
            devnet.get_execution_chain_revision(0),
            MonadExecutionRevision::V_NEXT
        );
        devnet.execution_v_next_activation = Some(42);
        assert_eq!(
            devnet.get_execution_chain_revision(41),
            MonadExecutionRevision::V_FOUR
        );
        assert_eq!(
            devnet.get_execution_chain_revision(42),
            MonadExecutionRevision::V_NEXT
        );
        assert!(
            !MonadExecutionRevision::LATEST
                .execution_chain_params()
                .monad_tx_enabled
        );
    }

    #[test]
    fn flex_auth_activates_with_native_transactions() {
        use super::execution_revision::MonadExecutionRevision;
        for revision in [
            MonadExecutionRevision::V_ZERO,
            MonadExecutionRevision::V_ONE,
            MonadExecutionRevision::V_TWO,
            MonadExecutionRevision::V_FOUR,
        ] {
            let params = revision.execution_chain_params();
            assert!(!params.flex_auth_enabled);
            assert!((0..=u8::MAX).all(|scheme_id| !params.flex_auth_scheme_active(scheme_id)));
        }
        let next = MonadExecutionRevision::V_NEXT.execution_chain_params();
        assert!(next.monad_tx_enabled && next.flex_auth_enabled);
        let active: Vec<u8> = (0..=u8::MAX)
            .filter(|&scheme_id| next.flex_auth_scheme_active(scheme_id))
            .collect();
        assert_eq!(active, [0x01, 0x02]);
    }

    #[test]
    fn new_accepts_supported_chain_ids() {
        assert_eq!(
            MonadChainConfig::new(MONAD_MAINNET_CHAIN_ID, None)
                .unwrap()
                .chain_id,
            MONAD_MAINNET_CHAIN_ID
        );
        assert_eq!(
            MonadChainConfig::new(MONAD_TESTNET_CHAIN_ID, None)
                .unwrap()
                .chain_id,
            MONAD_TESTNET_CHAIN_ID
        );
        assert_eq!(
            MonadChainConfig::new(MONAD_DEVNET_CHAIN_ID, None)
                .unwrap()
                .chain_id,
            MONAD_DEVNET_CHAIN_ID
        );
        assert_eq!(
            MonadChainConfig::new(HIVE_CHAIN_ID, None).unwrap().chain_id,
            HIVE_CHAIN_ID
        );
    }

    #[test]
    fn hive_uses_devnet_params_with_hive_chain_id() {
        let hive = MonadChainConfig::new(HIVE_CHAIN_ID, None).unwrap();

        assert_eq!(hive.chain_id, HIVE_CHAIN_ID);
        assert_eq!(hive.epoch_length, MONAD_DEVNET_CHAIN_CONFIG.epoch_length);
        assert_eq!(
            hive.epoch_start_delay,
            MONAD_DEVNET_CHAIN_CONFIG.epoch_start_delay
        );
        assert_eq!(
            hive.staking_config,
            MONAD_DEVNET_CHAIN_CONFIG.staking_config
        );
    }

    #[test]
    fn new_rejects_unsupported_chain_id() {
        assert!(matches!(
            MonadChainConfig::new(12345, None),
            Err(ChainConfigError::UnsupportedChainId(12345))
        ));
    }
}
