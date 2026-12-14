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

#[allow(non_camel_case_types)]
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone, Copy)]
pub enum MonadExecutionRevision {
    V_ZERO,
    V_ONE,
    V_TWO,
    V_FOUR,
    V_NEXT,
}

impl MonadExecutionRevision {
    pub const LATEST: Self = Self::V_FOUR;
}

impl MonadExecutionRevision {
    pub fn execution_chain_params(&self) -> &'static ExecutionChainParams {
        match &self {
            Self::V_ZERO => &EXECUTION_CHAIN_PARAMS_V_ZERO,
            Self::V_ONE => &EXECUTION_CHAIN_PARAMS_V_ONE,
            Self::V_TWO => &EXECUTION_CHAIN_PARAMS_V_TWO,
            Self::V_FOUR => &EXECUTION_CHAIN_PARAMS_V_FOUR,
            Self::V_NEXT => &EXECUTION_CHAIN_PARAMS_V_NEXT,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecutionChainParams {
    pub max_code_size: usize,
    pub prague_enabled: bool,
    pub monad_tx_enabled: bool,
    pub validate_system_txs: bool,
    /// Whether universal transactions (0x40) may declare SENDER and authenticate with
    /// FLEX_AUTH. Execution's `flex_auth_active()`.
    pub flex_auth_enabled: bool,
    /// The active FLEX_AUTH schemes, one bit per `scheme_id`. Execution's
    /// `flex_auth_schemes()`.
    pub flex_auth_schemes: u32,
}

/// ML-DSA-65 (`0x01`) and SLH-DSA-SHA2-128s (`0x02`), the schemes of flexible authentication
/// Level 1.
pub const FLEX_AUTH_SCHEMES_LEVEL_1: u32 = (1 << 0x01) | (1 << 0x02);

impl ExecutionChainParams {
    /// Whether FLEX_AUTH may use `scheme_id`.
    pub const fn flex_auth_scheme_active(&self, scheme_id: u8) -> bool {
        self.flex_auth_enabled && scheme_id < 32 && self.flex_auth_schemes & (1 << scheme_id) != 0
    }
}

const EXECUTION_CHAIN_PARAMS_V_ZERO: ExecutionChainParams = ExecutionChainParams {
    max_code_size: 24 * 1024,
    monad_tx_enabled: false,
    prague_enabled: false,
    validate_system_txs: false,
    flex_auth_enabled: false,
    flex_auth_schemes: 0,
};

const EXECUTION_CHAIN_PARAMS_V_ONE: ExecutionChainParams = ExecutionChainParams {
    max_code_size: 24 * 1024,
    monad_tx_enabled: false,
    prague_enabled: false,
    validate_system_txs: false,
    flex_auth_enabled: false,
    flex_auth_schemes: 0,
};

const EXECUTION_CHAIN_PARAMS_V_TWO: ExecutionChainParams = ExecutionChainParams {
    max_code_size: 128 * 1024,
    monad_tx_enabled: false,
    prague_enabled: false,
    validate_system_txs: false,
    flex_auth_enabled: false,
    flex_auth_schemes: 0,
};

const EXECUTION_CHAIN_PARAMS_V_FOUR: ExecutionChainParams = ExecutionChainParams {
    max_code_size: 128 * 1024,
    monad_tx_enabled: false,
    prague_enabled: true,
    validate_system_txs: true,
    flex_auth_enabled: false,
    flex_auth_schemes: 0,
};

const EXECUTION_CHAIN_PARAMS_V_NEXT: ExecutionChainParams = ExecutionChainParams {
    monad_tx_enabled: true,
    flex_auth_enabled: true,
    flex_auth_schemes: FLEX_AUTH_SCHEMES_LEVEL_1,
    ..EXECUTION_CHAIN_PARAMS_V_FOUR
};
