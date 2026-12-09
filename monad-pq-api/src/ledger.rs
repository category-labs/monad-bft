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

use alloy_rlp::{RlpDecodable, RlpEncodable};

use crate::{Slot, translation::ExecutionBlock};

pub enum LedgerInput {
    Block(ExecutionBlock),
    // from State Sync; the ledger emits an updated Executed once applied
    ApplyState(ExecStateData),
}

pub enum LedgerOutput {
    Executed(ExecState),
}

#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, RlpEncodable, RlpDecodable,
)]
pub struct StateRoot(pub [u8; 32]);

// "every slot strictly below cap is executed, giving state_root".
// deviation(F-execstate-cap): the page's `slot` is ambiguous between the last
// executed slot and the next one; a cap composes with CapAgreed/ExecAgreed.
#[derive(Clone, Copy, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable)]
pub struct ExecState {
    pub cap: Slot,
    pub state_root: StateRoot,
}

// placeholder: the trivial execution's whole state is its root, so a state
// copy is the ExecState itself
#[derive(Clone, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable)]
pub struct ExecStateData {
    pub state: ExecState,
}
