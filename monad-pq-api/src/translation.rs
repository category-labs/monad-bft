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

use bytes::Bytes;

use crate::{
    Lane, ProposalId, Slot,
    chain_sync::{BlockEntry, ChainHash},
};

pub enum TranslationInput {
    BlockEntry(BlockEntry),
}

pub enum TranslationOutput {
    Block(ExecutionBlock),
}

// placeholder: the identity merge keeps the included proposals in lane
// order, without decryption or reordering
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ExecutionBlock {
    pub slot: Slot,
    pub chain_hash: ChainHash,
    pub lanes: Vec<ExecutionLane>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ExecutionLane {
    pub lane: Lane,
    pub pid: ProposalId,
    // None: included by consensus but not a valid encoding
    pub payload: Option<Bytes>,
}
