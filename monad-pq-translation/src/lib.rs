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

//! The translation of the Quantum Cadence validator, which the Ledger calls
//! on each block it executes.

use bytes::Bytes;
use monad_pq_api::{
    Lane, ProposalId, Slot,
    chain_sync::{BlockEntry, ChainHash},
};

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
    pub payload: Bytes,
}

/// placeholder: the identity merge; no decryption, no reordering. The
/// included lanes go to execution in lane order, excluded lanes are dropped.
pub fn translate(entry: BlockEntry) -> ExecutionBlock {
    let BlockEntry {
        slot,
        entries,
        proposals,
        chain_hash,
    } = entry;
    let lanes = entries
        .into_indexed_iter()
        .zip(proposals)
        .filter_map(|((lane, entry), payload)| {
            let pid = entry.pid()?;
            // a committed Included entry always decodes
            let payload = payload.expect("a block entry has the bytes of each included lane");
            Some(ExecutionLane { lane, pid, payload })
        })
        .collect();
    ExecutionBlock {
        slot,
        chain_hash,
        lanes,
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{Entry, Lanes};
    use monad_pq_test_util::pid;

    use super::*;

    #[test]
    fn the_included_lanes_go_to_execution_in_lane_order() {
        let entries = vec![
            Entry::Included(pid(1)),
            Entry::Excluded,
            Entry::Included(pid(3)),
        ];
        let entries = Lanes::from_vec(entries).unwrap();
        let proposals = vec![
            Some(Bytes::from_static(b"a")),
            None,
            Some(Bytes::from_static(b"c")),
        ];
        let proposals = Lanes::from_vec(proposals).unwrap();
        let entry = BlockEntry {
            slot: Slot(4),
            entries,
            proposals,
            chain_hash: ChainHash([7; 32]),
        };
        let block = translate(entry);
        assert_eq!(block.slot, Slot(4));
        assert_eq!(block.chain_hash, ChainHash([7; 32]));
        let lanes: Vec<(Lane, Bytes)> = block
            .lanes
            .into_iter()
            .map(|lane| (lane.lane, lane.payload))
            .collect();
        assert_eq!(
            lanes,
            vec![
                (Lane::new_unchecked(0), Bytes::from_static(b"a")),
                (Lane::new_unchecked(2), Bytes::from_static(b"c")),
            ]
        );
    }
}
