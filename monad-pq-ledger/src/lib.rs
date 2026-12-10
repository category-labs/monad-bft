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

//! The Ledger of the Quantum Cadence validator, behind
//! `monad_pq_api::Component`.

use std::collections::{BTreeMap, VecDeque};

use monad_mcp_ledger::keccak256;
use monad_pq_api::{
    Component, PersistCommand, Slot, Timestamp,
    ledger::{ExecState, ExecStateData, LedgerInput, LedgerOutput, StateRoot},
    translation::ExecutionBlock,
};

#[derive(Clone, Debug)]
pub struct LedgerConfig {
    // blocks held above the next slot to execute, waiting for a gap to close
    pub max_pending_blocks: usize,
}

impl Default for LedgerConfig {
    fn default() -> Self {
        Self {
            max_pending_blocks: 1024,
        }
    }
}

/// placeholder: trivial execution. The state is its root, and executing
/// slot s gives root_s = keccak(root_{s-1} || chain_hash_s), root_{-1} the
/// default; payloads are not read. It does not write the on-disk ledger dir
/// (the node does).
pub struct Ledger {
    config: LedgerConfig,
    // None until slot 0 executes or a state is applied
    state: Option<ExecState>,
    pending: BTreeMap<Slot, ExecutionBlock>,
    outbox: VecDeque<LedgerOutput>,
    persists: Vec<PersistCommand<Slot, ExecState>>,
}

pub fn execute(root: StateRoot, block: &ExecutionBlock) -> StateRoot {
    StateRoot(keccak256(&[root.0, block.chain_hash.0].concat()))
}

impl Ledger {
    pub fn new(config: LedgerConfig) -> Self {
        Self {
            config,
            state: None,
            pending: BTreeMap::new(),
            outbox: VecDeque::new(),
            persists: Vec::new(),
        }
    }

    pub fn state(&self) -> Option<ExecState> {
        self.state
    }

    // the slot executed next
    fn next_slot(&self) -> Slot {
        self.state.map_or(Slot::FIRST, |state| {
            state.slot.checked_next().expect("slot overflow")
        })
    }

    fn on_block(&mut self, block: ExecutionBlock) {
        if block.slot < self.next_slot() {
            // executed already, or skipped by a state sync; a replay
            return;
        }
        self.pending.insert(block.slot, block);
        while self.pending.len() > self.config.max_pending_blocks {
            self.pending.pop_last();
        }
        self.drain();
    }

    fn drain(&mut self) {
        let mut executed = false;
        while let Some(block) = self.pending.remove(&self.next_slot()) {
            let root = self
                .state
                .map_or_else(StateRoot::default, |state| state.state_root);
            let state = ExecState {
                slot: block.slot,
                state_root: execute(root, &block),
                chain_hash: block.chain_hash,
            };
            self.state = Some(state);
            self.outbox.push_back(LedgerOutput::Executed(state));
            executed = true;
        }
        if executed {
            self.persist();
        }
    }

    fn apply(&mut self, data: ExecStateData) {
        if data.state.slot < self.next_slot() {
            return;
        }
        self.state = Some(data.state);
        self.pending = self.pending.split_off(&self.next_slot());
        self.outbox.push_back(LedgerOutput::Executed(data.state));
        self.persist();
        self.drain();
    }

    fn persist(&mut self) {
        let Some(state) = self.state else {
            return;
        };
        self.persists
            .push(PersistCommand::Persist(state.slot, state));
        self.persists
            .push(PersistCommand::Forget { below: state.slot });
    }
}

impl Component for Ledger {
    type Input = LedgerInput;
    type Output = LedgerOutput;
    type PersistK = Slot;
    type PersistV = ExecState;

    fn handle(&mut self, _now: Timestamp, input: LedgerInput) {
        match input {
            LedgerInput::Block(block) => self.on_block(block),
            LedgerInput::ApplyState(data) => self.apply(data),
        }
    }

    fn poll(&mut self) -> Option<LedgerOutput> {
        self.outbox.pop_front()
    }

    fn poll_persists(&mut self) -> Vec<PersistCommand<Slot, ExecState>> {
        std::mem::take(&mut self.persists)
    }

    fn recover(&mut self, _slot: Slot, state: ExecState) {
        if self.state.is_none_or(|current| state.slot >= current.slot) {
            self.state = Some(state);
        }
    }

    // re-announce the recovered state, for State Sync (which anchors Chain
    // Sync with it) and the node
    fn recovered(&mut self, _now: Timestamp) {
        if let Some(state) = self.state {
            self.outbox.push_back(LedgerOutput::Executed(state));
        }
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{chain_sync::ChainHash, persist::PersistStore};

    use super::*;

    fn block(slot: u64) -> ExecutionBlock {
        ExecutionBlock {
            slot: Slot(slot),
            chain_hash: ChainHash([slot as u8 + 1; 32]),
            lanes: Vec::new(),
        }
    }

    fn executed(ledger: &mut Ledger) -> Vec<ExecState> {
        std::iter::from_fn(|| ledger.poll())
            .map(|LedgerOutput::Executed(state)| state)
            .collect()
    }

    fn run(order: &[u64]) -> Vec<ExecState> {
        let mut ledger = Ledger::new(LedgerConfig::default());
        for slot in order {
            ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(*slot)));
        }
        executed(&mut ledger)
    }

    #[test]
    fn the_root_is_a_function_of_the_chain_hashes_in_order() {
        let in_order = run(&[0, 1, 2]);
        assert_eq!(in_order.len(), 3);
        // the last executed slot, inclusive, with its chain hash
        assert_eq!(in_order[0].slot, Slot(0));
        assert_eq!(in_order[2].slot, Slot(2));
        assert_eq!(in_order[2].chain_hash, block(2).chain_hash);
        // a gap holds execution, a replay is ignored
        assert_eq!(run(&[1, 0, 0, 2]), in_order);

        let mut root = StateRoot::default();
        for slot in 0..3 {
            root = execute(root, &block(slot));
        }
        assert_eq!(in_order[2].state_root, root);
        assert_ne!(in_order[1].state_root, in_order[2].state_root);
    }

    #[test]
    fn nothing_is_executed_before_slot_zero() {
        let mut ledger = Ledger::new(LedgerConfig::default());
        assert_eq!(ledger.state(), None);
        ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(1)));
        assert!(executed(&mut ledger).is_empty());
        assert!(ledger.poll_persists().is_empty());
        ledger.recovered(Timestamp::GENESIS);
        assert!(executed(&mut ledger).is_empty());
    }

    // State Sync's anchor: the applied state is at slot 5, execution goes on
    // at slot 6 and drops what lies below
    #[test]
    fn a_synced_state_skips_the_blocks_below_it() {
        let mut ledger = Ledger::new(LedgerConfig::default());
        for slot in [0, 3, 6] {
            ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(slot)));
        }
        executed(&mut ledger);
        let synced = ExecState {
            slot: Slot(5),
            state_root: StateRoot([9; 32]),
            chain_hash: ChainHash([6; 32]),
        };
        let data = ExecStateData { state: synced };
        ledger.handle(Timestamp::GENESIS, LedgerInput::ApplyState(data.clone()));
        let states = executed(&mut ledger);
        assert_eq!(states[0], synced);
        assert_eq!(states[1].slot, Slot(6));
        assert_eq!(states[1].state_root, execute(synced.state_root, &block(6)));
        assert_eq!(states.len(), 2);
        // a stale state is ignored, and so are blocks at or below the anchor
        ledger.handle(Timestamp::GENESIS, LedgerInput::ApplyState(data));
        for slot in [3, 5] {
            ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(slot)));
        }
        assert!(executed(&mut ledger).is_empty());
        ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(7)));
        assert_eq!(executed(&mut ledger)[0].slot, Slot(7));
    }

    // the binary writes PersistK/PersistV as RLP
    #[test]
    fn persisted_commands_round_trip() {
        let mut ledger = Ledger::new(LedgerConfig::default());
        ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(0)));
        let commands = ledger.poll_persists();
        assert!(!commands.is_empty());
        for command in commands {
            let (slot, state) = match command {
                PersistCommand::Persist(slot, state) => (slot, Some(state)),
                PersistCommand::Forget { below } => (below, None),
            };
            let key = alloy_rlp::encode(slot);
            assert_eq!(alloy_rlp::decode_exact::<Slot>(&key).unwrap(), slot);
            if let Some(state) = state {
                let value = alloy_rlp::encode(state);
                assert_eq!(alloy_rlp::decode_exact::<ExecState>(&value).unwrap(), state);
            }
        }
    }

    #[test]
    fn the_last_state_survives_a_restart() {
        let mut ledger = Ledger::new(LedgerConfig::default());
        let mut store = PersistStore::default();
        for slot in 0..4 {
            ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(slot)));
            for command in ledger.poll_persists() {
                store.apply(command);
            }
        }
        let before = ledger.state().expect("executed");
        assert_eq!(store.len(), 1);

        let mut restarted = Ledger::new(LedgerConfig::default());
        for (slot, state) in store.entries() {
            restarted.recover(*slot, *state);
        }
        restarted.recovered(Timestamp::GENESIS);
        assert_eq!(executed(&mut restarted), vec![before]);
        restarted.handle(Timestamp::GENESIS, LedgerInput::Block(block(4)));
        assert_eq!(restarted.state().map(|state| state.slot), Some(Slot(4)));
    }
}
