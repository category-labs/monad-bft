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
    // blocks held above the executed cap, waiting for a gap to close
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
/// slot s gives root_s = keccak(root_{s-1} || chain_hash_s); payloads are
/// not read. It does not write the on-disk ledger dir (the node does).
pub struct Ledger {
    config: LedgerConfig,
    state: ExecState,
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
            state: ExecState {
                cap: Slot::FIRST,
                state_root: StateRoot::default(),
            },
            pending: BTreeMap::new(),
            outbox: VecDeque::new(),
            persists: Vec::new(),
        }
    }

    pub fn state(&self) -> ExecState {
        self.state
    }

    fn on_block(&mut self, block: ExecutionBlock) {
        if block.slot < self.state.cap {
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
        while let Some(block) = self.pending.remove(&self.state.cap) {
            self.state = ExecState {
                cap: block.slot.checked_next().expect("slot overflow"),
                state_root: execute(self.state.state_root, &block),
            };
            self.outbox.push_back(LedgerOutput::Executed(self.state));
            executed = true;
        }
        if executed {
            self.persist();
        }
    }

    fn apply(&mut self, data: ExecStateData) {
        if data.state.cap <= self.state.cap {
            return;
        }
        self.state = data.state;
        self.pending = self.pending.split_off(&self.state.cap);
        self.outbox.push_back(LedgerOutput::Executed(self.state));
        self.persist();
        self.drain();
    }

    fn persist(&mut self) {
        let cap = self.state.cap;
        self.persists.push(PersistCommand::Persist(cap, self.state));
        self.persists.push(PersistCommand::Forget { below: cap });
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

    fn recover(&mut self, _cap: Slot, state: ExecState) {
        if state.cap >= self.state.cap {
            self.state = state;
        }
    }

    // re-announce the recovered state, for State Sync and the node
    fn recovered(&mut self, _now: Timestamp) {
        if self.state.cap > Slot::FIRST {
            self.outbox.push_back(LedgerOutput::Executed(self.state));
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
        assert_eq!(in_order[2].cap, Slot(3));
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
    fn a_synced_state_skips_the_blocks_below_it() {
        let mut ledger = Ledger::new(LedgerConfig::default());
        ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(6)));
        let synced = ExecState {
            cap: Slot(6),
            state_root: StateRoot([9; 32]),
        };
        let data = ExecStateData { state: synced };
        ledger.handle(Timestamp::GENESIS, LedgerInput::ApplyState(data.clone()));
        let states = executed(&mut ledger);
        assert_eq!(states[0], synced);
        assert_eq!(states[1].cap, Slot(7));
        assert_eq!(states[1].state_root, execute(synced.state_root, &block(6)));
        // a stale state is ignored
        ledger.handle(Timestamp::GENESIS, LedgerInput::ApplyState(data));
        ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(3)));
        assert!(executed(&mut ledger).is_empty());
    }

    // the binary writes PersistK/PersistV as RLP
    #[test]
    fn persisted_commands_round_trip() {
        let mut ledger = Ledger::new(LedgerConfig::default());
        ledger.handle(Timestamp::GENESIS, LedgerInput::Block(block(0)));
        let commands = ledger.poll_persists();
        assert!(!commands.is_empty());
        for command in commands {
            let (cap, state) = match command {
                PersistCommand::Persist(cap, state) => (cap, Some(state)),
                PersistCommand::Forget { below } => (below, None),
            };
            let key = alloy_rlp::encode(cap);
            assert_eq!(alloy_rlp::decode_exact::<Slot>(&key).unwrap(), cap);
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
        let before = ledger.state();
        assert_eq!(store.len(), 1);

        let mut restarted = Ledger::new(LedgerConfig::default());
        for (cap, state) in store.entries() {
            restarted.recover(*cap, *state);
        }
        restarted.recovered(Timestamp::GENESIS);
        assert_eq!(executed(&mut restarted), vec![before]);
        restarted.handle(Timestamp::GENESIS, LedgerInput::Block(block(4)));
        assert_eq!(restarted.state().cap, Slot(5));
    }
}
