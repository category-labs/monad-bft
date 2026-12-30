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

//! Execution lags the chain. One slow Ledger falls behind
//! the trim of its Chain Sync and jumps ahead on a downloaded state. A stall
//! of every Ledger stops ExecAgreed, so the trim stops below it and the logs
//! keep every block that execution needs next.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use alloy_rlp::Decodable as _;
use monad_pq_api::{
    NodeId, Slot, SlotLifecycle, Timestamp,
    chain_sync::{ChainSyncMessage, ChainVote},
    ledger::ExecState,
};
use monad_pq_net::wire::WireMessage;
use monad_pq_node::{NodeOutput, router::Observation};
use monad_sim_swarm::{Parallel, Swarm};

use crate::harness::{
    SimNode, assert_blocks_agree, assert_no_equivocation, assert_parallel_matches,
    deadline_of_slot, end_of, factory, late_block, node_config, reliable, run_digest, start_swarm,
    summarize,
};

const VALIDATORS: u64 = 4;
const SEED: u64 = 0xE7EC;
// far below the stall, so that only ExecAgreed can hold the trim
const KEEP: usize = 30;
// the Ledgers that stall get the block of this slot late
const HELD: u64 = 100;
// ... at this slot's deadline
const RELEASE: u64 = HELD + 100;
const SLOTS: u64 = RELEASE + 50;
const SLOW: u64 = 3;

// what one node reported, with its clock
#[derive(Default)]
struct Record {
    executed: Vec<(Timestamp, ExecState)>,
    exec_agreed: Vec<(Timestamp, Slot)>,
    chain_votes: Vec<(Timestamp, ChainVote)>,
}

type Records = BTreeMap<NodeId, Arc<Mutex<Record>>>;

fn chain_vote_of(message: &WireMessage) -> Option<ChainVote> {
    let WireMessage::ChainSync(bytes) = message else {
        return None;
    };
    match ChainSyncMessage::decode(&mut &bytes[..]) {
        Ok(ChainSyncMessage::Vote(vote)) => Some(vote),
        _ => None,
    }
}

fn record(now: Timestamp, output: &NodeOutput<WireMessage>, record: &mut Record) {
    match output {
        NodeOutput::Observed(Observation::Executed(state)) => record.executed.push((now, *state)),
        NodeOutput::Observed(Observation::Lifecycle(SlotLifecycle::ExecAgreed { cap })) => {
            record.exec_agreed.push((now, *cap));
        }
        NodeOutput::Transport(outbound) => {
            let Some(vote) = chain_vote_of(&outbound.message) else {
                return;
            };
            record.chain_votes.push((now, vote));
        }
        _ => {}
    }
}

// `stalls(id)`: the Ledger of validator `id` gets the block of HELD late
fn swarm(
    stalls: impl Fn(u64) -> bool,
    records: &Records,
    parallel: Option<Parallel<NodeId>>,
) -> Swarm<SimNode> {
    let release = deadline_of_slot(RELEASE);
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let config = move || {
                let mut config = node_config(SEED, id, VALIDATORS);
                config.pq.chain_sync.keep = Some(KEEP);
                config
            };
            let factory = match stalls(id) {
                true => late_block(config, Slot(HELD), release),
                false => factory(config),
            };
            let shared = Arc::clone(&records[&NodeId::dummy(id)]);
            SimNode::new(NodeId::dummy(id), factory).tap_outputs(move |_, now, output| {
                record(now, output, &mut shared.lock().expect("not poisoned"));
            })
        })
        .collect();
    start_swarm(SEED, reliable(), nodes, parallel)
}

fn run(
    stalls: impl Fn(u64) -> bool,
    check: impl Fn(&Swarm<SimNode>, &Records, &str),
    parallel: Option<Parallel<NodeId>>,
) -> u64 {
    let records: Records = (0..VALIDATORS)
        .map(|id| (NodeId::dummy(id), Arc::default()))
        .collect();
    let mut swarm = swarm(stalls, &records, parallel);
    swarm.run_until_time(end_of(SLOTS));
    let summary = summarize("execution", &swarm);
    check(&swarm, &records, &summary);
    let horizon = Slot(SLOTS);
    assert_blocks_agree(&swarm, horizon);
    assert_no_equivocation(&swarm);
    for (id, record) in &records {
        let record = record.lock().expect("not poisoned");
        let (_, last) = record.executed.last().expect("executed");
        assert!(last.cap() >= horizon, "{id:?} keeps up\n{summary}");
    }
    assert_states_agree(&records);
    run_digest(&swarm)
}

// every node that reported a state of a slot reports the same root
fn assert_states_agree(records: &Records) {
    let mut roots = BTreeMap::new();
    for (id, record) in records {
        let record = record.lock().expect("not poisoned");
        for (_, state) in &record.executed {
            let first = roots.entry(state.slot).or_insert((*id, state.state_root));
            assert_eq!(first.1, state.state_root, "{id:?} and {:?}", first.0);
        }
    }
}

// the slots after which the executed sequence skips: (from, to)
fn jumps(record: &Record) -> Vec<(Slot, Slot)> {
    let slots: Vec<Slot> = record
        .executed
        .iter()
        .map(|(_, state)| state.slot)
        .collect();
    slots
        .windows(2)
        .filter(|pair| pair[1] != pair[0].checked_next().expect("in range"))
        .map(|pair| (pair[0], pair[1]))
        .collect()
}

fn check_slow_execution(swarm: &Swarm<SimNode>, records: &Records, summary: &str) {
    let release = deadline_of_slot(RELEASE);
    for id in 0..VALIDATORS {
        let state_reqs = swarm.with_node(&NodeId::dummy(id), |node| node.sent("state-req"));
        assert_eq!(state_reqs > 0, id == SLOW, "{id}\n{summary}");
    }
    let slow = records[&NodeId::dummy(SLOW)].lock().expect("not poisoned");
    let first = slow.executed.first().map(|(_, state)| state.slot);
    assert_eq!(first, Some(Slot::FIRST), "{summary}");
    // one jump, from below the held block to a state above it, before the
    // held block arrived
    let jumps = jumps(&slow);
    let [(from, to)] = jumps[..] else {
        panic!("one jump: {jumps:?}\n{summary}");
    };
    assert_eq!(from, Slot(HELD - 1), "{summary}");
    assert!(to > Slot(HELD), "{to:?}\n{summary}");
    let (jumped_at, _) = slow
        .executed
        .iter()
        .find(|(_, state)| state.slot == to)
        .expect("the jump");
    assert!(*jumped_at < release, "{summary}");
}

fn check_global_stall(swarm: &Swarm<SimNode>, records: &Records, summary: &str) {
    let release = deadline_of_slot(RELEASE);
    for (id, record) in records {
        let sent = swarm.with_node(id, |node| node.sent("state-req"));
        assert_eq!(sent, 0, "{id:?}\n{summary}");
        let record = record.lock().expect("not poisoned");
        // execution resumed where it stopped, with no state download
        assert!(jumps(&record).is_empty(), "{id:?}\n{summary}");
        let stalled = |at: &Timestamp| *at < release;
        let agreed_in_stall = record.exec_agreed.iter().filter(|(at, _)| stalled(at));
        let agreed_in_stall = agreed_in_stall.map(|(_, cap)| *cap).max();
        assert_eq!(agreed_in_stall, Some(Slot(HELD)), "{id:?}\n{summary}");
        let votes_in_stall = record.chain_votes.iter().filter(|(at, _)| stalled(at));
        let votes_in_stall: Vec<&ChainVote> = votes_in_stall.map(|(_, vote)| vote).collect();
        let held_from = votes_in_stall.iter().map(|vote| vote.held_from).max();
        let log_end = votes_in_stall.iter().map(|vote| vote.prefix.cap).max();
        assert_eq!(held_from, Some(Slot(HELD)), "{id:?}\n{summary}");
        assert!(
            log_end > Some(Slot(HELD + 2 * KEEP as u64)),
            "{log_end:?}\n{summary}"
        );
        // and the trim resumed with execution
        let (_, last_vote) = record.chain_votes.last().expect("chain votes");
        assert!(last_vote.held_from > Slot(HELD), "{id:?}\n{summary}");
    }
}

#[test]
fn a_slow_ledger_falls_behind_the_trim_and_jumps_ahead_on_a_state() {
    assert_parallel_matches(|parallel| run(|id| id == SLOW, check_slow_execution, parallel));
}

#[test]
fn a_global_execution_stall_stops_the_trim() {
    assert_parallel_matches(|parallel| run(|_| true, check_global_stall, parallel));
}
