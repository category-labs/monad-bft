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

//! What the campaign found, each reduced to a few validators and slots. A
//! test states what the protocol promises; one that fails is ignored with the
//! name of its finding, and has a neighbour that shows how sharp the cause is.

use std::{ops::Range, time::Duration};

use monad_pq_api::{
    NodeId, Slot, TimestampDelta, chain_sync::ChainSyncMessage, da::Scheme,
    state_sync::StateSyncMessage,
};
use monad_pq_net::wire::WireMessage;
use monad_pq_node::config::Config;
use monad_sim::Time;
use monad_sim_swarm::{Network, Swarm};

use crate::{
    harness::{
        LATENCY, SimMessage, SimNode, TieOrder, assert_blocks_agree, at_deadline, cadence_of,
        consensus_slot, crash_at, describe, end_of, factory, isolate, node_config, reliable,
        restart_at, start_swarm, timestamp_of, with_windows,
    },
    verdict::{Timelines, timed},
};

const SEED: u64 = 0xF1D;
const VALIDATORS: u64 = 4;
const DELTA: TimestampDelta = TimestampDelta::from_millis(50);

fn hollow(id: u64, validators: u64) -> Config {
    let mut config = node_config(SEED, id, validators);
    config.node.proposal.encoding_scheme = Scheme::D33HollowSecp;
    config
}

fn validator(id: u64, validators: u64) -> SimNode {
    let factory = factory(move || hollow(id, validators));
    SimNode::new(NodeId::dummy(id), factory)
}

fn swarm(
    network: Network<NodeId, SimMessage>,
    order: TieOrder,
    lead: TimestampDelta,
) -> Swarm<SimNode> {
    let config = move |id| -> Config {
        let mut config = hollow(id, VALIDATORS);
        config.node.cadence.delta = DELTA;
        config.node.proposal.propose_before_deadline = lead;
        config
    };
    let nodes = (0..VALIDATORS).map(|id| {
        SimNode::new(NodeId::dummy(id), factory(move || config(id))).with_tie_order(order)
    });
    start_swarm(SEED, network, nodes.collect(), None)
}

// the included lanes and the lanes that have a proposer, over the slots
fn included(swarm: &Swarm<SimNode>, slots: Range<u64>) -> (usize, usize) {
    let epoch = node_config(SEED, 0, VALIDATORS).node.epoch_manager();
    let epoch = epoch.expect("epoch").genesis();
    let blocks = assert_blocks_agree(swarm, Slot(slots.end));
    let mut count = (0, 0);
    for slot in slots.map(Slot) {
        let proposers = epoch.proposers_at(slot).expect("in range");
        count.0 += blocks[&slot]
            .entries
            .iter()
            .filter(|entry| entry.is_included())
            .count();
        count.1 += proposers.iter().filter(|(_, held)| held.is_some()).count();
    }
    count
}

// proposals that leave at D - Delta over links of `latency`, no fault at all
fn proposals_over(latency: Duration) -> (usize, usize) {
    let mut swarm = swarm(Network::reliable(latency), TieOrder::MessagesFirst, DELTA);
    swarm.run_until_time(end_of(20));
    included(&swarm, 5..20)
}

// F-instant-order. A slot votes at its first event at D (`QuantumChorus::vote`):
// proposals that arrive at that instant come too late.
#[test]
#[ignore = "F-instant-order: the first message of the instant D casts the deadline vote before the rest"]
fn a_proposal_that_takes_delta_is_included() {
    let (included, lanes) = proposals_over(Duration::from_nanos(DELTA.as_nanos()));
    assert_eq!(included, lanes);
}

#[test]
fn a_proposal_that_takes_less_than_delta_is_included() {
    let (included, lanes) = proposals_over(Duration::from_nanos(DELTA.as_nanos() - 1));
    assert_eq!(included, lanes);
}

// all links are cut for `ms` until D - 2 Delta of slot 20, a timely slot
fn first_timely_slot(lead: TimestampDelta, latency: Duration, ms: u64) -> (usize, usize) {
    let gst = at_deadline(20) - Duration::from_nanos(2 * DELTA.as_nanos());
    let ids: Vec<Vec<NodeId>> = (0..VALIDATORS).map(|id| vec![NodeId::dummy(id)]).collect();
    let cut = gst - Duration::from_millis(ms)..gst;
    let network = Network::reliable(latency).partition(cut, ids);
    let mut swarm = swarm(network, TieOrder::MessagesFirst, lead);
    swarm.run_until_time(end_of(60));
    included(&swarm, 20..21)
}

// F-early-proposal. A proposal leaves once, by default at D - 500 ms and not at
// D - Delta: lost before the GST, it is missing in a timely slot.
#[test]
#[ignore = "F-early-proposal: a proposal that left before the GST is not sent again in a timely slot"]
fn the_first_timely_slot_includes_the_proposals() {
    let default = node_config(SEED, 0, VALIDATORS);
    let lead = default.node.proposal.propose_before_deadline;
    let (included, lanes) = first_timely_slot(lead, LATENCY, 450);
    assert_eq!(included, lanes);
}

// F-cutoff-gate. The planner proposes for slot s only with a certified cap above
// s - 5 (`FixedLeadPlanner::chained`), which here comes at D + Delta.
#[test]
#[ignore = "F-cutoff-gate: a correct proposer is silent in a timely slot while the chain is 5 slots behind"]
fn a_timely_slot_after_a_long_cut_includes_the_proposals() {
    let (included, lanes) = first_timely_slot(DELTA, 5 * LATENCY / 2, 1_000);
    assert_eq!(included, lanes);
}

#[test]
fn a_timely_slot_after_a_short_cut_includes_the_proposals() {
    let (included, lanes) = first_timely_slot(DELTA, 5 * LATENCY / 2, 300);
    assert_eq!(included, lanes);
}

// F-repeat-after-cut. A message lost in the cut comes again only after a gap
// that has doubled meanwhile, so the chain catches up a few slots late.
#[test]
#[ignore = "F-repeat-after-cut: the repeat gap of a message lost in a cut has grown to 8 Delta"]
fn the_first_timely_slot_includes_the_proposals_of_the_paper() {
    let (included, lanes) = first_timely_slot(DELTA, LATENCY, 450);
    assert_eq!(included, lanes);
}

// Whether slot 20 includes a proposer that is down from 300 ms to `ms` before
// D - Delta. The real scheme: hollow chunks do not survive a crash.
fn restarted_proposer(ms: u64) -> (bool, String) {
    let epoch = node_config(SEED, 0, VALIDATORS).node.epoch_manager();
    let epoch = epoch.expect("epoch").genesis();
    let proposers = epoch.proposers_at(Slot(20)).expect("in range");
    let (lane, proposer) = proposers.iter().find(|(_, id)| id.is_some()).expect("one");
    let proposer = proposer.expect("a proposer");
    let config = |id| -> Config {
        let mut config = node_config(SEED, id, VALIDATORS);
        config.node.cadence.delta = DELTA;
        config.node.proposal.propose_before_deadline = DELTA;
        config
    };
    let timelines = Timelines::default();
    let nodes = (0..VALIDATORS).map(|id| {
        let node = SimNode::new(NodeId::dummy(id), factory(move || config(id)));
        timed(node, NodeId::dummy(id), epoch.clone(), timelines.clone())
    });
    let mut swarm = start_swarm(SEED, reliable(), nodes.collect(), None);
    let starts = at_deadline(20) - Duration::from_nanos(DELTA.as_nanos());
    let boot = starts - Duration::from_millis(ms);
    crash_at(&mut swarm, proposer, starts - Duration::from_millis(300));
    restart_at(&mut swarm, proposer, boot);
    swarm.run_until_time(end_of(40));
    let blocks = assert_blocks_agree(&swarm, Slot(40));
    let timelines = timelines.lock().expect("not poisoned");
    let line = &timelines[&proposer];
    let since = line
        .agreed
        .iter()
        .find(|(_, at)| **at >= timestamp_of(boot));
    let before = line
        .agreed
        .iter()
        .rfind(|(_, at)| **at < timestamp_of(boot));
    let sent = line.proposed.get(&Slot(20));
    let times = format!(
        "D - Delta {starts:?}, sent {sent:?}, last cap before {before:?}, first since {since:?}"
    );
    (blocks[&Slot(20)].entries[lane].is_included(), times)
}

// F-cap-not-replayed. Cadence recovers the certified cap without a `CapAgreed`
// (`Conductor::recover`): the planner's gate starts at slot 0.
#[test]
#[ignore = "F-cap-not-replayed: a restarted proposer is silent until the next certificate, though it recovered a cap that lets it propose"]
fn a_restarted_proposer_knows_the_certified_cap() {
    let (included, times) = restarted_proposer(5);
    assert!(included, "{times}");
}

#[test]
fn a_proposer_that_restarted_before_the_last_certificate_is_included() {
    let (included, times) = restarted_proposer(40);
    assert!(included, "{times}");
}

const CLOSED: Slot = Slot(20);

fn chain_vote_cap(message: &WireMessage) -> Option<Slot> {
    let WireMessage::ChainSync(bytes) = message else {
        return None;
    };
    match alloy_rlp::decode_exact(bytes) {
        Ok(ChainSyncMessage::Vote(vote)) => Some(vote.prefix.cap),
        _ => None,
    }
}

fn state_vote_slot(message: &WireMessage) -> Option<Slot> {
    let WireMessage::StateSync(bytes) = message else {
        return None;
    };
    match alloy_rlp::decode_exact(bytes) {
        Ok(StateSyncMessage::StateVote(vote)) => Some(vote.slot),
        _ => None,
    }
}

// Validators 1 and 2 do not hear how slot 20 ends, until slot 23. Validator 3
// is Byzantine: it votes for the chain up to `last_cap` and then for none.
fn one_validator_finalizes(last_cap: Slot) -> Swarm<SimNode> {
    let gst = at_deadline(CLOSED.0 + 3);
    let network = Network::reliable(LATENCY).drop_if(move |link, message: &SimMessage| {
        if let Some(cap) = chain_vote_cap(&message.message) {
            return link.from == NodeId::dummy(3) && cap > last_cap;
        }
        let slot = cadence_of(&message.message).and_then(|message| consensus_slot(&message));
        let ends = ["path-vote", "finalized", "coda"].contains(&message.kind);
        let deaf = [1, 2].map(NodeId::dummy).contains(&link.to);
        slot == Some(CLOSED) && ends && link.now < gst && deaf
    });
    let nodes = (0..VALIDATORS).map(|id| validator(id, VALIDATORS));
    let mut swarm = start_swarm(SEED, network, nodes.collect(), None);
    swarm.run_until_time(Time(0) + Duration::from_secs(20));
    swarm
}

fn chain_tips(swarm: &Swarm<SimNode>) -> Vec<Option<Slot>> {
    let ids = (0..VALIDATORS - 1).map(NodeId::dummy);
    let tip = |node: &SimNode| node.blocks().keys().next_back().copied();
    ids.map(|id| swarm.with_node(&id, tip)).collect()
}

// F-cs-short-lag, fixed. The certificate for cap 21 ends the repeats of slot 20,
// so Chain Sync pulls it below `lag_threshold` too.
#[test]
fn a_slot_that_a_certificate_closed_is_pulled() {
    let swarm = one_validator_finalizes(Slot(CLOSED.0 + 1));
    let tips = chain_tips(&swarm);
    let late = Slot(CLOSED.0 + 50);
    assert!(
        tips.iter().all(|tip| *tip > Some(late)),
        "{tips:?}\n{}",
        describe(&swarm)
    );
}

// Validator 2 is cut off from slot `cut` to slot `heal`. Validator 3 is
// Byzantine: it lets 0 alone finalize slot `last` and is silent from then on.
#[derive(Clone, Copy)]
struct Cut {
    cut: u64,
    last: u64,
    heal: u64,
    // is down for 3 slots, until 3 slots before the heal
    restarted: Option<u64>,
    // the validators keep 300 slots of block entries, not 4000, so that one
    // behind restarts its log and State Sync takes over
    small_limits: bool,
}

fn chain_goes_on_after(case: Cut) -> Swarm<SimNode> {
    let Cut {
        cut, last, heal, ..
    } = case;
    let ids = || (0..VALIDATORS).map(NodeId::dummy);
    let faulty = NodeId::dummy(3);
    let end = heal + 200;
    let window = at_deadline(cut)..at_deadline(heal);
    let network = isolate(reliable(), NodeId::dummy(2), ids(), window);
    let network = isolate(network, faulty, ids(), at_deadline(heal)..end_of(end));
    let network = network.drop_if(move |link, message: &SimMessage| {
        if link.from != faulty {
            return false;
        }
        if let Some(cap) = chain_vote_cap(&message.message) {
            return cap.0 > last;
        }
        if let Some(slot) = state_vote_slot(&message.message) {
            return slot.0 >= last;
        }
        let slot = cadence_of(&message.message).and_then(|message| consensus_slot(&message));
        let ends = message.kind != "vote" && link.to != NodeId::dummy(0);
        slot.is_some_and(|slot| slot.0 > last || slot.0 == last && ends)
    });
    let config = move |id| {
        let mut config = with_windows(node_config(SEED, id, VALIDATORS), 10, 8);
        if case.small_limits {
            config.pq.chain_sync.keep = Some(300);
        }
        config
    };
    let nodes = (0..VALIDATORS)
        .map(|id| SimNode::new(NodeId::dummy(id), factory(move || config(id))))
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, None);
    if let Some(id) = case.restarted.map(NodeId::dummy) {
        crash_at(&mut swarm, id, at_deadline(heal - 6));
        restart_at(&mut swarm, id, at_deadline(heal - 3));
    }
    swarm.run_until_time(end_of(end));
    let tips = chain_tips(&swarm);
    let late = Slot(heal + 50);
    assert!(
        tips.iter().all(|tip| *tip > Some(late)),
        "cut {cut}, last {last}: {tips:?}\n{}",
        describe(&swarm)
    );
    swarm
}

const ONE_WINDOW: Cut = Cut {
    cut: 20,
    last: 31,
    heal: 50,
    restarted: None,
    small_limits: false,
};

// F-cs-repeat. Validator 0 holds one slot more than 1, and 3 is silent: back,
// validator 2 hears only their latest votes, at two caps, and agrees no prefix.
#[test]
#[ignore = "F-cs-repeat: only the latest vote is refreshed, so a laggard sees validators at two caps and no agreed prefix"]
fn a_validator_one_window_behind_two_caps_catches_up() {
    for last in [31, 34, 36] {
        chain_goes_on_after(Cut { last, ..ONE_WINDOW });
    }
}

#[test]
#[ignore = "F-cs-repeat: only the latest vote is refreshed, so a laggard sees validators at two caps and no agreed prefix"]
fn a_validator_windows_behind_two_caps_catches_up() {
    for (cut, last) in [(8, 44), (8, 54), (12, 46)] {
        let heal = 70;
        chain_goes_on_after(Cut {
            cut,
            last,
            heal,
            ..ONE_WINDOW
        });
    }
}

// F-cs-vote-lost. Validator 0 recovers its log from its store, but a validator
// behind hears only latest votes at two caps (F-cs-repeat).
#[test]
#[ignore = "F-cs-vote-lost: after the validator at the higher cap restarts, a validator behind agrees no prefix of two caps, and the chain stops for good"]
fn the_chain_goes_on_if_the_validator_at_the_higher_cap_restarts() {
    chain_goes_on_after(Cut {
        restarted: Some(0),
        ..ONE_WINDOW
    });
}

#[test]
#[ignore = "F-cs-repeat: only the latest vote is refreshed, so a laggard sees validators at two caps and no agreed prefix"]
fn the_chain_goes_on_if_the_validator_at_the_lower_cap_restarts() {
    chain_goes_on_after(Cut {
        restarted: Some(1),
        ..ONE_WINDOW
    });
}

// Validators 0 and 1 repeat votes for two executed states, f + 1 for neither.
// Validator 2 restarts its log at an agreed head all the same, and the chain moves on.
#[test]
#[ignore = "F-cs-repeat: the latest chain votes are at two caps, so no head is agreed to restart the log at"]
fn a_validator_past_the_state_sync_limit_behind_two_states_catches_up() {
    for last in [351, 354, 356] {
        let swarm = chain_goes_on_after(Cut {
            last,
            heal: 370,
            small_limits: true,
            ..ONE_WINDOW
        });
        swarm.with_node(&NodeId::dummy(2), |node| {
            assert!(node.sent("state-req") > 0, "{}", describe(&swarm));
        });
    }
}

// How long the last of 10 validators waits for the block of slot 20 if only the
// `holders` and the `silent` ones, which answer no metablock request, heard how
// it ends. More than a third of the stake must hold it, so that it is agreed.
fn slowest_pull(holders: Range<u64>, silent: Range<u64>) -> Duration {
    let gst = at_deadline(CLOSED.0 + 3);
    let silent: Vec<NodeId> = silent.map(NodeId::dummy).collect();
    let heard: Vec<NodeId> = holders.map(NodeId::dummy).chain(silent.clone()).collect();
    // for the whole run: the ends of a slot repeat until it is done
    let network = Network::reliable(LATENCY).drop_if(move |link, message: &SimMessage| {
        let slot = cadence_of(&message.message).and_then(|message| consensus_slot(&message));
        let ends = ["path-vote", "finalized", "coda"].contains(&message.kind);
        let deafened = slot == Some(CLOSED) && ends && !heard.contains(&link.to);
        let kept_back = message.kind == "metablock-resp" && silent.contains(&link.from);
        kept_back || deafened
    });
    let timelines = Timelines::default();
    let epoch = node_config(SEED, 0, 10).node.epoch_manager();
    let epoch = epoch.expect("epoch").genesis();
    let nodes = (0..10).map(|id| {
        let node = validator(id, 10);
        timed(node, NodeId::dummy(id), epoch.clone(), timelines.clone())
    });
    let mut swarm = start_swarm(SEED, network, nodes.collect(), None);
    swarm.run_until_time(gst + Duration::from_secs(12));
    let timelines = timelines.lock().expect("not poisoned");
    let blocks = timelines.values().map(|line| line.emitted.get(&CLOSED));
    let last = blocks.map(|at| *at.expect("a block")).max();
    let late = last.expect("a validator").duration_since(timestamp_of(gst));
    // else nobody was left to pull, and the time shows nothing
    let late = late.expect("a validator without the block when the network is good");
    Duration::from_nanos(late.as_nanos())
}

// At the default Delta of 150 ms the slot is overdue `pull_after` (1.5 s) past
// its deadline, 1.2 s past the gst. Then at most one holder fails its
// `request_timeout` (1.5 s), and the metablocks and the proposals take two hops each.
const PULL_BOUND: Duration = Duration::from_millis(1_200 + 1_500 + 2 * 2 * 10);

// F-cs-serial-pull. Chain Sync asks one holder after another, `request_timeout`
// for each without an answer, not f + 1 at once.
#[test]
#[ignore = "F-cs-serial-pull: Chain Sync waits request_timeout for each holder that does not serve it"]
fn a_pull_does_not_wait_for_every_silent_voter() {
    let slowest = slowest_pull(9..10, 2..5);
    assert!(slowest < PULL_BOUND, "{slowest:?}");
}

#[test]
fn a_pull_from_a_correct_voter_is_quick() {
    let slowest = slowest_pull(2..6, 0..0);
    assert!(slowest < PULL_BOUND, "{slowest:?}");
}

#[test]
fn a_slot_far_below_the_voted_cap_is_pulled() {
    let swarm = one_validator_finalizes(Slot::MAX);
    let tips = chain_tips(&swarm);
    let late = Slot(CLOSED.0 + 50);
    assert!(tips.iter().all(|tip| *tip > Some(late)), "{tips:?}");
}
