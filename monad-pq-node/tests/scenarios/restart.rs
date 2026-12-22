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

//! Crash, restart and late start: a validator recovers from its kept
//! stores (or starts from none) and emits the same chain. A crash right
//! after a vote (before the next one) or in the middle of Coda must not
//! make the recovered validator send a different vote for the same slot
//! and view: the wire records of all its incarnations are compared. After a
//! crash in Coda it also repeats its votes before it hears from anyone, so
//! they come from its stores.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use monad_pq_api::{CommitPath, NodeId, Slot, Timestamp};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_coda::Step;
use monad_pq_net::wire::WireMessage;
use monad_pq_node::NodeOutput;
use monad_sim::Time;
use monad_sim_swarm::{Network, Parallel, Swarm};

use crate::harness::{
    DropRule, SimMessage, SimNode, VoteKey, assert_blocks_agree, assert_blocks_agree_from,
    assert_commits_agree, assert_emitted_blocks_agree, assert_no_equivocation,
    assert_parallel_matches, at_deadline, cadence_of, coda_of, crash_at, drop_any, end_of,
    is_dummy_second_vote, mute, node_config, reliable, restart_at, run_digest, start_swarm,
    summarize, timestamp_of, validator, votes_of,
};

const VALIDATORS: u64 = 4;
const SLOTS: u64 = 60;
const SEED: u64 = 0x2E57;
const NODE: u64 = 3;

fn swarm(late: bool, parallel: Option<Parallel<NodeId>>) -> Swarm<SimNode> {
    swarm_on(reliable(), late, parallel)
}

fn swarm_on(
    network: Network<NodeId, SimMessage>,
    late: bool,
    parallel: Option<Parallel<NodeId>>,
) -> Swarm<SimNode> {
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let node = validator(SEED, id, VALIDATORS);
            if late && id == NODE {
                node.start_down()
            } else {
                node
            }
        })
        .collect();
    start_swarm(SEED, network, nodes, parallel)
}

fn last_block(swarm: &Swarm<SimNode>, id: u64) -> Option<Slot> {
    let id = NodeId::dummy(id);
    swarm.with_node(&id, |node| node.blocks().keys().next_back().copied())
}

fn crashed(parallel: Option<Parallel<NodeId>>) -> u64 {
    let mut swarm = swarm(false, parallel);
    let down = NodeId::dummy(NODE);
    crash_at(&mut swarm, down, at_deadline(10));
    restart_at(&mut swarm, down, at_deadline(20));

    // slots commit a few slots ahead of their deadlines (early votes),
    // deviation(F-early-commit)
    swarm.run_until_time(at_deadline(10));
    let at_crash = last_block(&swarm, NODE).expect("blocks before the crash");
    swarm.run_until_time(at_deadline(19));
    assert!(swarm.with_node(&down, |node| node.is_down()));
    assert_eq!(last_block(&swarm, NODE), Some(at_crash));
    // the other three are a quorum and carry on without it
    for id in 0..NODE {
        let last = last_block(&swarm, id).expect("blocks");
        assert!(last.0 >= at_crash.0 + 5, "node {id} at {last:?}");
    }

    // at boot, before any message can arrive (LATENCY), the fresh node
    // re-emits its blocks from the kept Chain Sync store
    swarm.run_until_time(at_deadline(20) + Duration::from_millis(1));
    let reemitted = swarm.with_node(&down, |node| node.reemitted());
    assert_eq!(reemitted, at_crash.0 + 1, "recovered from the stores");
    // and the Ledger's first Executed is its pre-crash state (slot, root and
    // chain hash), recovered from its own store before any replayed block
    // re-executes
    swarm.with_node(&down, |node| {
        let before = node.executed_at_crash().expect("executed before the crash");
        assert!(before.slot > Slot(0));
        assert_eq!(node.executed_at_boot(), Some(before), "ledger recovered");
    });

    swarm.run_until_time(end_of(SLOTS));
    assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_no_equivocation(&swarm);
    swarm.with_node(&down, |node| {
        assert_eq!(node.incarnation(), 1);
        assert!(node.discarded() > 0);
    });
    run_digest(&swarm)
}

#[test]
fn a_crashed_validator_recovers_from_its_stores() {
    assert_parallel_matches(crashed);
}

#[test]
fn a_late_validator_catches_up() {
    assert_parallel_matches(|parallel| {
        let mut swarm = swarm(true, parallel);
        let late = NodeId::dummy(NODE);
        restart_at(&mut swarm, late, at_deadline(15));

        swarm.run_until_time(at_deadline(14));
        assert_eq!(last_block(&swarm, NODE), None);

        swarm.run_until_time(end_of(SLOTS));
        assert_blocks_agree(&swarm, Slot(SLOTS));
        swarm.with_node(&late, |node| assert_eq!(node.incarnation(), 1));
        run_digest(&swarm)
    });
}

const VOTED_SLOT: Slot = Slot(12);

fn crash_after_vote(parallel: Option<Parallel<NodeId>>) -> u64 {
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let node = validator(SEED, id, VALIDATORS);
            if id != NODE {
                return node;
            }
            let vote = |message: &WireMessage| {
                matches!(
                    cadence_of(message),
                    Some(CadenceWireMsg::Vote { slot, .. }) if slot == VOTED_SLOT
                )
            };
            node.crash_on_send(vote, Duration::from_millis(150))
        })
        .collect();
    // validator 2 is mute in Cadence, so every quorum needs validator 3:
    // the slot waits for its recovery and its path vote,
    // deviation(F-halted-without-pathvote)
    let mute: DropRule = Box::new(|link, message| {
        link.from == NodeId::dummy(2) && matches!(message.message, WireMessage::Cadence(_))
    });
    let network = drop_any(reliable(), vec![mute]);
    let mut swarm = start_swarm(SEED, network, nodes, parallel);
    swarm.run_until_time(end_of(SLOTS));
    let summary = summarize("restart after vote", &swarm);

    assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_no_equivocation(&swarm);
    swarm.with_node(&NodeId::dummy(NODE), |node| {
        assert_eq!(node.incarnation(), 1, "the crash fired\n{summary}");
        let sent = |kind| {
            node.own_votes()
                .get(&VoteKey::of_slot(VOTED_SLOT, kind))
                .map(|v| v.len())
        };
        // the vote went out once before the crash; the recovered node
        // repeats that same vote and goes on to its path vote
        assert_eq!(sent("vote"), Some(1), "{summary}");
        assert_eq!(sent("path-vote"), Some(1), "{summary}");
        // commits resume after the restart
        let later = node.commits().range(Slot(VOTED_SLOT.0 + 10)..).count();
        assert!(later >= 20, "{summary}");
    });
    run_digest(&swarm)
}

#[test]
fn a_crash_between_vote_and_path_vote_does_not_change_the_votes() {
    assert_parallel_matches(crash_after_vote);
}

const MID_CODA_DOWN: Duration = Duration::from_millis(150);
// after its restart validator 3 hears nobody this long
const UNHEARD: Duration = Duration::from_millis(50);

// The Coda votes of validator 3 up to its crash, and those it sent again
// before it could hear anyone.
#[derive(Default)]
struct CodaVotes {
    crash: Option<(Time, Slot)>,
    before: BTreeSet<(VoteKey, Vec<u8>)>,
    repeated: BTreeSet<(VoteKey, Vec<u8>)>,
}

// A Coda run (see coda.rs) in which validator 3 crashes right after its first
// message with a `step`. `mute` loses every VOTE-2 of the dummy view.
fn crash_mid_coda(
    step: Step,
    mute: bool,
    parallel: Option<Parallel<NodeId>>,
) -> (Swarm<SimNode>, Arc<Mutex<CodaVotes>>) {
    let (start, end) = (at_deadline(10), at_deadline(20));
    let starved = [NodeId::dummy(2), NodeId::dummy(3)];
    let withheld: DropRule = Box::new(move |link, message| {
        matches!(
            message.message,
            WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
        ) && link.from == NodeId::dummy(0)
            && starved.contains(&link.to)
            && (start..end).contains(&link.now)
    });
    let votes = Arc::new(Mutex::new(CodaVotes::default()));
    let unheard: DropRule = Box::new({
        let votes = votes.clone();
        move |link, _| {
            let crash = votes.lock().expect("not poisoned").crash;
            link.to == NodeId::dummy(NODE)
                && crash
                    .is_some_and(|(at, _)| (at..at + MID_CODA_DOWN + UNHEARD).contains(&link.now))
        }
    });
    let slot_of_step = move |message: &WireMessage| {
        let (slot, messages) = coda_of(message)?;
        let mut steps = messages.iter().map(|lane| lane.message.step);
        steps.any(|sent| sent == step).then_some(slot)
    };
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let mut node = validator(SEED, id, VALIDATORS);
            if mute {
                node = node.lose_coda(is_dummy_second_vote);
            }
            if id != NODE {
                return node;
            }
            let votes = votes.clone();
            node.tap_outputs(move |now, _, output| {
                let NodeOutput::Transport(outbound) = output else {
                    return;
                };
                let message = &outbound.message;
                let mut votes = votes.lock().expect("not poisoned");
                let sent = votes_of(message).into_iter();
                let sent = sent.filter(|(key, _)| key.kind.starts_with("coda-vote"));
                match votes.crash {
                    None => {
                        votes.before.extend(sent);
                        votes.crash = slot_of_step(message).map(|slot| (now, slot));
                    }
                    Some((at, _)) if now < at + MID_CODA_DOWN + UNHEARD => {
                        votes.repeated.extend(sent);
                    }
                    Some(_) => {}
                }
            })
            .crash_on_send(
                move |message| slot_of_step(message).is_some(),
                MID_CODA_DOWN,
            )
        })
        .collect();
    let network = drop_any(reliable(), vec![withheld, unheard]);
    let mut swarm = start_swarm(SEED, network, nodes, parallel);
    swarm.run_until_time(end_of(SLOTS));
    (swarm, votes)
}

fn check_mid_coda(step: Step, mute: bool, parallel: Option<Parallel<NodeId>>) -> u64 {
    let (swarm, votes) = crash_mid_coda(step, mute, parallel);
    let summary = summarize(&format!("restart mid-coda {step:?} {mute}"), &swarm);
    assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_no_equivocation(&swarm);
    let votes = votes.lock().expect("not poisoned");
    let (_, slot) = votes.crash.expect("it sent the step");
    let mut before = votes.before.iter().filter(|(key, _)| key.slot == slot);
    let lost = before.find(|vote| !votes.repeated.contains(*vote));
    assert_eq!(lost, None, "a vote not sent again\n{summary}");
    swarm.with_node(&NodeId::dummy(NODE), |node| {
        assert_eq!(node.incarnation(), 1, "the crash fired\n{summary}");
        // it took part in Coda before and after the crash
        let coda: Vec<_> = node
            .own_votes()
            .iter()
            .filter(|(key, _)| key.kind.starts_with("coda-vote"))
            .collect();
        // one message votes on every lane: the lanes are one vote here
        let votes: BTreeSet<_> = coda
            .iter()
            .map(|(key, _)| (key.slot, key.kind, key.view))
            .collect();
        assert!(votes.len() >= 2, "{summary}");
        assert!(coda.iter().all(|(_, sent)| sent.len() == 1));
        assert!(!node.committed_on(CommitPath::Coda).is_empty(), "{summary}");
        if mute {
            assert!(node.max_coda_view() >= Some(1), "{summary}");
        }
        let later = node.commits().range(Slot(30)..).count();
        assert!(later >= 20, "{summary}");
    });
    run_digest(&swarm)
}

#[test]
fn a_crash_after_a_coda_vote1_does_not_change_the_votes() {
    assert_parallel_matches(|parallel| check_mid_coda(Step::Vote1, false, parallel));
}

#[test]
fn a_crash_after_a_coda_vote2_before_a_view_change() {
    assert_parallel_matches(|parallel| check_mid_coda(Step::Vote2, true, parallel));
}

// One restart beside f silent validators. n = 8, f = 2: validators 6 and 7
// are mute from the start, so the six others are exactly a quorum and every
// slot needs every one of them. Validator 0 crashes and boots again from
// its stores 3 s later: the slots it voted in before the crash are open at
// the others, and the slots whose deadlines pass while it is down have five
// votes. A validator that came back without its votes would have to abstain
// from the slots it may have voted in, and with f silent ones those could
// never finalize: the chain would stop for good. Here the votes are
// persisted (deviation(F-persist-gate)), so the recovered validator repeats
// them and votes in the slots it missed: nothing finalizes while it is
// down, and every slot does once it is back.
const SILENT_VALIDATORS: u64 = 8;
const SILENT_SLOTS: u64 = 120;
const DOWN: (u64, u64) = (20, 50);

fn restart_beside_f_silent(parallel: Option<Parallel<NodeId>>) -> u64 {
    let validators = SILENT_VALIDATORS;
    let nodes = (0..validators)
        .map(|id| {
            if id >= 6 {
                let config = move || node_config(SEED, id, validators);
                SimNode::new(NodeId::dummy(id), mute(config))
            } else {
                validator(SEED, id, validators)
            }
        })
        .collect();
    let mut swarm = start_swarm(SEED, reliable(), nodes, parallel);
    let restarted = NodeId::dummy(0);
    let (down, up) = (at_deadline(DOWN.0), at_deadline(DOWN.1));
    crash_at(&mut swarm, restarted, down);
    restart_at(&mut swarm, restarted, up);
    swarm.run_until_time(end_of(SILENT_SLOTS));
    let summary = summarize("restart beside f silent", &swarm);

    assert_emitted_blocks_agree(&swarm);
    assert_commits_agree(&swarm);
    assert_no_equivocation(&swarm);
    // a mute validator cannot ask for what it missed: nothing is asked of it
    let horizon = Slot(SILENT_SLOTS);
    let correct = |id: NodeId| {
        if u64::from(id) < 6 {
            Slot::FIRST
        } else {
            horizon
        }
    };
    assert_blocks_agree_from(&swarm, horizon, correct);
    assert_eq!(swarm.with_node(&restarted, |node| node.incarnation()), 1);
    // five of eight are no quorum: once the slots in flight at the crash
    // are through, nothing finalizes until the sixth is back
    let settled = timestamp_of(down + Duration::from_millis(500));
    let (down, up) = (timestamp_of(down), timestamp_of(up));
    for id in (1..6).map(NodeId::dummy) {
        swarm.with_node(&id, |node| {
            let finalized = |from, to| {
                node.blocks()
                    .values()
                    .filter(|record| (from..to).contains(&record.finalized_at))
                    .count()
            };
            assert!(finalized(Timestamp::GENESIS, down) > 0, "{id:?}\n{summary}");
            assert_eq!(finalized(settled, up), 0, "{id:?}\n{summary}");
        });
    }
    run_digest(&swarm)
}

#[test]
fn a_restart_beside_f_silent_validators_keeps_the_chain_moving() {
    assert_parallel_matches(restart_beside_f_silent);
}

// A validator that crashes before it chained its first slot. Validator 3
// starts late with empty stores, as in `a_late_validator_catches_up`, and
// crashes 300 ms later, before a pulled metablock reached it: its Chain
// Sync log holds the slots Cadence committed since its boot, none of them
// chained, and not slot 0. It boots again from that log and every message
// arrives. It should pull the chain from slot 0 and emit it as the others
// do. It emits nothing, ever: recovery takes a log whose first record is
// neither chained nor slot 0 for one pruned below an anchor that was lost,
// and keeps it frozen until an anchor from State Sync, which never comes
// (the Ledger has no state to report, and the validator is not far enough
// behind to state sync), deviation(F-cs-unchained-restart).
fn crash_before_the_first_chained_slot() -> Swarm<SimNode> {
    let (boot, crash, restart) = (at_deadline(15), at_deadline(18), at_deadline(25));
    let unanswered: DropRule = Box::new(move |link, message| {
        link.to == NodeId::dummy(NODE) && link.now < crash && message.kind == "metablock-resp"
    });
    let mut swarm = swarm_on(drop_any(reliable(), vec![unanswered]), true, None);
    let late = NodeId::dummy(NODE);
    restart_at(&mut swarm, late, boot);
    crash_at(&mut swarm, late, crash);
    restart_at(&mut swarm, late, restart);
    swarm.run_until_time(end_of(SLOTS));
    swarm
}

#[test]
#[ignore = "F-cs-unchained-restart: a Chain Sync log recovered without slot 0 and without a chained slot stays frozen, so the validator never emits a block"]
fn a_validator_crashing_before_its_first_chained_slot_catches_up() {
    let swarm = crash_before_the_first_chained_slot();
    let summary = summarize("crash before the first chained slot", &swarm);
    swarm.with_node(&NodeId::dummy(NODE), |node| {
        assert_eq!(node.incarnation(), 2, "{summary}");
        assert!(!node.commits().is_empty(), "{summary}");
        assert!(!node.blocks().is_empty(), "no block emitted\n{summary}");
    });
    assert_blocks_agree(&swarm, Slot(SLOTS));
}

const ALL_DOWN_SLOT: u64 = 20;
const ALL_DOWN_FOR: Duration = Duration::from_millis(300);

// The nodes that did not emit every slot after all crashed `offset_ms` from
// the deadline of `ALL_DOWN_SLOT`, with the last slot they emitted.
fn stuck_after_a_restart_of_all(offset_ms: i64) -> Vec<(NodeId, Option<Slot>)> {
    let mut swarm = swarm(false, None);
    let offset = Duration::from_millis(offset_ms.unsigned_abs());
    let down = if offset_ms < 0 {
        at_deadline(ALL_DOWN_SLOT) - offset
    } else {
        at_deadline(ALL_DOWN_SLOT) + offset
    };
    for id in swarm.node_ids() {
        crash_at(&mut swarm, id, down);
        restart_at(&mut swarm, id, down + ALL_DOWN_FOR);
    }
    swarm.run_until_time(end_of(SLOTS));
    assert_commits_agree(&swarm);
    assert_emitted_blocks_agree(&swarm);
    assert_no_equivocation(&swarm);
    let nodes = swarm.node_ids().into_iter();
    nodes
        .filter_map(|id| {
            swarm.with_node(&id, |node| {
                assert_eq!(node.incarnation(), 1, "{id:?}");
                let complete = (0..SLOTS).all(|slot| node.blocks().contains_key(&Slot(slot)));
                (!complete).then(|| (id, node.blocks().keys().next_back().copied()))
            })
        })
        .collect()
}

// Votes go out about 500 ms before their slot's deadline, so the slots that
// stall are 24 and 25; F-da-replay lists the offsets.
#[test]
#[ignore = "F-da-replay: DA persists nothing, so after a restart of all validators nobody holds the chunks behind their votes and the chain stops for good"]
fn a_restart_of_all_validators_around_a_deadline_recovers() {
    let offsets = (-90..=40).step_by(2);
    let stuck: Vec<String> = offsets
        .map(|offset| (offset, stuck_after_a_restart_of_all(offset)))
        .filter(|(_, stuck)| !stuck.is_empty())
        .map(|(offset, stuck)| format!("{offset} ms: {stuck:?}"))
        .collect();
    assert!(
        stuck.is_empty(),
        "no recovery from a crash at these offsets from the deadline of slot {ALL_DOWN_SLOT}, \
         with the last slot emitted:\n{}",
        stuck.join("\n")
    );
}
