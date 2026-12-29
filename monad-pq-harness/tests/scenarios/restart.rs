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
//! and view: the wire records of all its incarnations are compared.

use monad_pq_coda::CodaMessage;
use monad_pq_harness::{
    prelude::*,
    sim::{Mute, timestamp_of},
};

const VALIDATORS: u64 = 4;
const SLOTS: u64 = 60;
const SEED: u64 = 0x2E57;
const NODE: u64 = 3;

fn base(validators: u64, slots: u64) -> Scenario {
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(slots)
        .scheme(Scheme::D33LeanSig)
}

// down from genesis until `boot`
fn late_start(scenario: Scenario, boot: u64) -> Scenario {
    scenario.join(Slot(boot), NODE, Stores::Empty)
}

fn last_block(swarm: &Swarm<SimNode>, id: u64) -> Option<Slot> {
    let id = NodeId::dummy(id);
    swarm.with_node(&id, |node| node.blocks().keys().next_back().copied())
}

// slots commit a few slots ahead of their deadlines (early votes),
// deviation(F-early-commit)
fn at_crash(swarm: &Swarm<SimNode>) -> Slot {
    swarm
        .with_node(&NodeId::dummy(NODE), |node| node.last_block_at_crash())
        .expect("blocks before the crash")
}

pub(crate) fn crash_and_restart() -> Scenario {
    base(VALIDATORS, SLOTS)
        .crash(Slot(10), NODE, Loses::Memory)
        .restart(Slot(20), NODE, Persist::Kept)
}

pub(crate) fn late_validator() -> Scenario {
    late_start(base(VALIDATORS, SLOTS), 15)
}

fn crashed() -> Scenario {
    crash_and_restart()
        .sim_probe(Slot(19), |swarm, _| {
            let at_crash = at_crash(swarm);
            assert!(swarm.with_node(&NodeId::dummy(NODE), |node| node.is_down()));
            assert_eq!(last_block(swarm, NODE), Some(at_crash));
            // the other three are a quorum and carry on without it
            for id in 0..NODE {
                let last = last_block(swarm, id).expect("blocks");
                assert!(last.0 >= at_crash.0 + 5, "node {id} at {last:?}");
            }
        })
        // at boot, before any message can arrive (LATENCY), the fresh node
        // re-emits its blocks from the kept Chain Sync store
        .sim_probe(Slot(20), |swarm, _| {
            let at_crash = at_crash(swarm);
            let down = NodeId::dummy(NODE);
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
        })
        .sim_check(|swarm, _| {
            assert_blocks_agree(swarm, Slot(SLOTS));
            swarm.with_node(&NodeId::dummy(NODE), |node| {
                assert_eq!(node.incarnation(), 1);
                assert!(node.discarded() > 0);
            });
        })
}

const VOTED_SLOT: Slot = Slot(12);

fn crash_after_vote() -> Scenario {
    base(VALIDATORS, SLOTS)
        .sim_node(NODE, |spec| {
            let vote = |message: &WireMessage| {
                matches!(
                    cadence_of(message),
                    Some(CadenceWireMsg::Vote { slot, .. }) if slot == VOTED_SLOT
                )
            };
            spec.validator()
                .crash_on_send(vote, Duration::from_millis(150))
        })
        // validator 2 is mute in Cadence, so every quorum needs validator 3:
        // the slot waits for its recovery and its path vote,
        // deviation(F-halted-without-pathvote)
        .sim_drop([2], |_| {
            Box::new(|link, message| {
                link.from == NodeId::dummy(2) && matches!(message.message, WireMessage::Cadence(_))
            })
        })
        .sim_check(|swarm, _| {
            let summary = summarize("restart after vote", swarm);
            assert_blocks_agree(swarm, Slot(SLOTS));
            swarm.with_node(&NodeId::dummy(NODE), |node| {
                assert_eq!(node.incarnation(), 1, "the crash fired\n{summary}");
                let sent = |kind| {
                    node.own_votes()
                        .get(&(VOTED_SLOT, kind, 0))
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
        })
}

// a Coda run (see coda.rs): validator 0's signed headers and chunks never
// reach 2 and 3 in a window, and, if `mute`, every view-1 VOTE-1 is dropped
// so Coda reaches view 2; validator 3 crashes right after its first Coda message of `kind`
fn crash_mid_coda(kind: &'static str, mute: bool) -> Scenario {
    let scenario = base(VALIDATORS, SLOTS)
        .sim_drop_during(Slot(10), Slot(20), [0], |_| {
            let starved = [NodeId::dummy(2), NodeId::dummy(3)];
            Box::new(move |link, message| {
                matches!(
                    message.message,
                    WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
                ) && link.from == NodeId::dummy(0)
                    && starved.contains(&link.to)
            })
        })
        .sim_node(NODE, move |spec| {
            let coda = move |message: &WireMessage| {
                coda_of(message).is_some_and(|(_, message)| {
                    let name = match message {
                        CodaMessage::Prepare { .. } => "coda-prepare",
                        CodaMessage::Vote1 { .. } => "coda-vote1",
                        CodaMessage::Vote2 { .. } => "coda-vote2",
                        CodaMessage::Echo { .. } => "coda-echo",
                    };
                    name == kind
                })
            };
            spec.validator()
                .crash_on_send(coda, Duration::from_millis(150))
        });
    let scenario = if mute {
        scenario.sim_drop(0..VALIDATORS, |_| {
            Box::new(|_, message| {
                matches!(
                    coda_of(&message.message),
                    Some((_, CodaMessage::Vote1 { view: 1, .. }))
                )
            })
        })
    } else {
        scenario
    };
    scenario.sim_check(move |swarm, _| {
        let summary = summarize(&format!("restart mid-coda {kind} {mute}"), swarm);
        assert_blocks_agree(swarm, Slot(SLOTS));
        swarm.with_node(&NodeId::dummy(NODE), |node| {
            assert_eq!(node.incarnation(), 1, "the crash fired\n{summary}");
            // it took part in Coda before and after the crash
            let coda: Vec<_> = node
                .own_votes()
                .iter()
                .filter(|((_, name, _), _)| name.starts_with("coda-vote"))
                .collect();
            assert!(coda.len() >= 2, "{summary}");
            assert!(coda.iter().all(|(_, sent)| sent.len() == 1));
            assert!(!node.committed_on(CommitPath::Coda).is_empty(), "{summary}");
            if mute {
                assert!(node.max_coda_view() >= Some(2), "{summary}");
            }
            let later = node.commits().range(Slot(30)..).count();
            assert!(later >= 20, "{summary}");
        });
    })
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

fn restart_beside_f_silent() -> Scenario {
    let mut scenario = base(SILENT_VALIDATORS, SILENT_SLOTS);
    for id in 6..SILENT_VALIDATORS {
        scenario = scenario.behavior(id, Mute::new);
    }
    scenario
        .crash(Slot(DOWN.0), 0, Loses::Memory)
        .restart(Slot(DOWN.1), 0, Persist::Kept)
        .sim_check(|swarm, _| {
            let summary = summarize("restart beside f silent", swarm);
            assert_emitted_blocks_agree(swarm);
            assert_commits_agree(swarm);
            // a mute validator cannot ask for what it missed: nothing is asked of it
            let horizon = Slot(SILENT_SLOTS);
            let correct = |id: NodeId| {
                if u64::from(id) < 6 {
                    Slot::FIRST
                } else {
                    horizon
                }
            };
            assert_blocks_agree_from(swarm, horizon, correct);
            let restarted = NodeId::dummy(0);
            assert_eq!(swarm.with_node(&restarted, |node| node.incarnation()), 1);
            // five of eight are no quorum: once the slots in flight at the crash
            // are through, nothing finalizes until the sixth is back
            let (down, up) = (at_deadline(DOWN.0), at_deadline(DOWN.1));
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
        })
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
fn unchained_restart() -> Scenario {
    late_start(base(VALIDATORS, SLOTS), 15)
        .sim_drop_during(Slot(0), Slot(18), [NODE], |_| {
            Box::new(|link, message| {
                link.to == NodeId::dummy(NODE) && message.kind == "metablock-resp"
            })
        })
        .crash(Slot(18), NODE, Loses::Memory)
        .restart(Slot(25), NODE, Persist::Kept)
}

fn crash_before_the_first_chained_slot() -> Scenario {
    unchained_restart().sim_check(|swarm, _| {
        let summary = summarize("crash before the first chained slot", swarm);
        swarm.with_node(&NodeId::dummy(NODE), |node| {
            assert_eq!(node.incarnation(), 2, "{summary}");
            assert!(!node.commits().is_empty(), "{summary}");
            assert!(!node.blocks().is_empty(), "no block emitted\n{summary}");
        });
        assert_blocks_agree(swarm, Slot(SLOTS));
    })
}

fn crash_before_the_first_chained_slot_today() -> Scenario {
    unchained_restart()
        .outcome(Outcome::Characterize)
        .sim_check(|swarm, _| {
            let summary = summarize("crash before the first chained slot today", swarm);
            swarm.with_node(&NodeId::dummy(NODE), |node| {
                assert_eq!(node.incarnation(), 2, "{summary}");
                assert!(node.commits().range(Slot(30)..).count() >= 20, "{summary}");
                assert!(node.blocks().is_empty(), "{summary}");
            });
            assert_blocks_agree_from(swarm, Slot(SLOTS), |id| {
                if u64::from(id) == NODE {
                    Slot(SLOTS)
                } else {
                    Slot::FIRST
                }
            });
        })
}

scenario! {
    fn a_crashed_validator_recovers_from_its_stores() {
        crashed()
    }

    fn a_late_validator_catches_up() {
        late_validator()
            .sim_probe(Slot(14), |swarm, _| assert_eq!(last_block(swarm, NODE), None))
            .sim_check(|swarm, _| {
                assert_blocks_agree(swarm, Slot(SLOTS));
                swarm.with_node(&NodeId::dummy(NODE), |node| {
                    assert_eq!(node.incarnation(), 1)
                });
            })
    }

    fn a_crash_between_vote_and_path_vote_does_not_change_the_votes() {
        crash_after_vote()
    }

    fn a_crash_after_a_coda_vote1_does_not_change_the_votes() {
        crash_mid_coda("coda-vote1", false)
    }

    fn a_crash_after_a_coda_vote2_before_a_view_change() {
        crash_mid_coda("coda-vote2", true)
    }

    fn a_restart_beside_f_silent_validators_keeps_the_chain_moving() {
        restart_beside_f_silent()
    }

    #[ignore = "F-cs-unchained-restart: a Chain Sync log recovered without slot 0 and without a chained slot stays frozen, so the validator never emits a block"]
    fn a_validator_crashing_before_its_first_chained_slot_catches_up() {
        crash_before_the_first_chained_slot()
    }

    fn a_validator_crashing_before_its_first_chained_slot_never_emits_a_block_today() {
        crash_before_the_first_chained_slot_today()
    }
}
