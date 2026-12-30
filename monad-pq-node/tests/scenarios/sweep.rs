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

//! A randomized adversarial sweep of the node swarm: many short runs, each
//! a function of its seed alone. A run draws
//!
//! - n in 4..=8 validators on a constant-latency network or on the testnet
//!   geography (with its own delta), with windows of 15 to 30 slots, so that
//!   the run agrees on the deadlines of at least two windows, the first of
//!   them always while the faults last,
//! - up to f faulty validators, f the largest count below a third of n:
//!   mute (nothing it sends reaches the wire), a silent proposer (its own
//!   proposals never leave it), a liar (for every slot of the fault window
//!   the others get, ahead of what it really sends, its signed vote of ⊥
//!   for every lane, its signed path vote of fast ⊥, its `Finalized` of the
//!   empty metablock, its chain vote for a chain that does not exist, and
//!   every message of Coda and of the deadline agreements of the next two
//!   windows and of windows far ahead, with wrong values that differ by
//!   receiver) or, at most once, an equivocating proposer (two signed
//!   proposals per lane, one for each half of the others),
//! - faults of the network and of the hosts: random loss, a partition of the
//!   validators into two groups, one validator whose messages leave up to
//!   800 ms late, all over by `GST_SLOT`, and one validator that crashes and
//!   boots again from its stores, at a time before `GST_SLOT` or right after
//!   its first vote of a kind in a deadline agreement,
//! - clock offsets within `MAX_SKEW` in half the runs.
//!
//! What the model promises, and every run asserts:
//!
//! - safety, at all times and whatever the network does, as long as at most
//!   f validators are Byzantine: no two validators emit different entries
//!   for a slot, commit different metablocks or open a slot with different
//!   deadlines, in any incarnation, and none sends two different votes under
//!   one key, those of the deadline agreements included. The first deadline
//!   of a window lies between the smallest and the largest input that the
//!   correct validators gave. Every faulty validator runs the correct node
//!   (it misbehaves on the wire or in DA only; the liar's lies are injected
//!   beside it), and a validator that crashed recovers its votes from its
//!   stores, so the checks cover every validator.
//! - liveness after the faults end (partial synchrony): the correct
//!   validators hold more than two thirds of the stake, so from `GST_SLOT`
//!   on, with every message arriving within delta, every correct validator
//!   (the one that crashed too, and a silent proposer) emits every slot
//!   below `HORIZON` by the end of the run, the slots of the fault window
//!   included. Nothing is promised to a mute validator (it cannot ask for
//!   what it missed), to the liar or to the equivocator. Before `GST_SLOT` nothing is
//!   promised either: a run may stall there.
//!
//! The crash is not one of the f faults: a validator that is down and comes
//! back with its stores is a slow correct validator.
//!
//! One open issue is met by about one run in two thousand and is left out of
//! the liveness check, by its cause and not by its effect: a validator that
//! crashes before it emitted its first block may never emit one
//! (deviation(F-cs-unchained-restart)). Such a run is counted and printed, its
//! safety is checked as any other's, and `the_unchained_restart_runs_are_live`
//! holds the seeds found so far to the full check.
//!
//! `SWEEP_SEEDS=a..b` chooses the seeds and `SWEEP_SEED=s` reruns one (with
//! `PQ_SIM_VERBOSE=1` for the per-node summary); `SWEEP_RUNS=k` runs the
//! seeds `0..k`. A failing run prints its seed and its faults. The long
//! sweep: `cargo test --release -p monad-pq-node --test scenarios sweep --
//! --ignored --nocapture`.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Mutex,
    time::Duration,
};

use monad_pq_api::{
    Entry, Lane, Lanes, Metablock, NodeId, Slot, Timestamp, TimestampDelta,
    chain_sync::{ChainHash, ChainPrefix, ChainSyncMessage, ChainVote},
    da::Scheme,
};
use monad_pq_cadence::{CadenceWireMsg, LaneMessage, PathEntry, WindowMessage};
use monad_pq_coda::Choice;
use monad_pq_node::config::Config;
use monad_sim::ClockDiff;
use monad_sim_swarm::{Parallel, RegionTable, Swarm};
use rapidhash::v3::rapidhash_v3;

use crate::{
    equivocator::{Equivocations, equivocator},
    harness::{
        DropRule, SimMessage, SimNode, assert_blocks_agree_from, assert_commits_agree,
        assert_emitted_blocks_agree, assert_no_equivocation, assert_windows_agree, at_deadline,
        cadence_message, chain_sync_message, coda_statements, crash_at, deadline_of_slot, describe,
        drop_any, end_of, factory, geo, geo_network, lane_slots, mute, node_config, reliable,
        restart_at, run_digest, silent_proposers, start_swarm, summarize, votes_of, wan_config,
        wan_links, window_message, with_windows,
    },
};

const SLOTS: u64 = 100;
// every correct validator emits the slots below it by the end of the run
const HORIZON: Slot = Slot(SLOTS - 10);
// the first slot whose deadline no fault outlasts
const GST_SLOT: u64 = 40;
// the first slot a fault may start at
const FAULTS_FROM: u64 = 5;
// the delta of the geographic runs (as wan.rs: the testnet's longest
// one-way delay is 119 ms)
const GEO_DELTA: TimestampDelta = TimestampDelta::from_millis(150);
const JITTER: Duration = Duration::from_millis(3);
// clocks are off by at most this much either way
const MAX_SKEW: Duration = Duration::from_millis(75);
// a lie is told this long before its slot's deadline: the slot is open and
// none of its proposals is out
const LIE_LEAD: Duration = Duration::from_millis(600);
// no window opens later than its natural deadline by more than this: the
// faults last 3.5 s, and a crash in an agreement at most 1 s
const MAX_SHIFT: Duration = Duration::from_secs(6);
// the windows, past the first, that every run reaches
const WINDOWS: usize = 2;

// when a validator crashes, and for how long
#[derive(Clone, Copy, Debug)]
enum Crash {
    // both as slot deadlines
    At {
        down: u64,
        up: u64,
    },
    // right after its first vote of the kind in the agreement on the window,
    // if it sends one: a validator that is behind may not
    InAgreement {
        window: u64,
        kind: &'static str,
        down_ms: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    Mute,
    SilentProposer,
    Liar,
    Equivocator,
}

#[derive(Clone, Debug)]
struct Case {
    seed: u64,
    n: u64,
    geo: bool,
    // slots per window, and those up to the sync boundary
    window: (u64, u64),
    faults: BTreeMap<u64, Fault>,
    crash: Option<(u64, Crash)>,
    // the messages of this validator leave this many ms late
    lag: Option<(u64, u64)>,
    // one side of the split (the rest is the other) and its window in slots
    partition: Option<(Vec<u64>, u64, u64)>,
    // each message is lost with this probability before the GST
    loss: f64,
    // per validator, in ms
    offsets_ms: Vec<i64>,
}

// splitmix64: a stream that is a function of the seed alone
pub struct Draw(pub u64);

impl Draw {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    // uniform in [from, to)
    pub fn within(&mut self, range: Range<u64>) -> u64 {
        range.start + self.next() % (range.end - range.start)
    }

    pub fn one_in(&mut self, k: u64) -> bool {
        self.next().is_multiple_of(k)
    }
}

impl Case {
    fn of(seed: u64) -> Self {
        let mut draw = Draw(seed);
        let n = draw.within(4..9);
        let f = (n - 1) / 3;
        let geo = draw.one_in(3);

        let mut faults = BTreeMap::new();
        for _ in 0..draw.within(0..f + 1) {
            let (id, kind) = (draw.within(0..n), draw.within(0..4));
            // a validator drawn twice has one fault
            if faults.contains_key(&id) {
                continue;
            }
            let equivocates = faults.values().any(|fault| *fault == Fault::Equivocator);
            let fault = match kind {
                0 => Fault::Mute,
                1 => Fault::SilentProposer,
                2 => Fault::Liar,
                _ if equivocates => Fault::Mute,
                _ => Fault::Equivocator,
            };
            faults.insert(id, fault);
        }

        let crash = draw.one_in(2).then(|| {
            let id = draw.within(0..n);
            let down = draw.within(FAULTS_FROM..GST_SLOT - 5);
            let up = draw.within(down + 1..GST_SLOT);
            (id, Crash::At { down, up })
        });
        // a validator that crashes is not also faulty
        let crash = crash.filter(|(id, _)| !faults.contains_key(id));

        let partition = draw.one_in(2).then(|| {
            let size = draw.within(1..n);
            let mut ids: Vec<u64> = (0..n).collect();
            // a seeded choice of `size` validators
            for i in 0..size as usize {
                let j = i + draw.within(0..n - i as u64) as usize;
                ids.swap(i, j);
            }
            ids.truncate(size as usize);
            ids.sort_unstable();
            let from = draw.within(FAULTS_FROM..GST_SLOT - 5);
            let to = draw.within(from + 1..GST_SLOT);
            (ids, from, to)
        });

        let loss = [0.0, 0.0, 0.02, 0.05, 0.10][draw.within(0..5) as usize];

        let skewed = draw.one_in(2);
        let bound = MAX_SKEW.as_millis() as u64;
        let offsets_ms = (0..n)
            .map(|_| {
                let offset = draw.within(0..2 * bound + 1) as i64 - bound as i64;
                if skewed { offset } else { 0 }
            })
            .collect();

        let slots = [15, 20, 30][draw.within(0..3) as usize];
        let window = (slots, slots - draw.within(5..slots / 2 + 1));

        let in_agreement = Crash::InAgreement {
            window: draw.within(1..WINDOWS as u64 + 1),
            kind: ["window-vote1", "window-vote2", "window-finalized"][draw.within(0..3) as usize],
            down_ms: draw.within(50..1000),
        };
        let moves = draw.one_in(2);
        let crash = crash.map(|(id, at)| (id, if moves { in_agreement } else { at }));

        let lag = draw
            .one_in(3)
            .then(|| (draw.within(0..n), draw.within(100..800)));

        Self {
            seed,
            n,
            geo,
            window,
            faults,
            crash,
            lag,
            partition,
            loss,
            offsets_ms,
        }
    }

    fn config(&self, id: u64) -> Config {
        let mut config = if self.geo {
            wan_config(self.seed, id, self.n, GEO_DELTA)
        } else {
            node_config(self.seed, id, self.n)
        };
        // hollow chunks lose their payload when a crash drops its last holder
        let scheme = &mut config.node.proposal.encoding_scheme;
        if self.crash.is_some() {
            *scheme = match *scheme {
                Scheme::D33HollowSecp => Scheme::D33Secp,
                Scheme::D33HollowLeanSig => Scheme::D33LeanSig,
                real => real,
            };
        }
        let (slots, boundary) = self.window;
        with_windows(config, slots, boundary)
    }

    fn node(&self, id: u64, equivocated: &Equivocations) -> SimNode {
        let node_id = NodeId::dummy(id);
        let config = {
            let case = self.clone();
            move || case.config(id)
        };
        let node = match self.faults.get(&id) {
            Some(Fault::Mute) => SimNode::new(node_id, mute(config)),
            Some(Fault::Equivocator) => {
                // every second of its lanes in the fault window, and the
                // second half of the others gets the twin proposal
                let targets: BTreeSet<Slot> =
                    lane_slots(&config(), node_id, FAULTS_FROM, GST_SLOT, 2)
                        .into_iter()
                        .collect();
                let others: Vec<NodeId> = (0..self.n)
                    .filter(|other| *other != id)
                    .map(NodeId::dummy)
                    .collect();
                let half_b = others[others.len() / 2..].to_vec();
                equivocator(
                    node_id,
                    config,
                    half_b,
                    move |slot| targets.contains(&slot),
                    equivocated.clone(),
                )
            }
            Some(Fault::SilentProposer | Fault::Liar) | None => {
                SimNode::new(node_id, factory(config))
            }
        };
        let node = match self.lag {
            Some((late, ms)) if late == id => {
                let held = Duration::from_millis(ms);
                let times = at_deadline(FAULTS_FROM)..at_deadline(GST_SLOT) - held;
                node.delay_sends(move |now, _| times.contains(&now).then_some(held))
            }
            _ => node,
        };
        let node = match self.crash {
            Some((
                crashed,
                Crash::InAgreement {
                    window,
                    kind,
                    down_ms,
                },
            )) if crashed == id => {
                let first_slot = Slot(window * self.window.0);
                let is_vote = move |message: &_| {
                    let votes = votes_of(message);
                    votes
                        .iter()
                        .any(|(key, _)| (key.slot, key.kind) == (first_slot, kind))
                };
                node.crash_on_send(is_vote, Duration::from_millis(down_ms))
            }
            _ => node,
        };
        let offset = self.offsets_ms[id as usize];
        node.with_clock_offset(ClockDiff(i128::from(offset) * 1_000_000))
    }

    fn rules(&self) -> Vec<DropRule> {
        let silent: BTreeSet<NodeId> = self
            .faults
            .iter()
            .filter(|(_, fault)| **fault == Fault::SilentProposer)
            .map(|(id, _)| NodeId::dummy(*id))
            .collect();
        let mut rules = vec![silent_proposers(&self.config(0), silent)];
        if self.loss > 0.0 {
            // a message is lost by a hash of the seed, its link, its time
            // and its size (so the run is the same on every engine)
            let (seed, gst) = (self.seed, at_deadline(GST_SLOT));
            let threshold = (self.loss * u64::MAX as f64) as u64;
            rules.push(Box::new(move |link, message| {
                if link.now >= gst {
                    return false;
                }
                let mut key = Vec::with_capacity(48);
                key.extend_from_slice(&seed.to_le_bytes());
                key.extend_from_slice(&u64::from(link.from).to_le_bytes());
                key.extend_from_slice(&u64::from(link.to).to_le_bytes());
                key.extend_from_slice(&link.now.0.to_le_bytes());
                key.extend_from_slice(&(message.message.payload().len() as u64).to_le_bytes());
                rapidhash_v3(&key) < threshold
            }));
        }
        rules
    }

    // What a Byzantine validator may send under its own name and key, for
    // every slot of the fault window, to every other validator, before the
    // slot's proposals are out: the first message of a sender counts, so
    // these take the seats of what the validator really sends later.
    fn lie(&self, swarm: &mut Swarm<SimNode>, liar: u64) {
        let lanes = self.config(liar).node.proposal.num_lanes;
        let key = NodeId::dummy(liar).keypair();
        let bottom: Metablock = Lanes::new(lanes, |_| Entry::Excluded);
        let fast_bottom = Lanes::new(lanes, |_| PathEntry::Fast(Entry::Excluded));
        for slot in (FAULTS_FROM..GST_SLOT).map(Slot) {
            let vote = ChainVote {
                prefix: ChainPrefix {
                    cap: Slot(slot.0 + 30),
                    hash: ChainHash([0xF0; 32]),
                },
                held_from: Slot::FIRST,
            };
            let lies = [
                cadence_message(CadenceWireMsg::signed_vote(slot, bottom.clone(), &key)),
                cadence_message(CadenceWireMsg::signed_path_vote(
                    slot,
                    fast_bottom.clone(),
                    &key,
                )),
                cadence_message(CadenceWireMsg::Finalized {
                    slot,
                    metablock: bottom.clone(),
                }),
                chain_sync_message(ChainSyncMessage::Vote(vote)),
            ];
            let at = at_deadline(slot.0) - LIE_LEAD;
            for to in (0..self.n).filter(|to| *to != liar) {
                for lie in &lies {
                    swarm.inject(at, &NodeId::dummy(to), NodeId::dummy(liar), lie.clone());
                }
            }
        }
    }

    // every step of Coda for the slot and for windows near and far, with
    // values that differ by receiver
    fn lie_in_coda(&self, swarm: &mut Swarm<SimNode>, liar: u64) {
        let lanes = self.config(liar).node.proposal.num_lanes;
        let unknown = alloy_rlp::decode_exact(alloy_rlp::encode([0xEE; 32])).expect("32 bytes");
        let entries = [
            Choice::Empty,
            Choice::Value(Entry::Excluded),
            Choice::Value(Entry::Included(unknown)),
        ];
        let slots = self.window.0;
        for slot in FAULTS_FROM..GST_SLOT {
            let at = at_deadline(slot) - LIE_LEAD;
            let next = slot / slots + 1;
            let windows = [next, next + 1, 1000, u64::MAX / slots];
            let firsts = windows.map(|window| Slot(window * slots));
            for to in (0..self.n).filter(|to| *to != liar) {
                let mut draw = Draw(self.seed ^ (slot << 32) ^ (to << 48));
                let mut lies: Vec<SimMessage> = Vec::new();
                let mut messages = Vec::new();
                for lane in 0..lanes {
                    let lane = Lane::from_u8(lane as u8).expect("a lane");
                    let input = entries[draw.within(0..3) as usize];
                    let value = entries[draw.within(0..3) as usize];
                    let statements = coda_statements(input, value).into_iter();
                    messages.extend(statements.map(|message| LaneMessage { lane, message }));
                }
                lies.push(cadence_message(CadenceWireMsg::Coda {
                    slot: Slot(slot),
                    messages,
                }));
                // the slot after a first one names no window
                for first in firsts.into_iter().chain([Slot(next * slots + 1)]) {
                    let deadlines = [
                        Timestamp::from_nanos(0),
                        Timestamp::from_nanos(u128::MAX),
                        deadline_of_slot((next - 1) * slots),
                        deadline_of_slot(next * slots + 600),
                    ];
                    let input = deadlines[draw.within(0..4) as usize];
                    let value = deadlines[draw.within(0..4) as usize];
                    let statements = coda_statements(input, value).into_iter();
                    let statements = statements.map(WindowMessage::Coda);
                    let all = statements.chain([WindowMessage::Finalized(value)]);
                    lies.extend(all.map(|message| window_message(first, message)));
                }
                for lie in lies {
                    swarm.inject(at, &NodeId::dummy(to), NodeId::dummy(liar), lie);
                }
            }
        }
    }

    // the validators the liveness check leaves out
    fn unpromised(&self) -> BTreeSet<NodeId> {
        self.faults
            .iter()
            .filter(|(_, fault)| **fault != Fault::SilentProposer)
            .map(|(id, _)| NodeId::dummy(*id))
            .collect()
    }

    fn run(&self, parallel: Option<Parallel<NodeId>>) -> Swarm<SimNode> {
        let equivocated = Equivocations::default();
        let nodes = (0..self.n).map(|id| self.node(id, &equivocated)).collect();
        let network = if self.geo {
            let geo = geo(&RegionTable::mcp_testnet(), self.n, self.seed);
            geo_network(&geo, &wan_links(JITTER))
        } else {
            reliable()
        };
        let mut network = drop_any(network, self.rules());
        if let Some((side, from, to)) = &self.partition {
            let window = at_deadline(*from)..at_deadline(*to);
            let rest = (0..self.n).filter(|id| !side.contains(id));
            let groups: [Vec<NodeId>; 2] = [
                side.iter().copied().map(NodeId::dummy).collect(),
                rest.map(NodeId::dummy).collect(),
            ];
            network = network.partition(window, groups);
        }
        let mut swarm = start_swarm(self.seed, network, nodes, parallel);
        for (id, fault) in &self.faults {
            if *fault == Fault::Liar {
                self.lie(&mut swarm, *id);
                self.lie_in_coda(&mut swarm, *id);
            }
        }
        if let Some((id, Crash::At { down, up })) = self.crash {
            crash_at(&mut swarm, NodeId::dummy(id), at_deadline(down));
            restart_at(&mut swarm, NodeId::dummy(id), at_deadline(up));
        }
        // a window that opened late moves the deadlines after it
        let mut end = end_of(SLOTS);
        swarm.run_until_time(end);
        while end < end_of(SLOTS) + shift(&swarm).min(MAX_SHIFT) {
            end = end_of(SLOTS) + shift(&swarm).min(MAX_SHIFT);
            swarm.run_until_time(end);
        }
        swarm
    }

    // safety over every validator, then liveness over the correct ones.
    // `strict`: no run is excused for the open issue.
    fn check(&self, swarm: &Swarm<SimNode>, strict: bool) -> Met {
        let summary = summarize(&format!("sweep {}", self.seed), swarm);
        assert_emitted_blocks_agree(swarm);
        assert_commits_agree(swarm);
        assert_no_equivocation(swarm);
        let byzantine = self.unpromised();
        let windows = assert_windows_agree(swarm, self.window.0, |id| !byzantine.contains(&id));
        let incarnation = |id| swarm.with_node(&NodeId::dummy(id), |node| node.incarnation());
        let crash_in_agreement = match self.crash {
            None => false,
            Some((id, Crash::At { .. })) => {
                assert_eq!(incarnation(id), 1, "the crash fired\n{summary}");
                false
            }
            Some((id, Crash::InAgreement { .. })) => incarnation(id) == 1,
        };
        let mut unpromised = self.unpromised();
        let stuck = stuck(swarm, &unpromised);
        // deviation(F-cs-unchained-restart): the validator that crashed had
        // not emitted a block yet, and it alone is stuck, without any block
        let gap = self.crash.map(|(id, _)| NodeId::dummy(id)).filter(|id| {
            let fresh = swarm.with_node(id, |node| {
                node.incarnation() == 1 && node.last_block_at_crash().is_none()
            });
            fresh && !strict && stuck == [(*id, None)]
        });
        if let Some(id) = gap {
            unpromised.insert(id);
        } else {
            assert!(stuck.is_empty(), "no progress at {stuck:?}\n{summary}");
        }
        assert_blocks_agree_from(swarm, HORIZON, |id| {
            if unpromised.contains(&id) {
                HORIZON
            } else {
                Slot::FIRST
            }
        });
        let shift = shift(swarm);
        assert!(shift <= MAX_SHIFT, "a delay of {shift:?}\n{summary}");
        assert!(windows.len() >= WINDOWS, "opened {windows:?}\n{summary}");
        let outcomes = windows.values();
        let split = outcomes.filter(|window| window.inputs.start() != window.inputs.end());
        Met {
            unchained_restart: gap.is_some(),
            crash_in_agreement,
            split_inputs: split.count() > 0,
            shift,
        }
    }
}

// what a run went through, beyond its case
#[derive(Clone, Copy, Debug)]
struct Met {
    // deviation(F-cs-unchained-restart)
    unchained_restart: bool,
    crash_in_agreement: bool,
    // the correct validators gave different inputs for a window
    split_inputs: bool,
    // the longest delay of a deadline
    shift: Duration,
}

// how far the latest deadline any validator opened is past the natural one
fn shift(swarm: &Swarm<SimNode>) -> Duration {
    let shifts = swarm.node_ids().into_iter().filter_map(|id| {
        swarm.with_node(&id, |node| {
            let (slot, deadline) = node.deadlines().last_key_value()?;
            let shift = deadline.as_nanos() - deadline_of_slot(slot.0).as_nanos();
            Some(Duration::from_nanos(
                u64::try_from(shift).unwrap_or(u64::MAX),
            ))
        })
    });
    shifts.max().unwrap_or_default()
}

// the promised validators that did not emit every slot below the horizon,
// with their last emitted slot
fn stuck(swarm: &Swarm<SimNode>, unpromised: &BTreeSet<NodeId>) -> Vec<(NodeId, Option<Slot>)> {
    swarm
        .node_ids()
        .into_iter()
        .filter(|id| !unpromised.contains(id))
        .filter_map(|id| {
            swarm.with_node(&id, |node| {
                let complete = (0..HORIZON.0).all(|slot| node.blocks().contains_key(&Slot(slot)));
                (!complete).then(|| (id, node.blocks().keys().next_back().copied()))
            })
        })
        .collect()
}

pub fn panic_text(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = panic.downcast_ref::<String>() {
        text.clone()
    } else if let Some(text) = panic.downcast_ref::<&str>() {
        (*text).to_owned()
    } else {
        "a panic without a message".to_owned()
    }
}

// SWEEP_SEED=s, SWEEP_SEEDS=a..b or SWEEP_RUNS=k; else the default
fn seeds(default: Range<u64>) -> Range<u64> {
    let number = |text: &str| -> u64 { text.trim().parse().expect("a seed is a number") };
    if let Ok(seed) = std::env::var("SWEEP_SEED") {
        let seed = number(&seed);
        return seed..seed + 1;
    }
    if let Ok(range) = std::env::var("SWEEP_SEEDS") {
        let (from, to) = range.split_once("..").expect("SWEEP_SEEDS=a..b");
        return number(from)..number(to);
    }
    if let Ok(runs) = std::env::var("SWEEP_RUNS") {
        return 0..number(&runs);
    }
    default
}

#[derive(Clone, Copy)]
struct Checks {
    // the 4-thread parallel engine must give the sequential run
    engines: bool,
    // no run is excused for the open issue
    strict: bool,
}

fn run_seed(seed: u64, checks: Checks) -> Result<Met, String> {
    let case = Case::of(seed);
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let swarm = case.run(None);
        let met = case.check(&swarm, checks.strict);
        if checks.engines {
            let parallel = case.run(Some(Parallel::default().threads(4)));
            assert_eq!(run_digest(&parallel), run_digest(&swarm), "4 threads");
        }
        met
    }));
    outcome.map_err(|panic| format!("seed {seed}: {}\n  {case:?}", panic_text(&*panic)))
}

// runs the seeds on every core; panics with the failing seeds, each a rerun
// with SWEEP_SEED away
fn sweep(seeds: impl Iterator<Item = u64> + Send, checks: Checks) -> Vec<(u64, Met)> {
    let workers = std::thread::available_parallelism().map_or(1, |n| n.get());
    let next = Mutex::new(seeds);
    let runs = Mutex::new(0u64);
    let passed = Mutex::new(Vec::new());
    let failures = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let Some(seed) = next.lock().expect("not poisoned").next() else {
                        return;
                    };
                    *runs.lock().expect("not poisoned") += 1;
                    match run_seed(seed, checks) {
                        Ok(met) => passed.lock().expect("not poisoned").push((seed, met)),
                        Err(failure) => {
                            eprintln!("SWEEP FAILED {failure}");
                            failures.lock().expect("not poisoned").push((seed, failure));
                        }
                    }
                }
            });
        }
    });
    let runs = runs.into_inner().expect("not poisoned");
    let mut passed: Vec<(u64, Met)> = passed.into_inner().expect("not poisoned");
    passed.sort_unstable_by_key(|(seed, _)| *seed);
    let count = |has: fn(&Met) -> bool| passed.iter().filter(|(_, met)| has(met)).count();
    let known: Vec<u64> = passed
        .iter()
        .filter(|(_, met)| met.unchained_restart)
        .map(|(seed, _)| *seed)
        .collect();
    let mut failures = failures.into_inner().expect("not poisoned");
    failures.sort();
    eprintln!(
        "sweep: {runs} runs, {} failed, {} met F-cs-unchained-restart {known:?}; \
         {} crashed in a deadline agreement, {} gave one different inputs, \
         {} opened a window late (by {:?} at most)",
        failures.len(),
        known.len(),
        count(|met| met.crash_in_agreement),
        count(|met| met.split_inputs),
        count(|met| !met.shift.is_zero()),
        passed
            .iter()
            .map(|(_, met)| met.shift)
            .max()
            .unwrap_or_default(),
    );
    let failed: Vec<u64> = failures.iter().map(|(seed, _)| *seed).collect();
    assert!(
        failures.is_empty(),
        "{} of {runs} runs failed, seeds {failed:?}; rerun one with SWEEP_SEED=<seed>\n{}",
        failures.len(),
        failures
            .iter()
            .map(|(_, failure)| failure.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    );
    passed
}

// the liveness check has teeth: with f + 1 mute validators no quorum is
// left, and every other validator is reported stuck
#[test]
fn more_than_f_faults_are_caught() {
    let mut case = Case::of(0);
    case.n = 4;
    case.faults = BTreeMap::from([(0, Fault::Mute), (1, Fault::Mute)]);
    (case.crash, case.lag, case.partition, case.loss) = (None, None, None, 0.0);
    case.offsets_ms = vec![0; 4];
    let swarm = case.run(None);
    assert_emitted_blocks_agree(&swarm);
    assert_commits_agree(&swarm);
    let stuck: Vec<NodeId> = stuck(&swarm, &case.unpromised())
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(stuck, [NodeId::dummy(2), NodeId::dummy(3)]);
}

// the cases are a function of the seed, and the seeds reach every fault
#[test]
fn the_seeds_cover_every_fault() {
    let cases: Vec<Case> = (0..48).map(Case::of).collect();
    let again: Vec<Case> = (0..48).map(Case::of).collect();
    assert_eq!(format!("{cases:?}"), format!("{again:?}"));
    let with = |fault| {
        cases
            .iter()
            .filter(|case| case.faults.values().any(|drawn| *drawn == fault))
            .count()
    };
    assert!(with(Fault::Mute) > 0);
    assert!(with(Fault::SilentProposer) > 0);
    assert!(with(Fault::Liar) > 0);
    assert!(with(Fault::Equivocator) > 0);
    let crashes = |matching: fn(&Crash) -> bool| {
        let mut crashes = cases.iter().filter_map(|case| case.crash);
        crashes.any(|(_, crash)| matching(&crash))
    };
    assert!(crashes(|crash| matches!(crash, Crash::At { .. })));
    assert!(crashes(|crash| matches!(crash, Crash::InAgreement { .. })));
    assert!(cases.iter().any(|case| case.lag.is_some()));
    assert!(cases.iter().any(|case| case.partition.is_some()));
    assert!(cases.iter().any(|case| case.loss > 0.0));
    assert!(cases.iter().any(|case| case.geo));
    assert!(
        cases
            .iter()
            .any(|case| case.offsets_ms.iter().any(|ms| *ms != 0))
    );
    for case in &cases {
        let f = (case.n - 1) / 3;
        assert!(case.faults.len() as u64 <= f, "{case:?}");
        let equivocators = case
            .faults
            .values()
            .filter(|fault| **fault == Fault::Equivocator);
        assert!(equivocators.count() <= 1, "{case:?}");
    }
}

#[test]
fn a_randomized_adversarial_sweep() {
    let checks = Checks {
        engines: true,
        strict: false,
    };
    let default = 0..48;
    let seeds = seeds(default.clone());
    let passed = sweep(seeds.clone(), checks);
    // the faults reach the deadline agreements
    if seeds == default {
        assert!(passed.iter().any(|(_, met)| met.crash_in_agreement));
        assert!(passed.iter().any(|(_, met)| met.split_inputs));
        assert!(passed.iter().any(|(_, met)| !met.shift.is_zero()));
    }
}

#[test]
#[ignore = "the long sweep: 2000 seeds, or those of SWEEP_SEEDS / SWEEP_RUNS"]
fn a_long_randomized_adversarial_sweep() {
    let checks = Checks {
        engines: false,
        strict: false,
    };
    sweep(seeds(0..2000), checks);
}

// Seeds in which the validator that crashed never emitted a block while
// Chain Sync recovered a log, F-cs-unchained-restart. A seed means something
// for one version of `Case::of` only: a change there voids the list.
const UNCHAINED_RESTART_SEEDS: [u64; 3] = [2086, 2983, 8396];

#[test]
fn the_unchained_restart_runs_are_live() {
    let checks = Checks {
        engines: false,
        strict: true,
    };
    sweep(UNCHAINED_RESTART_SEEDS.into_iter(), checks);
}

// what a run looks like, for a seed under investigation
#[test]
#[ignore = "prints the case and the per-node summary of SWEEP_SEED"]
fn describe_a_seed() {
    for seed in seeds(0..1) {
        let case = Case::of(seed);
        eprintln!("{case:?}");
        let swarm = case.run(None);
        eprintln!("{}", describe(&swarm));
    }
}
