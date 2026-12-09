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

//! A deterministic harness that runs N Coda instances over a lossy network
//! with retransmission, crashes and Byzantine rewriting, and the tests on it.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use alloy_rlp::{Decodable, Encodable};
use monad_mcp_common::stub::ValidatorData;
use monad_pq_api::{Lane, Slot, Timestamp, TimestampDelta, ValidatorIndex};
use monad_pq_test_util::{epoch_with_stakes, pid};

use super::{
    Coda, CodaConfig, CodaMessage, CodaMetablock, CodaOutput, CodaPersist, CodaValue,
    CodaViewPersist, View,
};

// one tick is Δ; the view timeout is 5Δ
const DELTA_MS: u64 = 1;
const RETRANSMIT_EVERY: u64 = 2;

fn some(byte: u8) -> CodaValue {
    CodaValue::Value(Some(pid(byte)))
}

const BOT: CodaValue = CodaValue::Value(None);

fn mb(values: &[CodaValue]) -> CodaMetablock {
    CodaMetablock::from_vec(values.to_vec()).unwrap()
}

fn v(index: usize) -> ValidatorIndex {
    ValidatorIndex::new_unchecked(index)
}

fn at(tick: u64) -> Timestamp {
    Timestamp::from_millis(tick * DELTA_MS)
}

// validator i of stake stakes[i]
fn validators(stakes: &[u64]) -> Arc<ValidatorData> {
    epoch_with_stakes(stakes, 1).validators_at(Slot(0)).unwrap()
}

fn config_of(validators: &Arc<ValidatorData>, me: usize, lanes: usize) -> CodaConfig {
    CodaConfig {
        validators: validators.clone(),
        me: v(me),
        num_lanes: lanes,
        view_timeout: TimestampDelta::from_millis(5 * DELTA_MS),
    }
}

// n validators of equal stake
fn config(n: usize, me: usize, lanes: usize) -> CodaConfig {
    config_of(&validators(&vec![1; n]), me, lanes)
}

// what a link does with a message: None drops it
type LinkFn = Box<dyn FnMut(u64, usize, usize, &CodaMessage) -> Option<u64>>;
// a Byzantine sender's rewrite of its own broadcast: None suppresses it
type RewriteFn = Box<dyn FnMut(usize, CodaMessage) -> Option<CodaMessage>>;

struct Node {
    coda: Option<Coda>,
    config: CodaConfig,
    // the last persist the node released outputs after
    persist: Option<CodaPersist>,
    alive: Vec<CodaMessage>,
    decided: Option<(u64, View, CodaMetablock)>,
    views: Vec<(u64, View)>,
    // every broadcast, also across crashes
    sent: Vec<CodaMessage>,
}

struct Harness {
    n: usize,
    tick: u64,
    nodes: Vec<Node>,
    inputs: Vec<CodaMetablock>,
    // silent validators: never started, send nothing
    silent: BTreeSet<usize>,
    byzantine: BTreeSet<usize>,
    in_flight: Vec<(u64, usize, usize, CodaMessage)>,
    link: LinkFn,
    rewrite: RewriteFn,
}

impl Harness {
    fn new(inputs: Vec<CodaMetablock>) -> Self {
        let stakes = vec![1; inputs.len()];
        Self::with_stakes(inputs, &stakes)
    }

    fn with_stakes(inputs: Vec<CodaMetablock>, stakes: &[u64]) -> Self {
        let n = inputs.len();
        assert_eq!(stakes.len(), n);
        let validators = validators(stakes);
        let lanes = inputs[0].as_slice().len();
        let nodes = (0..n)
            .map(|me| Node {
                coda: Some(Coda::new(config_of(&validators, me, lanes))),
                config: config_of(&validators, me, lanes),
                persist: None,
                alive: Vec::new(),
                decided: None,
                views: Vec::new(),
                sent: Vec::new(),
            })
            .collect();
        Self {
            n,
            tick: 0,
            nodes,
            inputs,
            silent: BTreeSet::new(),
            byzantine: BTreeSet::new(),
            in_flight: Vec::new(),
            link: Box::new(|_, _, _, _| Some(1)),
            rewrite: Box::new(|_, m| Some(m)),
        }
    }

    fn correct(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.n).filter(|i| !self.silent.contains(i) && !self.byzantine.contains(i))
    }

    fn start_all(&mut self) {
        for i in 0..self.n {
            if !self.silent.contains(&i) {
                self.start(i);
            }
        }
    }

    fn start(&mut self, i: usize) {
        let input = self.inputs[i].clone();
        self.nodes[i]
            .coda
            .as_mut()
            .unwrap()
            .start(at(self.tick), input);
        self.drain(i);
    }

    fn drain(&mut self, i: usize) {
        loop {
            let Some(coda) = self.nodes[i].coda.as_mut() else {
                return;
            };
            let Some(output) = coda.poll() else {
                break;
            };
            let decided_in = coda.decided_in();
            let persist = matches!(output, CodaOutput::PersistChanged).then(|| coda.persistent());
            match output {
                CodaOutput::Broadcast(message) => {
                    let Some(message) = (if self.byzantine.contains(&i) {
                        (self.rewrite)(i, message)
                    } else {
                        Some(message)
                    }) else {
                        continue;
                    };
                    self.nodes[i].sent.push(message.clone());
                    self.nodes[i].alive.push(message.clone());
                    self.send_all(i, message);
                }
                CodaOutput::Abandon { below_view } => {
                    self.nodes[i].alive.retain(|m| m.view() >= below_view);
                }
                CodaOutput::Decide(x) => {
                    let node = &mut self.nodes[i];
                    assert!(node.decided.is_none(), "v{i} decided twice");
                    node.decided = Some((self.tick, decided_in.unwrap(), x));
                }
                CodaOutput::PersistChanged => {
                    let persist = persist.unwrap();
                    check_persist(&persist);
                    self.nodes[i].persist = Some(persist);
                }
            }
        }
        let Some(view) = self.nodes[i].coda.as_ref().and_then(Coda::view) else {
            return;
        };
        if self.nodes[i]
            .views
            .last()
            .is_none_or(|&(_, last)| last != view)
        {
            self.nodes[i].views.push((self.tick, view));
        }
    }

    fn send_all(&mut self, from: usize, message: CodaMessage) {
        for to in 0..self.n {
            if let Some(delay) = (self.link)(self.tick, from, to, &message) {
                self.in_flight
                    .push((self.tick + delay, from, to, message.clone()));
            }
        }
    }

    fn inject(&mut self, from: usize, to: usize, message: CodaMessage) {
        self.in_flight.push((self.tick + 1, from, to, message));
    }

    fn crash(&mut self, i: usize) {
        self.nodes[i].coda = None;
        self.nodes[i].alive.clear();
    }

    fn recover(&mut self, i: usize) {
        let persist = self.nodes[i].persist.clone().expect("a persist to recover");
        let config = self.nodes[i].config.clone();
        self.nodes[i].coda = Some(Coda::recover(config, persist, at(self.tick)));
        self.drain(i);
    }

    fn step(&mut self) {
        self.tick += 1;
        let now = at(self.tick);
        let tick = self.tick;
        let (due, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.in_flight)
            .into_iter()
            .partition(|(t, ..)| *t <= tick);
        self.in_flight = later;
        for (_, from, to, message) in due {
            if let Some(coda) = self.nodes[to].coda.as_mut() {
                coda.handle_message(now, v(from), message);
                self.drain(to);
            }
        }
        for i in 0..self.n {
            let Some(coda) = self.nodes[i].coda.as_mut() else {
                continue;
            };
            if coda.next_due().is_some_and(|due| due <= now) {
                coda.handle_due(now);
                self.drain(i);
                assert!(
                    self.nodes[i].coda.as_ref().unwrap().next_due() != Some(now),
                    "timer re-armed in the past"
                );
            }
        }
        if self.tick.is_multiple_of(RETRANSMIT_EVERY) {
            for i in 0..self.n {
                if self.nodes[i].coda.is_none() {
                    continue;
                }
                for message in self.nodes[i].alive.clone() {
                    self.send_all(i, message);
                }
            }
        }
    }

    fn run_until(&mut self, max_tick: u64, mut done: impl FnMut(&Self) -> bool) {
        while !done(self) {
            assert!(self.tick < max_tick, "no progress by tick {max_tick}");
            self.step();
        }
    }

    fn all_correct_decided(&self) -> bool {
        self.correct().all(|i| self.nodes[i].decided.is_some())
    }

    fn decision(&self, i: usize) -> &CodaMetablock {
        &self.nodes[i].decided.as_ref().unwrap().2
    }

    // agreement, and no correct validator sent two different votes in a view
    fn check_safety(&self) {
        let decisions: BTreeSet<Vec<CodaValue>> = self
            .correct()
            .filter_map(|i| self.nodes[i].decided.as_ref())
            .map(|(_, _, x)| x.as_slice().to_vec())
            .collect();
        assert!(decisions.len() <= 1, "disagreement: {decisions:?}");
        for i in self.correct() {
            let mut vote1: BTreeMap<View, &CodaMetablock> = BTreeMap::new();
            let mut vote2: BTreeMap<View, (&Option<CodaMetablock>, &CodaMetablock)> =
                BTreeMap::new();
            for message in &self.nodes[i].sent {
                match message {
                    CodaMessage::Vote1 { view, value } => {
                        let first = *vote1.entry(*view).or_insert(value);
                        assert_eq!(first, value, "v{i} sent two VOTE-1 in view {view}");
                    }
                    CodaMessage::Vote2 { view, lock, guard } => {
                        let first = *vote2.entry(*view).or_insert((lock, guard));
                        assert_eq!(first, (lock, guard), "v{i} sent two VOTE-2 in view {view}");
                    }
                    _ => {}
                }
            }
        }
    }

    // obligation and strong unanimity, per lane
    fn check_validity(&self) {
        let lanes = self.inputs[0].as_slice().len();
        for i in self.correct() {
            let Some((_, _, x)) = &self.nodes[i].decided else {
                continue;
            };
            for lane in 0..lanes {
                let lane = Lane::new_unchecked(lane as u8);
                let inputs: BTreeSet<CodaValue> =
                    self.correct().map(|j| self.inputs[j][lane]).collect();
                if x[lane] != CodaValue::Empty {
                    assert!(inputs.contains(&x[lane]), "obligation on {lane:?}");
                }
                if inputs.len() == 1 {
                    assert_ne!(x[lane], CodaValue::Empty, "strong unanimity on {lane:?}");
                }
            }
        }
    }
}

// persistent memory holds at most the current and the previous view
fn check_persist(persist: &CodaPersist) {
    assert!(
        persist.views.len() <= 2,
        "persist holds {} views",
        persist.views.len()
    );
    for state in &persist.views {
        assert!(state.view + 1 >= persist.view && state.view <= persist.view);
    }
}

// the fewest equal-stake validators that are a quorum and a small set: n - f
// and f + 1 at n = 3f + 1 (and 8, 10); at n = 6 and 9 more than a third of
// the stake takes one more than f + 1
#[test]
fn thresholds() {
    for (n, quorum, small) in [
        (4, 3, 2),
        (6, 5, 3),
        (7, 5, 3),
        (8, 6, 3),
        (9, 7, 4),
        (10, 7, 4),
    ] {
        let config = config(n, 0, 1);
        let stake = |k: usize| config.stake_of(&(0..k).map(v).collect::<Vec<_>>());
        let least = |reach: fn(&CodaConfig, _) -> bool| {
            (1..=n).find(|&k| reach(&config, stake(k))).unwrap()
        };
        assert_eq!(
            (least(CodaConfig::is_quorum), least(CodaConfig::is_small)),
            (quorum, small),
            "n = {n}"
        );
    }
}

// stakes 4, 1, 1, 1, 1, 1, 1 (total 10: a quorum is more than 6): with the
// heavy validator, 4 of 7 validators decide, where a count of n - f = 5
// would be needed
#[test]
fn a_stake_quorum_of_few_validators_decides() {
    let stakes = [4, 1, 1, 1, 1, 1, 1];
    let x = mb(&[some(1), BOT]);
    let mut h = Harness::with_stakes(same_inputs(7, &x), &stakes);
    h.silent = (4..7).collect();
    h.start_all();
    h.run_until(10, Harness::all_correct_decided);
    h.check_safety();
    h.check_validity();
    for i in h.correct() {
        let (_, view, decided) = h.nodes[i].decided.as_ref().unwrap();
        assert_eq!((*view, decided), (1, &x));
    }
    // without the heavy validator, 6 light ones are not a quorum (6 of 9)
    let mut h = Harness::with_stakes(same_inputs(7, &x), &stakes);
    h.silent = BTreeSet::from([0]);
    h.start_all();
    for _ in 0..50 {
        h.step();
    }
    assert!(h.correct().all(|i| h.nodes[i].decided.is_none()));
}

// unequal stakes, split guards and a Byzantine validator of stake 2 (< 1/3
// of 9) rewriting its values: agreement, obligation and strong unanimity
#[test]
fn unequal_stakes_keep_agreement_and_strong_unanimity() {
    let stakes = [2, 2, 2, 2, 1];
    // lane 0 unanimous among the correct; lane 1 split
    let inputs: Vec<CodaMetablock> = (0..5)
        .map(|i| mb(&[some(1), if i % 2 == 0 { some(2) } else { BOT }]))
        .collect();
    let mut h = Harness::with_stakes(inputs, &stakes);
    h.byzantine.insert(3);
    h.rewrite = Box::new(|_, message| {
        let forge = |x: &CodaMetablock| x.clone().map(|_| some(99));
        Some(match message {
            CodaMessage::Prepare { view, value } => CodaMessage::Prepare {
                view,
                value: forge(&value),
            },
            CodaMessage::Vote1 { view, value } => CodaMessage::Vote1 {
                view,
                value: forge(&value),
            },
            CodaMessage::Vote2 { view, guard, .. } => CodaMessage::Vote2 {
                view,
                lock: None,
                guard: forge(&guard),
            },
            CodaMessage::Echo { view, lane, .. } => CodaMessage::Echo {
                view,
                lane,
                value: some(99),
            },
        })
    });
    h.start_all();
    h.run_until(300, Harness::all_correct_decided);
    h.check_safety();
    h.check_validity();
    assert_eq!(h.decision(0)[Lane::new_unchecked(0)], some(1));
}

fn same_inputs(n: usize, x: &CodaMetablock) -> Vec<CodaMetablock> {
    vec![x.clone(); n]
}

#[test]
fn unanimous_inputs_decide_in_view_one_within_two_delays() {
    for n in [4, 7, 8] {
        let x = mb(&[some(1), BOT, some(3)]);
        let mut h = Harness::new(same_inputs(n, &x));
        h.start_all();
        h.run_until(10, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        for i in 0..n {
            let (tick, view, decided) = h.nodes[i].decided.as_ref().unwrap();
            assert!(*tick <= 2, "n={n} v{i} decided at {tick}");
            assert_eq!(*view, 1);
            assert_eq!(decided, &x);
        }
    }
}

#[test]
fn split_inputs_decide_with_obligation() {
    for n in [4, 7, 8] {
        // lane 0 unanimous; lane 1 split root/⊥; lane 2 split between roots
        let inputs: Vec<CodaMetablock> = (0..n)
            .map(|i| {
                let lane1 = if i % 2 == 0 { some(2) } else { BOT };
                let lane2 = some(10 + (i % 3) as u8);
                mb(&[some(1), lane1, lane2])
            })
            .collect();
        let mut h = Harness::new(inputs);
        h.start_all();
        h.run_until(200, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        assert_eq!(h.decision(0)[Lane::new_unchecked(0)], some(1));
    }
}

#[test]
fn split_inputs_with_silent_validators_decide_in_a_later_view() {
    for n in [4, 7, 8] {
        let f = (n - 1) / 3;
        let inputs: Vec<CodaMetablock> = (0..n)
            .map(|i| mb(&[some(1), if i % 2 == 0 { some(2) } else { BOT }]))
            .collect();
        let mut h = Harness::new(inputs);
        // the last f are silent; the leader of view 2 (v0) is correct
        h.silent = (n - f..n).collect();
        h.start_all();
        h.run_until(300, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        for i in h.correct() {
            assert!(h.nodes[i].decided.as_ref().unwrap().1 >= 2);
        }
    }
}

#[test]
fn dropped_view_one_vote2_decides_in_view_two() {
    for n in [4, 7, 8] {
        let x = mb(&[some(1), some(2)]);
        let mut h = Harness::new(same_inputs(n, &x));
        let last = n - 1;
        h.link = Box::new(move |_, _, to, m| match m {
            CodaMessage::Vote2 { view: 1, .. } if to == last => None,
            _ => Some(1),
        });
        h.start_all();
        h.run_until(200, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        let (_, view, decided) = h.nodes[last].decided.as_ref().unwrap();
        assert!(*view >= 2);
        assert_eq!(decided, &x);
        assert_eq!(h.nodes[0].decided.as_ref().unwrap().1, 1);
    }
}

#[test]
fn unjustified_prepare_is_not_voted_for() {
    for n in [4, 7, 8] {
        let inputs: Vec<CodaMetablock> = (0..n)
            .map(|i| mb(&[if i % 2 == 0 { some(2) } else { BOT }]))
            .collect();
        let forged = mb(&[some(99)]);
        let mut h = Harness::new(inputs);
        // v0 leads view 2 and proposes a value nobody input
        h.byzantine.insert(0);
        let forged_prepare = forged.clone();
        h.rewrite = Box::new(move |_, m| match m {
            CodaMessage::Prepare { view, .. } => Some(CodaMessage::Prepare {
                view,
                value: forged_prepare.clone(),
            }),
            m => Some(m),
        });
        h.start_all();
        h.run_until(300, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        for i in h.correct() {
            for m in &h.nodes[i].sent {
                if let CodaMessage::Vote1 { value, .. } = m {
                    assert_ne!(value, &forged, "v{i} voted for the forged proposal");
                }
            }
            assert!(h.nodes[i].decided.as_ref().unwrap().1 >= 3);
        }
    }
}

#[test]
fn an_unaccepted_lock_is_not_echoed() {
    for n in [4, 7, 8] {
        let f = (n - 1) / 3;
        let inputs: Vec<CodaMetablock> = (0..n)
            .map(|i| mb(&[if i % 2 == 0 { some(2) } else { BOT }]))
            .collect();
        let forged = mb(&[some(99)]);
        let mut h = Harness::new(inputs);
        h.silent = (n - f..n).collect();
        h.start_all();
        // the faulty ones claim a lock nobody sent VOTE-1 for, and echo it
        for from in n - f..n {
            for to in 0..n {
                h.inject(
                    from,
                    to,
                    CodaMessage::Vote2 {
                        view: 1,
                        lock: Some(forged.clone()),
                        guard: forged.clone(),
                    },
                );
                h.inject(
                    from,
                    to,
                    CodaMessage::Echo {
                        view: 1,
                        lane: Lane::new_unchecked(0),
                        value: some(99),
                    },
                );
            }
        }
        h.run_until(300, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        for i in h.correct() {
            assert!(!h.nodes[i].sent.iter().any(|m| matches!(
                m,
                CodaMessage::Echo { value, .. } if *value == some(99)
            )));
        }
    }
}

#[test]
fn recovery_in_view_one_does_not_vote_twice() {
    for n in [4, 7, 8] {
        let x = mb(&[some(1), some(2)]);
        let mut h = Harness::new(same_inputs(n, &x));
        let last = n - 1;
        // `last` gets no VOTE-1 before tick 8, so it times out (VOTE-2
        // without lock at 5) before the VOTE-1 quorum reaches it
        h.link = Box::new(move |tick, _, to, m| match m {
            CodaMessage::Vote1 { .. } if to == last && tick < 8 => None,
            _ => Some(1),
        });
        h.start_all();
        // v0 sent a VOTE-2 with a lock by tick 2 and crashes in view 1; it
        // recovers after its view-1 deadline
        h.run_until(2, |h| h.tick >= 2);
        assert!(h.nodes[0].sent.iter().any(|m| matches!(
            m,
            CodaMessage::Vote2 {
                view: 1,
                lock: Some(_),
                ..
            }
        )));
        h.crash(0);
        h.run_until(6, |h| h.tick >= 6);
        assert!(h.nodes[last].sent.iter().any(|m| matches!(
            m,
            CodaMessage::Vote2 {
                view: 1,
                lock: None,
                ..
            }
        )));
        h.crash(last);
        h.run_until(9, |h| h.tick >= 9);
        h.recover(last);
        h.recover(0);
        h.run_until(200, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
    }
}

#[test]
fn recovery_in_view_two_does_not_vote_twice() {
    for n in [4, 7, 8] {
        let inputs: Vec<CodaMetablock> = (0..n)
            .map(|i| mb(&[if i % 2 == 0 { some(2) } else { BOT }]))
            .collect();
        let mut h = Harness::new(inputs);
        let victim = 1;
        h.start_all();
        // crash right after the victim's VOTE-1 of view 2
        h.run_until(100, |h| {
            h.nodes[victim]
                .sent
                .iter()
                .any(|m| matches!(m, CodaMessage::Vote1 { view: 2, .. }))
        });
        assert!(h.nodes[victim].decided.is_none());
        h.crash(victim);
        let crashed_at = h.tick;
        h.run_until(crashed_at + 2, |h| h.tick >= crashed_at + 2);
        h.recover(victim);
        assert_eq!(h.nodes[victim].coda.as_ref().unwrap().view(), Some(2));
        // the recovered node re-sent its VOTE-1 of view 2, unchanged
        let vote1s: BTreeSet<Vec<CodaValue>> = h.nodes[victim]
            .sent
            .iter()
            .filter_map(|m| match m {
                CodaMessage::Vote1 { view: 2, value } => Some(value.as_slice().to_vec()),
                _ => None,
            })
            .collect();
        assert_eq!(vote1s.len(), 1);
        h.run_until(300, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
    }
}

#[test]
fn a_partitioned_validator_catches_up() {
    for n in [4, 7, 8] {
        let x = mb(&[some(1), some(2)]);
        let mut h = Harness::new(same_inputs(n, &x));
        let last = n - 1;
        let f = (n - 1) / 3;
        // isolated until 40; then it hears only f+1 senders until 50, so
        // only the catch-up rule (not the quorum entry rule) can move it
        h.link = Box::new(move |tick, from, to, _| {
            let linked = from == to
                || (from != last && to != last)
                || tick >= 50
                || (tick >= 40 && to == last && from <= f);
            linked.then_some(1)
        });
        h.start_all();
        h.run_until(40, |h| h.tick >= 40);
        assert_eq!(h.nodes[last].coda.as_ref().unwrap().view(), Some(1));
        let others = h.nodes[0].coda.as_ref().unwrap().view().unwrap();
        assert!(others >= 4, "others only reached view {others}");
        h.run_until(50, |h| h.tick >= 50);
        let caught_up = h.nodes[last].coda.as_ref().unwrap().view().unwrap();
        assert!(caught_up >= 4, "laggard at view {caught_up}");
        h.run_until(200, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        // the laggard skipped the views it missed
        let views: Vec<View> = h.nodes[last].views.iter().map(|&(_, v)| v).collect();
        assert!(views[1] >= 4, "laggard views {views:?}");
        assert_eq!(h.decision(last), &x);
    }
}

#[test]
fn persistent_memory_holds_two_views() {
    let x = mb(&[some(1), some(2)]);
    let mut h = Harness::new(same_inputs(4, &x));
    h.start_all();
    // views keep changing after the decision (no stopping rule)
    h.run_until(200, |h| h.tick >= 200);
    for node in &h.nodes {
        let persist = node.coda.as_ref().unwrap().persistent();
        assert!(persist.view >= 10, "view {}", persist.view);
        assert_eq!(persist.views.len(), 2);
        check_persist(&persist);
        for state in &persist.views {
            assert!(state.echoes.len() <= 2 * 2, "echoes {:?}", state.echoes);
        }
        assert!(node.alive.iter().all(|m| m.view() + 1 >= persist.view));
        // the previous view's echoes stay alive for laggards
        assert!(node.alive.iter().any(|m| m.view() + 1 == persist.view));
    }
    h.check_safety();
}

#[test]
fn malformed_messages_are_dropped() {
    let x = mb(&[some(1), some(2)]);
    let mut coda = Coda::new(config(4, 0, 2));
    coda.start(at(0), x.clone());
    while coda.poll().is_some() {}
    let short = mb(&[some(1)]);
    for sender in 1..4 {
        coda.handle_message(
            at(1),
            v(sender),
            CodaMessage::Vote1 {
                view: 1,
                value: short.clone(),
            },
        );
        coda.handle_message(
            at(1),
            v(sender),
            CodaMessage::Echo {
                view: 1,
                lane: Lane::new_unchecked(3),
                value: BOT,
            },
        );
    }
    // the last view: a quorum of echoes would have no view to enter
    for sender in 0..4 {
        for lane in 0..2 {
            coda.handle_message(
                at(1),
                v(sender),
                CodaMessage::Echo {
                    view: View::MAX,
                    lane: Lane::new_unchecked(lane),
                    value: BOT,
                },
            );
        }
    }
    // an out-of-range sender
    coda.handle_message(at(1), v(9), CodaMessage::Vote1 { view: 1, value: x });
    assert_eq!(coda.poll(), None);
    assert_eq!(coda.view(), Some(1));
}

#[test]
fn catch_up_on_f_plus_one_and_entry_on_a_quorum_of_echoes() {
    let mut coda = Coda::new(config(4, 3, 1));
    coda.start(at(0), mb(&[some(1)]));
    let echo = |view| CodaMessage::Echo {
        view,
        lane: Lane::new_unchecked(0),
        value: some(5),
    };
    coda.handle_message(at(1), v(0), echo(7));
    assert_eq!(coda.view(), Some(1));
    // f+1 echoes of view 7: catch up into 7 with the echoed guard
    coda.handle_message(at(1), v(1), echo(7));
    assert_eq!(coda.view(), Some(7));
    // a quorum of echoes of view 7: enter 8
    coda.handle_message(at(2), v(2), echo(7));
    assert_eq!(coda.view(), Some(8));
    let persist = coda.persistent();
    assert_eq!(persist.views.last().unwrap().guard, Some(mb(&[some(5)])));
    // amplified the echo of view 7 (the previous view) once
    let echoes: Vec<CodaMessage> = std::iter::from_fn(|| coda.poll())
        .filter_map(|o| match o {
            CodaOutput::Broadcast(m @ CodaMessage::Echo { .. }) => Some(m),
            _ => None,
        })
        .collect();
    assert_eq!(echoes, vec![echo(7)]);
}

#[test]
fn recovery_under_an_equivocating_leader_does_not_vote_twice() {
    let cfg = config(4, 1, 1);
    let echo = |value| CodaMessage::Echo {
        view: 1,
        lane: Lane::new_unchecked(0),
        value,
    };
    // view-1 echoes: a quorum for the root, f+1 for ⊥, so both are justified
    let feed = |coda: &mut Coda, now| {
        for sender in [0, 2, 3] {
            coda.handle_message(now, v(sender), echo(some(2)));
        }
        for sender in [0, 2] {
            coda.handle_message(now, v(sender), echo(BOT));
        }
    };
    let prepare = |value: CodaValue| CodaMessage::Prepare {
        view: 2,
        value: mb(&[value]),
    };
    let vote1s = |coda: &mut Coda| -> Vec<CodaMetablock> {
        std::iter::from_fn(|| coda.poll())
            .filter_map(|o| match o {
                CodaOutput::Broadcast(CodaMessage::Vote1 { view: 2, value }) => Some(value),
                _ => None,
            })
            .collect()
    };
    let mut coda = Coda::new(cfg.clone());
    coda.start(at(0), mb(&[BOT]));
    feed(&mut coda, at(1));
    assert_eq!(coda.view(), Some(2));
    // the leader v0 sends ⊥ before the crash, the root after it
    coda.handle_message(at(1), v(0), prepare(BOT));
    assert_eq!(vote1s(&mut coda), vec![mb(&[BOT])]);
    let persist = coda.persistent();
    let mut coda = Coda::recover(cfg, persist, at(2));
    feed(&mut coda, at(2));
    coda.handle_message(at(2), v(0), prepare(some(2)));
    // only the re-sent VOTE-1 for ⊥
    assert_eq!(vote1s(&mut coda), vec![mb(&[BOT])]);
}

#[test]
fn diverging_guards_decide_empty() {
    for n in [4, 7, 8] {
        let f = (n - 1) / 3;
        // lane 1: every correct validator inputs a different root
        let inputs: Vec<CodaMetablock> =
            (0..n).map(|i| mb(&[some(1), some(20 + i as u8)])).collect();
        let mut h = Harness::new(inputs);
        h.silent = (n - f..n).collect();
        h.start_all();
        h.run_until(300, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        let decided = h.decision(0);
        assert_eq!(decided[Lane::new_unchecked(0)], some(1));
        assert_eq!(decided[Lane::new_unchecked(1)], CodaValue::Empty);
    }
}

#[test]
fn messages_are_ignored_before_start() {
    let x = mb(&[some(1)]);
    let mut coda = Coda::new(config(4, 0, 1));
    for sender in 0..4 {
        coda.handle_message(
            at(0),
            v(sender),
            CodaMessage::Vote1 {
                view: 1,
                value: x.clone(),
            },
        );
    }
    assert_eq!(coda.view(), None);
    assert_eq!(coda.next_due(), None);
    assert_eq!(coda.poll(), None);
}

#[test]
fn byzantine_echo_values_are_capped() {
    let mut coda = Coda::new(config(4, 0, 1));
    coda.start(at(0), mb(&[some(1)]));
    for value in 0..20u8 {
        coda.handle_message(
            at(1),
            v(3),
            CodaMessage::Echo {
                view: 1,
                lane: Lane::new_unchecked(0),
                value: some(value),
            },
        );
    }
    // a second sender completes f+1 for one of the first n+1 values only:
    // some(10) was dropped, some(0) was kept
    let echo = |value| CodaMessage::Echo {
        view: 1,
        lane: Lane::new_unchecked(0),
        value,
    };
    coda.handle_message(at(1), v(2), echo(some(10)));
    coda.handle_message(at(1), v(2), echo(some(0)));
    assert_eq!(echoes_of(&mut coda), vec![echo(some(0))]);
}

fn echoes_of(coda: &mut Coda) -> Vec<CodaMessage> {
    std::iter::from_fn(|| coda.poll())
        .filter_map(|o| match o {
            CodaOutput::Broadcast(m @ CodaMessage::Echo { .. }) => Some(m),
            _ => None,
        })
        .collect()
}

// a started node past its view-1 deadline, outputs drained
fn timed_out(n: usize, me: usize, input: CodaMetablock) -> Coda {
    timed_out_with(config(n, me, input.as_slice().len()), input)
}

fn timed_out_with(config: CodaConfig, input: CodaMetablock) -> Coda {
    let mut coda = Coda::new(config);
    coda.start(at(0), input);
    coda.handle_due(at(5));
    while coda.poll().is_some() {}
    coda
}

fn vote2(lock: Option<&CodaMetablock>, guard: &CodaMetablock) -> CodaMessage {
    CodaMessage::Vote2 {
        view: 1,
        lock: lock.cloned(),
        guard: guard.clone(),
    }
}

fn lane0_echo(view: View, value: CodaValue) -> CodaMessage {
    CodaMessage::Echo {
        view,
        lane: Lane::new_unchecked(0),
        value,
    }
}

#[test]
fn view_change_echoes_the_f_plus_one_guard_entry_not_empty() {
    // n=4: three unlocked guards v and one w: echo v only (no EMPTY set
    // of 2f+1 exists with every entry below f+1)
    let (gv, gw) = (mb(&[some(1)]), mb(&[some(2)]));
    let mut coda = timed_out(4, 0, gv.clone());
    for sender in 0..3 {
        coda.handle_message(at(6), v(sender), vote2(None, &gv));
    }
    coda.handle_message(at(6), v(3), vote2(None, &gw));
    assert_eq!(echoes_of(&mut coda), vec![lane0_echo(1, some(1))]);
}

#[test]
fn view_change_never_mixes_two_locks() {
    // n=7: accepted locks x and y (f+1 VOTE-1 each) and three unlocked
    let (x, y, g) = (mb(&[some(1)]), mb(&[some(2)]), mb(&[some(3)]));
    let mut coda = timed_out(7, 6, g.clone());
    for sender in 0..3 {
        coda.handle_message(
            at(6),
            v(sender),
            CodaMessage::Vote1 {
                view: 1,
                value: x.clone(),
            },
        );
    }
    for sender in 3..6 {
        coda.handle_message(
            at(6),
            v(sender),
            CodaMessage::Vote1 {
                view: 1,
                value: y.clone(),
            },
        );
    }
    coda.handle_message(at(6), v(0), vote2(Some(&x), &g));
    coda.handle_message(at(6), v(1), vote2(Some(&y), &g));
    for sender in 2..5 {
        coda.handle_message(at(6), v(sender), vote2(None, &g));
    }
    assert_eq!(echoes_of(&mut coda), vec![]);
    // one more unlocked VOTE-2 completes a set with lock x only (and one with y)
    coda.handle_message(at(6), v(5), vote2(None, &g));
    assert_eq!(
        echoes_of(&mut coda),
        vec![lane0_echo(1, some(1)), lane0_echo(1, some(2))]
    );
}

#[test]
fn view_change_echoes_both_entries_with_f_plus_one_at_n_8() {
    // n=8 (f=2, quorum 6): three guards v and three w; both reach f+1
    let (gv, gw) = (mb(&[some(1)]), mb(&[some(2)]));
    let mut coda = timed_out(8, 0, gv.clone());
    for sender in 0..3 {
        coda.handle_message(at(6), v(sender), vote2(None, &gv));
    }
    for sender in 3..6 {
        coda.handle_message(at(6), v(sender), vote2(None, &gw));
    }
    assert_eq!(
        echoes_of(&mut coda),
        vec![lane0_echo(1, some(1)), lane0_echo(1, some(2))]
    );
}

// stakes 5, 1, 1, 1, 1 (F=3, Q=6), unlocked guards a..e: min(5, 3) + 4 = 7 > Q
// fires condition 3, which the paper's whole-validator rule would not. P-coda-stake-cond3
#[test]
fn view_change_condition_three_caps_a_heavy_entry_by_stake() {
    let guards: Vec<CodaMetablock> = (1..=5).map(|byte| mb(&[some(byte)])).collect();
    let config = config_of(&validators(&[5, 1, 1, 1, 1]), 4, 1);
    let mut coda = timed_out_with(config, guards[4].clone());
    for (sender, guard) in guards.iter().enumerate() {
        coda.handle_message(at(6), v(sender), vote2(None, guard));
    }
    assert_eq!(
        echoes_of(&mut coda),
        vec![lane0_echo(1, some(1)), lane0_echo(1, CodaValue::Empty)]
    );
}

// a node of n=4 (me=3) that entered view 2 with guard [some(5)]
fn in_view_two() -> Coda {
    let mut coda = Coda::new(config(4, 3, 1));
    coda.start(at(0), mb(&[some(5)]));
    for sender in 0..3 {
        coda.handle_message(at(1), v(sender), lane0_echo(1, some(5)));
    }
    assert_eq!(coda.view(), Some(2));
    while coda.poll().is_some() {}
    coda
}

#[test]
fn decides_on_a_quorum_of_the_previous_view() {
    let mut coda = in_view_two();
    let x = mb(&[some(5)]);
    for sender in 0..3 {
        coda.handle_message(at(2), v(sender), vote2(Some(&x), &x));
    }
    assert_eq!(coda.decision(), Some(&x));
    assert_eq!(coda.decided_in(), Some(1));
}

#[test]
fn amplifies_echoes_of_the_previous_view() {
    let mut coda = in_view_two();
    for sender in 0..2 {
        coda.handle_message(at(2), v(sender), lane0_echo(1, BOT));
    }
    assert_eq!(echoes_of(&mut coda), vec![lane0_echo(1, BOT)]);
}

#[test]
fn view_entry_abandons_below_the_previous_view_and_forgets_older_messages() {
    let mut coda = in_view_two();
    // a message of view 2 that must be forgotten on entering 4
    coda.handle_message(
        at(2),
        v(0),
        CodaMessage::Vote1 {
            view: 2,
            value: mb(&[BOT]),
        },
    );
    for sender in 0..3 {
        coda.handle_message(at(2), v(sender), lane0_echo(3, some(5)));
    }
    assert_eq!(coda.view(), Some(4));
    let outputs: Vec<CodaOutput> = std::iter::from_fn(|| coda.poll()).collect();
    // entering 3 then 4 keeps the own messages of views 2 then 3 alive
    let abandons: Vec<&CodaOutput> = outputs
        .iter()
        .filter(|o| matches!(o, CodaOutput::Abandon { .. }))
        .collect();
    assert_eq!(
        abandons,
        vec![
            &CodaOutput::Abandon { below_view: 2 },
            &CodaOutput::Abandon { below_view: 3 }
        ]
    );
    assert_eq!(coda.kept_views(), vec![3]);
}

#[test]
fn recover_resends_the_prepare_of_a_led_view() {
    // v0 leads view 2
    let cfg = config(4, 0, 1);
    let mut coda = Coda::new(cfg.clone());
    coda.start(at(0), mb(&[BOT]));
    for sender in 1..4 {
        coda.handle_message(at(1), v(sender), lane0_echo(1, some(5)));
    }
    assert_eq!(coda.view(), Some(2));
    let prepare = CodaMessage::Prepare {
        view: 2,
        value: mb(&[some(5)]),
    };
    let outputs: Vec<CodaOutput> = std::iter::from_fn(|| coda.poll()).collect();
    assert!(outputs.contains(&CodaOutput::Broadcast(prepare.clone())));
    let mut coda = Coda::recover(cfg, coda.persistent(), at(2));
    let outputs: Vec<CodaOutput> = std::iter::from_fn(|| coda.poll()).collect();
    assert!(outputs.contains(&CodaOutput::Broadcast(prepare)));
}

#[test]
fn invalid_persists_do_not_decode() {
    let x = mb(&[some(1)]);
    let state = |view, guard: Option<&CodaMetablock>| CodaViewPersist {
        view,
        guard: guard.cloned(),
        lock: None,
        vote1: None,
        vote2: None,
        echoes: vec![],
    };
    let persist = |view, views| CodaPersist {
        view,
        entered_at: at(0),
        decided: None,
        views,
    };
    let invalid = [
        // the current view without a guard, or missing
        persist(3, vec![state(3, None)]),
        persist(3, vec![state(2, Some(&x))]),
        // a view outside {view - 1, view}, or out of order
        persist(3, vec![state(1, Some(&x)), state(3, Some(&x))]),
        persist(3, vec![state(3, Some(&x)), state(2, Some(&x))]),
        // not started but holding state
        persist(0, vec![state(1, Some(&x))]),
    ];
    for persist in invalid {
        assert!(!persist.is_valid(), "{persist:?}");
        let bytes = alloy_rlp::encode(&persist);
        assert!(CodaPersist::decode(&mut bytes.as_slice()).is_err());
    }
    assert!(persist(3, vec![state(2, None), state(3, Some(&x))]).is_valid());
}

#[test]
fn a_far_view_one_below_the_senders_top_is_kept() {
    // n=7 (f+1 = 3): s3 is already in view 11 but still retransmits view 10
    let mut coda = Coda::new(config(7, 0, 1));
    coda.start(at(0), mb(&[BOT]));
    for sender in 1..3 {
        coda.handle_message(at(1), v(sender), lane0_echo(10, some(4)));
    }
    coda.handle_message(at(1), v(3), lane0_echo(11, some(4)));
    assert_eq!(coda.view(), Some(1));
    coda.handle_message(at(1), v(3), lane0_echo(10, some(4)));
    assert_eq!(coda.view(), Some(10));
}

#[test]
fn far_future_views_are_bounded_per_sender() {
    let mut coda = Coda::new(config(4, 0, 1));
    coda.start(at(0), mb(&[BOT]));
    // a Byzantine sender sprays ever higher views
    for view in 3..2000 {
        coda.handle_message(at(1), v(3), lane0_echo(view, some(9)));
        coda.handle_message(
            at(1),
            v(3),
            CodaMessage::Vote1 {
                view,
                value: mb(&[BOT]),
            },
        );
        assert!(coda.kept_views().len() <= 2, "{:?}", coda.kept_views());
    }
    assert_eq!(coda.kept_views(), vec![1998, 1999]);
    // a lower far view of that sender is dropped; near views are kept
    coda.handle_message(at(1), v(3), lane0_echo(50, some(9)));
    coda.handle_message(at(1), v(3), lane0_echo(2, some(9)));
    assert_eq!(coda.kept_views(), vec![2, 1998, 1999]);
    // f+1 correct senders in a far view still make it catch up
    for sender in 1..3 {
        coda.handle_message(at(2), v(sender), lane0_echo(70, some(4)));
    }
    assert_eq!(coda.view(), Some(70));
    assert_eq!(coda.kept_views(), vec![70, 1998, 1999]);
}

#[test]
fn a_late_starter_catches_up() {
    for n in [4, 7, 8] {
        let x = mb(&[some(1), some(2)]);
        let mut h = Harness::new(same_inputs(n, &x));
        let late = n - 1;
        h.silent.insert(late);
        h.start_all();
        h.run_until(40, |h| h.tick >= 40);
        let others = h.nodes[0].coda.as_ref().unwrap().view().unwrap();
        assert!(others >= 4, "others only reached view {others}");
        h.silent.remove(&late);
        h.start(late);
        h.run_until(200, Harness::all_correct_decided);
        h.check_safety();
        h.check_validity();
        let views: Vec<View> = h.nodes[late].views.iter().map(|&(_, v)| v).collect();
        // the others' alive messages are of their previous and current view
        assert!(views[1] + 1 >= others, "late views {views:?}");
        assert_eq!(h.decision(late), &x);
    }
}

fn round_trip<T: Encodable + Decodable + PartialEq + std::fmt::Debug>(value: &T) {
    let bytes = alloy_rlp::encode(value);
    assert_eq!(value.length(), bytes.len());
    let mut buf = bytes.as_slice();
    assert_eq!(&T::decode(&mut buf).unwrap(), value);
    assert!(buf.is_empty());
}

#[test]
fn codec_round_trips() {
    let x = mb(&[some(1), BOT, CodaValue::Empty]);
    let y = mb(&[BOT, some(7), some(1)]);
    for value in [some(1), BOT, CodaValue::Empty] {
        round_trip(&value);
    }
    let messages = [
        CodaMessage::Prepare {
            view: 2,
            value: x.clone(),
        },
        CodaMessage::Vote1 {
            view: 1,
            value: y.clone(),
        },
        CodaMessage::Vote2 {
            view: 3,
            lock: Some(x.clone()),
            guard: y.clone(),
        },
        CodaMessage::Vote2 {
            view: u64::MAX,
            lock: None,
            guard: x.clone(),
        },
        CodaMessage::Echo {
            view: 5,
            lane: Lane::new_unchecked(2),
            value: CodaValue::Empty,
        },
        CodaMessage::Echo {
            view: 5,
            lane: Lane::new_unchecked(0),
            value: some(4),
        },
        CodaMessage::Echo {
            view: 5,
            lane: Lane::new_unchecked(1),
            value: BOT,
        },
    ];
    for message in &messages {
        round_trip(message);
    }
    let persist = CodaPersist {
        view: 7,
        entered_at: at(123),
        decided: Some(x.clone()),
        views: vec![
            CodaViewPersist {
                view: 6,
                guard: Some(x.clone()),
                lock: None,
                vote1: Some(y.clone()),
                vote2: Some((None, x.clone())),
                echoes: vec![
                    (Lane::new_unchecked(0), BOT),
                    (Lane::new_unchecked(1), CodaValue::Empty),
                ],
            },
            CodaViewPersist {
                view: 7,
                guard: Some(y.clone()),
                lock: Some(y.clone()),
                vote1: None,
                vote2: Some((Some(y.clone()), y)),
                echoes: vec![],
            },
        ],
    };
    round_trip(&persist);
    round_trip(&CodaPersist {
        view: 0,
        entered_at: at(0),
        decided: None,
        views: vec![],
    });

    // persists of a live run, and a recovery from the decoded bytes
    let mut h = Harness::new(same_inputs(4, &x));
    h.start_all();
    h.run_until(30, |h| h.tick >= 30);
    let persist = h.nodes[2].persist.clone().unwrap();
    round_trip(&persist);
    let decoded = CodaPersist::decode(&mut alloy_rlp::encode(&persist).as_slice()).unwrap();
    let recovered = Coda::recover(config(4, 2, 3), decoded, at(30));
    assert_eq!(recovered.persistent(), persist);
    assert_eq!(recovered.decision(), Some(&x));

    // three views do not decode
    let mut three = persist;
    three.views.push(three.views[0].clone());
    let bytes = alloy_rlp::encode(&three);
    assert!(CodaPersist::decode(&mut bytes.as_slice()).is_err());
}
