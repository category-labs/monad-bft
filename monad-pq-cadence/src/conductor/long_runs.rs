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

//! Long and randomized runs of the conductor against the orchestrator module of
//! the Cadence paper (p2_framework.tex). A run is a function of its `Params`.

use std::{
    collections::{BTreeMap, BTreeSet},
    env, iter,
    mem::{replace, take},
    num::NonZeroU64,
    ops::Range,
};

use alloy_rlp::{Decodable, encode};
use monad_mcp_epoch::stub::EpochHandle;
use monad_pq_api::{
    NodeId, Recipients, RepeatUntil, Slot, Timestamp, TimestampDelta, ValidatorSet,
};
use monad_pq_coda::{CodaMessage, CodaPersist, DUMMY_VIEW, Step, View};
use monad_pq_test_util::epoch_of;

use super::{
    Conductor, ConductorConfig, ConductorContext, ConductorOutput, ConductorProgress,
    InvalidConductorConfig, NEVER,
};
use crate::{
    message::{CadenceWireMsg, WindowMessage},
    persist::{PersistValue, WindowPersist, WindowsPersist, tests::is_accounted_for},
};

// Global times and durations are in nanoseconds.
const MS: u64 = 1_000_000;
const DELTA: u64 = 50 * MS;
// after its fourth send a message repeats at twice this interval
const REPEAT: u64 = 2 * DELTA;
const CERT_INTERVAL: u64 = 4 * DELTA;
// windows with open slots
const MOST_OPEN: u64 = 2;
// The present limit, not one of the paper: windows with an agreement when
// nothing is complete past the agreed cap.
const MOST_LIVE: u64 = 4;
// the present limit too: windows past the completed one that get messages
const ACCEPTED_AHEAD: u64 = 2;
// from the deadline of a slot, or its last start, until it is finalized
const SLOT_TIME: u64 = 3 * DELTA / 2;
// between the first and the last correct validator that halts
const HALT_SPREAD: u64 = 2 * DELTA;
// after a trouble: what was lost is repeated and a chain cert arrives
const SETTLE: u64 = 8 * DELTA;
const BOOT: u64 = 1_000_000 * MS;
const GENESIS: u64 = BOOT + 2 * DELTA;

const STEPS: [Step; 5] = [
    Step::Proposal,
    Step::Vote1,
    Step::Vote2,
    Step::Candidate,
    Step::Safe,
];

fn ts(nanos: u64) -> Timestamp {
    Timestamp::from_nanos(u128::from(nanos))
}

// An estimate, not a bound of the paper: 3 Delta for the dummy view, 7 per
// faulty leader, 3 for a correct one, 2 to halt and 1 of slack.
fn agreement_time(f: u64) -> u64 {
    (9 + 7 * f) * DELTA
}

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5851_f42d_4c95_7f2d)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    // inclusive
    fn within(&mut self, low: u64, high: u64) -> u64 {
        low + self.next() % (high - low + 1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.within(0, from.len() as u64 - 1) as usize].clone()
    }
}

// Swings between `skew` behind and `skew` ahead of the global time.
#[derive(Clone, Debug)]
struct Clock {
    skew: u64,
    swing: u64,
    phase: u64,
}

impl Clock {
    fn local(&self, global: u64) -> u64 {
        let at = (global + self.phase) % (2 * self.swing);
        let up = at.min(2 * self.swing - at);
        let ahead = u128::from(2 * self.skew) * u128::from(up) / u128::from(self.swing);
        global - self.skew + ahead as u64
    }

    // the first instant, to within a nanosecond, that reads `local` or later
    fn global(&self, local: u64) -> u64 {
        let mut global = local;
        for _ in 0..4 {
            global = (global + local).saturating_sub(self.local(global));
        }
        while self.local(global) < local {
            global += 1;
        }
        global
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CrashAt {
    BeforePersist,
    // the cap and the slot record are written, PersistWindows is not
    BetweenPersists,
    AfterPersist,
    // the message of `Trigger::Says` is sent, what follows it is not
    AfterSend,
}

const CRASHES: [CrashAt; 4] = [
    CrashAt::BeforePersist,
    CrashAt::BetweenPersists,
    CrashAt::AfterPersist,
    CrashAt::AfterSend,
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Trigger {
    // the next call with an effect
    Call,
    Input(u64),
    Finalized(u64),
    Halted(u64),
    Says(u64, Step),
}

#[derive(Clone, PartialEq, Eq, Debug)]
enum Trouble {
    // nothing arrives and no slot is finalized
    Stall,
    // of so many percent of the messages
    Loss(u64),
    // up to Delta after the end of the trouble
    Delay,
    // a bitmap of validators that hear nothing of the others
    Isolate(u64),
    // The network is good, but no slot is finalized, ...
    SlowSlots,
    // ... or this bitmap of validators completes none
    Lag(u64),
    // it gets so many window messages and nothing else, then this chain cert
    Deaf {
        node: u64,
        heard: usize,
        cap: u64,
    },
    // down once the trigger fires, or midway, and up again before the end
    Crash {
        nodes: u64,
        on: Trigger,
        when: CrashAt,
    },
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct Period {
    from: u64,
    until: u64,
    troubles: Vec<Trouble>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Pace {
    // every message takes Delta
    Slowest,
    Random,
}

#[derive(Clone, Debug)]
struct Params {
    seed: u64,
    n: u64,
    // a bitmap
    byzantine: u64,
    window: u64,
    boundary: u64,
    interval: u64,
    skew: u64,
    swing: u64,
    pace: Pace,
    certs: bool,
    // ascending, without an overlap
    periods: Vec<Period>,
    end: u64,
}

impl Params {
    fn new(n: u64, window: u64, boundary: u64, interval: u64) -> Self {
        Self {
            seed: 1,
            n,
            byzantine: 0,
            window,
            boundary,
            interval,
            skew: 0,
            swing: 1,
            pace: Pace::Random,
            certs: true,
            periods: Vec::new(),
            end: BOOT,
        }
    }

    // The four assumptions of the paper on W and p, for `agreement_time` and
    // with the settling time added to the totality latency.
    fn conforming(n: u64, interval: u64, skew: u64) -> Self {
        let agreement = agreement_time((n - 1) / 3);
        let open_to_complete = SLOT_TIME + 2 * HALT_SPREAD + 2 * skew;
        let boundary = 1 + (HALT_SPREAD + agreement + SETTLE).div_ceil(interval);
        let window = boundary + (open_to_complete + agreement).div_ceil(interval);
        let mut params = Self::new(n, window, boundary, interval);
        params.skew = skew;
        params.swing = 40 * window * interval;
        params
    }

    fn f(&self) -> u64 {
        (self.n - 1) / 3
    }

    fn window_time(&self) -> u64 {
        self.window * self.interval
    }

    fn is_byzantine(&self, id: u64) -> bool {
        self.byzantine >> id & 1 == 1
    }

    fn correct(&self) -> impl Iterator<Item = u64> + use<> {
        let byzantine = self.byzantine;
        (0..self.n).filter(move |id| byzantine >> id & 1 == 0)
    }

    fn trouble(mut self, from: u64, until: u64, troubles: Vec<Trouble>) -> Self {
        let last = self.periods.last().map_or(BOOT, |period| period.until);
        assert!(last <= from && from < until);
        self.periods.push(Period {
            from,
            until,
            troubles,
        });
        self
    }

    // the natural start of a window
    fn natural(&self, window: u64) -> u64 {
        GENESIS + window * self.window_time()
    }

    fn until(mut self, end: u64) -> Self {
        self.end = end;
        self
    }

    fn run(self) -> World {
        println!("{self:?}");
        let mut world = World::new(self);
        world.run();
        println!("{:?}", world.stats);
        world.check_openings();
        world.pairs = world.check_totality();
        world
    }
}

#[derive(Clone)]
enum Ev {
    Deliver {
        to: u64,
        from: u64,
        slot: Slot,
        message: WindowMessage,
    },
    // by the repeater, until the cap passes the slot `until`
    Repeat {
        from: u64,
        incarnation: u64,
        until: Slot,
        slot: Slot,
        message: WindowMessage,
        repeats: u32,
    },
    // a correct validator finalizes the slot
    Finalize(u64),
    Complete {
        node: u64,
        incarnation: u64,
        slot: u64,
    },
    FormCert,
    Cert {
        node: u64,
        cap: u64,
    },
    Boot(u64),
    // of a period
    Start(usize),
    Midway(usize),
    End(usize),
}

struct Node {
    clock: Clock,
    // None while it is down
    conductor: Option<Conductor>,
    incarnation: u64,
    store: ConductorProgress,
    // a crash lost the PersistWindows of the newest cap
    is_torn: bool,
    // by window, over all incarnations
    said: BTreeMap<u64, Said>,
    // of this incarnation, not complete
    open: BTreeSet<u64>,
    opened_windows: BTreeSet<u64>,
    // the timer, in global time
    due: Option<u64>,
    crash: Option<(Trigger, CrashAt)>,
}

#[derive(Default)]
struct Said {
    // PROPOSAL, VOTE-1 and VOTE-2, one value each per view
    votes: BTreeMap<(Step, View), Timestamp>,
    // CANDIDATE, by the view of the votes that it comes from
    candidates: BTreeSet<(View, Timestamp)>,
}

#[derive(Default)]
struct SlotRun {
    // the correct validators that run it now
    running: u64,
    is_scheduled: bool,
    is_finalized: bool,
}

#[derive(Clone, Copy, Debug)]
struct Input {
    at: u64,
    // None if its agreement had left the dummy view before
    value: Option<Timestamp>,
}

// What the correct validators did in a window, over all incarnations.
#[derive(Default, Debug)]
struct WindowRun {
    deadline: Option<Timestamp>,
    // everyone that gave one, also after the dummy view
    inputs: BTreeMap<u64, Input>,
    // (global, local) when it opened first, or when a cert passed the window
    opened: BTreeMap<u64, (u64, u64)>,
    // a bitmap of those that accepted its messages at the first halt
    accepting: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Style {
    Silent,
    Latest,
    Earliest,
    Split,
    Follow,
    Extreme,
    Random,
}

// What the Byzantine validators, which act as one, saw of a window.
struct Seen {
    style: Style,
    // a bitmap of validators that hear little of them
    shunned: u64,
    values: Vec<Timestamp>,
    view: View,
    // how many reactions are left
    left: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct WindowState {
    has_input: bool,
    has_deadline: bool,
    is_halted: bool,
}

#[derive(Default, Debug)]
struct Stats {
    windows: u64,
    // windows decided when at most f correct validators had given an input
    few_inputs: u64,
    restarts: u64,
    // crashes at their trigger, not midway
    triggered: u64,
}

// The pairs of a window and a validator that `check_totality` saw.
#[derive(Clone, Copy, Default, Debug)]
struct Pairs {
    checked: u64,
    skipped: u64,
}

impl Pairs {
    fn add(&mut self, world: &World) {
        self.checked += world.pairs.checked;
        self.skipped += world.pairs.skipped;
    }

    // one percent, and two for a run of a single seed
    fn assert_few_skipped(self) {
        println!("{self:?}");
        assert!(self.skipped <= 2 + self.checked / 100, "too many skipped");
    }
}

struct World {
    params: Params,
    config: ConductorConfig,
    epoch: EpochHandle,
    rng: Rng,
    now: u64,
    seq: u64,
    queue: BTreeMap<(u64, u64), Ev>,
    nodes: Vec<Node>,
    slots: BTreeMap<u64, SlotRun>,
    // every slot below is finalized
    sealed: u64,
    // the running period
    period: Option<usize>,
    heard: usize,
    windows: BTreeMap<u64, WindowRun>,
    seen: BTreeMap<u64, Seen>,
    // the Byzantine validators are done with the windows below
    unseen: u64,
    // the windows of a deaf validator when its cert came
    jumped_from: BTreeSet<WindowState>,
    stats: Stats,
    pairs: Pairs,
}

impl World {
    fn new(params: Params) -> Self {
        let nz = |value| NonZeroU64::new(value).unwrap();
        let config = ConductorConfig::new(
            nz(params.window),
            nz(params.boundary),
            TimestampDelta::from_nanos(params.interval),
            ts(GENESIS),
        );
        let mut rng = Rng::new(params.seed);
        let mut nodes = Vec::new();
        for _ in 0..params.n {
            nodes.push(Node {
                clock: Clock {
                    skew: params.skew,
                    swing: params.swing,
                    phase: rng.within(0, 2 * params.swing),
                },
                conductor: None,
                incarnation: 0,
                store: ConductorProgress {
                    agreed_cap: Slot::FIRST,
                    halted: BTreeSet::new(),
                    windows: WindowsPersist::default(),
                },
                is_torn: false,
                said: BTreeMap::new(),
                open: BTreeSet::new(),
                opened_windows: BTreeSet::new(),
                due: None,
                crash: None,
            });
        }
        let genesis = WindowRun {
            deadline: Some(ts(GENESIS)),
            ..WindowRun::default()
        };
        let mut world = Self {
            config: config.unwrap(),
            epoch: epoch_of(params.n),
            rng,
            now: BOOT,
            seq: 0,
            queue: BTreeMap::new(),
            nodes,
            slots: BTreeMap::new(),
            sealed: 0,
            period: None,
            heard: 0,
            windows: BTreeMap::from([(0, genesis)]),
            seen: BTreeMap::new(),
            unseen: 0,
            jumped_from: BTreeSet::new(),
            stats: Stats::default(),
            pairs: Pairs::default(),
            params,
        };
        for id in world.params.correct() {
            world.schedule(BOOT, Ev::Boot(id));
        }
        if world.params.certs {
            world.schedule(BOOT + CERT_INTERVAL, Ev::FormCert);
        }
        for (index, period) in world.params.periods.clone().into_iter().enumerate() {
            world.schedule(period.from, Ev::Start(index));
            world.schedule(period.from.midpoint(period.until), Ev::Midway(index));
            world.schedule(period.until, Ev::End(index));
        }
        world
    }

    fn schedule(&mut self, time: u64, ev: Ev) {
        self.seq += 1;
        self.queue.insert((time.max(self.now), self.seq), ev);
    }

    fn local(&self, id: u64) -> u64 {
        self.nodes[id as usize].clock.local(self.now)
    }

    fn run(&mut self) {
        loop {
            let next = self.queue.keys().next().map(|(time, _)| *time);
            let due = self.nodes.iter().filter_map(|node| node.due).min();
            let first = next.into_iter().chain(due).min();
            let time = first.unwrap_or(u64::MAX).max(self.now);
            if time > self.params.end {
                return;
            }
            self.now = time;
            // the messages of an instant go before its timers
            if next.is_some_and(|next| next <= time) {
                let (_, ev) = self.queue.pop_first().unwrap();
                self.handle(ev);
                continue;
            }
            for id in self.params.correct() {
                if self.nodes[id as usize].due.is_some_and(|due| due <= time) {
                    self.call(id, None, |conductor, now| conductor.handle_due(now));
                    let left = self.nodes[id as usize].due;
                    assert!(left.is_none_or(|due| due > time), "a timer nobody clears");
                }
            }
        }
    }

    fn handle(&mut self, ev: Ev) {
        match ev {
            Ev::Deliver {
                to,
                from,
                slot,
                message,
            } => {
                if self.params.is_byzantine(to) {
                    self.react(to, from, slot, &message);
                    return;
                }
                self.call(to, None, |conductor, now| {
                    conductor.handle_message(now, NodeId::dummy(from), slot, message);
                });
            }
            Ev::Repeat {
                from,
                incarnation,
                until,
                slot,
                message,
                repeats,
            } => {
                let node = &self.nodes[from as usize];
                let is_live = node.conductor.is_some() && node.incarnation == incarnation;
                if is_live && until >= node.store.agreed_cap {
                    self.broadcast(from, slot, &message);
                    self.repeat(from, until, slot, message, repeats + 1);
                }
            }
            Ev::Finalize(slot) => self.finalize(slot),
            Ev::Complete {
                node,
                incarnation,
                slot,
            } => self.complete(node, incarnation, slot),
            Ev::FormCert => {
                self.form_cert();
                self.schedule(self.now + CERT_INTERVAL, Ev::FormCert);
            }
            Ev::Cert { node, cap } => self.cert(node, cap),
            Ev::Boot(id) => self.boot(id),
            Ev::Start(index) => self.start_period(index),
            Ev::Midway(index) => {
                for trouble in self.params.periods[index].troubles.clone() {
                    let Trouble::Crash { nodes, .. } = trouble else {
                        continue;
                    };
                    for id in self.params.correct() {
                        let is_left = self.nodes[id as usize].crash.is_some();
                        if nodes >> id & 1 == 1 && is_left {
                            self.go_down(id);
                        }
                    }
                }
            }
            Ev::End(index) => self.end_period(index),
        }
    }

    fn start_period(&mut self, index: usize) {
        self.period = Some(index);
        for trouble in self.params.periods[index].troubles.clone() {
            match trouble {
                Trouble::Crash { nodes, on, when } => {
                    for id in self.params.correct() {
                        if nodes >> id & 1 == 1 {
                            self.nodes[id as usize].crash = Some((on, when));
                        }
                    }
                }
                Trouble::Deaf { heard, .. } => self.heard = heard,
                _ => {}
            }
        }
    }

    fn end_period(&mut self, index: usize) {
        self.period = None;
        for trouble in self.params.periods[index].troubles.clone() {
            if let Trouble::Deaf { node, cap, .. } = trouble {
                let windows = &self.nodes[node as usize].store.windows.windows;
                let states = windows.iter().map(|record| WindowState {
                    has_input: record.coda.started,
                    has_deadline: record.deadline.is_some(),
                    is_halted: record.halted,
                });
                self.jumped_from.extend(states);
                self.cert(node, cap);
            }
        }
        for slot in self.slots.keys().copied().collect::<Vec<_>>() {
            self.try_finalize(slot);
        }
        for id in self.params.correct() {
            for slot in self.nodes[id as usize].open.clone() {
                self.try_complete(id, slot);
            }
        }
    }

    fn troubles(&self) -> &[Trouble] {
        self.period
            .map_or(&[], |index| &self.params.periods[index].troubles)
    }

    // it completes nothing and gets no cert
    fn is_behind(&self, id: u64) -> bool {
        let lags =
            |trouble: &Trouble| matches!(trouble, Trouble::Lag(group) if group >> id & 1 == 1);
        self.is_cut_off(id) || self.troubles().iter().any(lags)
    }

    // it does not even help the others to finalize
    fn is_cut_off(&self, id: u64) -> bool {
        self.troubles().iter().any(|trouble| match trouble {
            Trouble::Isolate(group) => group >> id & 1 == 1,
            Trouble::Deaf { node, .. } => *node == id,
            _ => false,
        })
    }

    fn is_chain_stalled(&self) -> bool {
        let stalls = |trouble: &Trouble| matches!(trouble, Trouble::Stall | Trouble::SlowSlots);
        self.troubles().iter().any(stalls)
    }
}

// the network
impl World {
    fn broadcast(&mut self, from: u64, slot: Slot, message: &WindowMessage) {
        for to in 0..self.params.n {
            self.send(from, to, slot, message.clone());
        }
    }

    fn send(&mut self, from: u64, to: u64, slot: Slot, message: WindowMessage) {
        let mut latest = self.now + DELTA;
        if from != to {
            for trouble in self.troubles().to_vec() {
                match trouble {
                    Trouble::Stall => return,
                    Trouble::Loss(percent) if self.rng.chance(percent) => return,
                    Trouble::Delay => {
                        let period = self.period.expect("in trouble");
                        latest = self.params.periods[period].until + DELTA;
                    }
                    Trouble::Isolate(group) if (group >> from ^ group >> to) & 1 == 1 => return,
                    Trouble::Deaf { node, .. } if node == to => {
                        if self.heard == 0 {
                            return;
                        }
                        self.heard -= 1;
                    }
                    _ => {}
                }
            }
        }
        // the Byzantine ones hear fast and hold back what they say
        let longest = match self.rng.within(0, 9) {
            _ if !self.params.is_byzantine(from) => DELTA / 10,
            0..=5 => DELTA / 10,
            6 | 7 => DELTA,
            _ => 8 * DELTA,
        };
        let is_byzantine = self.params.is_byzantine(to) || self.params.is_byzantine(from);
        let time = match self.params.pace {
            _ if is_byzantine => self.now + self.rng.within(1, longest),
            Pace::Slowest => latest,
            Pace::Random => self.rng.within(self.now + 1, latest),
        };
        let deliver = Ev::Deliver {
            to,
            from,
            slot,
            message,
        };
        self.schedule(time, deliver);
    }

    // Like the repeater of monad-pq-net, which goes back to the short interval
    // when a slot makes progress: this one never does.
    fn repeat(&mut self, from: u64, until: Slot, slot: Slot, message: WindowMessage, repeats: u32) {
        let gap = if repeats > 3 { 2 * REPEAT } else { REPEAT };
        let repeat = Ev::Repeat {
            from,
            incarnation: self.nodes[from as usize].incarnation,
            until,
            slot,
            message,
            repeats,
        };
        self.schedule(self.now + gap, repeat);
    }

    fn react(&mut self, me: u64, from: u64, slot: Slot, message: &WindowMessage) {
        let window = slot.get() / self.params.window;
        if from == me || window < self.unseen {
            return;
        }
        let style = self.rng.pick(&[
            Style::Silent,
            Style::Latest,
            Style::Latest,
            Style::Earliest,
            Style::Split,
            Style::Follow,
            Style::Extreme,
            Style::Random,
        ]);
        let left = self.rng.within(5, 60);
        let some = self.rng.next();
        let shunned = self.rng.pick(&[0, 0, some, u64::MAX]);
        let seen = self.seen.entry(window).or_insert_with(|| Seen {
            style,
            shunned,
            values: Vec::new(),
            view: DUMMY_VIEW,
            left,
        });
        let (step, view, value) = match message {
            WindowMessage::Coda(message) => (Some(message.step), message.view, message.value),
            WindowMessage::Finalized(value) => (None, seen.view, *value),
        };
        seen.view = seen.view.max(view);
        if !seen.values.contains(&value) && seen.values.len() < 16 {
            seen.values.push(value);
            seen.values.sort();
        }
        if seen.left == 0 || seen.style == Style::Silent || self.rng.chance(30) {
            return;
        }
        seen.left -= 1;
        let (style, values, reached) = (seen.style, seen.values.clone(), seen.view);
        let shunned = seen.shunned;
        let (earliest, latest) = (values[0], *values.last().unwrap());

        let leads = view > 0 && (view - 1) % self.params.n == me;
        let step = match step {
            Some(Step::Safe) if leads && self.rng.chance(60) => Some(Step::Proposal),
            Some(step) if self.rng.chance(60) => Some(step),
            Some(_) => Some(self.rng.pick(&STEPS)),
            None if self.rng.chance(60) => None,
            None => Some(self.rng.pick(&STEPS)),
        };
        let view = match self.rng.within(0, 9) {
            0 => reached,
            1 => reached + 1,
            2 => view + 1,
            3 => view + self.rng.within(1, 1 << 40),
            _ => view,
        };
        let ahead = if self.rng.chance(5) { 1 } else { 0 };
        let slot = Slot((window + ahead) * self.params.window);
        for to in 0..self.params.n {
            let is_shunned = shunned >> to & 1 == 1 && self.rng.chance(90);
            if to == me || is_shunned && !self.params.is_byzantine(to) {
                continue;
            }
            let near = Timestamp::from_nanos(value.as_nanos().saturating_add(1));
            let extremes = [ts(0), NEVER, Timestamp::from_nanos(u128::MAX - 1), near];
            let value = match style {
                Style::Silent => return,
                Style::Latest => latest,
                Style::Earliest => earliest,
                Style::Split if to % 2 == 0 => latest,
                Style::Split => earliest,
                Style::Follow => value,
                Style::Extreme => self.rng.pick(&extremes),
                Style::Random if self.rng.chance(20) => self.rng.pick(&extremes),
                Style::Random => self.rng.pick(&values),
            };
            let message = match step {
                Some(step) => WindowMessage::Coda(CodaMessage { step, view, value }),
                None => WindowMessage::Finalized(value),
            };
            self.send(me, to, slot, message);
        }
    }
}

// the chain: a stub of the slot consensus and of Chain Sync
impl World {
    // whether the Byzantine validators vote in a slot
    fn is_helped(&self, slot: u64) -> bool {
        Rng::new(self.params.seed ^ slot << 20).chance(50)
    }

    fn can_finalize(&self, slot: u64) -> bool {
        let running = self.slots[&slot].running;
        let running = self
            .params
            .correct()
            .filter(|id| running >> id & 1 == 1 && !self.is_cut_off(*id));
        let faulty = u64::from(self.params.byzantine.count_ones());
        let helping = if self.is_helped(slot) { faulty } else { 0 };
        let votes = running.count() as u64 + helping;
        3 * votes > 2 * self.params.n && !self.is_chain_stalled()
    }

    fn try_finalize(&mut self, slot: u64) {
        let run = &self.slots[&slot];
        if run.is_finalized || run.is_scheduled || !self.can_finalize(slot) {
            return;
        }
        let first = self.windows[&(slot / self.params.window)].deadline;
        let offset = slot % self.params.window * self.params.interval;
        let deadline = first.expect("open").as_nanos() as u64 + offset;
        let time = self.now.max(deadline) + self.rng.within(SLOT_TIME / 8, SLOT_TIME);
        self.slots.get_mut(&slot).unwrap().is_scheduled = true;
        self.schedule(time, Ev::Finalize(slot));
    }

    // otherwise tried again when a validator opens it or the trouble ends
    fn finalize(&mut self, slot: u64) {
        let can_finalize = self.slots.contains_key(&slot) && self.can_finalize(slot);
        let Some(run) = self.slots.get_mut(&slot) else {
            return;
        };
        run.is_scheduled = false;
        if !can_finalize {
            return;
        }
        run.is_finalized = true;
        while self
            .slots
            .get(&self.sealed)
            .is_some_and(|run| run.is_finalized)
        {
            self.sealed += 1;
        }
        for id in self.params.correct() {
            self.try_complete(id, slot);
        }
    }

    fn try_complete(&mut self, id: u64, slot: u64) {
        let node = &self.nodes[id as usize];
        let run = self.slots.get(&slot);
        let is_ready = node.open.contains(&slot) && run.is_some_and(|run| run.is_finalized);
        if !is_ready || self.is_behind(id) || self.is_chain_stalled() {
            return;
        }
        let complete = Ev::Complete {
            node: id,
            incarnation: node.incarnation,
            slot,
        };
        let time = self.now + self.rng.within(0, HALT_SPREAD);
        self.schedule(time, complete);
    }

    fn complete(&mut self, id: u64, incarnation: u64, slot: u64) {
        let node = &self.nodes[id as usize];
        let is_stale = node.incarnation != incarnation || !node.open.contains(&slot);
        if is_stale || self.is_behind(id) || self.is_chain_stalled() {
            return;
        }
        self.call(id, Some(slot), |conductor, now| {
            conductor.handle_slot_completed(now, Slot(slot));
        });
    }

    // of a slot that is not open: it must not count
    fn complete_too_soon(&mut self, id: u64) {
        let slot = self.completed(id) + self.rng.within(0, 4 * self.params.window);
        let node = &self.nodes[id as usize];
        let window = slot / self.params.window;
        if node.conductor.is_none() || node.opened_windows.contains(&window) {
            return;
        }
        self.call(id, None, |conductor, now| {
            if !conductor.has_opened(Slot(slot)) {
                conductor.handle_slot_completed(now, Slot(slot));
                assert!(!conductor.is_completed(Slot(slot)), "{slot} is not open");
            }
        });
    }

    fn form_cert(&mut self) {
        for id in self.params.correct() {
            self.complete_too_soon(id);
        }
        if self.is_chain_stalled() {
            return;
        }
        for id in self.params.correct() {
            let lag = self.rng.within(0, 2 * self.params.window);
            let cap = if self.rng.chance(50) {
                self.sealed
            } else {
                self.sealed.saturating_sub(lag)
            };
            if !self.is_behind(id) {
                let time = self.now + self.rng.within(1, DELTA);
                self.schedule(time, Ev::Cert { node: id, cap });
            }
        }
        let caps = self.params.correct();
        let lowest = caps.map(|id| self.nodes[id as usize].store.agreed_cap.get());
        let lowest = lowest.min().expect("a correct validator");
        self.slots = self.slots.split_off(&lowest);
        self.unseen = (lowest / self.params.window).saturating_sub(1);
        self.seen = self.seen.split_off(&self.unseen);
    }

    fn cert(&mut self, id: u64, cap: u64) {
        assert!(cap <= self.sealed, "no such chain cert");
        if self.is_behind(id) {
            return;
        }
        self.call(id, None, |conductor, now| {
            conductor.handle_chain_cert(now, Slot(cap));
        });
    }
}

// the validators
impl World {
    fn boot(&mut self, id: u64) {
        let node = &mut self.nodes[id as usize];
        if node.conductor.is_some() {
            return;
        }
        node.incarnation += 1;
        self.stats.restarts += u64::from(node.incarnation > 1);
        let written = PersistValue::Windows(node.store.windows.clone());
        let read = PersistValue::decode(&mut encode(&written).as_slice());
        assert_eq!(read.as_ref(), Ok(&written));
        let context = ConductorContext {
            node_id: NodeId::dummy(id),
            delta: TimestampDelta::from_nanos(DELTA),
            epoch_handle: self.epoch.clone(),
        };
        let now = ts(node.clock.local(self.now));
        let progress = node.store.clone();
        node.conductor = Some(Conductor::recover(
            self.config.clone(),
            context,
            progress,
            now,
        ));
        self.call(id, None, |_, _| ());
    }

    fn go_down(&mut self, id: u64) {
        let node = &mut self.nodes[id as usize];
        node.conductor = None;
        node.crash = None;
        node.due = None;
        node.opened_windows.clear();
        for slot in take(&mut node.open) {
            if let Some(run) = self.slots.get_mut(&slot) {
                run.running &= !(1 << id);
            }
        }
        let period = self.period.expect("a crash is a trouble");
        let until = self.params.periods[period].until;
        let time = self.rng.within(self.now, until);
        self.schedule(time, Ev::Boot(id));
    }

    // Its records are written, then its outputs are released, unless it crashes in
    // between. `halted`: the slot whose record is written in the same call.
    fn call(&mut self, id: u64, halted: Option<u64>, f: impl FnOnce(&mut Conductor, Timestamp)) {
        let now = ts(self.local(id));
        let node = &mut self.nodes[id as usize];
        let Some(conductor) = node.conductor.as_mut() else {
            return;
        };
        f(conductor, now);
        let outputs: Vec<_> = iter::from_fn(|| conductor.poll()).collect();
        let timers = conductor.windows.values();
        let first = timers.filter_map(|live| live.agreement.next_due()).min();
        assert_eq!(conductor.next_due(), first, "not the first timer");
        let due = first.map(|due| due.as_nanos() as u64);
        node.due = due.map(|due| node.clock.global(due));
        if outputs.is_empty() && halted.is_none() {
            return;
        }

        let size = self.params.window;
        let crash = node.crash;
        let crash = crash.filter(|(on, _)| fires(*on, &node.store.windows, &outputs, size));
        self.stats.triggered += u64::from(crash.is_some());
        let when = crash.map(|(_, when)| when);
        if when == Some(CrashAt::BeforePersist) {
            self.go_down(id);
            return;
        }
        let mut released = Vec::new();
        let mut closed = None;
        let before = node.store.windows.clone();
        node.store.halted.extend(halted.map(Slot));
        for (position, output) in outputs.into_iter().enumerate() {
            match output {
                ConductorOutput::PersistWindows(windows) => {
                    assert_eq!(position, 0, "written before the others");
                    node.is_torn = when == Some(CrashAt::BetweenPersists);
                    if !node.is_torn {
                        node.store.windows = windows;
                    }
                }
                ConductorOutput::CloseSlots { cap } => {
                    // so this loop and the next one keep the order of the outputs
                    assert!(released.is_empty(), "closed after {released:?}");
                    assert!(cap > node.store.agreed_cap);
                    let last = replace(&mut node.store.agreed_cap, cap);
                    closed = Some(last.get()..cap.get());
                    node.store.halted = node.store.halted.split_off(&cap);
                }
                output => released.push(output),
            }
        }
        if let Some(slots) = closed {
            self.close(id, slots);
        }
        self.observe_records(id, now);
        if when.is_some_and(|when| when != CrashAt::AfterSend) {
            self.go_down(id);
            return;
        }
        if let Some(slot) = halted {
            self.nodes[id as usize].open.remove(&slot);
        }
        for output in released {
            let is_last = crash.is_some_and(|(on, _)| is_said(on, &output, size));
            match output {
                ConductorOutput::OpenSlots(slots) => self.open(id, slots),
                ConductorOutput::Send(outbound) => {
                    let CadenceWireMsg::Window { slot, message } = outbound.message else {
                        panic!("not a window message");
                    };
                    let everyone = ValidatorSet::full(self.params.n as usize);
                    assert_eq!(outbound.to, Recipients::Validators(slot, everyone));
                    // the input to the next window needs this one
                    let until = Slot(slot.get() + 2 * size - 1);
                    let expected = Some(RepeatUntil::CapAdvanced(until));
                    assert_eq!(outbound.qos.repeat_until, expected, "the last reader");
                    self.check_statement(id, slot.get() / size, &message, &before);
                    self.broadcast(id, slot, &message);
                    self.repeat(id, until, slot, message, 0);
                }
                _ => unreachable!("written"),
            }
            if is_last {
                break;
            }
        }
        if when.is_some() {
            self.go_down(id);
            return;
        }
        self.check_memory(id);
        self.check_nothing_waits(id);
    }

    // a chain cert passed these slots
    fn close(&mut self, id: u64, slots: Range<u64>) {
        let node = &mut self.nodes[id as usize];
        node.open = node.open.split_off(&slots.end);
        let now = (self.now, node.clock.local(self.now));
        let size = self.params.window;
        for window in slots.start / size..slots.end / size {
            let run = self.windows.get_mut(&window).expect("finalized slots");
            run.opened.entry(id).or_insert(now);
        }
    }

    fn open(&mut self, id: u64, slots: BTreeMap<Slot, Timestamp>) {
        let (size, now) = (self.params.window, self.now);
        let local = self.local(id);
        let (first, _) = slots.first_key_value().expect("not empty");
        let window = first.get() / size;
        for (slot, deadline) in &slots {
            let offset = u128::from(slot.get() - window * size) * u128::from(self.params.interval);
            let first = Timestamp::from_nanos(deadline.as_nanos() - offset);
            self.learn(window, first);
        }

        let node = &mut self.nodes[id as usize];
        let store = &node.store;
        let is_left =
            |slot: &u64| *slot >= store.agreed_cap.get() && !store.halted.contains(&Slot(*slot));
        let expected: Vec<u64> = (window * size..(window + 1) * size)
            .filter(is_left)
            .collect();
        let opened: Vec<u64> = slots.keys().map(|slot| slot.get()).collect();
        assert_eq!(opened, expected, "the slots left of window {window}");
        assert!(!node.opened_windows.contains(&window), "opened twice");
        // "Monotonicity" of the orchestrator module of the Cadence paper
        let last = node.opened_windows.last();
        assert!(last.is_none_or(|last| *last < window), "out of order");
        node.opened_windows.insert(window);
        let run = self.windows.get_mut(&window).unwrap();
        run.opened.entry(id).or_insert((now, local));
        node.open.extend(&opened);
        self.check_open(id);
        for slot in opened {
            self.slots.entry(slot).or_default().running |= 1 << id;
            self.try_finalize(slot);
            self.try_complete(id, slot);
        }
    }
}

// A record holds one vote per sender, and own messages of the current view and
// two later ones: by the range rule n values for CANDIDATE and 2n for SAFE.
fn check_votes(record: &CodaPersist<Timestamp>, n: usize) {
    let senders: BTreeSet<_> = record.counted.iter().map(|vote| vote.sender).collect();
    assert!(senders.len() == record.counted.len() && senders.len() < n);
    let mut sent: BTreeMap<(View, Step), usize> = BTreeMap::new();
    for message in &record.sent {
        let source = message.view - u64::from(message.step == Step::Candidate);
        *sent.entry((source, message.step)).or_default() += 1;
    }
    let views: BTreeSet<_> = sent.keys().map(|(view, _)| *view).collect();
    assert!(views.len() <= 3, "messages of views {views:?}");
    for ((_, step), values) in sent {
        let most = match step {
            Step::Proposal | Step::Vote1 | Step::Vote2 => 1,
            Step::Candidate => n,
            Step::Safe => 2 * n,
        };
        assert!(values <= most, "{values} values for {step:?}");
    }
}

fn record_of(windows: &WindowsPersist, window: u64) -> Option<&WindowPersist> {
    let mut records = windows.windows.iter();
    records.find(|record| record.window == window)
}

fn is_said(on: Trigger, output: &ConductorOutput, size: u64) -> bool {
    let (Trigger::Says(window, step), ConductorOutput::Send(outbound)) = (on, output) else {
        return false;
    };
    let CadenceWireMsg::Window { slot, message } = &outbound.message else {
        return false;
    };
    let is_step = matches!(message, WindowMessage::Coda(message) if message.step == step);
    is_step && slot.get() == window * size
}

fn fires(on: Trigger, before: &WindowsPersist, outputs: &[ConductorOutput], size: u64) -> bool {
    let after = outputs.iter().find_map(|output| match output {
        ConductorOutput::PersistWindows(windows) => Some(windows),
        _ => None,
    });
    let is_new = |window, holds: fn(&WindowPersist) -> bool| {
        let after = after.and_then(|after| record_of(after, window));
        !record_of(before, window).is_some_and(holds) && after.is_some_and(holds)
    };
    match on {
        Trigger::Call => true,
        Trigger::Input(window) => is_new(window, |record| record.coda.started),
        Trigger::Finalized(window) => is_new(window, |record| record.deadline.is_some()),
        Trigger::Halted(window) => is_new(window, |record| record.halted),
        Trigger::Says(..) => outputs.iter().any(|output| is_said(on, output, size)),
    }
}

// the checks
impl World {
    // the slots that the validator completed without a gap, by its records
    fn completed(&self, id: u64) -> u64 {
        let store = &self.nodes[id as usize].store;
        let mut cap = store.agreed_cap;
        while store.halted.contains(&cap) {
            cap = Slot(cap.get() + 1);
        }
        cap.get()
    }

    // The condition of `Conductor::accepts`, by the records.
    fn accepts(&self, id: u64, window: u64) -> bool {
        let size = self.params.window;
        let agreed = self.nodes[id as usize].store.agreed_cap.get() / size;
        let lowest = agreed.saturating_sub(1).max(1);
        let highest = self.completed(id) / size + ACCEPTED_AHEAD;
        (lowest..=highest).contains(&window)
    }

    // Written before it is sent, and in line with everything the validator said
    // in the window, over all incarnations. `before`: the records of the call.
    fn check_statement(
        &mut self,
        id: u64,
        window: u64,
        message: &WindowMessage,
        before: &WindowsPersist,
    ) {
        let node = &mut self.nodes[id as usize];
        let record = record_of(&node.store.windows, window).expect("sent without a record");
        let message = match message {
            WindowMessage::Finalized(value) => {
                // `learn` compares it with the others
                assert_eq!(record.deadline, Some(*value), "sent before it was written");
                return;
            }
            WindowMessage::Coda(message) => message,
        };
        let before = record_of(before, window).map(|record| &record.coda);
        let is_written = is_accounted_for(before, &record.coda, message);
        assert!(is_written, "sent before it was written: {message:?}");

        let CodaMessage { step, view, value } = *message;
        let said = node.said.entry(window).or_default();
        let source = match step {
            Step::Proposal | Step::Vote1 | Step::Vote2 => {
                let first = *said.votes.entry((step, view)).or_insert(value);
                assert_eq!(first, value, "node {id} equivocates: {message:?}");
                view
            }
            Step::Candidate => {
                said.candidates.insert((view - 1, value));
                view - 1
            }
            Step::Safe => return,
        };
        let vote = said.votes.get(&(Step::Vote2, source));
        let mut candidates = said.candidates.iter().filter(|(view, _)| *view == source);
        let is_kept = vote.is_none_or(|vote| candidates.all(|(_, value)| value == vote));
        assert!(is_kept, "node {id} breaks its VOTE-2: {message:?}");
    }

    // The input rule, one input per window over all incarnations, and the
    // deadline by every record of it.
    fn observe_records(&mut self, id: u64, now: Timestamp) {
        let records = self.nodes[id as usize].store.windows.windows.clone();
        for record in &records {
            let window = record.window;
            let run = self.windows.get(&window);
            if record.halted && run.is_none_or(|run| run.accepting.is_none()) {
                let accepting = self.params.correct();
                let accepting = accepting.filter(|id| self.accepts(*id, window));
                let accepting = accepting.fold(0, |all, id| all | 1 << id);
                self.windows.entry(window).or_default().accepting = Some(accepting);
            }
            let mut sent = record.coda.sent.iter();
            let vote = sent.find(|sent| sent.step == Step::Vote1 && sent.view == DUMMY_VIEW);
            let vote = vote.map(|vote| vote.value);
            let run = self.windows.entry(window).or_default();
            match run.inputs.get(&id) {
                Some(input) => {
                    assert!(record.coda.started, "node {id} forgot its input");
                    let is_same = vote.is_none() || vote == input.value;
                    assert!(is_same, "node {id} gives a second input to {window}");
                }
                None if record.coda.started => {
                    assert!(vote.is_some() || record.coda.view > DUMMY_VIEW);
                    self.check_input(id, window, vote, now);
                }
                None => assert_eq!(vote, None),
            }
        }
        for record in records {
            let known = record.coda.decided.into_iter().chain(record.deadline);
            for deadline in known {
                self.learn(record.window, deadline);
            }
        }
    }

    fn check_input(&mut self, id: u64, window: u64, value: Option<Timestamp>, now: Timestamp) {
        let boundary = (window - 1) * self.params.window + self.params.boundary;
        let completed = self.completed(id);
        assert!(completed >= boundary, "node {id} is early for {window}");
        let before = self.windows[&(window - 1)].deadline;
        let before = before.expect("an input needs the deadline before it");
        let natural = before + TimestampDelta::from_nanos(self.params.window_time());
        let expected = natural.max(now + TimestampDelta::from_nanos(DELTA));
        assert!(value.is_none_or(|value| value == expected), "the input");
        let input = Input {
            at: self.now,
            value,
        };
        let run = self.windows.get_mut(&window).unwrap();
        run.inputs.insert(id, input);
    }

    // One deadline per window; when the first correct validator has it, it is
    // inside the range of the inputs given so far, and a window after the last.
    fn learn(&mut self, window: u64, deadline: Timestamp) {
        let run = &self.windows[&window];
        if let Some(agreed) = run.deadline {
            assert_eq!(agreed, deadline, "two deadlines of window {window}");
            return;
        }
        let inputs = || run.inputs.values().filter_map(|input| input.value);
        let is_inside =
            inputs().any(|input| input <= deadline) && inputs().any(|input| input >= deadline);
        assert!(is_inside, "window {window}: {deadline:?} of {run:?}");
        self.stats.few_inputs += u64::from(run.inputs.len() as u64 <= self.params.f());
        let before = self.windows[&(window - 1)].deadline.expect("in order");
        let least = before + TimestampDelta::from_nanos(self.params.window_time());
        assert!(deadline >= least, "window {window} is early");
        self.windows.get_mut(&window).unwrap().deadline = Some(deadline);
        self.stats.windows = self.stats.windows.max(window);
    }

    // Lemma "Boundedness" of the Cadence paper.
    fn check_open(&self, id: u64) {
        let open = self.nodes[id as usize].open.len() as u64;
        let most = 2 * self.params.window - self.params.boundary;
        assert!(open <= most, "node {id} has {open} open slots");
    }

    fn check_memory(&self, id: u64) {
        let size = self.params.window;
        let completed = self.completed(id) / size;
        let node = &self.nodes[id as usize];
        let Some(conductor) = &node.conductor else {
            return;
        };
        let agreed = node.store.agreed_cap.get() / size;
        let most = MOST_LIVE + completed - agreed;
        let live = &conductor.windows;
        assert!(live.len() as u64 <= most, "node {id} keeps windows");
        let most_halted = (MOST_OPEN + completed - agreed) * size;
        assert!(node.store.halted.len() as u64 <= most_halted);
        for record in &node.store.windows.windows {
            // a torn write leaves dropped windows in the store until the next
            let is_live = live.contains_key(&record.window);
            assert!(is_live || node.is_torn, "node {id} stores a dropped window");
            check_votes(&record.coda, self.params.n as usize);
        }
    }

    // An input that may be given was given, a window is open once it is halted
    // and the validator ready, and the conductor answers with the agreed deadlines.
    fn check_nothing_waits(&self, id: u64) {
        let node = &self.nodes[id as usize];
        let Some(conductor) = &node.conductor else {
            return;
        };
        let size = self.params.window;
        let completed = self.completed(id);
        let agreed = node.store.agreed_cap.get() / size;
        for window in agreed.max(1)..=completed / size + 1 {
            let before = record_of(&node.store.windows, window - 1);
            let knows_before =
                window == 1 || before.is_some_and(|record| record.deadline.is_some());
            let is_ready = completed >= (window - 1) * size + self.params.boundary;
            let record = record_of(&node.store.windows, window);
            if knows_before && is_ready {
                // a halted agreement needs none
                let is_given = record.is_some_and(|record| record.coda.started || record.halted);
                assert!(is_given, "node {id} holds back its input to {window}");
            }
        }
        let mut last_open = 0;
        for record in &node.store.windows.windows {
            let slot = record.window * size;
            if record.window < conductor.lowest_window() {
                continue;
            }
            let last = Slot(slot + size - 1);
            let expected = record.deadline.map(|first| {
                let offset = (size - 1) * self.params.interval;
                first + TimestampDelta::from_nanos(offset)
            });
            assert_eq!(conductor.deadline_of(last), expected);
            let is_ready = completed >= slot
                || last_open + 1 == record.window
                    && completed >= slot - size + self.params.boundary;
            let is_due = record.halted && is_ready;
            assert_eq!(conductor.has_opened(last), is_due);
            if is_due {
                last_open = record.window;
            }
            let mut left = (slot..slot + size)
                .map(Slot)
                .filter(|slot| *slot >= node.store.agreed_cap && !node.store.halted.contains(slot));
            let is_open = node.opened_windows.contains(&record.window);
            assert!(is_open || !is_due || left.next().is_none());
        }
    }

    // Totality: once the network is good, the halt of one correct validator
    // reaches every other one that accepts the window in 2 Delta.
    fn check_totality(&self) -> Pairs {
        let mut pairs = Pairs::default();
        for (window, run) in &self.windows {
            let Some((first, _)) = run.opened.values().min() else {
                continue;
            };
            let bound = first + HALT_SPREAD;
            let mut periods = self.params.periods.iter();
            let is_quiet =
                periods.all(|period| bound < period.from || period.until + SETTLE < *first);
            if !is_quiet || bound > self.params.end {
                continue;
            }
            // window 0, which has no agreement, is checked but not counted
            let is_counted = u64::from(*window > 0);
            for id in self.params.correct() {
                if run.accepting.is_some_and(|ids| ids >> id & 1 == 0) {
                    pairs.skipped += is_counted;
                    continue;
                }
                pairs.checked += is_counted;
                let opened = run.opened.get(&id);
                assert!(
                    opened.is_some_and(|(opened, _)| *opened <= bound),
                    "window {window} is not open at node {id} 2 Delta after {first}: {run:?}"
                );
            }
        }
        pairs
    }

    // Every window opens everywhere within `agreement_time` of the completion of
    // its sync boundary. A trouble on the way starts the count again.
    fn check_openings(&self) {
        let work = SLOT_TIME + HALT_SPREAD + agreement_time(self.params.f());
        let to_boundary = (self.params.boundary - 1) * self.params.interval;
        let mut open_everywhere = BOOT;
        for window in 1.. {
            let before = self.windows[&(window - 1)].deadline.unwrap().as_nanos() as u64;
            let mut bound = open_everywhere.max(before + to_boundary) + work;
            for period in &self.params.periods {
                if period.from <= bound {
                    bound = bound.max(period.until + SETTLE + work);
                }
            }
            if bound >= self.params.end {
                return;
            }
            let run = self.windows.get(&window);
            for id in self.params.correct() {
                let opened = run.and_then(|run| run.opened.get(&id));
                let Some((opened, _)) = opened else {
                    panic!("window {window} never opened at node {id} until {bound}: {run:?}");
                };
                assert!(
                    *opened <= bound,
                    "window {window} opened {} ms late at node {id}: {run:?}",
                    (opened - bound) / MS
                );
                open_everywhere = open_everywhere.max(*opened);
            }
        }
    }

    // For parameters that conform: from the second window after a trouble on, the
    // spacing is exact and every deadline is known Delta ahead by the local clock.
    fn check_recovery(&self) {
        let length = self.params.window_time();
        let deadline = |window: u64| {
            let run = self.windows.get(&window)?;
            Some(run.deadline?.as_nanos() as u64)
        };
        let starts = iter::once(None).chain(self.params.periods.iter().map(Some));
        let ends = self.params.periods.iter().map(|period| period.from);
        let ends = ends.chain([self.params.end]);
        let mut checked = 0;
        for (period, end) in starts.zip(ends) {
            let settled = period.map_or(0, |period| period.until + SETTLE);
            let first = (0..=self.stats.windows)
                .find(|window| deadline(*window).unwrap() >= settled + DELTA);
            if settled + length < end && settled > 0 {
                let first = first.expect("no window after the trouble");
                let late = deadline(first).unwrap() - DELTA - settled;
                assert!(late <= length, "window {first} is {late} late");
            }
            let Some(first) = first else {
                continue;
            };
            for window in first + 1..=self.stats.windows {
                let start = deadline(window).unwrap();
                if start >= end {
                    break;
                }
                assert_eq!(start, deadline(window - 1).unwrap() + length, "a gap");
                let run = &self.windows[&window];
                for id in self.params.correct() {
                    let (_, local) = run.opened[&id];
                    assert!(local + DELTA <= start, "window {window} at node {id}");
                }
                checked += 1;
            }
        }
        assert!(checked > 0);
    }
}

// Bitmaps of f validators; the first ones lead the first views.
fn faulty(rng: &mut Rng, n: u64) -> u64 {
    let f = (n - 1) / 3;
    if rng.chance(40) {
        return (1 << f) - 1;
    }
    let mut chosen = 0_u64;
    while u64::from(chosen.count_ones()) < f {
        chosen |= 1 << rng.within(0, n - 1);
    }
    chosen
}

fn random_troubles(rng: &mut Rng, params: &Params, near: u64) -> Vec<Trouble> {
    let everyone = (1 << params.n) - 1;
    let some = |rng: &mut Rng| match rng.within(0, 2) {
        0 => everyone,
        1 => 1 << rng.within(0, params.n - 1),
        _ => rng.within(1, everyone),
    };
    let window = near + rng.within(0, 2);
    let step = rng.pick(&STEPS);
    let on = rng.pick(&[
        Trigger::Call,
        Trigger::Input(window),
        Trigger::Finalized(window),
        Trigger::Halted(window),
        Trigger::Says(window, step),
    ]);
    let when = rng.pick(&CRASHES);
    let crash = Trouble::Crash {
        nodes: some(rng),
        on,
        when,
    };
    let loss = Trouble::Loss(rng.within(5, 95));
    match rng.within(0, 9) {
        0 => vec![Trouble::Stall],
        1 => vec![loss],
        2 => vec![Trouble::Delay],
        3 => vec![Trouble::Isolate(some(rng))],
        4 => vec![Trouble::SlowSlots],
        9 => vec![Trouble::Lag(some(rng))],
        5 => vec![crash],
        6 => vec![crash, loss],
        7 => vec![crash, Trouble::Delay],
        _ => vec![Trouble::SlowSlots, loss],
    }
}

// `every`: how many windows lie between two troubles, at most
fn with_troubles(mut params: Params, rng: &mut Rng, windows: u64, every: u64) -> Params {
    let length = params.window_time();
    let quiet = 2 * length + SETTLE;
    let (mut now, mut near) = (GENESIS, 0);
    let mut lost = 0;
    loop {
        let from = now + rng.within(0, every * length);
        near += (from - now) / length;
        if near >= windows {
            break;
        }
        let longest = if rng.chance(20) { 8 * length } else { length };
        let until = from + rng.within(DELTA, longest + DELTA);
        let troubles = random_troubles(rng, &params, near);
        params = params.trouble(from, until, troubles);
        lost += until - from + length;
        now = until + if rng.chance(70) { quiet } else { 0 };
    }
    let end = params.periods.last().map_or(GENESIS, |last| last.until);
    let end = end.max(params.natural(windows) + lost);
    params.until(end + 4 * length + 3 * SETTLE)
}

fn long_run(n: u64, windows: u64, seed: u64) -> World {
    let mut rng = Rng::new(seed);
    let interval = rng.pick(&[2 * DELTA, 4 * DELTA]);
    let skew = rng.pick(&[0, DELTA / 4, DELTA / 2]);
    let mut params = Params::conforming(n, interval, skew);
    params.seed = seed;
    params.byzantine = faulty(&mut rng, n);
    params.pace = rng.pick(&[Pace::Slowest, Pace::Random]);
    let world = with_troubles(params, &mut rng, windows, 20).run();
    world.check_recovery();
    world
}

// small windows, which need not conform: every window may be late
fn random_run(seed: u64) -> World {
    let mut rng = Rng::new(seed);
    let n = rng.pick(&[1, 4, 4, 5, 7, 10]);
    let window = rng.within(2, 5);
    let boundary = rng.within(1, window - 1);
    let interval = rng.pick(&[DELTA / 2, DELTA, 2 * DELTA, 4 * DELTA]);
    let mut params = Params::new(n, window, boundary, interval);
    params.seed = seed;
    params.byzantine = faulty(&mut rng, n);
    params.skew = rng.within(0, DELTA);
    params.swing = 200 * DELTA;
    params.pace = rng.pick(&[Pace::Slowest, Pace::Random, Pace::Random]);
    params.certs = rng.chance(80);
    with_troubles(params, &mut rng, 25, 8).run()
}

// Windows of 4 slots. No slot past the sync boundary of window 1 is finalized
// until window 2 is late, so the inputs to it differ.
fn with_late_inputs(n: u64) -> (Params, u64) {
    let params = Params::new(n, 4, 2, 2 * DELTA);
    let (from, until) = (params.natural(1), params.natural(2));
    (params.trouble(from, until, vec![Trouble::SlowSlots]), until)
}

fn everyone(params: &Params) -> u64 {
    params.correct().fold(0, |all, id| all | 1 << id)
}

// "7", "3..9", or the default
fn seeds(default: Range<u64>) -> Range<u64> {
    let Ok(seeds) = env::var("CONDUCTOR_SEEDS") else {
        return default;
    };
    let parse = |seed: &str| seed.parse::<u64>().expect("a seed");
    match seeds.split_once("..") {
        Some((from, to)) => parse(from)..parse(to),
        None => parse(&seeds)..parse(&seeds) + 1,
    }
}

#[test]
fn a_clock_and_its_inverse_agree() {
    let clock = Clock {
        skew: DELTA,
        swing: 200 * DELTA,
        phase: 77,
    };
    let mut rng = Rng::new(1);
    let mut last = 0;
    for step in 0..100_000 {
        let global = BOOT + step * 10 * MS;
        let local = clock.local(global);
        assert!(local > last && local.abs_diff(global) <= DELTA);
        last = local;
        let due = local + rng.within(0, DELTA);
        let instant = clock.global(due);
        assert!(clock.local(instant) >= due && clock.local(instant - 2) < due);
    }
}

#[test]
fn thousands_of_windows_with_troubles_return_to_the_schedule() {
    let mut pairs = Pairs::default();
    for (n, windows, seed) in [(4, 2_000, 1), (7, 300, 2), (10, 200, 3)] {
        let world = long_run(n, windows, seed);
        assert!(world.stats.windows >= windows);
        pairs.add(&world);
    }
    pairs.assert_few_skipped();
}

#[test]
fn many_windows_without_trouble_keep_the_natural_schedule() {
    let mut pairs = Pairs::default();
    for (n, windows, seed) in [(4, 1_000, 1), (7, 300, 2), (10, 200, 3)] {
        let mut params = Params::conforming(n, 4 * DELTA, DELTA / 2);
        params.seed = seed;
        params.byzantine = (1 << params.f()) - 1;
        let end = params.natural(windows);
        let world = params.until(end).run();
        world.check_recovery();
        assert!(world.stats.windows >= windows);
        pairs.add(&world);
    }
    pairs.assert_few_skipped();
}

// The windows of the test network: 8 validators, W = 100, p = 80, a slot
// interval of 100 ms at a Delta of 150 ms.
#[test]
fn the_deployed_windows_return_to_the_schedule() {
    let mut pairs = Pairs::default();
    for seed in 1..=4 {
        let mut rng = Rng::new(seed);
        let mut params = Params::new(8, 100, 80, 2 * DELTA / 3);
        (params.seed, params.byzantine) = (seed, faulty(&mut rng, 8));
        let world = with_troubles(params, &mut rng, 60, 10).run();
        world.check_recovery();
        pairs.add(&world);
    }
    pairs.assert_few_skipped();
}

#[test]
fn random_small_windows_keep_every_rule() {
    let mut pairs = Pairs::default();
    for seed in seeds(0..100) {
        pairs.add(&random_run(seed));
    }
    pairs.assert_few_skipped();
}

#[test]
#[ignore = "a soak: CONDUCTOR_SEEDS=a..b, 3000 windows each"]
fn many_long_runs_return_to_the_schedule() {
    let mut pairs = Pairs::default();
    for seed in seeds(0..30) {
        pairs.add(&long_run([4, 7, 10][seed as usize % 3], 3_000, seed));
    }
    pairs.assert_few_skipped();
}

#[test]
fn windows_of_any_shape_get_past_a_stall() {
    let shapes = [(2, 1), (3, 1), (3, 2), (4, 1), (4, 3), (5, 1), (5, 4)];
    for (window, boundary) in shapes {
        for (n, byzantine) in [(1, 0), (4, 0), (4, 1), (7, 0b11), (7, 0b10_0100)] {
            for pace in [Pace::Slowest, Pace::Random] {
                let mut params = Params::new(n, window, boundary, 2 * DELTA);
                (params.byzantine, params.pace) = (byzantine, pace);
                let from = params.natural(5);
                let params = params.trouble(from, from + 30 * DELTA, vec![Trouble::Stall]);
                let world = params.until(from + 300 * DELTA).run();
                assert!(world.stats.windows > 10);
            }
        }
    }
}

#[test]
fn a_validator_that_missed_windows_catches_up() {
    let mut pairs = Pairs::default();
    for missed in 1..=8 {
        for certs in [true, false] {
            for (n, byzantine) in [(4, 0), (7, 0b1)] {
                let mut params = Params::new(n, 4, 2, 2 * DELTA);
                (params.byzantine, params.certs) = (byzantine, certs);
                let (from, until) = (params.natural(2), params.natural(2 + missed));
                let params = params.trouble(from, until, vec![Trouble::Isolate(1 << 3)]);
                let end = until + 150 * DELTA;
                let world = params.until(end).run();
                // the others went on without it
                let opened = world.windows[&(1 + missed)].opened.values();
                let (first, _) = opened.min().unwrap();
                assert!(missed > 1 && *first < until || missed == 1);
                pairs.add(&world);
            }
        }
    }
    pairs.assert_few_skipped();
}

// Validator 3 hears the first `heard` window messages, from before the inputs
// to window 2 on, and then only a chain cert.
#[test]
fn a_cert_passes_windows_at_any_point_of_an_agreement() {
    let mut jumped_from = BTreeSet::new();
    let mut pairs = Pairs::default();
    for cap in [8, 9, 10, 11, 12, 14, 16, 17, 23, 24] {
        for run in 0..160 {
            // before most of the inputs, or after them
            let since = [DELTA, HALT_SPREAD + SLOT_TIME][run % 2];
            let heard = run / 2;
            let (params, from) = with_late_inputs(4);
            let until = params.natural(2) + cap * params.interval;
            let node = 3;
            let deaf = Trouble::Deaf { node, heard, cap };
            let params = params.trouble(from + since, until, vec![deaf]);
            let world = params.until(until + 60 * DELTA).run();
            pairs.add(&world);
            jumped_from.extend(world.jumped_from);
        }
    }
    pairs.assert_few_skipped();
    println!("{jumped_from:?}");
    for (has_input, has_deadline, is_halted) in [
        (true, false, false),
        (true, true, false),
        (true, true, true),
        (false, false, false),
        (false, true, false),
        (false, true, true),
    ] {
        let state = WindowState {
            has_input,
            has_deadline,
            is_halted,
        };
        assert!(jumped_from.contains(&state), "{state:?} was not reached");
    }
}

#[test]
fn a_stall_at_the_moment_of_an_input() {
    let (params, late) = with_late_inputs(4);
    let on_time = Params::new(4, 4, 2, 2 * DELTA);
    for params in [params, on_time] {
        let end = late + 300 * DELTA;
        let inputs = params.clone().until(end).run().windows[&2].inputs.clone();
        assert_eq!(inputs.len(), 4);
        for input in inputs.values() {
            for from in input.at - 1..=input.at + 1 {
                let until = from + 3 * params.window_time();
                let params = params.clone();
                params
                    .trouble(from, until, vec![Trouble::Stall])
                    .until(end)
                    .run();
            }
        }
    }
}

#[test]
fn everyone_restarts_at_the_same_write() {
    for when in CRASHES {
        for on in [Trigger::Input(2), Trigger::Finalized(2), Trigger::Halted(2)] {
            for (n, byzantine) in [(1, 0), (4, 0), (4, 0b1), (7, 0b11)] {
                for seed in 0..8 {
                    let (mut params, from) = with_late_inputs(n);
                    (params.byzantine, params.seed) = (byzantine, seed);
                    let nodes = everyone(&params);
                    let crash = Trouble::Crash { nodes, on, when };
                    let params = params.trouble(from, from + 60 * DELTA, vec![crash]);
                    let world = params.until(from + 300 * DELTA).run();
                    assert_eq!(world.stats.restarts, u64::from(nodes.count_ones()));
                }
            }
        }
    }
}

// The late inputs differ, so the agreement leaves the dummy view. Between
// VOTE-2 and CANDIDATE is a crash after the first VOTE-2 is sent.
#[test]
fn a_restart_after_any_message_contradicts_nothing() {
    for step in STEPS {
        for when in CRASHES {
            let mut triggered = 0;
            for seed in 0..4 {
                for nodes in [0b0001, 0b0110, 0b1111] {
                    let (mut params, from) = with_late_inputs(4);
                    (params.seed, params.byzantine) = (seed, (seed % 2) << 3);
                    let on = Trigger::Says(2, step);
                    let crash = Trouble::Crash { nodes, on, when };
                    let params = params.trouble(from, from + 20 * DELTA, vec![crash]);
                    let world = params.until(from + 200 * DELTA).run();
                    triggered += world.stats.triggered;
                }
            }
            assert!(triggered > 0, "{when:?} of {step:?} was not reached");
        }
    }
}

// "If a correct validator decides, then it has previously proposed", and f+1
// proposals of a set of 2f+1 are correct: the ACS of the Cadence paper.
#[test]
#[ignore = "a validator votes without an input of its own: f faulty and one correct input decide"]
fn a_decision_takes_more_than_f_correct_inputs() {
    for seed in 0..40 {
        let mut params = Params::new(4, 4, 2, 2 * DELTA);
        (params.seed, params.byzantine) = (seed, 0b1000);
        let (from, until) = (params.natural(1), params.natural(20));
        let params = params.trouble(from, until, vec![Trouble::Lag(0b0110)]);
        let world = params.until(until + 60 * DELTA).run();
        assert_eq!(world.stats.few_inputs, 0, "seed {seed}");
    }
}

// Validator 0 of 4 after 2f+1 finalized each of these windows, in this order,
// while it completed no slot; the slots it opened, in order.
fn opened_without_a_completion(windows: &[u64]) -> Vec<u64> {
    let params = Params::new(4, 4, 2, 2 * DELTA);
    let mut world = World::new(params.clone());
    world.boot(0);
    let conductor = world.nodes[0].conductor.as_mut().unwrap();
    let mut opened: Vec<u64> = (0..params.window).collect();
    for window in windows {
        let slot = Slot(window * params.window);
        for from in 1..4 {
            let finalized = WindowMessage::Finalized(ts(params.natural(*window)));
            conductor.handle_message(ts(BOOT), NodeId::dummy(from), slot, finalized);
        }
        for output in iter::from_fn(|| conductor.poll()) {
            if let ConductorOutput::OpenSlots(slots) = output {
                opened.extend(slots.keys().map(|slot| slot.get()));
            }
        }
    }
    opened
}

// Lemma "Boundedness" of the Cadence paper: at most 2W - p slots are open.
#[test]
fn a_validator_that_completes_nothing_opens_no_more_than_the_paper_allows() {
    let opened = opened_without_a_completion(&[1, 2]);
    assert!(opened.len() <= 2 * 4 - 2, "{} open slots", opened.len());
}

// The paper has p <= W - 1: with p = W the windows can slip without end.
#[test]
fn a_sync_boundary_on_the_last_slot_is_rejected() {
    let nz = |value| NonZeroU64::new(value).unwrap();
    let config = |window, boundary| {
        let interval = TimestampDelta::from_nanos(2 * DELTA);
        ConductorConfig::new(nz(window), nz(boundary), interval, ts(GENESIS))
    };
    for window in [1, 2, 4, 100] {
        assert_eq!(config(window, window), Err(InvalidConductorConfig));
        assert_eq!(config(window, window + 1), Err(InvalidConductorConfig));
        assert!(window == 1 || config(window, window - 1).is_ok());
    }
}

// "Monotonicity" of the orchestrator module of the Cadence paper.
#[test]
fn slots_open_in_their_order() {
    let opened = opened_without_a_completion(&[2, 1]);
    assert!(opened.is_sorted(), "{opened:?}");
}
