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

//! A second randomized sweep, of what `sweep.rs` leaves out. A run is a
//! function of its seed and draws
//!
//! - 4 to 13 validators, mostly 9 or more, with equal or unequal stake, such
//!   as one validator just below a third of it and many light ones;
//! - a set of colluding Byzantine validators (`colluder.rs`) below a third of
//!   the stake, whatever its count: the light ones may be most validators;
//! - one to three periods of trouble, each with a partition (the colluders
//!   may talk to both sides), loss, a validator whose messages leave late or
//!   one that crashes, at the end of a window or anywhere. A period in which
//!   the network is good follows each, long enough for the widest limit and
//!   now and then some seconds longer;
//! - links of 10 ms, of 5 ms up to Delta by message, of exactly Delta, or of
//!   the testnet; the order of a message and a timer at one instant; the lead
//!   of the proposers, Delta or 500 ms.
//!
//! `verdict.rs` checks agreement on metablocks, blocks and deadlines, no
//! double vote, the range of the window deadlines, the votes behind every chain
//! certificate and the data of every finalized entry at all times. In every
//! good period it checks each step against the time that `Timing` derives for
//! it, and the inclusion of the correct proposals of timely slots. A correct
//! proposer may be silent in such a slot only behind the planner's chaining
//! gate (`findings.rs`, F-cutoff-gate); `Events::gated` counts that, and
//! `Totals::unexercised` limits it and everything else that is left out.
//!
//! A sweep runs to its end and then reports at once whatever is not listed. An
//! open finding may explain a late block or window (`KNOWN`). Nothing excuses
//! the seeds of `FAILING`: they are listed so that a listed one that passes is
//! reported too. Each open finding has an ignored test of its own. Two fail a
//! seed now and then: F-instant-order for votes over links of Delta
//! (`late-fast`, `late-block`), and F-da-header-lost (`late-recovery`,
//! `no-block`, `no-window`). A new bug can look the same: trace a seed before
//! it is listed.
//!
//! `CAMPAIGN_SEEDS=a..b` chooses the seeds and `CAMPAIGN_SEED=s` reruns one;
//! `CAMPAIGN_OFF=coda,sync` takes weapons from the colluders. The long run:
//! `cargo test --release -p monad-pq-node --test scenarios campaign::a_long --
//! --ignored --nocapture`.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use monad_mcp_common::spec::ValidatorData as _;
use monad_pq_api::{
    CommitPath, Entry, Metablock, NodeId, Slot, Timestamp, TimestampDelta, ValidatorSet,
    chain_sync::ChainSyncMessage, da::Scheme,
};
use monad_pq_cadence::{CadenceWireMsg, PathEntry};
use monad_pq_coda::{Choice, CodaMessage, Quorums};
use monad_pq_net::wire::WireMessage;
use monad_pq_node::config::Config;
use monad_sim::Time;
use monad_sim_swarm::{Network, Parallel, RegionTable, Swarm};
use rapidhash::v3::rapidhash_v3;

use crate::{
    colluder::{Answer, Arms, EnvelopeLog, Mutants, Plot, colluder},
    harness::{
        DropRule, GENESIS_DEADLINE, LATENCY, SLOT_INTERVAL, SimMessage, SimNode, TieOrder, VoteKey,
        crash_at, da_scope, deadline_of_slot, describe, drop_any, factory, geo, geo_network,
        is_dummy_second_vote, node_config, reliable, restart_at, run_digest, start_swarm, time_of,
        timestamp_of, votes_of, wan_links, with_windows,
    },
    sweep::{Draw, panic_text},
    verdict::{
        Events, GoodPeriod, Judge, PULL_NOT_REPEATED, Promise, Timeline, Timelines, Timing,
        Violation, good, serving, timed,
    },
};

const GEO_DELTA: TimestampDelta = TimestampDelta::from_millis(150);
const JITTER: Duration = Duration::from_millis(3);
// the shortest link of a network whose latency varies
const NEAR: Duration = Duration::from_millis(5);
// the sweep's own threads
const WORKERS: usize = 2;
const LONG_WORKERS: usize = 6;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Wires {
    // every message takes 10 ms
    Short,
    // from `NEAR` to 5 ms less than Delta, by message
    Spread,
    // exactly Delta
    Full,
    // the testnet's geography, with its own Delta
    Geo,
}

// a time in which the network or a host fails; sim time in ms
#[derive(Clone, Default, Debug)]
pub struct Trouble {
    pub from: u64,
    pub to: u64,
    // one side of a split; the rest is the other
    pub split: Option<BTreeSet<u64>>,
    // the colluders reach both sides
    pub bridged: bool,
    pub loss: f64,
    // the messages of this validator leave this many ms late
    pub lag: Option<(u64, u64)>,
    // down from the start to the end
    pub crash: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Case {
    pub seed: u64,
    pub stakes: Vec<u64>,
    pub byzantine: BTreeSet<u64>,
    pub arms: Arms,
    pub wires: Wires,
    pub tie_order: TieOrder,
    // slots per window, and those up to the sync boundary
    pub window: (u64, u64),
    // the correct proposers send this long before the deadline
    pub lead: TimestampDelta,
    pub troubles: Vec<Trouble>,
    pub end: u64,
}

fn draw_stakes(draw: &mut Draw, n: u64) -> Vec<u64> {
    match draw.within(0..6) {
        0 => vec![1; n as usize],
        // 3 * heavy < total, by one unit of a light validator
        1 | 2 => {
            let light = 2 * draw.within(1..11);
            let heavy = ((n - 1) * light - 1) / 2;
            let at = draw.within(0..n) as usize;
            let mut stakes = vec![light; n as usize];
            stakes[at] = heavy;
            stakes
        }
        3 => (0..n).map(|_| draw.within(1..101)).collect(),
        // two near a quarter each
        4 => {
            let mut stakes = vec![2; n as usize];
            stakes[0] = n - 2;
            stakes[n as usize - 1] = n - 2;
            stakes
        }
        _ => (0..n).map(|i| (i + 1) * (i + 1)).collect(),
    }
}

// Validators below a third of the stake together: in a drawn order, or the
// lightest first, or the heaviest first, until no other fits.
fn draw_byzantine(draw: &mut Draw, stakes: &[u64]) -> BTreeSet<u64> {
    let total: u64 = stakes.iter().sum();
    let mut order: Vec<u64> = (0..stakes.len() as u64).collect();
    for i in 1..order.len() {
        order.swap(i, draw.within(0..i as u64 + 1) as usize);
    }
    match draw.within(0..4) {
        0 => order.sort_by_key(|id| stakes[*id as usize]),
        1 => order.sort_by_key(|id| u64::MAX - stakes[*id as usize]),
        _ => {}
    }
    let most = if draw.one_in(4) {
        draw.within(0..3) as usize
    } else {
        stakes.len()
    };
    let mut byzantine = BTreeSet::new();
    let mut stake = 0;
    for id in order {
        let more = stake + stakes[id as usize];
        if 3 * more < total && byzantine.len() < most {
            byzantine.insert(id);
            stake = more;
        }
    }
    byzantine
}

impl Case {
    pub fn of(seed: u64) -> Self {
        let mut draw = Draw(seed ^ 0xCA3A_1612);
        let n = if draw.one_in(4) {
            draw.within(4..9)
        } else {
            draw.within(9..14)
        };
        let stakes = draw_stakes(&mut draw, n);
        let byzantine = draw_byzantine(&mut draw, &stakes);
        let wires = match draw.within(0..8) {
            0..3 => Wires::Short,
            3..6 => Wires::Spread,
            6 => Wires::Full,
            _ => Wires::Geo,
        };
        let orders = [
            TieOrder::Created,
            TieOrder::MessagesFirst,
            TieOrder::TimersFirst,
        ];
        let tie_order = orders[draw.within(0..3) as usize];
        let slots = [10, 15, 20, 30][draw.within(0..4) as usize];
        let window = (slots, slots - draw.within(3..slots / 2 + 1));
        let mut arms = Arms::ALL;
        arms.slots_in_8 = [2, 5, 8][draw.within(0..3) as usize];
        arms.mutate = draw.one_in(4);
        arms.withhold = !draw.one_in(4);
        arms.vote = !draw.one_in(6);
        arms.coda = !draw.one_in(6);
        arms.windows = !draw.one_in(6);
        arms.sync = !draw.one_in(3);
        arms.edges = !draw.one_in(3);
        let mut case = Self {
            seed,
            stakes,
            byzantine,
            arms,
            wires,
            tie_order,
            window,
            lead: TimestampDelta::from_millis(500),
            troubles: Vec::new(),
            end: 0,
        };
        if draw.one_in(2) {
            case.lead = case.delta();
        }
        case.draw_troubles(&mut draw);
        case
    }

    fn draw_troubles(&mut self, draw: &mut Draw) {
        let n = self.n();
        let correct: Vec<u64> = (0..n).filter(|id| !self.byzantine.contains(id)).collect();
        let one = |draw: &mut Draw| correct[draw.within(0..correct.len() as u64) as usize];
        // the time a good period needs for the liveness check to say something
        let settle = self.timing().settle().as_millis();
        let mut from = draw.within(300..1500);
        let periods = draw.within(1..4);
        // one of them may be long: many windows in a row without trouble
        let long = draw.one_in(6).then(|| draw.within(0..periods));
        for period in 0..periods {
            if draw.one_in(2) {
                // around the end of a window, unless an earlier one was late
                let length = self.window.0 * SLOT_INTERVAL.as_millis();
                let slot_0 = GENESIS_DEADLINE.as_nanos() as u64 / 1_000_000;
                let end = from.div_ceil(length) * length + slot_0;
                from = end.saturating_sub(draw.within(0..900)).max(from);
            }
            let to = from + draw.within(200..3000);
            let mut trouble = Trouble {
                from,
                to,
                bridged: draw.one_in(2),
                ..Trouble::default()
            };
            if !draw.one_in(3) {
                let side = (0..n).filter(|_| draw.one_in(2)).collect();
                trouble.split = Some(side);
            }
            if draw.one_in(2) {
                trouble.loss = [0.05, 0.2, 0.5, 0.9][draw.within(0..4) as usize];
            }
            if draw.one_in(3) {
                trouble.lag = Some((one(draw), draw.within(50..800)));
            }
            if draw.one_in(6) {
                trouble.crash = Some(one(draw));
            }
            self.troubles.push(trouble);
            from = to + settle + draw.within(300..1200);
            if long == Some(period) {
                from += draw.within(3_000..6_000);
            }
        }
        self.end = from;
        // hollow chunks lose their payload when a crash drops its last holder
        self.arms.taint = !self.crashes() && !draw.one_in(3);
    }

    pub fn n(&self) -> u64 {
        self.stakes.len() as u64
    }

    pub fn crashes(&self) -> bool {
        self.troubles.iter().any(|trouble| trouble.crash.is_some())
    }

    pub fn delta(&self) -> TimestampDelta {
        match self.wires {
            Wires::Geo => GEO_DELTA,
            _ => TimestampDelta::from_millis(50),
        }
    }

    // the longest link
    fn hop(&self) -> TimestampDelta {
        match self.wires {
            Wires::Short => TimestampDelta::from_nanos(LATENCY.as_nanos() as u64),
            Wires::Spread => TimestampDelta::from_millis(self.delta().as_millis() - 5),
            Wires::Full | Wires::Geo => self.delta(),
        }
    }

    // of the views 1, 2 and so on: the validators in index order
    fn leaders(&self) -> Vec<u64> {
        let node = self.config(0).node;
        let epoch = node.epoch_manager().expect("epoch").genesis();
        let validators = epoch.validators_at(Slot(0)).expect("in range");
        let ids = validators.indices().map(|index| *validators.node_id(index));
        ids.map(u64::from).collect()
    }

    pub fn timing(&self) -> Timing {
        let config = self.config(0);
        let leaders = self.leaders();
        let run_from = |first: usize| {
            let led = leaders.iter().cycle().skip(first).take(leaders.len());
            led.take_while(|id| self.byzantine.contains(id)).count() as u64
        };
        Timing {
            delta: self.delta(),
            hop: self.hop(),
            first_run: run_from(0),
            longest_run: (0..leaders.len()).map(run_from).max().unwrap_or(0),
            repeat: config.repeater().longest_gap(),
            sync: config.chain_sync(),
        }
    }

    // The first one is before the first trouble.
    fn good_periods(&self) -> Vec<GoodPeriod> {
        let ms = Duration::from_millis;
        let first = self.troubles.first().map_or(self.end, |next| next.from);
        let mut periods = vec![good(Duration::ZERO, ms(first))];
        for (i, trouble) in self.troubles.iter().enumerate() {
            let end = self.troubles.get(i + 1).map_or(self.end, |next| next.from);
            periods.push(good(ms(trouble.to), ms(end)));
        }
        periods
    }

    pub fn config(&self, id: u64) -> Config {
        let mut config = node_config(self.seed, id, self.n());
        for (validator, stake) in config.node.validators.iter_mut().zip(&self.stakes) {
            validator.stake = *stake;
        }
        config.node.cadence.delta = self.delta();
        config.node.proposal.propose_before_deadline = self.lead;
        config.node.proposal.encoding_scheme = if self.crashes() {
            Scheme::D33Secp
        } else {
            Scheme::D33HollowSecp
        };
        let (slots, boundary) = self.window;
        with_windows(config, slots, boundary)
    }

    fn plot(&self, log: EnvelopeLog) -> Plot {
        let config = self.config(0);
        let ids = |wanted: bool| {
            let ids = (0..self.n()).filter(move |id| self.byzantine.contains(id) == wanted);
            ids.map(NodeId::dummy)
        };
        let mut arms = self.arms;
        for off in std::env::var("CAMPAIGN_OFF").unwrap_or_default().split(',') {
            match off {
                "equivocate" => arms.equivocate = false,
                "withhold" => arms.withhold = false,
                "taint" => arms.taint = false,
                "vote" => arms.vote = false,
                "coda" => arms.coda = false,
                "windows" => arms.windows = false,
                "sync" => arms.sync = false,
                "edges" => arms.edges = false,
                "mutate" => arms.mutate = false,
                "" => {}
                other => panic!("CAMPAIGN_OFF names no weapon: {other}"),
            }
        }
        let credential = |id: &u64| (NodeId::dummy(*id), self.config(*id).node.credential());
        Plot {
            seed: self.seed,
            members: ids(true).collect(),
            others: ids(false).collect(),
            epoch: config.node.epoch_manager().expect("epoch").genesis(),
            credentials: self.byzantine.iter().map(credential).collect(),
            scheme: config.node.proposal.encoding_scheme,
            delta: self.delta(),
            latency: matches!(self.wires, Wires::Short | Wires::Full).then(|| self.hop()),
            lead: self.lead,
            arms,
            log,
            mutants: Arc::default(),
        }
    }

    // `rules` drop more messages than the troubles do
    fn network(&self, mut rules: Vec<DropRule>) -> Network<NodeId, SimMessage> {
        let delta = Duration::from_nanos(self.delta().as_nanos());
        let network = match self.wires {
            Wires::Short => reliable(),
            Wires::Full => Network::reliable(delta),
            Wires::Spread => {
                let seed = self.seed;
                let span = (delta - NEAR - NEAR).as_micros() as u64;
                Network::with_link_latency(move |link, _| {
                    let key = [
                        seed,
                        u64::from(link.from),
                        u64::from(link.to),
                        link.now.0 as u64,
                    ];
                    let key = key.map(u64::to_le_bytes).concat();
                    NEAR + Duration::from_micros(rapidhash_v3(&key) % span)
                })
                .min_latency(NEAR)
            }
            Wires::Geo => {
                let geo = geo(&RegionTable::mcp_testnet(), self.n(), self.seed);
                geo_network(&geo, &wan_links(JITTER))
            }
        };
        let case = self.clone();
        let lost = move |link: &monad_sim_swarm::Link<NodeId>, message: &SimMessage| {
            case.troubles
                .iter()
                .any(|trouble| case.is_lost(trouble, link.now, (link.from, link.to), message))
        };
        rules.push(Box::new(lost));
        drop_any(network, rules)
    }

    fn is_lost(
        &self,
        trouble: &Trouble,
        now: Time,
        (from, to): (NodeId, NodeId),
        message: &SimMessage,
    ) -> bool {
        if !trouble.window().contains(&now) {
            return false;
        }
        let (from, to) = (u64::from(from), u64::from(to));
        if let Some(side) = &trouble.split {
            let bridge = [from, to].iter().any(|id| self.byzantine.contains(id));
            if side.contains(&from) != side.contains(&to) && !(trouble.bridged && bridge) {
                return true;
            }
        }
        let size = message.message.payload().len() as u64;
        let key = [self.seed, from, to, now.0 as u64, size];
        let threshold = (trouble.loss * u64::MAX as f64) as u64;
        rapidhash_v3(&key.map(u64::to_le_bytes).concat()) < threshold
    }

    pub fn run(&self, parallel: Option<Parallel<NodeId>>) -> Run {
        self.run_with(parallel, Vec::new(), |_, node| node)
    }

    // the run with more lost messages, and with the correct nodes changed
    fn run_with(
        &self,
        parallel: Option<Parallel<NodeId>>,
        rules: Vec<DropRule>,
        shape: impl Fn(u64, SimNode) -> SimNode,
    ) -> Run {
        let log = EnvelopeLog::default();
        let plot = Arc::new(self.plot(log.clone()));
        let timelines = Timelines::default();
        let mut nodes = Vec::new();
        for id in 0..self.n() {
            let node_id = NodeId::dummy(id);
            let config = {
                let case = self.clone();
                move || case.config(id)
            };
            if self.byzantine.contains(&id) {
                let node = colluder(node_id, config, plot.clone());
                nodes.push(serving(node, node_id, timelines.clone()));
                continue;
            }
            let node = SimNode::new(node_id, factory(config)).with_tie_order(self.tie_order);
            let node = timed(node, node_id, plot.epoch.clone(), timelines.clone());
            let lags = self.troubles.iter().filter_map(|trouble| {
                let (_, ms) = trouble.lag.filter(|(late, _)| *late == id)?;
                let held = Duration::from_millis(ms);
                let window = trouble.window();
                Some((window.start..window.end - held, held))
            });
            let lags: Vec<(Range<Time>, Duration)> = lags.collect();
            let node = node.delay_sends(move |now, _| {
                let lag = lags.iter().find(|(window, _)| window.contains(&now));
                lag.map(|(_, held)| *held)
            });
            nodes.push(shape(id, node));
        }
        let mut swarm = start_swarm(self.seed, self.network(rules), nodes, parallel);
        for trouble in &self.troubles {
            if let Some(id) = trouble.crash {
                let window = trouble.window();
                crash_at(&mut swarm, NodeId::dummy(id), window.start);
                restart_at(&mut swarm, NodeId::dummy(id), window.end);
            }
        }
        swarm.run_until_time(Time(0) + Duration::from_millis(self.end));
        let timelines = timelines.lock().expect("not poisoned").clone();
        let promise = Promise {
            correct: plot.others.iter().copied().collect(),
            epoch: plot.epoch.clone(),
            window: self.window,
            good: self.good_periods(),
            timing: self.timing(),
            lead: self.lead,
            cutoff: {
                let node = self.config(0).node;
                node.proposal
                    .planner(&node.leader_election)
                    .observation_cutoff
            },
            // F-instant-order: a proposal that arrives at D comes too late
            at_the_last_instant: self.wires != Wires::Full,
            messages_first: self.tie_order == TieOrder::MessagesFirst,
            envelopes: log.lock().expect("not poisoned").clone(),
        };
        Run {
            swarm,
            timelines,
            promise,
            mutants: plot.mutants.clone(),
        }
    }

    // the correct validators alone are a quorum, and the others are no third
    fn assert_within_the_model(&self) {
        let epoch = self
            .config(0)
            .node
            .epoch_manager()
            .expect("epoch")
            .genesis();
        let validators = epoch.validators_at(Slot(0)).expect("in range");
        let mut sides = [ValidatorSet::new(), ValidatorSet::new()];
        for id in 0..self.n() {
            let index = validators
                .index_of(&NodeId::dummy(id))
                .expect("a validator");
            sides[usize::from(self.byzantine.contains(&id))].insert(index);
        }
        let quorums = Quorums::new(validators);
        assert!(quorums.is_strong(&sides[0]), "{self:?}");
        assert!(!quorums.is_weak(&sides[1]), "{self:?}");
    }
}

impl Trouble {
    fn window(&self) -> Range<Time> {
        let at = |ms| Time(0) + Duration::from_millis(ms);
        at(self.from)..at(self.to)
    }
}

// the violations by their name, or by the finding that explains them
type Findings = BTreeMap<&'static str, usize>;

pub struct Run {
    pub swarm: Swarm<SimNode>,
    pub timelines: BTreeMap<NodeId, Timeline>,
    pub promise: Promise,
    pub mutants: Arc<Mutants>,
}

impl Run {
    fn judged_by(&self) -> Judge<'_> {
        Judge {
            swarm: &self.swarm,
            promise: &self.promise,
            timelines: &self.timelines,
        }
    }

    pub fn judge(&self) -> (Vec<Violation>, Events) {
        self.judged_by().judge()
    }

    // the violations that no open finding explains, and the findings that
    // explain the others
    fn judge_unknown(&self) -> (Vec<Violation>, Events, Findings) {
        let (mut found, events) = self.judge();
        let judge = self.judged_by();
        let mut findings = Findings::new();
        found.retain(|violation| {
            let name = if judge.is_log_refetch(violation) {
                "F-cs-persist"
            } else if judge.is_serial_pull(violation) {
                "F-cs-serial-pull"
            } else if judge.is_cap_restart(violation) {
                "F-cap-not-replayed"
            } else {
                return true;
            };
            *findings.entry(name).or_default() += 1;
            false
        });
        (found, events, findings)
    }
}

fn seeds(default: Range<u64>) -> Range<u64> {
    let number = |text: &str| -> u64 { text.trim().parse().expect("a seed is a number") };
    if let Ok(seed) = std::env::var("CAMPAIGN_SEED") {
        let seed = number(&seed);
        return seed..seed + 1;
    }
    if let Ok(range) = std::env::var("CAMPAIGN_SEEDS") {
        let (from, to) = range.split_once("..").expect("CAMPAIGN_SEEDS=a..b");
        return number(from)..number(to);
    }
    default
}

// what a seed went through and met
#[derive(Default)]
struct Outcome {
    // none if the run panicked
    events: Option<Events>,
    met: Findings,
    failure: Option<String>,
}

fn run_seed(seed: u64, engines: bool) -> Outcome {
    let case = Case::of(seed);
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        case.assert_within_the_model();
        let run = case.run(None);
        let (mut found, events, mut met) = run.judge_unknown();
        if !found.is_empty() && !found.iter().any(Violation::is_safety) {
            // a serial pull shows only once the block is there
            let mut longer = case.clone();
            longer.end += 1_000 * case.n();
            let (rest, _, names) = longer.run(None).judge_unknown();
            if !names.is_empty() {
                met = names;
                found = rest;
            }
        }
        let mut kinds = Findings::new();
        for violation in &found {
            *kinds.entry(violation.name()).or_default() += 1;
        }
        if engines {
            let parallel = case.run(Some(Parallel::default().threads(WORKERS)));
            if run_digest(&parallel.swarm) != run_digest(&run.swarm) {
                kinds.insert("engines-differ", 1);
            }
        }
        met.extend(&kinds);
        let failure = (!kinds.is_empty()).then(|| {
            let first: Vec<&Violation> = found.iter().take(6).collect();
            let what = if found.iter().any(Violation::is_safety) {
                "SAFETY"
            } else {
                "liveness or inclusion"
            };
            let nodes = describe(&run.swarm);
            format!("{what}: {kinds:?} {first:?} {events:?}\n{nodes}")
        });
        Outcome {
            events: Some(events),
            met,
            failure,
        }
    }));
    let mut outcome = outcome.unwrap_or_else(|panic| Outcome {
        met: Findings::from([("panic", 1)]),
        failure: Some(panic_text(&*panic)),
        ..Outcome::default()
    });
    let failure = outcome.failure.take();
    outcome.failure = failure.map(|failure| format!("seed {seed}: {failure}\n  {case:?}"));
    outcome
}

// what the runs of a sweep went through together
#[derive(Default, Debug)]
struct Totals {
    runs: u64,
    unequal: u64,
    byzantine_majority: u64,
    near_a_third: u64,
    n_from_9: u64,
    // the runs with at least one of the event
    fallback: u64,
    view_2: u64,
    max_view: u64,
    equivocated: u64,
    invalid_included: u64,
    invalid_held: u64,
    invalid_empty: u64,
    colluder_included: u64,
    recoveries: u64,
    late_windows: u64,
    split_inputs: u64,
    ties: u64,
    sums: BTreeMap<&'static str, u64>,
    slowest: Duration,
    // of the bound, in percent
    closest: u128,
}

impl Totals {
    fn add(&mut self, case: &Case, events: &Events) {
        let total: u64 = case.stakes.iter().sum();
        self.runs += 1;
        self.unequal += u64::from(case.stakes.iter().any(|stake| *stake != case.stakes[0]));
        self.byzantine_majority += u64::from(2 * case.byzantine.len() as u64 > case.n());
        let near = case.stakes.iter().any(|stake| 10 * stake > 3 * total);
        self.near_a_third += u64::from(near);
        self.n_from_9 += u64::from(case.n() >= 9);
        self.fallback += u64::from(events.fallback > 0);
        self.view_2 += u64::from(events.max_view >= 2);
        self.max_view = self.max_view.max(events.max_view);
        self.equivocated += u64::from(events.equivocated > 0);
        self.invalid_included += u64::from(events.invalid_included > 0);
        self.invalid_held += u64::from(events.invalid_held > 0);
        self.invalid_empty += u64::from(events.invalid_empty > 0);
        self.colluder_included += u64::from(events.colluder_included > 0);
        self.recoveries += u64::from(events.recoveries > 0);
        self.late_windows += u64::from(events.late_windows > 0);
        self.split_inputs += u64::from(events.split_inputs > 0);
        self.ties += u64::from(events.ties > 0);
        for (name, count) in events.sums() {
            *self.sums.entry(name).or_default() += count;
        }
        self.slowest = self.slowest.max(events.slowest);
        let part = 100 * events.slowest.as_nanos() / events.bound.as_nanos().max(1);
        self.closest = self.closest.max(part);
    }

    // A sweep in which nothing happens, or in which the checks skip most of it,
    // would pass too. The floors are about half of what is usual.
    fn unexercised(&self) -> Vec<String> {
        let sum = |name| self.sums[name];
        let in_100_runs = [
            ("unequal", self.unequal, 50),
            ("byzantine majority", self.byzantine_majority, 2),
            ("near a third", self.near_a_third, 15),
            ("n from 9", self.n_from_9, 50),
            ("fallback", self.fallback, 80),
            ("view 2", self.view_2, 20),
            ("equivocated", self.equivocated, 60),
            ("invalid empty", self.invalid_empty, 20),
            ("colluder included", self.colluder_included, 60),
            ("recoveries", self.recoveries, 50),
            ("late windows", self.late_windows, 35),
            ("split inputs", self.split_inputs, 15),
            ("ties", self.ties, 60),
            ("fast", sum("fast"), 13_000),
            ("in the fallback", sum("fallback"), 20_000),
            ("recovery", sum("recovery"), 15_000),
            ("follow", sum("follow"), 55_000),
            ("blocks", sum("blocks"), 90_000),
            ("certs", sum("certs"), 35_000),
            ("repeats", sum("repeats"), 40_000),
            ("inputs", sum("inputs"), 3_500),
            ("openings", sum("openings"), 3_000),
            ("open slots", sum("open-slots"), 3_500),
            ("timely", sum("timely"), 11_000),
        ];
        let few = in_100_runs.into_iter().filter_map(|(name, count, floor)| {
            let floor = (floor * self.runs).div_ceil(100);
            (count < floor).then(|| format!("too few {name}: {count}, not {floor}"))
        });
        let judged = sum("fast") + sum("fallback") + sum("recovery");
        // what a check leaves out, and the most it may be of what it judges
        let ceilings = [
            ("gated", sum("gated"), sum("timely") / 4),
            ("closed", sum("closed"), judged / 100),
            ("skipped", sum("ties-skipped"), sum("slots") / 5),
            ("unopened", sum("unopened"), sum("slots") / 50),
        ];
        let many = ceilings.into_iter().filter(|(_, count, most)| count > most);
        let many = many.map(|(name, count, most)| format!("too many {name}: {count}, not {most}"));
        few.chain(many).collect()
    }
}

// by the violation or the finding: the seeds, and how many violations each has
type Listed = (&'static str, &'static [(u64, usize)]);

// The seeds that fail, and nothing excuses it.
const FAILING: [Listed; 5] = [
    // F-da-header-lost: the only correct holder of a withheld chunk share
    // restarts after the deadline
    ("late-recovery", &[(30_155, 2), (40_556, 2)]),
    ("no-block", &[(30_155, 4), (40_556, 6)]),
    ("no-window", &[(30_155, 2), (40_556, 2)]),
    // F-instant-order
    ("late-fast", &[(20_268, 7), (40_930, 8)]),
    // a vote that arrives after a newer one becomes the latest, so CapAgreed is late
    ("silent", &[(18, 2)]),
];

// The seeds that met a finding when it was looked at. Another one is to be
// looked at too: the excuse may cover a new bug.
const KNOWN: [Listed; 1] = [(
    "F-cap-not-replayed",
    &[
        (18, 1),
        (862, 1),
        (1_020, 1),
        (1_095, 1),
        (4_099, 1),
        (9_272, 1),
        (40_298, 1),
        (40_813, 1),
    ],
)];

struct Sweep {
    seeds: Range<u64>,
    totals: Totals,
    met: BTreeMap<&'static str, BTreeMap<u64, usize>>,
}

impl Sweep {
    // Whatever the seeds met that is not listed, and the reverse. What an open
    // finding may explain comes after the violations: a bug can look the same.
    fn surprises(&self, listed: &[Listed]) -> Vec<String> {
        let mut names: BTreeSet<&str> = self.met.keys().copied().collect();
        names.extend(listed.iter().map(|(name, _)| *name));
        let [mut violations, mut findings, mut gone] = [(); 3].map(|_| Vec::new());
        for name in names {
            let of_name = listed.iter().filter(|(other, _)| *other == name);
            let wanted = of_name.flat_map(|(_, seeds)| seeds.iter().copied());
            let wanted = wanted.filter(|(seed, _)| self.seeds.contains(seed));
            let wanted: BTreeMap<u64, usize> = wanted.collect();
            let mut other = self.met.get(name).cloned().unwrap_or_default();
            let missing = wanted.keys().filter(|seed| !other.contains_key(seed));
            let missing: Vec<&u64> = missing.collect();
            if !missing.is_empty() {
                gone.push(format!("listed, but without {name}: seeds {missing:?}"));
            }
            other.retain(|seed, count| wanted.get(seed) != Some(count));
            if other.is_empty() {
                continue;
            }
            let what = "new seeds, or listed with another count, as seed: count";
            if name.starts_with("F-") {
                findings.push(format!("may be {name}; trace it: {what} {other:?}"));
            } else {
                violations.push(format!("VIOLATION {name}: {what} {other:?}"));
            }
        }
        [violations, findings, gone].concat()
    }

    // with all that is wrong at once
    fn assert_as_listed(&self, is_long: bool) {
        let mut wrong = self.surprises(&[&FAILING[..], &KNOWN[..]].concat());
        if is_long {
            wrong.extend(self.totals.unexercised());
        }
        assert!(
            wrong.is_empty(),
            "{}\nrerun a seed with CAMPAIGN_SEED=<seed>",
            wrong.join("\n")
        );
    }
}

fn sweep(seeds: Range<u64>, engines_every: u64, workers: usize) -> Sweep {
    let started = Instant::now();
    let next = Mutex::new(seeds.clone());
    let sweep = Mutex::new(Sweep {
        seeds: seeds.clone(),
        totals: Totals::default(),
        met: BTreeMap::new(),
    });
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let Some(seed) = next.lock().expect("not poisoned").next() else {
                        return;
                    };
                    let engines = engines_every > 0 && seed.is_multiple_of(engines_every);
                    let outcome = run_seed(seed, engines);
                    if let Some(failure) = outcome.failure {
                        eprintln!("CAMPAIGN FAILED {failure}");
                    }
                    let mut sweep = sweep.lock().expect("not poisoned");
                    if let Some(events) = &outcome.events {
                        sweep.totals.add(&Case::of(seed), events);
                    }
                    for (name, count) in outcome.met {
                        sweep.met.entry(name).or_default().insert(seed, count);
                    }
                }
            });
        }
    });
    let sweep = sweep.into_inner().expect("not poisoned");
    let (took, met, totals) = (started.elapsed(), &sweep.met, &sweep.totals);
    eprintln!("campaign {seeds:?} in {took:?}: met {met:?}; {totals:?}");
    sweep
}

#[test]
fn a_campaign_of_colluders() {
    let default = 0..20;
    let seeds = seeds(default.clone());
    sweep(seeds.clone(), 7, WORKERS).assert_as_listed(seeds == default);
}

#[test]
fn a_sweep_reports_whatever_is_not_as_listed() {
    let met = [
        ("blocks", vec![(3, 1), (5, 2)]),
        ("late-fast", vec![(5, 1)]),
        (PULL_NOT_REPEATED, vec![(3, 1), (4, 3), (5, 1)]),
        ("F-cs-serial-pull", vec![(6, 1), (7, 1)]),
    ];
    let met = met.map(|(name, seeds)| (name, BTreeMap::from_iter(seeds)));
    let sweep = Sweep {
        seeds: 0..10,
        totals: Totals::default(),
        met: BTreeMap::from(met),
    };
    let listed: [Listed; 4] = [
        ("late-fast", &[(5, 1)]),
        (PULL_NOT_REPEATED, &[(3, 1), (4, 1), (8, 1), (12, 1)]),
        ("F-cs-serial-pull", &[(6, 1)]),
        ("F-cap-not-replayed", &[(9, 1), (10, 1)]),
    ];
    let what = "new seeds, or listed with another count, as seed: count";
    let expected = [
        format!("VIOLATION blocks: {what} {{3: 1, 5: 2}}"),
        format!("VIOLATION {PULL_NOT_REPEATED}: {what} {{4: 3, 5: 1}}"),
        format!("may be F-cs-serial-pull; trace it: {what} {{7: 1}}"),
        "listed, but without F-cap-not-replayed: seeds [9]".into(),
        format!("listed, but without {PULL_NOT_REPEATED}: seeds [8]"),
    ];
    assert_eq!(sweep.surprises(&listed), expected);
    let mut idle = Totals {
        runs: 100,
        sums: Events::default().sums().into(),
        ..Totals::default()
    };
    idle.sums.extend([("slots", 100), ("unopened", 3)]);
    let wrong = idle.unexercised();
    assert!(wrong.len() > 20, "{wrong:?}");
    let unopened = "too many unopened: 3, not 2";
    assert!(wrong.iter().any(|what| what == unopened), "{wrong:?}");
}

// equal stake, the first `byzantine` validators collude, and the network is
// good but in one second
fn directed(seed: u64, n: u64, byzantine: u64, arms: Arms) -> Case {
    let mut case = Case {
        seed,
        stakes: vec![1; n as usize],
        byzantine: (0..byzantine).collect(),
        arms,
        wires: Wires::Short,
        tie_order: TieOrder::MessagesFirst,
        window: (15, 10),
        lead: TimestampDelta::from_millis(500),
        troubles: vec![Trouble {
            from: 1_200,
            to: 2_200,
            split: Some((0..n).filter(|id| id % 2 == 0).collect()),
            bridged: true,
            ..Trouble::default()
        }],
        end: 0,
    };
    case.end = 2_200 + case.timing().settle().as_millis() + 1_500;
    case
}

// the run promises everything and keeps it
fn assert_kept(case: &Case) -> (Run, Events) {
    let run = case.run(None);
    let (found, events) = run.judge();
    assert!(
        found.is_empty(),
        "{found:?} {case:?}\n{}",
        describe(&run.swarm)
    );
    (run, events)
}

// The leader of view 1 is one of four and says nothing, so every quorum needs
// the three others. `hit` is a slot of a correct proposer inside its window.
struct BesideSilent {
    case: Case,
    hit: Slot,
    // of `hit`, in ms
    deadline: u64,
    proposer: u64,
    others: [u64; 2],
}

impl BesideSilent {
    fn new() -> Self {
        let mut case = directed(9, 4, 0, Arms::NONE);
        case.lead = case.delta();
        let node = case.config(0).node;
        let epoch = node.epoch_manager().expect("epoch").genesis();
        let ids = case.leaders();
        case.byzantine = BTreeSet::from([ids[0]]);
        let proposer = |slot| {
            let proposers = epoch.proposers_at(slot).expect("in range");
            let mut all = proposers.iter().filter_map(|(_, proposer)| proposer);
            let id = all.next().map(u64::from)?;
            (all.next().is_none() && id != ids[0]).then_some((slot, id))
        };
        let hit = (10..14).map(Slot).find_map(proposer);
        let (hit, proposer) = hit.expect("a slot with one proposer, a correct one");
        let mut others = ids[1..].iter().copied().filter(|id| *id != proposer);
        let others = [(); 2].map(|_| others.next().expect("two more"));
        let deadline = (deadline_of_slot(hit.0).as_nanos() / 1_000_000) as u64;
        Self {
            case,
            hit,
            deadline,
            proposer,
            others,
        }
    }

    // the run with these crashes and losses keeps its promise
    fn assert_kept(
        &self,
        troubles: Vec<Trouble>,
        lost: DropRule,
        shape: impl Fn(u64, SimNode) -> SimNode,
    ) -> Run {
        let mut case = self.case.clone();
        let last = troubles.iter().map(|trouble| trouble.to).max();
        case.troubles = troubles;
        case.end = last.unwrap_or(0) + case.timing().settle().as_millis() + 1_500;
        let silent = case.byzantine.clone();
        let silence: DropRule = Box::new(move |link, _| silent.contains(&u64::from(link.from)));
        let run = case.run_with(None, vec![silence, lost], shape);
        let (found, _) = run.judge();
        let said = said_in(&run, self.hit);
        assert!(found.is_empty(), "{found:?} {case:?}\n{said}");
        run
    }
}

// The path vote of a validator is lost, and it crashes right after it: the slot
// needs that vote again.
#[test]
fn a_restart_sends_the_path_vote_again() {
    let run = BesideSilent::new();
    let (hit, [crashed, _]) = (run.hit, run.others);
    let trouble = Trouble {
        from: run.deadline - 100,
        to: run.deadline + 100,
        ..Trouble::default()
    };
    let is_hit = move |message: &WireMessage| {
        let mut votes = votes_of(message).into_iter();
        votes.any(|(key, _)| key.kind == "path-vote" && key.slot == hit)
    };
    // until it is up again
    let down = trouble.window();
    let lost: DropRule = Box::new(move |link, message| {
        link.from == NodeId::dummy(crashed) && down.contains(&link.now) && is_hit(&message.message)
    });
    let up = Timestamp::from_millis(trouble.to);
    let run = run.assert_kept(vec![trouble], lost, |id, node| {
        if id == crashed {
            node.crash_on_send(is_hit, Duration::from_millis(150))
        } else {
            node
        }
    });
    run.swarm.with_node(&NodeId::dummy(crashed), |node| {
        assert_eq!(node.incarnation(), 1);
    });
    let committed = run.timelines[&NodeId::dummy(crashed)].committed[&hit];
    assert!(committed >= up, "{}", said_in(&run, hit));
}

// Two of the three correct validators crash in a view with a silent leader,
// after its start and before its timer: the third alone cannot leave it.
#[test]
fn a_restart_takes_the_view_timer_up_again() {
    let run = BesideSilent::new();
    let (hit, proposer, crashed) = (run.hit, run.proposer, run.others);
    // the dummy view starts at D + 2 Delta and lasts 2 Delta, view 1 as long
    let crash = |id| Trouble {
        from: run.deadline + 250,
        to: run.deadline + 350,
        crash: Some(id),
        ..Trouble::default()
    };
    // Only the proposer has the proposal, so that Coda decides; the dummy view
    // cannot without its second votes. The slot is in trouble from the start.
    let begin = Trouble {
        from: run.deadline - 100,
        to: run.deadline + 250,
        ..Trouble::default()
    };
    let lost: DropRule = Box::new(move |link, message| {
        link.from == NodeId::dummy(proposer)
            && da_scope(&message.message).is_some_and(|scope| scope.slot == hit)
    });
    let troubles = vec![begin, crash(crashed[0]), crash(crashed[1])];
    let run = run.assert_kept(troubles, lost, |_, node| {
        node.lose_coda(is_dummy_second_vote)
    });
    for id in crashed {
        run.swarm.with_node(&NodeId::dummy(id), |node| {
            assert_eq!(node.incarnation(), 1);
            let votes = node.own_votes().keys().filter(|key| key.slot == hit);
            let last = votes.map(|key| key.view).max();
            assert_eq!(last, Some(2), "{}", said_in(&run, hit));
        });
    }
}

// A validator that missed slots hears chain votes for one cap, at first no
// metablocks, then no proposals, and `late` from half its first turn on.
fn pull_without_answers(late: Option<NodeId>) -> (Run, NodeId) {
    let mut case = directed(11, 7, 0, Arms::NONE);
    let [cut, back, metablocks, proposals] = [1_200, 2_200, 5_700, 7_400];
    let behind = NodeId::dummy(6);
    // a slot ends early, when all its proposals are there: `lead` before D
    let early = Timestamp::from_millis(back) + case.lead;
    let mut caps = (0..).map(Slot);
    let cap = caps.find(|cap| deadline_of_slot(cap.0) > early);
    let cap = cap.expect("a cap after the cut");
    case.troubles = vec![
        Trouble {
            from: cut,
            to: back,
            split: Some(BTreeSet::from([6])),
            ..Trouble::default()
        },
        Trouble {
            from: back,
            to: proposals,
            ..Trouble::default()
        },
    ];
    case.end = proposals + case.timing().settle().as_millis() + 1_500;
    let lost: DropRule = Box::new(move |link, message| {
        let WireMessage::ChainSync(bytes) = &message.message else {
            return false;
        };
        let time = |ms| Time(0) + Duration::from_millis(ms);
        let before = |ms| (time(back)..time(ms)).contains(&link.now);
        let is_lost = match alloy_rlp::decode_exact(bytes).expect("an honest message") {
            ChainSyncMessage::Vote(_) if late == Some(link.from) => before(back + 500),
            ChainSyncMessage::Vote(vote) => before(proposals) && vote.prefix.cap > cap,
            ChainSyncMessage::MetablockResp { .. } => before(metablocks),
            ChainSyncMessage::ProposalResp { .. } => before(proposals),
            _ => false,
        };
        link.to == behind && is_lost
    });
    (case.run_with(None, vec![lost], |_, node| node), behind)
}

// Each of the first requests of its pull fails at the timeout, and the next
// holder is asked at once, or at the next progress if every holder failed.
fn assert_turns(run: &Run, behind: NodeId) {
    let asked = run.timelines[&behind].responders();
    let first: Vec<_> = asked.iter().take(4).collect();
    assert!(first.len() >= 3, "{first:?}");
    let sync = &run.promise.timing.sync;
    let turn = sync.request_timeout + sync.vote_refresh;
    let mut turns = first.iter().zip(&first[1..]);
    assert!(
        turns.all(|((at, ..), (next, ..))| *next <= *at + turn),
        "{first:?}"
    );
}

// F-cs-same-responder. A new holder joins the choice of the pull, and the
// holders that failed it stay out.
#[test]
fn a_new_voter_does_not_give_a_silent_responder_another_turn() {
    let (run, behind) = pull_without_answers(Some(NodeId::dummy(2)));
    assert_turns(&run, behind);
}

#[test]
fn chain_sync_asks_again_and_asks_somebody_else() {
    let (run, behind) = pull_without_answers(None);
    let (found, _) = run.judge();
    let line = &run.timelines[&behind];
    assert!(found.is_empty(), "{found:?} {line:?}");
    assert_turns(&run, behind);
    let first = line.responders().into_iter().take(4);
    let askees: BTreeSet<NodeId> = first.map(|(_, id, _)| id).collect();
    assert_eq!(askees.len(), 4, "{:?}", line.asked);
    // a request every `request_timeout`, half a second
    let requested = line.requested.values().next().expect("a missing block");
    let times: BTreeSet<&Timestamp> = requested.iter().collect();
    assert!(times.len() >= 3, "{requested:?}");
}

// Links of one latency deliver messages at the very instant of a timer; the
// protocol may not need the model's order, messages first.
#[test]
fn an_instant_may_run_in_either_order() {
    for wires in [Wires::Short, Wires::Full] {
        let run = |tie_order| {
            let mut case = directed(3, 7, 2, Arms::ALL);
            (case.wires, case.tie_order) = (wires, tie_order);
            let (run, events) = assert_kept(&case);
            assert!(events.ties > 100, "{wires:?} {events:?}");
            assert!(events.fallback > 0 && events.equivocated > 0, "{events:?}");
            run_digest(&run.swarm)
        };
        assert_ne!(run(TieOrder::MessagesFirst), run(TieOrder::TimersFirst));
    }
}

#[test]
fn an_invalid_encoding_is_an_empty_lane_everywhere() {
    let alone = Arms {
        taint: true,
        ..Arms::NONE
    };
    let withheld = Arms {
        withhold: true,
        ..alone
    };
    let twice = Arms {
        equivocate: true,
        vote: true,
        ..withheld
    };
    for arms in [alone, withheld, twice] {
        let (_, events) = assert_kept(&directed(5, 7, 2, arms));
        assert!(events.invalid_empty > 5, "{arms:?} {events:?}");
    }
}

// One validator alone finalizes a root on the fast path. The others hear of
// f+1 votes for it, and the colluders tell them of the other root.
#[test]
fn a_root_finalized_by_one_is_adopted_by_all() {
    // three of the five correct validators and the two others are a quorum
    let arms = Arms {
        vote: true,
        coda: true,
        second_root: Some(3),
        ..Arms::NONE
    };
    let (run, _) = assert_kept(&directed(13, 7, 2, arms));
    let mut paths: BTreeMap<Slot, Vec<CommitPath>> = BTreeMap::new();
    for id in &run.promise.correct {
        run.swarm.with_node(id, |node| {
            for (slot, (_, path)) in node.commits() {
                paths.entry(*slot).or_default().push(*path);
            }
        });
    }
    let by_one = paths.values().filter(|paths| {
        let of = |path| paths.iter().filter(|other| **other == path).count();
        of(CommitPath::Fast) == 1 && of(CommitPath::Coda) > 0
    });
    let by_one = by_one.count();
    assert!(by_one > 3, "{by_one} {paths:?}");
}

// A validator that missed a second asks for its proposals, and some answers
// come from colluders, with bytes that do not encode to the proposal id.
#[test]
fn a_proposal_with_wrong_bytes_is_refused() {
    let arms = Arms {
        sync: true,
        ..Arms::NONE
    };
    let lies = Arc::new(AtomicU64::new(0));
    for seed in 0..12 {
        let mut case = directed(seed, 7, 2, arms);
        case.troubles[0].split = Some(BTreeSet::from([6]));
        case.troubles[0].bridged = false;
        let lies = lies.clone();
        let count: DropRule = Box::new(move |link, message| {
            let wrong = |bytes: &[u8]| bytes.is_empty() || bytes == b"not the proposal";
            if let WireMessage::ChainSync(bytes) = &message.message
                && let Ok(ChainSyncMessage::ProposalResp { bytes, .. }) =
                    alloy_rlp::decode_exact(bytes)
                && wrong(&bytes)
                && link.to == NodeId::dummy(6)
            {
                lies.fetch_add(1, Ordering::Relaxed);
            }
            false
        });
        let run = case.run_with(None, vec![count], |_, node| node);
        let (found, _) = run.judge();
        assert!(found.is_empty(), "{found:?} {case:?}");
    }
    assert!(lies.load(Ordering::Relaxed) > 10, "{lies:?}");
}

// A colluder that lies fails the pull. It is asked again for the same slots
// only in a new pull, after every correct holder failed too.
#[test]
fn a_responder_that_lies_is_replaced() {
    let arms = Arms {
        sync: true,
        ..Arms::NONE
    };
    let mut runs = [0; 2];
    // for some seconds the correct ones may not answer, so that turns come round
    for (seed, are_mute) in (0..60).flat_map(|seed| [(seed, false), (seed, true)]) {
        let mut case = directed(seed, 7, 2, arms);
        let leaders = case.leaders();
        // the asker draws from its own seed: the colluders vary, so that it draws them
        let colluder = |at: u64| leaders[at as usize % 6];
        case.byzantine = BTreeSet::from([colluder(seed), colluder(seed + 1 + seed / 6 % 5)]);
        let behind = leaders[6];
        case.troubles[0].split = Some(BTreeSet::from([behind]));
        case.troubles[0].bridged = false;
        let colluders = case.byzantine.clone();
        let correct = leaders[..6].iter().filter(|id| !colluders.contains(id));
        let holders: BTreeSet<NodeId> = correct.map(|id| NodeId::dummy(*id)).collect();
        let witness = *holders.first().expect("a correct holder");
        let healed = case.troubles[0].window().end;
        // the turns of the six other validators come round more than once
        let muted_until = healed + Duration::from_millis(7_500);
        let mute = healed..muted_until;
        case.end += if are_mute { 5_000 } else { 0 };
        let lost: DropRule = Box::new(move |link, message| {
            let WireMessage::ChainSync(bytes) = &message.message else {
                return false;
            };
            let is_from_correct = !colluders.contains(&u64::from(link.from));
            let is_answer = || {
                let message = alloy_rlp::decode_exact(bytes);
                matches!(message, Ok(ChainSyncMessage::MetablockResp { .. }))
            };
            are_mute && is_from_correct && mute.contains(&link.now) && is_answer()
        });
        let run = case.run_with(None, vec![lost], |_, node| node);
        let line = &run.timelines[&NodeId::dummy(behind)];
        let lies: Vec<(Timestamp, NodeId)> = run.swarm.with_node(&witness, |node| {
            let is_lie = |(slot, metablock): (&Slot, &Metablock)| {
                let block = node.blocks().get(slot);
                block.is_some_and(|block| block.entry.entries != *metablock)
            };
            let wrong = line.served.iter();
            let wrong = wrong.filter(|(.., answer)| answer.iter().any(is_lie));
            wrong.map(|(at, by, _)| (*at, *by)).collect()
        });
        let again = lies.iter().filter(|(at, by)| {
            let open = line.asked.iter().rposition(|(asked, ..)| asked <= at);
            let Some(open) = open.filter(|open| line.asked[*open].1 == *by) else {
                return false;
            };
            is_asked_again_in_its_pull(&line.asked, open, &holders)
        });
        let again: Vec<_> = again.collect();
        assert!(again.is_empty(), "{lies:?} {again:?} {case:?}");
        if lies.is_empty() {
            continue;
        }
        runs[usize::from(are_mute)] += 1;
        let (mut found, _) = run.judge();
        // while nobody correct may answer, its missing block cannot come; it has
        // to come once the open request and each colluder failed, since the judge
        // reports a missing one only once
        let timing = &run.promise.timing;
        let failed = 1 + 2 * case.byzantine.len();
        let unmuted = timing.sync.request_timeout * failed + timing.sync.vote_refresh;
        let is_starved = |violation: &Violation| {
            let Violation::NoBlock(slot, id, due) = violation else {
                return false;
            };
            let came = line.emitted.get(slot);
            let by = timestamp_of(muted_until) + unmuted + timing.hop * 4;
            let came = came.is_some_and(|at| *at <= by);
            *id == NodeId::dummy(behind) && time_of(*due) < muted_until && came
        };
        found.retain(|violation| !(are_mute && is_starved(violation)));
        assert!(found.is_empty(), "{are_mute} {found:?} {case:?}");
    }
    assert!(runs.iter().all(|runs| *runs > 3), "{runs:?}");
}

// A pull asks each holder once, so between two asks of a holder for the same
// slots every correct holder was asked, in the pull of the first ask or before.
fn is_asked_again_in_its_pull(
    asked: &[(Timestamp, NodeId, Slot)],
    open: usize,
    holders: &BTreeSet<NodeId>,
) -> bool {
    let (_, by, wanted) = asked[open];
    let is_by =
        |(_, (_, id, from)): &(usize, &(Timestamp, NodeId, Slot))| *from == wanted && *id == by;
    let mut later = asked.iter().enumerate().skip(open + 1);
    let Some((again, _)) = later.find(is_by) else {
        return false;
    };
    let earlier = asked[..open].iter().enumerate().filter(is_by).last();
    let since = earlier.map_or(0, |(before, _)| before + 1);
    let between = asked[since..again]
        .iter()
        .filter(|(_, _, from)| *from == wanted);
    let others: BTreeSet<NodeId> = between.map(|(_, id, _)| *id).collect();
    !holders.is_subset(&others)
}

// F-cs-repeated-progress. The first holder leaves out the first missing
// metablock: its prior is not ours, so the next holder is asked at once.
#[test]
fn a_holder_that_leaves_out_the_first_metablock_is_replaced() {
    let arms = Arms {
        sync: true,
        ..Arms::NONE
    };
    let cases = (0..500).map(|seed| {
        let mut case = directed(seed, 7, 1, arms);
        let leaders = case.leaders();
        case.byzantine = BTreeSet::from([leaders[0]]);
        // it misses more slots than a request asks for
        case.troubles[0] = Trouble {
            to: 3_600,
            split: Some(BTreeSet::from([leaders[6]])),
            bridged: false,
            ..case.troubles[0].clone()
        };
        case.end += 1_400;
        (case, [leaders[0], leaders[6]].map(NodeId::dummy))
    });
    let mut headless = cases.filter(|(case, [first, behind])| {
        let plot = case.plot(EnvelopeLog::default());
        plot.answer(*first, *behind) == Answer::Headless
    });
    // some cases do not repeat its chain votes, and then nobody is asked
    let asked_first = headless.find_map(|(case, [first, behind])| {
        let healed = case.troubles[0].window().end;
        // the others pause before that, so that one pull covers the gap
        let rest = healed - Duration::from_millis(400);
        // the asker draws from its own seed: the voters vary, so that it draws `first`
        let correct = &case.leaders()[1..6];
        let other = |at: u64| NodeId::dummy(correct[at as usize % correct.len()]);
        let seed = case.seed;
        let voters = [first, other(seed), other(seed + 1 + seed / 5 % 4)];
        let lost: DropRule = Box::new(move |link, message| match &message.message {
            WireMessage::Cadence(_) => link.now >= rest,
            WireMessage::ChainSync(bytes) => {
                let message = alloy_rlp::decode_exact(bytes);
                let is_vote = matches!(message, Ok(ChainSyncMessage::Vote(_)));
                is_vote && link.to == behind && !voters.contains(&link.from)
            }
            _ => false,
        });
        let run = case.run_with(None, vec![lost], |_, node| node);
        let mut turns = run.timelines[&behind].responders();
        turns.retain(|(at, ..)| time_of(*at) >= healed);
        let is_first = turns.first().is_some_and(|(_, by, _)| *by == first);
        is_first.then(|| (case, turns, names(&run.judge().0)))
    });
    let (case, turns, found) = asked_first.expect("such a case");
    let request_and_answer = case.timing().hop * 2;
    let [(from, ..), (to, ..), ..] = turns[..] else {
        panic!("no second holder: {turns:?} {case:?}");
    };
    assert!(
        to <= from + request_and_answer,
        "{turns:?} {found:?} {case:?}"
    );
    // the pause itself breaks other promises
    assert!(
        !found.contains(PULL_NOT_REPEATED),
        "{turns:?} {found:?} {case:?}"
    );
}

// After losses the certificates and latest votes differ, and consensus pauses:
// only repeated votes are left. The sweep seldom has such a pause, so no floor.
#[test]
fn a_pause_spreads_the_latest_certificate() {
    let mut judged = 0;
    for seed in 0..60 {
        let mut case = directed(seed, 7, 2, Arms::NONE);
        let (cut, healed) = (1_700, 1_800);
        case.troubles[0] = Trouble {
            from: 600,
            to: healed,
            loss: 0.3,
            ..Trouble::default()
        };
        let silent = case.byzantine.clone();
        let lost: DropRule = Box::new(move |link, message| {
            let is_paused = link.now >= Time(0) + Duration::from_millis(cut);
            silent.contains(&u64::from(link.from))
                || is_paused && matches!(message.message, WireMessage::Cadence(_))
        });
        let run = case.run_with(None, vec![lost], |_, node| node);
        let (found, events) = run.judge();
        let late = |violation: &&Violation| violation.name() == "late-cert";
        let late: Vec<_> = found.iter().filter(late).collect();
        assert!(late.is_empty(), "{late:?} {case:?}");
        judged += events.refreshes_judged;
    }
    // about two for a run: the caps some correct validator had not yet agreed
    assert!(judged >= 100, "{judged}");
}

// Of 10 stake, the faulty proposer 0 has 3. It gives one root to validator 1 and
// another to the rest, and falls silent; 1 is down for these ms after D.
fn only_one_has_the_signed_header(down: Range<u64>) -> (Run, Slot) {
    let [faulty, holder] = [0, 1].map(NodeId::dummy);
    let arms = Arms {
        vote: true,
        coda: true,
        second_root: Some(1),
        ..Arms::NONE
    };
    let mut case = directed(9, 4, 1, arms);
    case.stakes = vec![3, 4, 2, 1];
    case.lead = case.delta();
    let plot = case.plot(EnvelopeLog::default());
    let is_alone = |slot: &Slot| {
        let proposers = plot.epoch.proposers_at(*slot).expect("in range");
        let mut all = proposers.iter().filter_map(|(_, proposer)| proposer);
        let is_only = all.next() == Some(faulty) && all.next().is_none();
        is_only && plot.second_side(*slot) == BTreeSet::from([holder])
    };
    let hit = (10..60).map(Slot).find(is_alone);
    let hit = hit.expect("a slot of the faulty proposer alone");
    let deadline = (deadline_of_slot(hit.0).as_nanos() / 1_000_000) as u64;
    case.troubles = vec![Trouble {
        from: deadline + down.start,
        to: deadline + down.end,
        crash: Some(1),
        ..Trouble::default()
    }];
    case.end = deadline + down.end + case.timing().settle().as_millis() + 1_500;
    // it has proposed 2 Delta before the deadline; it answers no pull
    let silent = Time(0) + Duration::from_millis(deadline - 50);
    let lost: DropRule = Box::new(move |link, message| {
        let is_vote = |(key, _): &(VoteKey, _)| key.kind == "vote" && key.slot == hit;
        let is_said = votes_of(&message.message).iter().any(is_vote);
        link.from == faulty && link.now >= silent && !is_said
    });
    let run = case.run_with(None, vec![lost], |_, node| node);
    // the holder is bound to the root, and another one has chunks of it
    let said = said_in(&run, hit);
    let root = run.swarm.with_node(&holder, |node| {
        let votes = &node.own_votes()[&VoteKey::of_slot(hit, "path-vote")];
        let vote = votes.first().expect("a vote");
        let Ok(CadenceWireMsg::PathVote { entries, .. }) = alloy_rlp::decode_exact(vote) else {
            panic!("a path vote: {said}");
        };
        entries.iter().find_map(|entry| match entry {
            PathEntry::Fast(Entry::Included(root)) => Some(*root.as_bytes()),
            _ => None,
        })
    });
    let root = root.unwrap_or_else(|| panic!("no fast root: {said}"));
    run.swarm.with_node(&NodeId::dummy(2), |node| {
        let mut chunks = node.chunk_pids().iter();
        let has = chunks.any(|((slot, _), roots)| *slot == hit && roots.contains(&root));
        assert!(has, "{said}");
    });
    (run, hit)
}

// Chunks are relayed without the signed header, and a restart forgets it. Those
// that hold another root ask only from D + Delta on, and then nobody has it.
#[test]
#[ignore = "F-da-header-lost: the only holder of a signed header crashes before it serves the pull"]
fn a_crash_does_not_lose_the_only_signed_header() {
    let (run, hit) = only_one_has_the_signed_header(30..200);
    let (mut found, _) = run.judge();
    // F-cap-not-replayed may silence it as a proposer
    found.retain(|violation| !run.judged_by().is_cap_restart(violation));
    assert!(found.is_empty(), "{found:?}\n{}", said_in(&run, hit));
}

// the same crash, once the holder has served the pull of D + Delta
#[test]
fn a_crash_after_the_pull_is_harmless() {
    let (run, hit) = only_one_has_the_signed_header(90..260);
    let (mut found, _) = run.judge();
    // F-cap-not-replayed may silence it as a proposer
    found.retain(|violation| !run.judged_by().is_cap_restart(violation));
    assert!(found.is_empty(), "{found:?}\n{}", said_in(&run, hit));
}

#[test]
fn a_node_takes_broken_bytes() {
    let arms = Arms {
        mutate: true,
        ..Arms::NONE
    };
    let (run, events) = assert_kept(&directed(7, 7, 2, arms));
    let count = |count: &AtomicU64| count.load(Ordering::Relaxed);
    let (sent, decodable) = (count(&run.mutants.sent), count(&run.mutants.decodable));
    eprintln!("{sent} mutants, {decodable} decodable; {events:?}");
    assert!(sent > 1_000 && decodable > 100, "{sent} {decodable}");
}

fn names(found: &[Violation]) -> BTreeSet<&'static str> {
    found.iter().map(Violation::name).collect()
}

// more colluders than the model allows break every kind of agreement
#[test]
fn too_many_colluders_are_caught() {
    let windows = Arms {
        windows: true,
        ..Arms::NONE
    };
    let mut seen = BTreeSet::new();
    for arms in [Arms::ALL, windows] {
        for seed in 0..4 {
            let mut case = directed(seed, 7, 3 + seed % 2, arms);
            case.window = (10, 5);
            // what the sweep fails on: no open finding may excuse it
            let (found, ..) = case.run(None).judge_unknown();
            assert!(!found.is_empty(), "{case:?}");
            assert_eq!(arms.vote, found.iter().any(is_split), "{case:?}");
            seen.extend(names(&found));
        }
    }
    // no "blocks": pulled bytes must rebuild their pid, whoever sends them
    let expected = [
        "metablocks",
        "deadlines",
        "deadline-range",
        "no-block",
        "no-window",
    ];
    for name in expected {
        assert!(seen.contains(name), "no {name} in {seen:?}");
    }
}

fn is_split(violation: &Violation) -> bool {
    matches!(violation, Violation::Metablocks(..) | Violation::Blocks(..))
}

// each expectation broken in one place, over a run that keeps them all
#[test]
fn every_check_can_fail() {
    let (mut run, events) = assert_kept(&directed(3, 7, 2, Arms::ALL));
    assert!(events.timely > 0 && events.windows > 0, "{events:?}");
    let broken = |run: &mut Run, change: &dyn Fn(&mut Promise)| {
        let kept = run.promise.clone();
        change(&mut run.promise);
        let found = names(&run.judge_unknown().0);
        run.promise = kept;
        found
    };
    let member = NodeId::dummy(0);
    let found = broken(&mut run, &|promise| {
        promise.correct.insert(member);
    });
    assert!(found.contains("double-vote"), "{found:?}");
    let found = broken(&mut run, &|promise| {
        for envelope in promise.envelopes.values_mut() {
            envelope.valid = !envelope.valid;
        }
    });
    assert!(found.contains("wrong-data"), "{found:?}");
    let found = broken(&mut run, &|promise| {
        // no timer and no message takes any time
        let timing = &mut promise.timing;
        (timing.delta, timing.hop) = (TimestampDelta::ZERO, TimestampDelta::ZERO);
        timing.repeat = TimestampDelta::ZERO;
        timing.sync.vote_refresh = TimestampDelta::ZERO;
        timing.sync.pull_after = TimestampDelta::ZERO;
        timing.sync.request_timeout = TimestampDelta::ZERO;
    });
    for name in [
        "no-block",
        "late-block",
        "late-fallback",
        "late-recovery",
        "late-follower",
        "late-cert",
        "late-window",
        "no-window",
    ] {
        assert!(found.contains(name), "no {name} in {found:?}");
    }
    let kept = run.timelines.clone();
    for line in run.timelines.values_mut() {
        line.voted.clear();
    }
    let found = names(&run.judge().0);
    assert_eq!(found, BTreeSet::from(["weak-cert"]));
    run.timelines = kept.clone();
    for line in run.timelines.values_mut() {
        for given in line.inputs.values_mut() {
            *given = *given + TimestampDelta::from_millis(1);
        }
    }
    let found = names(&run.judge().0);
    assert_eq!(found, BTreeSet::from(["late-input"]));
    run.timelines = kept.clone();
    for line in run.timelines.values_mut() {
        line.halted.clear();
        line.agreed.clear();
    }
    let found = names(&run.judge().0);
    assert!(found.contains("too-many-open"), "{found:?}");
    run.timelines = kept;
    // a correct proposer whose data nobody knew of
    let proposed = std::mem::take(&mut run.timelines);
    let found = names(&run.judge().0);
    assert!(found.contains("wrong-data"), "{found:?}");
    run.timelines = proposed;
    // proposers that sent nothing, and no gate or restart that explains it
    let mut mute = run.timelines.clone();
    mute.values_mut().for_each(|line| line.proposed.clear());
    let proposed = std::mem::replace(&mut run.timelines, mute);
    let found = names(&run.judge_unknown().0);
    assert!(found.contains("silent"), "{found:?}");
    run.timelines = proposed;

    let mut late = directed(3, 7, 0, Arms::NONE);
    (late.wires, late.lead) = (Wires::Full, late.delta());
    let mut run = late.run(None);
    let found = broken(&mut run, &|promise| {
        promise.at_the_last_instant = true;
    });
    assert_eq!(found, BTreeSet::from(["censored"]));
    let found = broken(&mut run, &|promise| {
        promise.timing.hop = TimestampDelta::ZERO;
    });
    assert!(found.contains("late-fast"), "{found:?}");
}

#[test]
#[ignore = "the long campaign: 1000 seeds, or those of CAMPAIGN_SEEDS"]
fn a_long_campaign() {
    let seeds = seeds(0..1000);
    let is_long = seeds.end - seeds.start >= 100;
    sweep(seeds, 0, LONG_WORKERS).assert_as_listed(is_long);
}

#[test]
#[ignore = "prints the case and the per-node summary of CAMPAIGN_SEED"]
fn describe_a_seed() {
    for seed in seeds(0..1) {
        let mut case = Case::of(seed);
        if let Ok(ms) = std::env::var("CAMPAIGN_LONGER") {
            case.end += ms.parse::<u64>().expect("ms");
        }
        eprintln!("{case:?} {:?}", case.timing());
        let run = case.run(None);
        let (found, events) = run.judge();
        eprintln!("{}\n{events:?}", describe(&run.swarm));
        for violation in found.iter().take(20) {
            eprintln!("{violation:?}");
        }
        if let Ok(slot) = std::env::var("CAMPAIGN_SLOT") {
            eprintln!("{}", said_in(&run, Slot(slot.parse().expect("a slot"))));
        }
    }
}

// what the correct validators sent and did in a slot
fn said_in(run: &Run, slot: Slot) -> String {
    let mut lines = Vec::new();
    for id in &run.promise.correct {
        let line = &run.timelines[id];
        lines.push(format!(
            "{id:?} opened {:?} proposed {:?} committed {:?} halted {:?} block {:?} input {:?}",
            line.opened.get(&slot),
            line.proposed.get(&slot),
            line.committed.get(&slot),
            line.halted.get(&slot),
            line.emitted.get(&slot),
            line.inputs.get(&slot)
        ));
        let near = Slot(slot.0.saturating_sub(6))..=Slot(slot.0 + 6);
        let caps: Vec<_> = line.agreed.range(near.clone()).collect();
        let voted: Vec<_> = line.voted.range(near).collect();
        lines.push(format!("  caps {caps:?} voted {voted:?}"));
        let asked = line.responders();
        lines.push(format!("  asked {asked:?} served {:?}", line.served));
        run.swarm.with_node(id, |node| {
            let deadline = node.deadlines().get(&slot);
            let commit = node.commits().get(&slot);
            lines.push(format!("  deadline {deadline:?} commit {commit:?}"));
            for (key, votes) in node.own_votes().iter().filter(|(key, _)| key.slot == slot) {
                for vote in votes {
                    let words = if key.kind.starts_with("coda") {
                        alloy_rlp::decode_exact::<CodaMessage<Choice<Entry>>>(vote)
                            .map(|message| format!("{message:?}"))
                    } else {
                        alloy_rlp::decode_exact::<CadenceWireMsg>(vote)
                            .map(|message| format!("{message:?}"))
                    };
                    let lane = key.lane.map(usize::from);
                    lines.push(format!("  {} {lane:?}: {words:?}", key.kind));
                }
            }
        });
    }
    lines.join("\n")
}
