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

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    time::Duration,
};

use monad_mcp_common::{MAX_VALIDATORS, spec::KeyPair as _};
use monad_mcp_node::{common::ValidatorData, config::SourceKind, da};
use monad_pq_api::{NodeId, Slot, Timestamp, TimestampDelta, da::Scheme};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_net::wire::WireMessage;
use monad_pq_node::{config::Config, router::Effect};
use monad_sim::{ClockDiff, Time};
use monad_sim_swarm::{Network, Swarm};
use serde::{Serialize, Serializer};

use crate::{
    configgen::{ConfigGen, SyncProfile, Timing, scheme_name, schemes},
    oracle::{
        CATCH_UP_K, IN_FLIGHT, Incarnations, RECOVERY_ALLOWANCE, Safety, Scope, Until, list, nodes,
    },
    select::{Backend, Refusal},
    sim::{
        DelayRule, DropRule, LATENCY, NodeSpec, SimMessage, SimNode, at_deadline, cadence_of,
        end_of, slot_at, wire_kind,
    },
};

const SYNC_MARGIN: u64 = 10;
const CHAIN_SYNC_MARGIN: u64 = 50;
const SYNC_ROOM: u64 = 50;
pub(crate) const CLOCK_TAIL_DELTAS: u32 = 3;

/// A scenario test: the block builds the scenario value, and nothing else runs in the test.
#[macro_export]
macro_rules! scenario {
    ($(#[$attr:meta])* fn $name:ident() $value:block $($rest:tt)*) => {
        $(#[$attr])*
        #[test]
        fn $name() {
            $crate::runner::run($value)
        }
        $crate::scenario! { $($rest)* }
    };
    () => {};
}

fn slot_number<S: Serializer>(slot: &Slot, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(slot.0)
}

fn serialize_scheme<S: Serializer>(scheme: &Scheme, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(scheme_name(*scheme))
}

fn serialize_expected<S: Serializer>(
    expected: &Option<Safety>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match expected {
        Some(oracle) => oracle.serialize(serializer),
        None => serializer.serialize_str("any"),
    }
}

fn millis<S: Serializer>(delay: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u128(delay.as_millis())
}

fn some_micros<S: Serializer>(delay: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error> {
    match delay {
        Some(delay) => serializer.serialize_u128(delay.as_micros()),
        None => serializer.serialize_none(),
    }
}

fn nanos<S: Serializer>(offset: &ClockDiff, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_i128(offset.0)
}

fn serialize_some_scheme<S: Serializer>(
    scheme: &Option<Scheme>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match scheme {
        Some(scheme) => serialize_scheme(scheme, serializer),
        None => serializer.serialize_none(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Question {
    Protocol,
    Runtime,
    Operations,
}

impl fmt::Display for Question {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Protocol => "protocol",
            Self::Runtime => "runtime",
            Self::Operations => "operations",
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Outcome {
    #[default]
    Assert,
    ExpectViolation(#[serde(serialize_with = "serialize_expected")] Option<Safety>),
    Characterize,
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Assert => f.write_str("assert"),
            Self::ExpectViolation(None) => f.write_str(
                "expect-violation of any safety oracle (agreement or no-equivocation; a \
                 lost-persist re-vote counts only when expected by name)",
            ),
            Self::ExpectViolation(Some(oracle)) => write!(f, "expect-violation of {oracle}"),
            Self::Characterize => f.write_str("characterize (safety still asserted)"),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    #[default]
    Random,
    Fixed,
    Mempool,
}

impl Source {
    fn kind(self) -> SourceKind {
        match self {
            Self::Random => SourceKind::Random,
            Self::Fixed => SourceKind::Fixed,
            Self::Mempool => SourceKind::Mempool,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TimingPreset {
    #[default]
    Sim,
    Wan {
        delta_ms: u64,
    },
}

impl TimingPreset {
    pub(crate) fn timing(self) -> Timing {
        match self {
            Self::Sim => Timing::sim(),
            Self::Wan { delta_ms } => Timing::wan(TimestampDelta::from_millis(delta_ms)),
        }
    }
}

impl fmt::Display for TimingPreset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sim => f.write_str("sim"),
            Self::Wan { delta_ms } => write!(f, "wan (delta_ms {delta_ms})"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Loses {
    Memory,
    QueuedWrites,
    Fds,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PersistLog {
    Cadence,
    ChainSync,
    Ledger,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Persist {
    Kept,
    Lost,
    LedgerLost,
    Torn { logs: Vec<PersistLog> },
}

impl fmt::Display for Persist {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Kept => f.write_str("Persist::Kept"),
            Self::Lost => f.write_str("Persist::Lost"),
            Self::LedgerLost => f.write_str("Persist::LedgerLost"),
            Self::Torn { logs } => {
                let logs: Vec<String> = logs
                    .iter()
                    .map(|log| format!("PersistLog::{log:?}"))
                    .collect();
                write!(f, "Persist::Torn {{ logs: vec![{}] }}", logs.join(", "))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stores {
    Empty,
    Stale {
        #[serde(serialize_with = "slot_number")]
        frozen_at: Slot,
    },
}

impl Stores {
    pub(crate) fn frozen_at(self) -> Slot {
        match self {
            Self::Empty => Slot(0),
            Self::Stale { frozen_at } => frozen_at,
        }
    }
}

impl fmt::Display for Stores {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("Stores::Empty"),
            Self::Stale { frozen_at } => write!(f, "Stores::Stale {{ frozen_at: {frozen_at:?} }}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Op {
    Crash { node: u64, loses: Loses },
    Restart { node: u64, persist: Persist },
    Join { node: u64, stores: Stores },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OpKind {
    Crash,
    Restart,
    Join,
}

impl Op {
    pub fn kind(&self) -> OpKind {
        match self {
            Self::Crash { .. } => OpKind::Crash,
            Self::Restart { .. } => OpKind::Restart,
            Self::Join { .. } => OpKind::Join,
        }
    }

    pub fn node(&self) -> u64 {
        match self {
            Self::Crash { node, .. } | Self::Restart { node, .. } | Self::Join { node, .. } => {
                *node
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Step {
    #[serde(serialize_with = "slot_number")]
    pub at: Slot,
    pub op: Op,
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let at = self.at;
        match &self.op {
            Op::Crash { node, loses } => write!(f, ".crash({at:?}, {node}, Loses::{loses:?})"),
            Op::Restart { node, persist } => write!(f, ".restart({at:?}, {node}, {persist})"),
            Op::Join { node, stores } => write!(f, ".join({at:?}, {node}, {stores})"),
        }
    }
}

pub(crate) type SimNetwork = Box<dyn Fn(&Config) -> Network<NodeId, SimMessage>>;
pub(crate) type SimNodeBuild = Box<dyn Fn(NodeSpec) -> SimNode>;
pub(crate) type SimAct = Box<dyn Fn(&mut Swarm<SimNode>, &Needs)>;
pub(crate) type SimCheck = Box<dyn FnOnce(&Swarm<SimNode>, &Needs)>;
pub(crate) type SimObserver = Box<dyn FnMut(Timestamp, &Effect<WireMessage>) + Send>;
pub(crate) type SimDropBuild = Box<dyn Fn(&Config) -> DropRule>;
pub(crate) type SimDelayBuild = Box<dyn Fn(&Config) -> DelayRule>;

#[derive(Default)]
pub(crate) struct SimHatches {
    pub networks: Vec<SimNetwork>,
    pub nodes: Vec<(u64, SimNodeBuild)>,
    pub at: Vec<(Slot, SimAct)>,
    pub probes: Vec<(Slot, SimCheck)>,
    pub observers: Vec<(u64, SimObserver)>,
    pub drops: Vec<(WireScope, SimDropBuild)>,
    pub delays: Vec<(WireScope, SimDelayBuild)>,
    pub checks: Vec<SimCheck>,
}

const OPAQUE: &str = "a sim-only closure, not minimizable; activation not checked by the harness";

impl SimHatches {
    fn names(&self) -> Vec<Hatch> {
        let opaque = |name: String| Hatch {
            name,
            role: OPAQUE.to_owned(),
        };
        let mut names: Vec<Hatch> = self
            .networks
            .iter()
            .map(|_| opaque(".sim_network(..)".to_owned()))
            .collect();
        names.extend(
            self.nodes
                .iter()
                .map(|(node, _)| opaque(format!(".sim_node({node}, ..)"))),
        );
        names.extend(
            self.at
                .iter()
                .map(|(at, _)| opaque(format!(".sim_at({at:?}, ..)"))),
        );
        names.extend(self.observers.iter().map(|(node, _)| Hatch {
            name: format!(".sim_observe({node}, ..)"),
            role: format!(
                "a read-only observer of node {node}'s effects, on the sequential run only; the \
                 observer scopes nothing"
            ),
        }));
        names.extend(self.drops.iter().map(|(scope, _)| Hatch {
            name: scope.to_string(),
            role: format!(
                "a drop rule the harness applies only to messages from or to {}, and counts",
                nodes(&scope.nodes)
            ),
        }));
        names.extend(self.delays.iter().map(|(scope, _)| {
            let sends = match scope.nodes.len() {
                1 => "sends",
                _ => "send",
            };
            Hatch {
                name: scope.to_string(),
                role: format!(
                    "a send delay the harness applies only to what {} {sends}, and counts; not a \
                     behavior, and not counted toward f",
                    nodes(&scope.nodes)
                ),
            }
        }));
        names.extend(self.probes.iter().map(|(at, _)| Hatch {
            name: format!(".sim_probe({at:?}, ..)"),
            role: "a read-only probe, on the sequential run only; it scopes nothing".to_owned(),
        }));
        names.extend(
            self.checks
                .iter()
                .map(|_| opaque(".sim_check(..)".to_owned())),
        );
        names
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Hatch {
    pub name: String,
    pub role: String,
}

impl fmt::Display for Hatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.name, self.role)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WireAction {
    Drop,
    Delay,
}

impl WireAction {
    pub(crate) fn past(self) -> &'static str {
        match self {
            Self::Drop => "dropped",
            Self::Delay => "delayed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WireScope {
    pub action: WireAction,
    pub nodes: BTreeSet<u64>,
    pub window: Option<(u64, u64)>,
}

impl fmt::Display for WireScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let nodes = list(&self.nodes);
        let action = match self.action {
            WireAction::Drop => "drop",
            WireAction::Delay => "delay",
        };
        match self.window {
            None => write!(f, ".sim_{action}([{nodes}], ..)"),
            Some((from, to)) => write!(
                f,
                ".sim_{action}_during({:?}, {:?}, [{nodes}], ..)",
                Slot(from),
                Slot(to)
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct LinkLatency {
    #[serde(serialize_with = "slot_number")]
    pub from: Slot,
    #[serde(serialize_with = "slot_number")]
    pub to: Slot,
    #[serde(serialize_with = "millis", rename = "delay_ms")]
    pub delay: Duration,
}

impl fmt::Display for LinkLatency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            ".link_latency({:?}, {:?}, {:?})",
            self.from, self.to, self.delay
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ClockOffset {
    pub node: u64,
    #[serde(serialize_with = "nanos", rename = "offset_ns")]
    pub offset: ClockDiff,
}

impl fmt::Display for ClockOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ".clock_offset({}, {:?})", self.node, self.offset)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ClockTail {
    pub behind: u64,
    pub down: BTreeSet<u64>,
    #[serde(serialize_with = "millis", rename = "lag_ms")]
    pub lag: Duration,
    #[serde(serialize_with = "millis", rename = "extension_ms")]
    pub extension: Duration,
}

#[derive(Clone, Debug)]
pub struct Injection {
    pub at: Time,
    pub to: u64,
    pub claimed: u64,
    pub message: WireMessage,
}

impl Injection {
    fn signed_by_claimed(&self, nodes: u64) -> Option<bool> {
        match &self.message {
            WireMessage::SignedHeader(frame) => {
                let message = da::SignedHeaderMsg::read(frame.clone()).ok()?;
                let validators = ValidatorData::dummy(nodes.max(self.claimed + 1));
                let claimed = NodeId::dummy(self.claimed);
                Some(da::validate_header(
                    &message.signed_header,
                    &validators,
                    &claimed,
                ))
            }
            message => match cadence_of(message) {
                Some(vote @ (CadenceWireMsg::Vote { .. } | CadenceWireMsg::PathVote { .. })) => {
                    let key = NodeId::dummy(self.claimed).keypair().pubkey();
                    Some(vote.signature_valid(&key))
                }
                _ => None,
            },
        }
    }

    fn taken_as_claimed(&self, nodes: u64) -> bool {
        !matches!(self.message, WireMessage::Tx(_)) && self.signed_by_claimed(nodes) != Some(false)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Inject {
    #[serde(serialize_with = "nanos", rename = "first_ns")]
    pub first: ClockDiff,
    #[serde(serialize_with = "nanos", rename = "last_ns")]
    pub last: ClockDiff,
    pub kinds: BTreeMap<&'static str, u64>,
    pub to: BTreeSet<u64>,
    pub claimed: BTreeSet<u64>,
    pub own_id_claims: u64,
    pub spoofed: BTreeSet<u64>,
    pub signed_as: BTreeSet<u64>,
}

impl Inject {
    fn of(injections: &[Injection], nodes: u64) -> Option<Self> {
        let first = injections.iter().map(|injection| injection.at).min()? - Time(0);
        let last = injections.iter().map(|injection| injection.at).max()? - Time(0);
        let mut kinds: BTreeMap<&'static str, u64> = BTreeMap::new();
        for injection in injections {
            *kinds.entry(wire_kind(&injection.message)).or_default() += 1;
        }
        let own_id_claims = injections
            .iter()
            .filter(|injection| {
                injection.claimed == injection.to
                    && !matches!(injection.message, WireMessage::Tx(_))
            })
            .count() as u64;
        Some(Self {
            first,
            last,
            kinds,
            to: injections.iter().map(|injection| injection.to).collect(),
            claimed: injections
                .iter()
                .map(|injection| injection.claimed)
                .collect(),
            own_id_claims,
            spoofed: injections
                .iter()
                .filter(|injection| injection.taken_as_claimed(nodes))
                .map(|injection| injection.claimed)
                .collect(),
            signed_as: injections
                .iter()
                .filter(|injection| injection.signed_by_claimed(nodes) == Some(true))
                .map(|injection| injection.claimed)
                .collect(),
        })
    }

    pub fn messages(&self) -> u64 {
        self.kinds.values().sum()
    }

    pub(crate) fn slots(&self) -> (u64, u64) {
        (slot_at(Time(0) + self.first), slot_at(Time(0) + self.last))
    }

    pub(crate) fn summary(&self) -> String {
        let kinds = self
            .kinds
            .iter()
            .map(|(kind, count)| format!("{count} {kind}"));
        format!(
            "{} to {}, under claimed senders {}",
            list(kinds),
            nodes(&self.to),
            list(&self.claimed)
        )
    }
}

impl fmt::Display for Inject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (first, last) = (self.first, self.last);
        if first == last {
            write!(f, ".inject(..) at {first:?}")
        } else {
            write!(f, ".inject(..) from {first:?} to {last:?}")
        }
    }
}

#[derive(Serialize)]
pub struct Scenario {
    question: Question,
    outcome: Outcome,
    nodes: u64,
    seed: u64,
    slots: u64,
    #[serde(serialize_with = "serialize_some_scheme")]
    scheme: Option<Scheme>,
    timing: TimingPreset,
    source: Source,
    node_sources: BTreeMap<u64, Source>,
    sync: Option<SyncProfile>,
    schedule: Vec<Step>,
    links: Vec<LinkLatency>,
    #[serde(serialize_with = "some_micros", rename = "jitter_us")]
    jitter: Option<Duration>,
    clock_offsets: Vec<ClockOffset>,
    #[serde(skip)]
    injections: Vec<Vec<Injection>>,
    byzantine: BTreeSet<u64>,
    allow_emulated: BTreeSet<OpKind>,
    pin: Option<Backend>,
    sim_sequential: bool,
    #[serde(skip)]
    sim: SimHatches,
}

impl Scenario {
    pub fn new(question: Question, nodes: u64) -> Self {
        Self {
            question,
            outcome: Outcome::default(),
            nodes,
            seed: 0,
            slots: 0,
            scheme: None,
            timing: TimingPreset::default(),
            source: Source::default(),
            node_sources: BTreeMap::new(),
            sync: None,
            schedule: Vec::new(),
            links: Vec::new(),
            jitter: None,
            clock_offsets: Vec::new(),
            injections: Vec::new(),
            byzantine: BTreeSet::new(),
            allow_emulated: BTreeSet::new(),
            pin: None,
            sim_sequential: false,
            sim: SimHatches::default(),
        }
    }

    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    pub fn slots(mut self, slots: u64) -> Self {
        self.slots = slots;
        self
    }

    pub fn scheme(mut self, scheme: Scheme) -> Self {
        self.scheme = Some(scheme);
        self
    }

    pub fn outcome(mut self, outcome: Outcome) -> Self {
        self.outcome = outcome;
        self
    }

    pub fn timing(mut self, timing: TimingPreset) -> Self {
        self.timing = timing;
        self
    }

    pub fn source(mut self, source: Source) -> Self {
        self.source = source;
        self
    }

    pub fn node_source(mut self, node: u64, source: Source) -> Self {
        self.node_sources.insert(node, source);
        self
    }

    pub fn sync_profile(mut self, sync: SyncProfile) -> Self {
        self.sync = Some(sync);
        self
    }

    pub fn crash(self, at: Slot, node: u64, loses: Loses) -> Self {
        self.op(at, Op::Crash { node, loses })
    }

    pub fn restart(self, at: Slot, node: u64, persist: Persist) -> Self {
        self.op(at, Op::Restart { node, persist })
    }

    pub fn join(self, at: Slot, node: u64, stores: Stores) -> Self {
        self.op(at, Op::Join { node, stores })
    }

    pub fn link_latency(mut self, from: Slot, to: Slot, delay: Duration) -> Self {
        self.links.push(LinkLatency { from, to, delay });
        self
    }

    pub fn jitter(mut self, max: Duration) -> Self {
        self.jitter = Some(max);
        self
    }

    pub fn clock_offset(mut self, node: u64, offset: ClockDiff) -> Self {
        self.clock_offsets.push(ClockOffset { node, offset });
        self
    }

    pub fn inject(mut self, injections: impl IntoIterator<Item = Injection>) -> Self {
        self.injections.push(injections.into_iter().collect());
        self
    }

    pub fn byzantine(mut self, node: u64) -> Self {
        self.byzantine.insert(node);
        self
    }

    pub fn allow_emulated(mut self, kind: OpKind) -> Self {
        self.allow_emulated.insert(kind);
        self
    }

    pub fn pin(mut self, backend: Backend) -> Self {
        self.pin = Some(backend);
        self
    }

    pub fn sim_network(
        mut self,
        network: impl Fn(&Config) -> Network<NodeId, SimMessage> + 'static,
    ) -> Self {
        self.sim.networks.push(Box::new(network));
        self
    }

    pub fn sim_node(mut self, node: u64, build: impl Fn(NodeSpec) -> SimNode + 'static) -> Self {
        self.sim.nodes.push((node, Box::new(build)));
        self
    }

    pub fn sim_at(mut self, at: Slot, act: impl Fn(&mut Swarm<SimNode>, &Needs) + 'static) -> Self {
        self.sim.at.push((at, Box::new(act)));
        self
    }

    pub fn sim_probe(
        mut self,
        at: Slot,
        probe: impl FnOnce(&Swarm<SimNode>, &Needs) + 'static,
    ) -> Self {
        self.sim.probes.push((at, Box::new(probe)));
        self
    }

    pub fn sim_observe(
        mut self,
        node: u64,
        observer: impl FnMut(Timestamp, &Effect<WireMessage>) + Send + 'static,
    ) -> Self {
        self.sim.observers.push((node, Box::new(observer)));
        self
    }

    pub fn sim_drop(
        self,
        nodes: impl IntoIterator<Item = u64>,
        rule: impl Fn(&Config) -> DropRule + 'static,
    ) -> Self {
        self.drop_rule(nodes, None, rule)
    }

    pub fn sim_drop_during(
        self,
        from: Slot,
        to: Slot,
        nodes: impl IntoIterator<Item = u64>,
        rule: impl Fn(&Config) -> DropRule + 'static,
    ) -> Self {
        self.drop_rule(nodes, Some((from.0, to.0)), rule)
    }

    fn drop_rule(
        mut self,
        nodes: impl IntoIterator<Item = u64>,
        window: Option<(u64, u64)>,
        rule: impl Fn(&Config) -> DropRule + 'static,
    ) -> Self {
        let scope = WireScope {
            action: WireAction::Drop,
            nodes: nodes.into_iter().collect(),
            window,
        };
        self.sim.drops.push((scope, Box::new(rule)));
        self
    }

    pub fn sim_delay(
        self,
        nodes: impl IntoIterator<Item = u64>,
        delay: impl Fn(&Config) -> DelayRule + 'static,
    ) -> Self {
        self.delay_rule(nodes, None, delay)
    }

    pub fn sim_delay_during(
        self,
        from: Slot,
        to: Slot,
        nodes: impl IntoIterator<Item = u64>,
        delay: impl Fn(&Config) -> DelayRule + 'static,
    ) -> Self {
        self.delay_rule(nodes, Some((from.0, to.0)), delay)
    }

    fn delay_rule(
        mut self,
        nodes: impl IntoIterator<Item = u64>,
        window: Option<(u64, u64)>,
        delay: impl Fn(&Config) -> DelayRule + 'static,
    ) -> Self {
        let scope = WireScope {
            action: WireAction::Delay,
            nodes: nodes.into_iter().collect(),
            window,
        };
        self.sim.delays.push((scope, Box::new(delay)));
        self
    }

    pub fn sim_check(mut self, check: impl FnOnce(&Swarm<SimNode>, &Needs) + 'static) -> Self {
        self.sim.checks.push(Box::new(check));
        self
    }

    pub fn sim_sequential(mut self) -> Self {
        self.sim_sequential = true;
        self
    }

    fn op(mut self, at: Slot, op: Op) -> Self {
        self.schedule.push(Step { at, op });
        self
    }

    pub(crate) fn take_sim_hatches(&mut self) -> SimHatches {
        std::mem::take(&mut self.sim)
    }

    pub(crate) fn injections(&self) -> &[Vec<Injection>] {
        &self.injections
    }

    pub(crate) fn config_gen(&self, needs: &Needs) -> ConfigGen {
        let generator = ConfigGen::sim_with(needs.nodes, needs.seed, needs.scheme)
            .timing(needs.timing.timing())
            .source(self.source.kind())
            .sync_profile(needs.sync.profile);
        self.node_sources
            .iter()
            .fold(generator, |generator, (node, source)| {
                generator.node_source(*node, source.kind())
            })
    }

    pub(crate) fn needs(&self) -> Result<Needs, Refusal> {
        let mut reasons = Vec::new();
        if self.nodes == 0 {
            reasons.push("the scenario has no nodes".to_owned());
        }
        if self.nodes > MAX_VALIDATORS as u64 {
            reasons.push(format!(
                "n = {} exceeds monad_mcp_common::MAX_VALIDATORS = {MAX_VALIDATORS}, the \
                 node's own validator-set bound, so no backend runs it",
                self.nodes
            ));
        }
        if self.slots == 0 {
            reasons.push("the scenario runs no slots: set .slots(n)".to_owned());
        }
        if !reasons.is_empty() {
            return Err(Refusal::Scenario(reasons));
        }
        if self.scheme.is_none() {
            let schemes: Vec<String> = schemes()
                .map(|scheme| format!("Scheme::{scheme:?}"))
                .collect();
            reasons.push(format!(
                "the scenario names no DA scheme: set .scheme(..) to one of {}; no backend \
                 default is inherited",
                schemes.join(", ")
            ));
        }
        let ids = format!("node ids are 0..{}", self.nodes);
        for node in self.byzantine.iter().filter(|node| **node >= self.nodes) {
            reasons.push(format!(".byzantine({node}): {ids}"));
        }
        let f = (self.nodes - 1) / 3;
        if self.byzantine.len() as u64 > f {
            reasons.push(format!(
                "{} nodes are declared byzantine, and n = {} tolerates at most f = {f}",
                self.byzantine.len(),
                self.nodes
            ));
        }
        for node in self.node_sources.keys().filter(|node| **node >= self.nodes) {
            reasons.push(format!(".node_source({node}, ..): {ids}"));
        }
        if self.sim.networks.len() > 1 {
            reasons.push(format!(
                ".sim_network(..) is given {} times: a run has one network, so combine its \
                 drop rules with drop_any",
                self.sim.networks.len()
            ));
        }
        let mut hatched = BTreeSet::new();
        for (node, _) in &self.sim.nodes {
            if *node >= self.nodes {
                reasons.push(format!(".sim_node({node}, ..): {ids}"));
            } else if !hatched.insert(*node) {
                reasons.push(format!(".sim_node({node}, ..): a node takes one .sim_node"));
            }
        }
        for (at, _) in &self.sim.at {
            if at.0 >= self.slots {
                reasons.push(format!(
                    ".sim_at({at:?}, ..): the run ends at slot {}",
                    self.slots
                ));
            }
        }
        for (at, _) in &self.sim.probes {
            if at.0 >= self.slots {
                reasons.push(format!(
                    ".sim_probe({at:?}, ..): the run ends at slot {}",
                    self.slots
                ));
            }
        }
        for (node, _) in &self.sim.observers {
            if *node >= self.nodes {
                reasons.push(format!(".sim_observe({node}, ..): {ids}"));
            }
        }
        for scope in self.wire_scopes() {
            if scope.nodes.is_empty() {
                let whose = match scope.action {
                    WireAction::Drop => "whose messages it may drop",
                    WireAction::Delay => "whose sends it may delay",
                };
                reasons.push(format!("{scope}: name the nodes {whose}"));
            }
            if let Some(node) = scope.nodes.iter().find(|node| **node >= self.nodes) {
                reasons.push(format!("{scope}: node {node} is out of range, {ids}"));
            }
            if let Some((from, to)) = scope.window {
                if from >= to || to > self.slots {
                    reasons.push(format!(
                        "{scope}: the window must be non-empty and end by slot {}",
                        self.slots
                    ));
                } else if let Some(short) = self.recovery_past_end(&scope, to, 0) {
                    reasons.push(short);
                }
            }
        }
        if let Some(max) = self.jitter {
            if max.is_zero() {
                reasons.push(format!(".jitter({max:?}): a zero jitter changes nothing"));
            } else if max < Duration::from_micros(1) {
                reasons.push(format!(
                    ".jitter({max:?}): jitter is drawn in whole microseconds, so under 1µs it \
                     changes nothing"
                ));
            }
            if !self.sim.networks.is_empty() {
                reasons.push(format!(
                    ".jitter({max:?}) sets the base network and would replace .sim_network(..)'s: \
                     give one of them"
                ));
            }
        }
        reasons.extend(self.link_errors());
        reasons.extend(self.clock_errors());
        let mut schedule = self.schedule.clone();
        schedule.sort_by_key(|step| step.at);
        let injects = self.injects();
        reasons.extend(self.inject_errors(&injects, &schedule));
        reasons.extend(self.schedule_errors(&schedule));
        let sync = match self.derive_sync(&schedule) {
            Ok(sync) => Some(sync),
            Err(why) => {
                reasons.extend(why);
                None
            }
        };
        let profile = sync
            .as_ref()
            .map_or(SyncProfile::Default, |sync| sync.profile);
        let scopes = self.scopes(&schedule, profile, &injects);
        let clock_tail = self.clock_tail(&schedule);
        match (self.scheme, sync) {
            (Some(scheme), Some(sync)) if reasons.is_empty() => Ok(Needs {
                question: self.question,
                outcome: self.outcome,
                nodes: self.nodes,
                seed: self.seed,
                slots: self.slots,
                scheme,
                timing: self.timing,
                sync,
                schedule,
                links: self.sorted_links(),
                wire_rules: self.wire_scopes().cloned().collect(),
                jitter: self.jitter,
                clock_offsets: self.sorted_clock_offsets(),
                clock_tail,
                injects: injects.into_iter().flatten().collect(),
                byzantine: self.byzantine.clone(),
                sim_nodes: self.sim.nodes.iter().map(|(node, _)| *node).collect(),
                scopes,
                allow_emulated: self.allow_emulated.clone(),
                pin: self.pin,
                sim_hatches: self.sim.names(),
                sim_parallel_check: !self.sim_sequential,
            }),
            _ => Err(Refusal::Scenario(reasons)),
        }
    }

    fn wire_scopes(&self) -> impl Iterator<Item = &WireScope> {
        let drops = self.sim.drops.iter().map(|(scope, _)| scope);
        drops.chain(self.sim.delays.iter().map(|(scope, _)| scope))
    }

    fn recovery_past_end(&self, what: &dyn fmt::Display, to: u64, k: u64) -> Option<String> {
        let judged_from = to + RECOVERY_ALLOWANCE + k;
        let allowance = match k {
            0 => format!("the recovery allowance ({RECOVERY_ALLOWANCE} slots)"),
            k => format!("the recovery allowance ({RECOVERY_ALLOWANCE} slots) and K ({k} slots)"),
        };
        (judged_from >= self.slots).then(|| {
            format!(
                "{what}: {allowance} after slot {to} runs to the end of the run at slot {}, so the \
                 floor judges nothing after it: set .slots({}) or more",
                self.slots,
                judged_from + 1
            )
        })
    }

    fn sorted_clock_offsets(&self) -> Vec<ClockOffset> {
        let mut offsets = self.clock_offsets.clone();
        offsets.sort_by_key(|offset| offset.node);
        offsets
    }

    fn clock_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        let mut seen = BTreeSet::new();
        for offset in &self.clock_offsets {
            if offset.node >= self.nodes {
                errors.push(format!("{offset}: node ids are 0..{}", self.nodes));
            } else if !seen.insert(offset.node) {
                errors.push(format!(
                    ".clock_offset({}, ..) is given twice: a node has one clock",
                    offset.node
                ));
            }
            if offset.offset.0 == 0 {
                errors.push(format!("{offset}: a zero offset changes nothing"));
            }
        }
        errors
    }

    fn clock_tail(&self, schedule: &[Step]) -> Option<ClockTail> {
        let down: BTreeSet<u64> = outages(schedule)
            .into_iter()
            .filter(|outage| outage.restart.is_none())
            .map(|outage| outage.node)
            .collect();
        let mut lags: Vec<u128> = (0..self.nodes)
            .filter(|node| !down.contains(node))
            .map(|node| {
                self.clock_offsets
                    .iter()
                    .find(|offset| offset.node == node && offset.offset.0 < 0)
                    .map_or(0, |offset| offset.offset.0.unsigned_abs())
            })
            .collect();
        lags.sort_unstable();
        let quorum = (self.nodes - (self.nodes - 1) / 3) as usize;
        let lag = *lags.get(quorum.checked_sub(1)?)?;
        if lag == 0 {
            return None;
        }
        let lag = Duration::from_nanos_u128(lag);
        let delta = self.timing.timing().delta.as_duration();
        Some(ClockTail {
            behind: lags.iter().filter(|lag| **lag > 0).count() as u64,
            down,
            lag,
            extension: lag + delta * CLOCK_TAIL_DELTAS,
        })
    }

    fn injects(&self) -> Vec<Option<Inject>> {
        self.injections
            .iter()
            .map(|injections| Inject::of(injections, self.nodes))
            .collect()
    }

    fn inject_errors(&self, injects: &[Option<Inject>], schedule: &[Step]) -> Vec<String> {
        let mut errors = Vec::new();
        for (injections, inject) in self.injections.iter().zip(injects) {
            let Some(inject) = inject else {
                errors
                    .push(".inject(..) injects nothing: give it at least one Injection".to_owned());
                continue;
            };
            let mut down: BTreeMap<u64, (Time, String)> = BTreeMap::new();
            for injection in injections {
                if let Some(why) = down_at(schedule, injection.to, injection.at) {
                    down.entry(injection.to).or_insert((injection.at, why));
                }
            }
            for (to, (at, why)) in down {
                errors.push(format!(
                    "{inject}: recipient {to} is down at {:?} ({why}), and a down node takes \
                     no message: inject while it is up",
                    at - Time(0)
                ));
            }
            if let Some(to) = inject.to.iter().find(|to| **to >= self.nodes) {
                errors.push(format!(
                    "{inject}: recipient {to} is out of range, node ids are 0..{}",
                    self.nodes
                ));
            }
            if inject.first < ClockDiff(0) {
                errors.push(format!(
                    "{inject}: an injection at {:?} comes before genesis",
                    Time(0) + inject.first
                ));
            }
            if let Some(short) = self.recovery_past_end(inject, inject.slots().1, 0) {
                errors.push(short);
            }
            let honest = self.signed_as_honest(inject);
            if !honest.is_empty() && self.outcome == Outcome::Assert {
                errors.push(format!(
                    "{inject} carries the signature of {}, not declared .byzantine: signing as a \
                     correct validator assumes forgeable signatures, outside the threat model, so \
                     it runs only under Outcome::Characterize or Outcome::ExpectViolation; declare \
                     the signer .byzantine, or sign with another key",
                    nodes(&honest)
                ));
            }
        }
        errors
    }

    fn signed_as_honest(&self, inject: &Inject) -> BTreeSet<u64> {
        inject
            .signed_as
            .iter()
            .filter(|node| **node < self.nodes && !self.byzantine.contains(node))
            .copied()
            .collect()
    }

    fn sorted_links(&self) -> Vec<LinkLatency> {
        let mut links = self.links.clone();
        links.sort_by_key(|link| link.from);
        links
    }

    fn link_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        let links = self.sorted_links();
        for link in &links {
            if link.from >= link.to || link.to.0 >= self.slots {
                errors.push(format!(
                    "{link}: restore after it starts, and before the run ends at slot {}",
                    self.slots
                ));
            } else if let Some(short) = self.recovery_past_end(link, link.to.0, 0) {
                errors.push(short);
            }
            if link.delay <= LATENCY {
                errors.push(format!(
                    "{link}: the delay is at or below the sim's base link latency of {LATENCY:?}; \
                     the parallel run's lookahead needs every link at least that slow, and an \
                     equal delay changes nothing"
                ));
            }
            if !self.sim.networks.is_empty() {
                errors.push(format!(
                    "{link} sets the network at its slots and would replace .sim_network(..)'s: \
                     state its drop rules with .sim_drop instead"
                ));
            }
            if let Some(at) = self
                .sim
                .at
                .iter()
                .map(|(at, _)| *at)
                .find(|at| *at < link.to)
            {
                errors.push(format!(
                    "{link} sets the network at {:?} and {:?}, and would replace any network \
                     .sim_at({at:?}, ..) sets: give the .sim_at at {:?} or later",
                    link.from, link.to, link.to
                ));
            }
        }
        for pair in links.windows(2) {
            if pair[1].from < pair[0].to {
                errors.push(format!("{} overlaps {}", pair[1], pair[0]));
            }
        }
        errors
    }

    fn schedule_errors(&self, schedule: &[Step]) -> Vec<String> {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum State {
            Up { since: Option<Slot> },
            Down { since: Slot },
            Unborn,
        }
        let mut states = vec![State::Up { since: None }; self.nodes as usize];
        for step in schedule {
            if let Op::Join { node, .. } = step.op
                && let Some(state) = states.get_mut(node as usize)
            {
                *state = State::Unborn;
            }
        }
        let mut errors = Vec::new();
        for step in schedule {
            let node = step.op.node();
            if node >= self.nodes {
                errors.push(format!("{step}: node ids are 0..{}", self.nodes));
                continue;
            }
            if step.at.0 >= self.slots {
                errors.push(format!("{step}: the run ends at slot {}", self.slots));
            }
            if let Op::Restart {
                persist: Persist::Torn { logs },
                ..
            } = &step.op
            {
                let distinct: BTreeSet<_> = logs.iter().collect();
                if logs.is_empty() {
                    errors.push(format!("{step}: a torn restart names the logs it tears"));
                } else if distinct.len() < logs.len() {
                    errors.push(format!("{step}: a log is named twice"));
                }
            }
            if let Op::Restart { .. } = step.op
                && self.outcome == Outcome::Assert
                && step.at.0 < self.slots
            {
                errors.extend(self.recovery_past_end(step, step.at.0, CATCH_UP_K));
            }
            let state = &mut states[node as usize];
            match (&step.op, *state) {
                (Op::Crash { .. }, State::Up { since: Some(since) }) if since == step.at => errors
                    .push(format!(
                        "{step}: node {node} came up at {since:?}, a zero-length incarnation"
                    )),
                (Op::Crash { .. }, State::Up { .. }) => *state = State::Down { since: step.at },
                (Op::Restart { .. }, State::Down { since }) if since < step.at => {
                    *state = State::Up {
                        since: Some(step.at),
                    }
                }
                (Op::Join { stores, .. }, State::Unborn) => match stores {
                    Stores::Stale { frozen_at } if *frozen_at >= step.at => errors.push(format!(
                        "{step}: its stores must freeze before it joins, at a slot below {:?}",
                        step.at
                    )),
                    _ => {
                        *state = State::Up {
                            since: Some(step.at),
                        }
                    }
                },
                (Op::Crash { .. } | Op::Restart { .. }, State::Unborn) => errors.push(format!(
                    "{step}: node {node} joins later, and its join is its first op"
                )),
                (Op::Crash { .. }, State::Down { since }) => {
                    errors.push(format!("{step}: node {node} is down since {since:?}"))
                }
                (Op::Restart { .. }, State::Down { since }) => errors.push(format!(
                    "{step}: not after its crash at {since:?}; restart at {:?} or later",
                    Slot(since.0 + 1)
                )),
                (Op::Restart { .. }, State::Up { .. }) => {
                    errors.push(format!("{step}: node {node} was not crashed"))
                }
                (Op::Join { .. }, _) => errors.push(format!(
                    "{step}: node {node} was up before; a join is a node's first op, and a \
                     node joins once"
                )),
            }
        }
        errors
    }

    fn scopes(
        &self,
        schedule: &[Step],
        profile: SyncProfile,
        injects: &[Option<Inject>],
    ) -> Vec<Scope> {
        let until = |end: u64| Until::Slot(end.min(self.slots));
        let mut scopes: Vec<Scope> = self
            .byzantine
            .iter()
            .map(|node| {
                let by = format!(".byzantine({node})");
                Scope::node(*node, 0, Until::End, by, "declared byzantine".to_owned())
            })
            .collect();
        let hatched: BTreeSet<u64> = self.sim.nodes.iter().map(|(node, _)| *node).collect();
        scopes.extend(hatched.into_iter().map(|node| {
            let by = format!(".sim_node({node}, ..)");
            Scope::node(
                node,
                0,
                Until::End,
                by,
                "it may carry a behavior".to_owned(),
            )
        }));
        if !self.sim.networks.is_empty() {
            let why = "a closure over every link".to_owned();
            let by = ".sim_network(..)".to_owned();
            scopes.push(Scope::every_node(0, Until::End, by, why));
        }
        if let Some(at) = self.sim.at.iter().map(|(at, _)| *at).min() {
            let why = "a closure over the whole swarm".to_owned();
            let by = format!(".sim_at({at:?}, ..)");
            scopes.push(Scope::every_node(at.0, Until::End, by, why));
        }
        for link in self.sorted_links() {
            let why = format!(
                "every link slowed, then the recovery allowance ({RECOVERY_ALLOWANCE} slots) after \
                 the restore"
            );
            let end = until(link.to.0 + RECOVERY_ALLOWANCE);
            let scope = Scope::every_node(link.from.0, end, link.to_string(), why);
            scopes.push(scope.anchored_in(Incarnations::ALL, link.to.0 + SYNC_ROOM));
        }
        for scope in self.wire_scopes() {
            let what = match scope.action {
                WireAction::Drop => "its messages may be dropped",
                WireAction::Delay => "its sends may be delayed",
            };
            let (from, end, why) = match scope.window {
                None => (0, Until::End, what.to_owned()),
                Some((from, to)) => (
                    from.saturating_sub(IN_FLIGHT),
                    until(to + RECOVERY_ALLOWANCE),
                    format!(
                        "{what} ({IN_FLIGHT} slots in flight before it), then the recovery \
                         allowance ({RECOVERY_ALLOWANCE} slots)"
                    ),
                ),
            };
            for node in &scope.nodes {
                let rule = Scope::node(*node, from, end, scope.to_string(), why.clone());
                scopes.push(match scope.window {
                    Some((_, to)) => rule.anchored_in(Incarnations::ALL, to + SYNC_ROOM),
                    None => rule,
                });
            }
        }
        for inject in injects.iter().flatten() {
            let (first, last) = inject.slots();
            let why = format!(
                "it receives messages under claimed senders ({IN_FLIGHT} slots in flight before \
                 the first), then the recovery allowance ({RECOVERY_ALLOWANCE} slots) after the \
                 last"
            );
            let from = first.saturating_sub(IN_FLIGHT);
            for node in &inject.to {
                let end = until(last + RECOVERY_ALLOWANCE);
                let scope = Scope::node(*node, from, end, inject.to_string(), why.clone());
                scopes.push(scope.anchored_in(Incarnations::ALL, last + SYNC_ROOM));
            }
        }
        for outage in outages(schedule) {
            let (node, down) = (outage.node, outage.down);
            let from = down.0.saturating_sub(IN_FLIGHT);
            let scope = match outage.restart {
                Some((step, _)) => {
                    let end = step.at.0 + RECOVERY_ALLOWANCE + CATCH_UP_K;
                    let why = format!(
                        "{IN_FLIGHT} slots in flight before the crash, then the recovery \
                         allowance ({RECOVERY_ALLOWANCE} slots) and K ({CATCH_UP_K} slots) after \
                         the restart"
                    );
                    let by = format!(".crash({down:?}, {node}, ..) and {step}");
                    Scope::node(node, from, until(end), by, why)
                        .anchored_in(incarnations(schedule, step), step.at.0 + SYNC_ROOM)
                }
                None => {
                    let why =
                        format!("{IN_FLIGHT} slots in flight before the crash, never restarted");
                    let by = format!(".crash({down:?}, {node}, ..)");
                    Scope::node(node, from, Until::End, by, why)
                }
            };
            scopes.push(scope);
        }
        for step in schedule {
            if let Op::Join { node, stores } = step.op {
                let from = stores.frozen_at().0.saturating_sub(IN_FLIGHT);
                let by = step.to_string();
                let (until, why) = match catch_up(behind(step, stores), profile) {
                    CatchUp::ChainSync => (
                        until(step.at.0 + RECOVERY_ALLOWANCE + CATCH_UP_K),
                        format!(
                            "a late start that catches up by Chain Sync: the recovery allowance \
                             ({RECOVERY_ALLOWANCE} slots) and K ({CATCH_UP_K} slots) after the join"
                        ),
                    ),
                    CatchUp::Either | CatchUp::StateSync => (
                        Until::Anchored {
                            bound: step.at.0 + SYNC_ROOM,
                        },
                        format!(
                            "exempt until its anchored milestone, at most {SYNC_ROOM} slots after \
                             the join"
                        ),
                    ),
                };
                let scope = Scope::node(node, from, until, by, why);
                scopes.push(scope.anchored_in(incarnations(schedule, step), step.at.0 + SYNC_ROOM));
            }
        }
        scopes
    }

    fn derive_sync(&self, schedule: &[Step]) -> Result<SyncNeed, Vec<String>> {
        let joins: Vec<(&Step, Stores)> = schedule
            .iter()
            .filter_map(|step| match step.op {
                Op::Join { node, stores }
                    if node < self.nodes
                        && !matches!(stores, Stores::Stale { frozen_at } if frozen_at >= step.at) =>
                {
                    Some((step, stores))
                }
                _ => None,
            })
            .collect();
        let needs_small = joins.iter().find(|(step, stores)| {
            let behind = behind(step, *stores);
            catch_up(behind, SyncProfile::Small) == CatchUp::StateSync
                && catch_up(behind, SyncProfile::Default) != CatchUp::StateSync
        });
        let (profile, derived_reason) = match (self.sync, needs_small) {
            (Some(profile), _) => (profile, None),
            (None, Some((step, stores))) => (
                SyncProfile::Small,
                Some(format!(
                    "{step} is {} slots behind, short of the default profile's threshold of {}",
                    behind(step, *stores),
                    SyncProfile::Default.live_to_statesync()
                )),
            ),
            (None, None) => (SyncProfile::Default, None),
        };
        let mut errors = Vec::new();
        for (step, stores) in &joins {
            match catch_up(behind(step, *stores), profile) {
                CatchUp::ChainSync if step.at.0 < self.slots => {
                    errors.extend(self.recovery_past_end(step, step.at.0, CATCH_UP_K))
                }
                CatchUp::ChainSync => {}
                CatchUp::Either => errors.push(self.ambiguous_join(step, *stores, profile)),
                CatchUp::StateSync => {
                    if step.at.0 < self.slots && self.slots - step.at.0 < SYNC_ROOM {
                        errors.push(format!(
                            "{step} leaves {} slots after the join, and a join that State Syncs \
                             needs {SYNC_ROOM}: set .slots({}) or more",
                            self.slots - step.at.0,
                            step.at.0 + SYNC_ROOM
                        ));
                    }
                }
            }
        }
        if errors.is_empty() {
            Ok(SyncNeed {
                profile,
                derived_reason,
                restarts: sync_labels(schedule, profile),
            })
        } else {
            Err(errors)
        }
    }

    fn ambiguous_join(&self, step: &Step, stores: Stores, profile: SyncProfile) -> String {
        let threshold = profile.live_to_statesync();
        let frozen = stores.frozen_at().0;
        let join_from = |slot: u64| {
            let room = slot + SYNC_ROOM;
            if room > self.slots {
                format!(
                    "join at {:?} or later with .slots({room}) to State Sync",
                    Slot(slot)
                )
            } else {
                format!("join at {:?} or later to State Sync", Slot(slot))
            }
        };
        let mut fixes = Vec::new();
        if let Some(last) = (frozen + threshold).checked_sub(CHAIN_SYNC_MARGIN + 1)
            && last > frozen
        {
            fixes.push(format!(
                "join at {:?} or earlier to catch up by Chain Sync",
                Slot(last)
            ));
        }
        let need = threshold + SYNC_MARGIN + 1;
        if let Stores::Stale { .. } = stores
            && step.at.0 >= need
        {
            fixes.push(format!(
                "freeze its stores at {:?} or earlier",
                Slot(step.at.0 - need)
            ));
        }
        fixes.push(join_from(frozen + need));
        let other = match profile {
            SyncProfile::Default => SyncProfile::Small,
            SyncProfile::Small => SyncProfile::Default,
        };
        if self.sync.is_some() && catch_up(behind(step, stores), other) != CatchUp::Either {
            fixes.push(format!(
                "remove .sync_profile(..) to let the runner derive the {other} profile"
            ));
        }
        format!(
            "{step} is {} slots behind, from {CHAIN_SYNC_MARGIN} slots below to {SYNC_MARGIN} \
             slots above the {profile} sync profile's threshold of {threshold}: it may catch up by \
             Chain Sync or by State Sync, so neither its catch-up allowance nor its anchored \
             milestone is known; {}",
            behind(step, stores),
            fixes.join(", or ")
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CatchUp {
    ChainSync,
    Either,
    StateSync,
}

fn catch_up(behind: u64, profile: SyncProfile) -> CatchUp {
    let threshold = profile.live_to_statesync();
    if behind + CHAIN_SYNC_MARGIN < threshold {
        CatchUp::ChainSync
    } else if behind > threshold + SYNC_MARGIN {
        CatchUp::StateSync
    } else {
        CatchUp::Either
    }
}

fn behind(step: &Step, stores: Stores) -> u64 {
    step.at.0.saturating_sub(stores.frozen_at().0)
}

// the incarnations a restart or join starts: its own, up to the node's next one
fn incarnations(schedule: &[Step], start: &Step) -> Incarnations {
    let node = start.op.node();
    let starts: Vec<Slot> = schedule
        .iter()
        .filter(|step| {
            step.op.node() == node && matches!(step.op, Op::Restart { .. } | Op::Join { .. })
        })
        .map(|step| step.at)
        .collect();
    let from = starts.iter().filter(|at| **at <= start.at).count() as u32;
    let to = starts.iter().any(|at| *at > start.at).then_some(from + 1);
    Incarnations { from, to }
}

fn down_at(schedule: &[Step], node: u64, at: Time) -> Option<String> {
    let mut changes: Vec<(Time, Option<String>)> = Vec::new();
    for step in schedule.iter().filter(|step| step.op.node() == node) {
        let when = at_deadline(step.at.0);
        match step.op {
            Op::Crash { .. } => changes.push((when, Some(format!("it crashed at {:?}", step.at)))),
            Op::Restart { .. } => changes.push((when, None)),
            Op::Join { stores, .. } => {
                let frozen = match stores {
                    Stores::Empty => Time(0),
                    Stores::Stale { frozen_at } => at_deadline(frozen_at.0),
                };
                changes.push((frozen, Some(format!("it joins at {:?}", step.at))));
                changes.push((when, None));
            }
        }
    }
    changes.sort_by_key(|(when, _)| *when);
    changes
        .into_iter()
        .take_while(|(when, _)| *when <= at)
        .last()
        .and_then(|(_, down)| down)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SyncNeed {
    pub profile: SyncProfile,
    pub derived_reason: Option<String>,
    pub restarts: Vec<String>,
}

pub(crate) struct Outage<'a> {
    pub node: u64,
    pub down: Slot,
    pub restart: Option<(&'a Step, &'a Persist)>,
}

pub(crate) fn outages(schedule: &[Step]) -> Vec<Outage<'_>> {
    let mut outages: Vec<Outage<'_>> = Vec::new();
    for step in schedule {
        match &step.op {
            Op::Crash { node, .. } => outages.push(Outage {
                node: *node,
                down: step.at,
                restart: None,
            }),
            Op::Restart { node, persist } => {
                if let Some(outage) = outages
                    .iter_mut()
                    .rev()
                    .find(|outage| outage.node == *node && outage.restart.is_none())
                {
                    outage.restart = Some((step, persist));
                }
            }
            Op::Join { .. } => {}
        }
    }
    outages
}

fn sync_labels(schedule: &[Step], profile: SyncProfile) -> Vec<String> {
    let threshold = profile.live_to_statesync();
    let mut labels = Vec::new();
    for outage in outages(schedule) {
        let Some((step, persist)) = outage.restart else {
            continue;
        };
        let behind = match persist {
            Persist::Lost => step.at.0,
            Persist::Kept | Persist::LedgerLost | Persist::Torn { .. } => step.at.0 - outage.down.0,
        };
        let how = match catch_up(behind, profile) {
            CatchUp::ChainSync => continue,
            CatchUp::Either => {
                "within the margin of it: it may catch up by Chain Sync or by State Sync"
            }
            CatchUp::StateSync => {
                "it is expected to State Sync, and its scope runs at least to its anchor"
            }
        };
        labels.push(format!(
            "{step} is {behind} slots behind against the {profile} profile's threshold of \
             {threshold}: {how}"
        ));
    }
    for step in schedule {
        if let Op::Join { stores, .. } = step.op
            && catch_up(behind(step, stores), profile) == CatchUp::ChainSync
        {
            labels.push(format!(
                "{step} is {} slots behind, under the {profile} profile's threshold of \
                 {threshold}: a late start that catches up by Chain Sync, with no anchored \
                 milestone",
                behind(step, stores)
            ));
        }
    }
    labels
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Needs {
    pub question: Question,
    pub outcome: Outcome,
    pub nodes: u64,
    pub seed: u64,
    pub slots: u64,
    #[serde(serialize_with = "serialize_scheme")]
    pub scheme: Scheme,
    pub timing: TimingPreset,
    pub sync: SyncNeed,
    pub schedule: Vec<Step>,
    pub links: Vec<LinkLatency>,
    pub wire_rules: Vec<WireScope>,
    #[serde(serialize_with = "some_micros", rename = "jitter_us")]
    pub jitter: Option<Duration>,
    pub clock_offsets: Vec<ClockOffset>,
    pub clock_tail: Option<ClockTail>,
    pub injects: Vec<Inject>,
    pub byzantine: BTreeSet<u64>,
    pub sim_nodes: BTreeSet<u64>,
    pub scopes: Vec<Scope>,
    pub allow_emulated: BTreeSet<OpKind>,
    pub pin: Option<Backend>,
    pub sim_hatches: Vec<Hatch>,
    pub sim_parallel_check: bool,
}

impl Needs {
    pub fn delta(&self) -> Duration {
        self.timing.timing().delta.as_duration()
    }

    pub fn slot_interval(&self) -> Duration {
        self.timing.timing().slot_interval.as_duration()
    }

    pub fn run_end(&self) -> Time {
        let end = end_of(self.slots);
        self.clock_tail
            .as_ref()
            .map_or(end, |tail| end + tail.extension)
    }
}
