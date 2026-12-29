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
    ops::Range,
    sync::Arc,
    time::Duration,
};

use monad_mcp_common::spec::KeyPair as _;
use monad_mcp_node::{common::ValidatorData, config::SourceKind, da};
use monad_pq_api::{EpochHandle, NodeId, Slot, Timestamp, TimestampDelta, da::Scheme};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_net::{
    transport::{MAX_IN_FLIGHT, REASSEMBLY_TIMEOUT},
    wire::{MAX_FRAME_LEN, WireMessage},
};
use monad_pq_node::{
    config::Config,
    router::{Effect, NodeRouter, Router},
};
use monad_sim_swarm::{Network, Swarm};
use serde::{Serialize, Serializer};

use crate::{
    behavior::Behavior,
    configgen::{ConfigGen, ConfigTweak, SyncProfile, Timing, scheme_name},
    mover::frameable,
    offset::Offset,
    oracle::Safety,
    rules::{Action, FrameMatch, Hold, Match, Rule, Trigger},
    run_record::RunView,
    select::Backend,
    sim::{
        DelayRule, DropRule, NodeSpec, SLOTTED_KINDS, SimMessage, SimNode, WIRE_KINDS, cadence_of,
        wire_kind,
    },
    text::{list, nodes},
};
pub use crate::{
    needs::Needs,
    workload::{Target, Txs},
};

#[macro_export]
macro_rules! scenario {
    ($(#[$attr:meta])* fn $name:ident() $value:block $($rest:tt)*) => {
        $(#[$attr])*
        #[test]
        fn $name() {
            $crate::runner::run(|| $value)
        }
        $crate::scenario! { $($rest)* }
    };
    () => {};
}

pub(crate) fn slot_number<S: Serializer>(slot: &Slot, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(slot.0)
}

pub(crate) fn serialize_scheme<S: Serializer>(
    scheme: &Scheme,
    serializer: S,
) -> Result<S::Ok, S::Error> {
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

pub(crate) fn millis<S: Serializer>(delay: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u128(delay.as_millis())
}

fn micros<S: Serializer>(delay: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u128(delay.as_micros())
}

pub(crate) fn some_micros<S: Serializer>(
    delay: &Option<Duration>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match delay {
        Some(delay) => serializer.serialize_u128(delay.as_micros()),
        None => serializer.serialize_none(),
    }
}

pub fn f(nodes: u64) -> u64 {
    (nodes - 1) / 3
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
    pub(crate) fn kind(self) -> SourceKind {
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

    pub fn delta(self) -> Duration {
        self.timing().delta.as_duration()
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

impl PersistLog {
    pub(crate) fn file_name(self) -> &'static str {
        match self {
            Self::Cadence => "cadence.log",
            Self::ChainSync => "chain_sync.log",
            Self::Ledger => "ledger.log",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Storage {
    #[default]
    Memory,
    File,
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
pub(crate) enum Op {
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
    Delay,
    Hold,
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
pub(crate) struct Step {
    #[serde(serialize_with = "slot_number")]
    pub at: Slot,
    pub op: Op,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Change {
    Crash,
    Restart(Persist),
}

impl Step {
    pub(crate) fn changes(&self) -> Vec<(Slot, Change)> {
        let kept = || Change::Restart(Persist::Kept);
        match &self.op {
            Op::Crash { .. } => vec![(self.at, Change::Crash)],
            Op::Restart { persist, .. } => vec![(self.at, Change::Restart(persist.clone()))],
            Op::Join {
                stores: Stores::Empty,
                ..
            } => vec![(self.at, kept())],
            Op::Join {
                stores: Stores::Stale { frozen_at },
                ..
            } => vec![(*frozen_at, Change::Crash), (self.at, kept())],
        }
    }

    pub(crate) fn starts_down(&self) -> bool {
        matches!(
            self.op,
            Op::Join {
                stores: Stores::Empty,
                ..
            }
        )
    }
}

pub(crate) fn boots(schedule: &[Step]) -> BTreeMap<Trigger, Offset> {
    let nodes: BTreeSet<u64> = schedule.iter().map(|step| step.op.node()).collect();
    let mut boots = BTreeMap::new();
    for node in nodes {
        let changes = Lifecycle::of(schedule, node).changes;
        let restarts = changes
            .into_iter()
            .filter(|(_, change)| matches!(change, Change::Restart(_)));
        for (incarnation, (at, _)) in (1..).zip(restarts) {
            boots.insert(Trigger::Booted { node, incarnation }, at);
        }
    }
    boots
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Lifecycle {
    pub unborn: bool,
    pub changes: Vec<(Offset, Change)>,
}

impl Lifecycle {
    pub(crate) fn of(schedule: &[Step], node: u64) -> Self {
        let mut life = Self::default();
        for step in schedule.iter().filter(|step| step.op.node() == node) {
            life.unborn |= step.starts_down();
            for (slot, change) in step.changes() {
                life.changes.push((Offset::deadline(slot.0), change));
            }
        }
        life.changes.sort_by_key(|(at, _)| *at);
        life
    }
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
pub(crate) type Check = Box<dyn FnOnce(&RunView<'_>, &Needs)>;
pub(crate) type SimObserver = Box<dyn FnMut(Timestamp, &Effect<WireMessage>) + Send>;
pub(crate) type SimDropBuild = Box<dyn Fn(&Config) -> DropRule>;
pub(crate) type SimDelayBuild = Box<dyn Fn(&Config) -> DelayRule>;

#[derive(Default)]
pub(crate) struct SimHatches {
    pub network: Option<SimNetwork>,
    pub network_again: bool,
    pub nodes: Vec<(u64, SimNodeBuild)>,
    pub at: Vec<(Slot, SimAct)>,
    pub probes: Vec<(Slot, SimCheck)>,
    pub observers: Vec<(u64, SimObserver)>,
    pub drops: Vec<(WireScope, SimDropBuild)>,
    pub delays: Vec<(WireScope, SimDelayBuild)>,
    pub checks: Vec<SimCheck>,
}

const PAST_TTL_MARGIN: Duration = Duration::from_millis(100);
pub const PAST_TTL_EVERY: u64 = 16;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct LinkFault {
    pub delay: Duration,
    pub jitter: Duration,
    pub loss: f64,
    pub duplicate: f64,
}

const OPAQUE: &str = "a sim-only closure, not minimizable; activation not checked by the harness";

impl SimHatches {
    pub(crate) fn names(&self) -> Vec<Hatch> {
        let opaque = |name: String| Hatch {
            name,
            role: OPAQUE.to_owned(),
        };
        let mut names: Vec<Hatch> = self
            .network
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
        let drops = self.drops.iter().map(|(scope, _)| scope);
        names.extend(
            drops
                .chain(self.delays.iter().map(|(scope, _)| scope))
                .map(|scope| Hatch {
                    name: scope.rule.clone(),
                    role: scope.role.clone(),
                }),
        );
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
pub(crate) struct Hatch {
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
    Hold,
    Duplicate,
}

impl WireAction {
    pub(crate) fn past(self) -> &'static str {
        match self {
            Self::Drop => "dropped",
            Self::Delay => "delayed",
            Self::Hold => "held",
            Self::Duplicate => "duplicated",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct WireScope {
    pub rule: String,
    pub role: String,
    pub action: WireAction,
    pub nodes: BTreeSet<u64>,
    pub withholds: BTreeSet<u64>,
    pub window: Option<(u64, u64)>,
    #[serde(
        serialize_with = "some_micros",
        rename = "delay_us",
        skip_serializing_if = "Option::is_none"
    )]
    pub delay: Option<Duration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub held_to: Option<u64>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub kinds: BTreeSet<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frames: Option<FrameMatch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loss_per_million: Option<u32>,
    #[serde(
        serialize_with = "some_micros",
        rename = "jitter_us",
        skip_serializing_if = "Option::is_none"
    )]
    pub jitter: Option<Duration>,
    pub hatch: bool,
    #[serde(skip)]
    pub op: usize,
}

impl WireScope {
    pub(crate) fn released_by(&self, to: u64, slots: u64) -> u64 {
        let held = self.held_to.filter(|held| *held <= slots);
        held.map_or(to, |held| held.max(to))
    }

    fn typed(
        rule: String,
        role: String,
        action: WireAction,
        window: &Range<Slot>,
        nodes: BTreeSet<u64>,
    ) -> Self {
        Self {
            rule,
            role,
            action,
            nodes,
            withholds: BTreeSet::new(),
            window: Some((window.start.0, window.end.0)),
            delay: None,
            held_to: None,
            kinds: BTreeSet::new(),
            frames: None,
            loss_per_million: None,
            jitter: None,
            hatch: false,
            op: 0,
        }
    }

    fn hatch(action: WireAction, scoped: BTreeSet<u64>, window: Option<(u64, u64)>) -> Self {
        let (name, role, withholds) = match action {
            WireAction::Drop => (
                "drop",
                format!(
                    "a drop rule the harness applies only to messages from or to {}, and counts",
                    nodes(&scoped)
                ),
                scoped.clone(),
            ),
            WireAction::Delay | WireAction::Hold | WireAction::Duplicate => {
                let sends = match scoped.len() {
                    1 => "sends",
                    _ => "send",
                };
                let role = format!(
                    "a send delay the harness applies only to what {} {sends}, and counts; not a \
                     behavior, and not counted toward f",
                    nodes(&scoped)
                );
                ("delay", role, BTreeSet::new())
            }
        };
        let listed = list(&scoped);
        let rule = match window {
            None => format!(".sim_{name}([{listed}], ..)"),
            Some((from, to)) => format!(
                ".sim_{name}_during({:?}, {:?}, [{listed}], ..)",
                Slot(from),
                Slot(to)
            ),
        };
        Self {
            rule,
            role,
            action,
            nodes: scoped,
            withholds,
            window,
            delay: None,
            held_to: None,
            kinds: BTreeSet::new(),
            frames: None,
            loss_per_million: None,
            jitter: None,
            hatch: true,
            op: 0,
        }
    }
}

fn named(matcher: &Match) -> (BTreeSet<u64>, BTreeSet<u64>, BTreeSet<&'static str>) {
    (
        matcher.from.clone().unwrap_or_default(),
        matcher.to.clone().unwrap_or_default(),
        matcher.kinds.clone().unwrap_or_default(),
    )
}

impl fmt::Display for WireScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.rule)
    }
}

pub(crate) struct WireOp {
    pub scope: WireScope,
    pub rules: Vec<Rule>,
    pub refusals: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct LinkLatency {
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
#[serde(rename_all = "snake_case")]
pub enum GeoTable {
    PublicInternetEuNaHeavy,
    McpTestnet,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VoteSize {
    Wire,
    MlDsa44,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct GeoNet {
    pub table: GeoTable,
    #[serde(serialize_with = "micros", rename = "jitter_us")]
    pub jitter: Duration,
    pub uplink_bps: u64,
    pub vote_size: VoteSize,
}

impl fmt::Display for GeoNet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ".geo_network({self:?})")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Repeater {
    #[serde(serialize_with = "millis", rename = "interval_ms")]
    pub interval: Duration,
    #[serde(serialize_with = "millis", rename = "backoff_limit_ms")]
    pub backoff_limit: Duration,
}

impl fmt::Display for Repeater {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            ".repeater({:?}, {:?})",
            self.interval, self.backoff_limit
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ClockOffset {
    pub node: u64,
    #[serde(rename = "offset_ns")]
    pub offset: Offset,
}

impl fmt::Display for ClockOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ".clock_offset({}, {:?})", self.node, self.offset)
    }
}

#[derive(Clone, Debug)]
pub struct Injection {
    pub at: Offset,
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
pub(crate) struct Inject {
    #[serde(rename = "first_ns")]
    pub first: Offset,
    #[serde(rename = "last_ns")]
    pub last: Offset,
    pub kinds: BTreeMap<&'static str, u64>,
    pub to: BTreeSet<u64>,
    pub claimed: BTreeSet<u64>,
    pub own_id_claims: u64,
    pub spoofed: BTreeSet<u64>,
    pub signed_as: BTreeSet<u64>,
    pub signed_as_honest: BTreeSet<u64>,
    pub oversized: u64,
    #[serde(skip)]
    pub forged: BTreeMap<&'static str, BTreeMap<u64, BTreeSet<u64>>>,
}

impl Inject {
    pub(crate) fn of(
        injections: &[Injection],
        nodes: u64,
        byzantine: &BTreeSet<u64>,
    ) -> Option<Self> {
        let first = injections.iter().map(|injection| injection.at).min()?;
        let last = injections.iter().map(|injection| injection.at).max()?;
        let mut kinds: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut forged: BTreeMap<&'static str, BTreeMap<u64, BTreeSet<u64>>> = BTreeMap::new();
        for injection in injections {
            let kind = wire_kind(&injection.message);
            *kinds.entry(kind).or_default() += 1;
            if injection.taken_as_claimed(nodes)
                && injection.claimed < nodes
                && injection.claimed != injection.to
            {
                forged
                    .entry(kind)
                    .or_default()
                    .entry(injection.to)
                    .or_default()
                    .insert(injection.claimed);
            }
        }
        let own_id_claims = injections
            .iter()
            .filter(|injection| {
                injection.claimed == injection.to
                    && !matches!(injection.message, WireMessage::Tx(_))
            })
            .count() as u64;
        let signed_as: BTreeSet<u64> = injections
            .iter()
            .filter(|injection| injection.signed_by_claimed(nodes) == Some(true))
            .map(|injection| injection.claimed)
            .collect();
        let signed_as_honest = signed_as
            .iter()
            .filter(|node| **node < nodes && !byzantine.contains(node))
            .copied()
            .collect();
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
            signed_as,
            signed_as_honest,
            oversized: injections
                .iter()
                .filter(|injection| !frameable(&injection.message))
                .count() as u64,
            forged,
        })
    }

    pub(crate) fn frameable(&self) -> bool {
        self.oversized == 0
    }

    pub fn messages(&self) -> u64 {
        self.kinds.values().sum()
    }

    pub(crate) fn sender_check(&self, nodes: u64) -> Option<&'static str> {
        if self.claimed.iter().any(|claimed| *claimed >= nodes) {
            Some("a non-member's id")
        } else if self.own_id_claims > 0 {
            Some("the recipient's own id")
        } else {
            None
        }
    }

    pub(crate) fn slots(&self) -> (u64, u64) {
        (self.first.slot(), self.last.slot())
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FragmentAttack {
    Conflicting,
    CountMismatch,
    SpamPartials,
}

impl FragmentAttack {
    pub(crate) fn kills_as(self, forged: (u16, u8), honest: (u64, Option<u8>)) -> bool {
        let same_count = honest.0 == u64::from(forged.0);
        let same_kind = honest.1 == Some(forged.1);
        match self {
            Self::Conflicting => same_count && same_kind,
            Self::CountMismatch => !same_count && same_kind,
            Self::SpamPartials => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct InjectFragment {
    pub kind: FragmentAttack,
    pub claimed: u64,
    pub to: BTreeSet<u64>,
    #[serde(rename = "from_ns")]
    pub from: Offset,
    #[serde(rename = "until_ns")]
    pub until: Offset,
    pub ahead: u64,
    #[serde(serialize_with = "millis", rename = "refresh_ms")]
    pub refresh: Duration,
}

impl InjectFragment {
    pub(crate) fn ticks(&self) -> impl Iterator<Item = Offset> + '_ {
        std::iter::successors(Some(self.from), |at| Some(*at + self.refresh))
            .take_while(|at| *at < self.until)
    }

    pub(crate) fn slots(&self) -> (u64, u64) {
        (self.from.slot(), self.until.slot())
    }
}

impl fmt::Display for InjectFragment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            ".inject_fragment(FragmentAttack::{:?}, {}, [{}], {:?}..{:?}, {}, {:?})",
            self.kind,
            self.claimed,
            list(&self.to),
            self.from,
            self.until,
            self.ahead,
            self.refresh
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct DoubleVoteOp {
    pub node: u64,
    #[serde(serialize_with = "slot_number")]
    pub from: Slot,
}

impl fmt::Display for DoubleVoteOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ".double_vote({}, {:?})", self.node, self.from)
    }
}

pub struct Scenario {
    pub(crate) question: Question,
    pub(crate) outcome: Outcome,
    pub(crate) nodes: u64,
    pub(crate) seed: u64,
    pub(crate) repeat: u64,
    pub(crate) slots: u64,
    pub(crate) scheme: Option<Scheme>,
    pub(crate) timing: TimingPreset,
    pub(crate) repeater: Option<Repeater>,
    pub(crate) source: Source,
    pub(crate) node_sources: BTreeMap<u64, Source>,
    pub(crate) sync: Option<SyncProfile>,
    pub(crate) schedule: Vec<Step>,
    pub(crate) links: Vec<LinkLatency>,
    pub(crate) jitter: Option<Duration>,
    pub(crate) geo_networks: Vec<GeoNet>,
    pub(crate) clock_offsets: Vec<ClockOffset>,
    pub(crate) injections: Vec<Vec<Injection>>,
    pub(crate) fragment_injects: Vec<InjectFragment>,
    pub(crate) txs: Vec<Txs>,
    pub(crate) max_duplicate_commits: Option<u64>,
    pub(crate) judge_scoped_txs: bool,
    pub(crate) byzantine: BTreeSet<u64>,
    pub(crate) behaviors: Vec<(u64, Behavior)>,
    pub(crate) double_votes: Vec<DoubleVoteOp>,
    pub(crate) restart_hazards: BTreeSet<u64>,
    pub(crate) open_revotes: BTreeSet<u64>,
    pub(crate) node_configs: Vec<(u64, ConfigTweak)>,
    pub(crate) allow_emulated: BTreeSet<OpKind>,
    pub(crate) pin: Option<Backend>,
    pub(crate) storage: Storage,
    pub(crate) sim_sequential: bool,
    pub(crate) sim: SimHatches,
    pub(crate) wire: Vec<WireOp>,
    pub(crate) checks: Vec<Check>,
}

impl Scenario {
    pub fn new(question: Question, nodes: u64) -> Self {
        Self {
            question,
            outcome: Outcome::default(),
            nodes,
            seed: 0,
            repeat: 1,
            slots: 0,
            scheme: None,
            timing: TimingPreset::default(),
            repeater: None,
            source: Source::default(),
            node_sources: BTreeMap::new(),
            sync: None,
            schedule: Vec::new(),
            links: Vec::new(),
            jitter: None,
            geo_networks: Vec::new(),
            clock_offsets: Vec::new(),
            injections: Vec::new(),
            fragment_injects: Vec::new(),
            txs: Vec::new(),
            max_duplicate_commits: None,
            judge_scoped_txs: false,
            byzantine: BTreeSet::new(),
            behaviors: Vec::new(),
            double_votes: Vec::new(),
            restart_hazards: BTreeSet::new(),
            open_revotes: BTreeSet::new(),
            node_configs: Vec::new(),
            allow_emulated: BTreeSet::new(),
            pin: None,
            storage: Storage::default(),
            sim_sequential: false,
            sim: SimHatches::default(),
            wire: Vec::new(),
            checks: Vec::new(),
        }
    }

    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    pub fn repeat(mut self, reps: u64) -> Self {
        self.repeat = reps;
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

    pub fn repeater(mut self, interval: Duration, backoff_limit: Duration) -> Self {
        self.repeater = Some(Repeater {
            interval,
            backoff_limit,
        });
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

    pub fn geo_network(mut self, net: GeoNet) -> Self {
        self.geo_networks.push(net);
        self
    }

    pub fn clock_offset(mut self, node: u64, offset: Offset) -> Self {
        self.clock_offsets.push(ClockOffset { node, offset });
        self
    }

    pub fn inject(mut self, injections: impl IntoIterator<Item = Injection>) -> Self {
        self.injections.push(injections.into_iter().collect());
        self
    }

    pub fn inject_fragment(
        mut self,
        kind: FragmentAttack,
        claimed: u64,
        to: impl IntoIterator<Item = u64>,
        window: Range<Offset>,
        ahead: u64,
        refresh: Duration,
    ) -> Self {
        self.fragment_injects.push(InjectFragment {
            kind,
            claimed,
            to: to.into_iter().collect(),
            from: window.start,
            until: window.end,
            ahead,
            refresh,
        });
        self
    }

    pub fn txs(self, to: impl IntoIterator<Item = u64>, window: Range<Offset>, count: u64) -> Self {
        self.workload(Txs::new(Target::nodes(to), window, count))
    }

    pub fn workload(mut self, txs: Txs) -> Self {
        self.txs.push(txs);
        self
    }

    pub fn max_duplicate_commits(mut self, max: u64) -> Self {
        self.max_duplicate_commits = Some(max);
        self
    }

    pub fn judge_scoped_txs(mut self) -> Self {
        self.judge_scoped_txs = true;
        self
    }

    pub fn byzantine(mut self, node: u64) -> Self {
        self.byzantine.insert(node);
        self
    }

    pub fn behavior<R: Router<WireMessage> + Send + 'static>(
        mut self,
        node: u64,
        wrap: impl Fn(NodeRouter, &Config, &EpochHandle) -> R + Send + Sync + 'static,
    ) -> Self {
        self.behaviors.push((node, Behavior::new(wrap)));
        self
    }

    pub fn double_vote(mut self, node: u64, from: Slot) -> Self {
        self.double_votes.push(DoubleVoteOp { node, from });
        self
    }

    pub fn expect_restart_hazard(mut self, node: u64) -> Self {
        self.restart_hazards.insert(node);
        self
    }

    pub fn expect_open_revote(mut self, node: u64) -> Self {
        self.open_revotes.insert(node);
        self
    }

    pub fn node_config(
        mut self,
        node: u64,
        tweak: impl Fn(&mut Config) + Send + Sync + 'static,
    ) -> Self {
        self.node_configs.push((node, Arc::new(tweak)));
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
        self.sim.network_again |= self.sim.network.is_some();
        self.sim.network = Some(Box::new(network));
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
        let scope = WireScope::hatch(WireAction::Drop, nodes.into_iter().collect(), window);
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
        let scope = WireScope::hatch(WireAction::Delay, nodes.into_iter().collect(), window);
        self.sim.delays.push((scope, Box::new(delay)));
        self
    }

    pub fn partition<G: IntoIterator<Item = u64>>(
        self,
        window: Range<Slot>,
        groups: impl IntoIterator<Item = G>,
    ) -> Self {
        let groups: Vec<BTreeSet<u64>> = groups
            .into_iter()
            .map(|group| group.into_iter().collect())
            .collect();
        let listed = list(groups.iter().map(|group| format!("[{}]", list(group))));
        let name = format!(".partition({window:?}, [{listed}])");
        let named: BTreeSet<u64> = groups.iter().flatten().copied().collect();
        let mut refusals = Vec::new();
        if named.len() < groups.iter().map(BTreeSet::len).sum::<usize>() {
            refusals.push(format!("{name}: a node belongs to one group"));
        }
        if groups.iter().any(BTreeSet::is_empty) {
            refusals.push(format!("{name}: a group is empty"));
        }
        let rest: BTreeSet<u64> = (0..self.nodes)
            .filter(|node| !named.contains(node))
            .collect();
        if groups.len() > 1 && !rest.is_empty() {
            refusals.push(format!(
                "{name}: {} in no group; name every node, or one group to cut from the rest",
                nodes(&rest)
            ));
        }
        let sides: Vec<BTreeSet<u64>> = groups
            .into_iter()
            .chain([rest])
            .filter(|side| !side.is_empty())
            .collect();
        let sides = match sides.len() {
            0 | 1 => {
                refusals.push(format!("{name}: a partition needs two sides"));
                Vec::new()
            }
            _ => sides,
        };
        let role = format!(
            "drops every message between its {} sides; scopes every node and counts none toward f",
            sides.len()
        );
        let everyone = named.into_iter().chain(0..self.nodes).collect();
        let scope = WireScope::typed(name, role, WireAction::Drop, &window, everyone);
        self.cut(scope, window, sides, refusals)
    }

    pub fn isolate(self, window: Range<Slot>, node: u64) -> Self {
        let name = format!(".isolate({window:?}, {node})");
        let rest = (0..self.nodes).filter(|other| *other != node).collect();
        let role = format!(
            "drops every message to and from node {node}; scopes node {node} and counts none \
             toward f"
        );
        let sides = vec![BTreeSet::from([node]), rest];
        let scoped = BTreeSet::from([node]);
        let scope = WireScope::typed(name, role, WireAction::Drop, &window, scoped);
        self.cut(scope, window, sides, Vec::new())
    }

    fn cut(
        self,
        scope: WireScope,
        window: Range<Slot>,
        sides: Vec<BTreeSet<u64>>,
        refusals: Vec<String>,
    ) -> Self {
        let everyone: BTreeSet<u64> = sides.iter().flatten().copied().collect();
        let rules = sides
            .iter()
            .map(|side| Rule {
                name: scope.rule.clone(),
                window: window.clone(),
                matcher: Match::any()
                    .from(side.iter().copied())
                    .to(everyone.difference(side).copied()),
                action: Action::Drop,
            })
            .collect();
        self.wire_op(scope, rules, refusals)
    }

    pub fn drop_kind(
        self,
        window: Range<Slot>,
        from: impl IntoIterator<Item = u64>,
        to: impl IntoIterator<Item = u64>,
        kinds: impl IntoIterator<Item = &'static str>,
    ) -> Self {
        let matcher = Match::any().from(from).to(to).kinds(kinds);
        let (from, to, kinds) = named(&matcher);
        let name = format!(
            ".drop_kind({window:?}, [{}], [{}], {kinds:?})",
            list(&from),
            list(&to)
        );
        let role = format!(
            "drops {} messages from {} to {}; scopes them and counts the senders toward f",
            list(&kinds),
            nodes(&from),
            nodes(&to)
        );
        let scoped = from.union(&to).copied().collect();
        let mut scope = WireScope::typed(name, role, WireAction::Drop, &window, scoped);
        scope.withholds = from;
        self.single(scope, window, matcher, Action::Drop, Vec::new())
    }

    pub fn delay(
        self,
        window: Range<Slot>,
        from: impl IntoIterator<Item = u64>,
        to: impl IntoIterator<Item = u64>,
        kinds: impl IntoIterator<Item = &'static str>,
        by: Duration,
    ) -> Self {
        let matcher = Match::any().from(from).to(to).kinds(kinds);
        let (from, to, kinds) = named(&matcher);
        let name = format!(
            ".delay({window:?}, [{}], [{}], {kinds:?}, {by:?})",
            list(&from),
            list(&to)
        );
        let role = format!(
            "delays {} messages from {} to {} by {by:?}; scopes the senders, not counted toward f",
            list(&kinds),
            nodes(&from),
            nodes(&to)
        );
        let scope = WireScope::typed(name, role, WireAction::Delay, &window, from);
        self.single(scope, window, matcher, Action::Delay(by), Vec::new())
    }

    pub fn late_votes(self, window: Range<Slot>, node: u64, by: Duration) -> Self {
        let name = format!(".late_votes({window:?}, {node}, {by:?})");
        let role = format!(
            "delays node {node}'s own votes and path votes by {by:?}; scopes node {node}, not \
             counted toward f"
        );
        let matcher = Match::any().from([node]).kinds(["vote", "path-vote"]);
        let scoped = BTreeSet::from([node]);
        let scope = WireScope::typed(name, role, WireAction::Delay, &window, scoped);
        self.single(scope, window, matcher, Action::Delay(by), Vec::new())
    }

    pub fn link(
        self,
        window: Range<Slot>,
        from: impl IntoIterator<Item = u64>,
        to: impl IntoIterator<Item = u64>,
        link: LinkFault,
    ) -> Self {
        let matcher = Match::any().from(from).to(to);
        let (from, to, _) = named(&matcher);
        let name = format!(
            ".link({window:?}, [{}], [{}], {link:?})",
            list(&from),
            list(&to)
        );
        let LinkFault {
            delay,
            jitter,
            loss,
            duplicate,
        } = link;
        let mut refusals = Vec::new();
        let mut per_million = |what: &str, chance: f64| {
            let per_million = (chance.clamp(0.0, 1.0) * 1_000_000.0).round() as u32;
            if !(0.0..=1.0).contains(&chance) {
                refusals.push(format!("{name}: a {what} is a chance between 0 and 1"));
            } else if chance > 0.0 && per_million == 0 {
                refusals.push(format!(
                    "{name}: a {what} under one in a million rounds to none"
                ));
            }
            per_million
        };
        let (lost, duplicated) = (
            per_million("loss", loss),
            per_million("duplicate", duplicate),
        );
        if delay.is_zero() && jitter.is_zero() && loss == 0.0 && duplicate == 0.0 {
            refusals.push(format!(
                "{name}: a link with no delay, jitter, loss or duplicate changes nothing"
            ));
        }
        let (from_nodes, to_nodes) = (nodes(&from), nodes(&to));
        let mut ops = Vec::new();
        if !(delay.is_zero() && jitter.is_zero()) {
            let drawn = match jitter.is_zero() {
                true => String::new(),
                false => format!(" plus a per-transmission draw from the seed up to {jitter:?}"),
            };
            let role = format!(
                "delays every message from {from_nodes} to {to_nodes} by {delay:?}{drawn}; scopes \
                 the senders, not counted toward f"
            );
            let slowed = match jitter.is_zero() {
                true => Action::Delay(delay),
                false => Action::Jitter { delay, max: jitter },
            };
            let scope =
                WireScope::typed(name.clone(), role, WireAction::Delay, &window, from.clone());
            ops.push((scope, slowed));
        }
        if duplicated > 0 {
            let role = format!(
                "duplicates each message from {from_nodes} to {to_nodes} with chance {duplicate}, \
                 drawn per transmission from the seed (a resend draws again, every fragment of one \
                 transmission shares its draw); the copy goes out with the original, after any \
                 delay or hold; scopes the senders, not counted toward f"
            );
            let scope = WireScope::typed(
                name.clone(),
                role,
                WireAction::Duplicate,
                &window,
                from.clone(),
            );
            ops.push((
                scope,
                Action::Duplicate {
                    per_million: duplicated,
                },
            ));
        }
        if lost > 0 {
            let full = lost == 1_000_000;
            let counted = match full {
                true => "counts the senders toward f",
                false => "counts none toward f",
            };
            let role = format!(
                "loses each message from {from_nodes} to {to_nodes} with chance {loss}, drawn per \
                 transmission from the seed (a resend draws again, every fragment of one \
                 transmission shares its fate); scopes the senders and recipients and {counted}"
            );
            let scoped = from.union(&to).copied().collect();
            let mut scope = WireScope::typed(name.clone(), role, WireAction::Drop, &window, scoped);
            if full {
                scope.withholds = from;
            }
            ops.push((scope, Action::Loss { per_million: lost }));
        }
        if ops.is_empty() {
            let role = "changes nothing".to_owned();
            let scope = WireScope::typed(name, role, WireAction::Delay, &window, BTreeSet::new());
            return self.wire_op(scope, Vec::new(), refusals);
        }
        let first = self.wire.len();
        let mut scenario = ops.into_iter().fold(self, |scenario, (scope, action)| {
            let refusals = std::mem::take(&mut refusals);
            scenario.single(scope, window.clone(), matcher.clone(), action, refusals)
        });
        let op = scenario.wire[first].scope.op;
        for wire in &mut scenario.wire[first..] {
            wire.scope.op = op;
        }
        scenario
    }

    pub fn drop_last_fragment(self, window: Range<Slot>, victim: u64) -> Self {
        let name = format!(".drop_last_fragment({window:?}, {victim})");
        let role = format!(
            "drops the last fragment of every fragmented message to node {victim}, so none \
             reassembles; scopes node {victim} and counts none toward f"
        );
        let matcher = Match::any()
            .to([victim])
            .frame(FrameMatch::LastFragment { every: 1 });
        let scoped = BTreeSet::from([victim]);
        let scope = WireScope::typed(name, role, WireAction::Drop, &window, scoped);
        self.single(scope, window, matcher, Action::Drop, Vec::new())
    }

    pub fn delay_past_ttl(
        self,
        window: Range<Slot>,
        victim: u64,
        kinds: impl IntoIterator<Item = &'static str>,
    ) -> Self {
        let ttl = REASSEMBLY_TIMEOUT.as_duration();
        let by = ttl + PAST_TTL_MARGIN;
        let matcher = Match::any()
            .to([victim])
            .kinds(kinds)
            .frame(FrameMatch::LastFragment {
                every: PAST_TTL_EVERY,
            });
        let (_, _, kinds) = named(&matcher);
        let name = format!(".delay_past_ttl({window:?}, {victim}, {kinds:?})");
        let role = format!(
            "delays by {by:?} the last fragment of one in {PAST_TTL_EVERY} fragmented {} \
             messages to node {victim} (by msg_id), past the {ttl:?} reassembly timeout, so the \
             partial expires by the timeout; sparse so the receiver's in-flight cap \
             ({MAX_IN_FLIGHT} per sender) does not evict it first; scopes node {victim}, not \
             counted toward f",
            list(&kinds)
        );
        let scoped = BTreeSet::from([victim]);
        let scope = WireScope::typed(name, role, WireAction::Delay, &window, scoped);
        self.single(scope, window, matcher, Action::Delay(by), Vec::new())
    }

    pub fn mtu(self, window: Range<Slot>, limit: usize) -> Self {
        let name = format!(".mtu({window:?}, {limit})");
        let role = format!(
            "drops every frame longer than {limit} bytes on every link; scopes every node and \
             counts none toward f"
        );
        let mut refusals = Vec::new();
        if limit >= MAX_FRAME_LEN {
            refusals.push(format!(
                "{name}: no frame is longer than {MAX_FRAME_LEN} bytes, so it drops nothing"
            ));
        }
        let matcher = Match::any().frame(FrameMatch::LongerThan(limit));
        let everyone = (0..self.nodes).collect();
        let scope = WireScope::typed(name, role, WireAction::Drop, &window, everyone);
        self.single(scope, window, matcher, Action::Drop, refusals)
    }

    pub fn hold_until(self, window: Range<Slot>, matcher: Match, hold: Hold) -> Self {
        let Hold { until, after, cap } = hold;
        let (from, to, kinds) = named(&matcher);
        let (about, slots) = match &matcher.about {
            Some(about) => {
                let slots = format!("{}..{}", about.start.0, about.end.0);
                (format!(".about({slots})"), format!(" about slots {slots}"))
            }
            None => (String::new(), String::new()),
        };
        let name = format!(
            ".hold_until({window:?}, [{}], [{}], {kinds:?}{about}, {until:?}, {after:?}, {cap:?})",
            list(&from),
            list(&to)
        );
        let role = format!(
            "holds {} messages{slots} from {} to {} until {after:?} after {until:?}, or its cap \
             {cap:?}; scopes the senders, not counted toward f",
            list(&kinds),
            nodes(&from),
            nodes(&to)
        );
        let scope = WireScope::typed(name, role, WireAction::Hold, &window, from);
        self.single(scope, window, matcher, Action::Hold(hold), Vec::new())
    }

    fn single(
        self,
        scope: WireScope,
        window: Range<Slot>,
        matcher: Match,
        action: Action,
        refusals: Vec<String>,
    ) -> Self {
        let rule = Rule {
            name: scope.rule.clone(),
            window,
            matcher,
            action,
        };
        self.wire_op(scope, vec![rule], refusals)
    }

    pub fn rule(self, rule: Rule) -> Self {
        let everyone = || (0..self.nodes).collect::<BTreeSet<u64>>();
        let named = |nodes: &Option<BTreeSet<u64>>| nodes.clone().unwrap_or_else(everyone);
        let (from, to) = (named(&rule.matcher.from), named(&rule.matcher.to));
        let name = format!(".rule({:?})", rule.name);
        let (action, role) = match rule.action {
            Action::Drop => (
                WireAction::Drop,
                "drops what it matches; scopes its senders and recipients and counts the senders \
                 toward f",
            ),
            Action::Delay(_) | Action::Jitter { .. } => (
                WireAction::Delay,
                "delays what it matches; scopes its senders and recipients, not counted toward f",
            ),
            Action::Loss {
                per_million: 1_000_000,
            } => (
                WireAction::Drop,
                "loses all it matches; scopes its senders and recipients and counts the senders \
                 toward f",
            ),
            Action::Loss { .. } => (
                WireAction::Drop,
                "loses what it matches by a per-transmission draw from the seed; scopes its \
                 senders and recipients and counts none toward f",
            ),
            Action::Hold(_) => (
                WireAction::Hold,
                "holds what it matches until its trigger fires or its cap; scopes its senders and \
                 recipients, not counted toward f",
            ),
            Action::Duplicate { .. } => (
                WireAction::Duplicate,
                "duplicates what it matches by a per-transmission draw from the seed; scopes its \
                 senders and recipients, not counted toward f",
            ),
        };
        let scoped = from.union(&to).copied().collect();
        let mut scope = WireScope::typed(name, role.to_owned(), action, &rule.window, scoped);
        if let Action::Drop
        | Action::Loss {
            per_million: 1_000_000,
        } = rule.action
        {
            scope.withholds = from;
        }
        self.wire_op(scope, vec![rule], Vec::new())
    }

    fn wire_op(
        mut self,
        mut scope: WireScope,
        rules: Vec<Rule>,
        mut refusals: Vec<String>,
    ) -> Self {
        scope.delay = rules
            .iter()
            .filter_map(|rule| match rule.action {
                Action::Delay(by) | Action::Jitter { delay: by, .. } => Some(by),
                Action::Drop | Action::Hold(_) | Action::Loss { .. } | Action::Duplicate { .. } => {
                    None
                }
            })
            .min();
        scope.jitter = rules.iter().find_map(|rule| match rule.action {
            Action::Jitter { max, .. } => Some(max),
            Action::Drop
            | Action::Delay(_)
            | Action::Hold(_)
            | Action::Loss { .. }
            | Action::Duplicate { .. } => None,
        });
        scope.loss_per_million = rules.iter().find_map(|rule| match rule.action {
            Action::Loss { per_million } => Some(per_million),
            Action::Drop
            | Action::Delay(_)
            | Action::Hold(_)
            | Action::Jitter { .. }
            | Action::Duplicate { .. } => None,
        });
        scope.held_to = rules
            .iter()
            .filter_map(|rule| match rule.action {
                Action::Hold(Hold { cap, .. }) => Some(cap.slot() + 1),
                Action::Drop
                | Action::Delay(_)
                | Action::Loss { .. }
                | Action::Jitter { .. }
                | Action::Duplicate { .. } => None,
            })
            .max();
        scope.frames = rules.iter().find_map(|rule| rule.matcher.frame);
        scope.kinds = rules
            .iter()
            .flat_map(|rule| rule.matcher.kinds.iter().flatten())
            .copied()
            .collect();
        for rule in &rules {
            for refusal in self.rule_refusals(&scope, rule) {
                if !refusals.contains(&refusal) {
                    refusals.push(refusal);
                }
            }
        }
        scope.op = self.wire.last().map_or(0, |wire| wire.scope.op + 1);
        self.wire.push(WireOp {
            scope,
            rules,
            refusals,
        });
        self
    }

    fn rule_refusals(&self, scope: &WireScope, rule: &Rule) -> Vec<String> {
        let Match {
            from,
            to,
            kinds,
            about,
            ..
        } = &rule.matcher;
        let mut refusals = Vec::new();
        if let Action::Hold(_) = rule.action {
            let unnamed = [(from, "senders"), (to, "recipients")]
                .into_iter()
                .filter(|(nodes, _)| nodes.is_none())
                .map(|(_, what)| what)
                .chain(kinds.is_none().then_some("kinds"));
            refusals.extend(unnamed.map(|what| format!("{scope}: name its {what}")));
            if rule.matcher.frame.is_some() {
                refusals.push(format!("{scope}: a hold takes no frame matcher"));
            }
        }
        for (nodes, what) in [(from, "senders"), (to, "recipients")] {
            let Some(nodes) = nodes else {
                continue;
            };
            if nodes.is_empty() {
                refusals.push(format!("{scope}: name its {what}"));
            }
            if let Some(node) = nodes.iter().find(|node| **node >= self.nodes) {
                refusals.push(format!(
                    "{scope}: node {node} is out of range, node ids are 0..{}",
                    self.nodes
                ));
            }
        }
        if let Some(kinds) = kinds {
            if kinds.is_empty() {
                refusals.push(format!("{scope}: name its kinds"));
            }
            for kind in kinds.iter().filter(|kind| !WIRE_KINDS.contains(kind)) {
                refusals.push(format!(
                    "{scope}: {kind:?} is not a wire kind, which are {}",
                    list(WIRE_KINDS)
                ));
            }
        }
        if let Some(about) = about {
            if kinds
                .as_ref()
                .is_none_or(|kinds| !kinds.iter().all(|kind| SLOTTED_KINDS.contains(kind)))
            {
                refusals.push(format!(
                    "{scope}: a slot matcher on kinds that carry no slot; name Cadence kinds"
                ));
            }
            if about.is_empty() {
                refusals.push(format!("{scope}: an empty slot range matches nothing"));
            }
        }
        if matches!(
            rule.action,
            Action::Delay(Duration::ZERO)
                | Action::Jitter {
                    delay: Duration::ZERO,
                    max: Duration::ZERO
                }
        ) {
            refusals.push(format!("{scope}: a zero delay changes nothing"));
        }
        if let Some(FrameMatch::LastFragment { every: 0 }) = rule.matcher.frame {
            refusals.push(format!("{scope}: a last-fragment matcher takes every >= 1"));
        }
        let chance = match rule.action {
            Action::Loss { per_million } => Some(("loss", per_million)),
            Action::Duplicate { per_million } => Some(("duplicate", per_million)),
            Action::Drop | Action::Delay(_) | Action::Hold(_) | Action::Jitter { .. } => None,
        };
        if let Some((what, per_million)) = chance
            && !(1..=1_000_000).contains(&per_million)
        {
            refusals.push(format!(
                "{scope}: a {what} is between 1 and 1000000 per million, not {per_million}"
            ));
        }
        if let Action::Hold(Hold { cap, .. }) = rule.action
            && cap <= Offset::deadline(rule.window.start.0)
        {
            refusals.push(format!(
                "{scope}: its cap {cap:?} falls before its window opens at slot {}",
                rule.window.start.0
            ));
        }
        refusals
    }

    pub fn sim_check(mut self, check: impl FnOnce(&Swarm<SimNode>, &Needs) + 'static) -> Self {
        self.sim.checks.push(Box::new(check));
        self
    }

    pub fn check(mut self, check: impl FnOnce(&RunView<'_>, &Needs) + 'static) -> Self {
        self.checks.push(Box::new(check));
        self
    }

    pub fn storage(mut self, storage: Storage) -> Self {
        self.storage = storage;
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

    pub(crate) fn config_gen(&self, needs: &Needs) -> ConfigGen {
        self.node_configs
            .iter()
            .fold(needs.config_gen(), |generator, (node, tweak)| {
                generator.node_config(*node, Arc::clone(tweak))
            })
    }

    pub(crate) fn take_checks(&mut self) -> Vec<Check> {
        std::mem::take(&mut self.checks)
    }

    pub(crate) fn wire_ops(&self) -> &[WireOp] {
        &self.wire
    }

    pub(crate) fn take_sim_hatches(&mut self) -> SimHatches {
        std::mem::take(&mut self.sim)
    }

    pub(crate) fn injections(&self) -> &[Vec<Injection>] {
        &self.injections
    }
}
