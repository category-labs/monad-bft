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
use monad_mcp_ledger::{Hash, Tx};
use monad_mcp_node::{common::ValidatorData, config::SourceKind, da};
use monad_pq_api::{EpochHandle, NodeId, Slot, Timestamp, TimestampDelta, da::Scheme};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_net::wire::WireMessage;
use monad_pq_node::{
    config::Config,
    router::{Effect, NodeRouter, Router},
};
use monad_sim_swarm::{Network, Swarm};
use serde::{Serialize, Serializer};

pub use crate::needs::Needs;
use crate::{
    behavior::Behavior,
    configgen::{ConfigGen, ConfigTweak, SyncProfile, Timing, scheme_name},
    mover::frameable,
    offset::Offset,
    oracle::Safety,
    run_record::RunView,
    select::Backend,
    sim::{DelayRule, DropRule, NodeSpec, SimMessage, SimNode, cadence_of, wire_kind},
    text::{list, nodes},
};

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

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Lifecycle {
    pub unborn: bool,
    pub changes: Vec<(Offset, Change)>,
}

impl Lifecycle {
    pub(crate) fn of(needs: &Needs, node: u64) -> Self {
        let mut life = Self::default();
        for step in needs.schedule.iter().filter(|step| step.op.node() == node) {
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
pub(crate) enum WireAction {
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
pub(crate) struct WireScope {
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Txs {
    pub to: BTreeSet<u64>,
    #[serde(rename = "from_ns")]
    pub from: Offset,
    #[serde(rename = "until_ns")]
    pub until: Offset,
    pub count: u64,
}

impl Txs {
    pub(crate) fn sends(&self, op: usize) -> impl Iterator<Item = (Offset, u64, Tx)> + '_ {
        let targets: Vec<u64> = self.to.iter().copied().collect();
        let span = self.until.as_nanos() - self.from.as_nanos();
        let mut sender = [0x7a; 20];
        sender[..8].copy_from_slice(&(op as u64).to_be_bytes());
        (0..self.count).map(move |i| {
            let at = self.from.as_nanos() + span * i128::from(i) / i128::from(self.count);
            let tx = Tx {
                sender,
                nonce: i,
                payload: format!("pq-harness txs {op} {i}").into_bytes().into(),
                sent_at_ns: 0,
                rpc_received_at_ns: 0,
                mempool_admitted_at_ns: 0,
            };
            let to = targets[usize::try_from(i).expect("an index") % targets.len()];
            (Offset::from_nanos(at), to, tx)
        })
    }

    pub(crate) fn hashes(&self, op: usize) -> impl Iterator<Item = Hash> + '_ {
        self.sends(op).map(|(.., tx)| tx.hash())
    }
}

impl fmt::Display for Txs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            ".txs([{}], {:?}..{:?}, {})",
            list(&self.to),
            self.from,
            self.until,
            self.count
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
    pub(crate) slots: u64,
    pub(crate) scheme: Option<Scheme>,
    pub(crate) timing: TimingPreset,
    pub(crate) source: Source,
    pub(crate) node_sources: BTreeMap<u64, Source>,
    pub(crate) sync: Option<SyncProfile>,
    pub(crate) schedule: Vec<Step>,
    pub(crate) links: Vec<LinkLatency>,
    pub(crate) jitter: Option<Duration>,
    pub(crate) clock_offsets: Vec<ClockOffset>,
    pub(crate) injections: Vec<Vec<Injection>>,
    pub(crate) fragment_injects: Vec<InjectFragment>,
    pub(crate) txs: Vec<Txs>,
    pub(crate) byzantine: BTreeSet<u64>,
    pub(crate) behaviors: Vec<(u64, Behavior)>,
    pub(crate) double_votes: Vec<DoubleVoteOp>,
    pub(crate) restart_hazards: BTreeSet<u64>,
    pub(crate) node_configs: Vec<(u64, ConfigTweak)>,
    pub(crate) allow_emulated: BTreeSet<OpKind>,
    pub(crate) pin: Option<Backend>,
    pub(crate) storage: Storage,
    pub(crate) sim_sequential: bool,
    pub(crate) sim: SimHatches,
    pub(crate) checks: Vec<Check>,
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
            fragment_injects: Vec::new(),
            txs: Vec::new(),
            byzantine: BTreeSet::new(),
            behaviors: Vec::new(),
            double_votes: Vec::new(),
            restart_hazards: BTreeSet::new(),
            node_configs: Vec::new(),
            allow_emulated: BTreeSet::new(),
            pin: None,
            storage: Storage::default(),
            sim_sequential: false,
            sim: SimHatches::default(),
            checks: Vec::new(),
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

    pub fn txs(
        mut self,
        to: impl IntoIterator<Item = u64>,
        window: Range<Offset>,
        count: u64,
    ) -> Self {
        self.txs.push(Txs {
            to: to.into_iter().collect(),
            from: window.start,
            until: window.end,
            count,
        });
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

    pub(crate) fn take_sim_hatches(&mut self) -> SimHatches {
        std::mem::take(&mut self.sim)
    }

    pub(crate) fn injections(&self) -> &[Vec<Injection>] {
        &self.injections
    }
}
