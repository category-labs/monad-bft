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
    env,
    ffi::OsString,
    fmt, fs,
    path::PathBuf,
    thread,
    time::Duration,
};

use monad_pq_api::da::Scheme;
use monad_pq_net::transport::{MAX_BYTES_PER_SENDER, MAX_IN_FLIGHT};
use serde::Serialize;

use crate::{
    admission::{self, AdmissionDir},
    configgen::{SIM_SCHEME_ENV, needs_hollow, parse_scheme, scheme_name, scheme_spellings},
    cross::CROSS_ENV,
    inprocess::INBOUND_QUEUE,
    mux::FRAGMENTED_KINDS,
    needs::{CLOCK_TAIL_DELTAS, outages},
    offset::Offset,
    rules::{FrameMatch, TIMER_RESOLUTION},
    scenario::{
        FragmentAttack, Inject, InjectFragment, Loses, Needs, Op, OpKind, Outcome, Persist,
        Question, Storage, Target, TimingPreset, Txs, WireAction, WireScope,
    },
    sim::{LATENCY, parallel_check_threads},
    text::{declared_byzantine, list, nodes},
    udp::POLL,
};

const MEASURED: &str = concat!(
    admission::provisional!(),
    ": clean 30-slot runs, release build, tmpfs, sim timing preset"
);
const UDP_HOLD: &str = "the mux sends a fired hold's datagrams one at a time, so a large \
                        release can go out late; each run gates its own release lateness";
const PAST_WIRE_RULES: &str = "; sent by the harness past the wire rules: a partition, isolate or \
                               link rule does not act on it";

struct Limits {
    max_nodes: u64,
    timing_faithful_nodes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Backend {
    Sim,
    InProcess,
    Udp,
}

fn is_hollow(scheme: Scheme) -> bool {
    match scheme {
        #[cfg(feature = "hollow")]
        Scheme::D33HollowSecp | Scheme::D33HollowLeanSig => true,
        _ => false,
    }
}

impl Backend {
    const CHEAPEST_FIRST: [Self; 3] = [Self::Sim, Self::InProcess, Self::Udp];

    fn serves(self, question: Question) -> bool {
        match question {
            Question::Protocol => true,
            Question::Runtime => self != Self::Sim,
            Question::Operations => self == Self::Udp,
        }
    }

    fn limits(self) -> Option<Limits> {
        match self {
            Self::Sim => None,
            Self::InProcess => Some(Limits {
                max_nodes: 96,
                timing_faithful_nodes: 80,
            }),
            Self::Udp => Some(Limits {
                max_nodes: 40,
                timing_faithful_nodes: 32,
            }),
        }
    }

    fn model(self) -> &'static str {
        match self {
            Self::Sim => {
                "no transport (whole messages: no frames, fragments or sender check), \
                 compute cost not modelled, virtual time"
            }
            Self::InProcess => "no kernel buffers, compute shared by every node",
            Self::Udp => "real processes and sockets through the mux",
        }
    }

    fn op_label(self, op: &Op, storage: Storage) -> Label {
        match (self, op) {
            (Self::Udp, Op::Crash { .. }) => Label::Native,
            (
                _,
                Op::Crash {
                    loses: Loses::Memory,
                    ..
                },
            ) => Label::Native,
            (
                Self::Sim,
                Op::Crash {
                    loses: Loses::QueuedWrites,
                    ..
                },
            ) => Label::Unsupported("the sim has no ledger writer queue"),
            (
                Self::InProcess,
                Op::Crash {
                    loses: Loses::QueuedWrites,
                    ..
                },
            ) => Label::Emulated("the ledger writer finishes the block in hand"),
            (
                Self::Sim | Self::InProcess,
                Op::Crash {
                    loses: Loses::Fds, ..
                },
            ) => Label::Unsupported("the node is no process of its own"),
            (
                Self::Sim,
                Op::Restart {
                    persist: Persist::Torn { .. },
                    ..
                },
            ) if storage == Storage::Memory => Label::Unsupported(
                "the sim's stores are in memory, with no log tail to tear: run it on \
                 .storage(Storage::File)",
            ),
            (_, Op::Restart { .. }) => Label::Native,
            (_, Op::Join { .. }) => Label::Native,
        }
    }

    fn op_detail(self, op: &Op) -> Option<String> {
        match (self, op) {
            (
                _,
                Op::Restart {
                    persist: Persist::LedgerLost,
                    ..
                },
            ) => Some("only the Ledger persist log is lost; [ledger].dir is kept".to_owned()),
            (
                Self::InProcess,
                Op::Restart {
                    persist: Persist::Kept,
                    ..
                },
            ) => Some(
                "the old incarnation's ledger writer is crashed and joined before the new one \
                 boots over the same dirs"
                    .to_owned(),
            ),
            (
                Self::InProcess,
                Op::Restart {
                    persist: Persist::Lost,
                    ..
                },
            ) => Some(
                "the old incarnation's ledger writer is crashed and joined, then its persist logs \
                 are removed; [ledger].dir is kept"
                    .to_owned(),
            ),
            (
                Self::InProcess,
                Op::Crash {
                    loses: Loses::Memory,
                    ..
                },
            ) => Some(
                "the ledger writer's crash token fires on every crash, so it loses queued ledger \
                 writes too"
                    .to_owned(),
            ),
            (
                Self::Udp,
                Op::Crash {
                    loses: Loses::Memory,
                    ..
                },
            ) => Some(
                "SIGKILL after the mux unbinds it; the process kill also loses its queued ledger \
                 writes and fds"
                    .to_owned(),
            ),
            (Self::Udp, Op::Crash { .. }) => Some(
                "SIGKILL after the mux unbinds it: memory, queued ledger writes and fds go with \
                 the process"
                    .to_owned(),
            ),
            (
                Self::Udp,
                Op::Restart {
                    persist: Persist::Kept,
                    ..
                },
            ) => Some(
                "the old child is SIGKILLed and reaped, then a new child process boots over the \
                 same dirs, spawned from the test thread"
                    .to_owned(),
            ),
            (
                Self::Udp,
                Op::Restart {
                    persist: Persist::Lost,
                    ..
                },
            ) => Some(
                "the old child is SIGKILLed and reaped, then its persist logs are removed and a \
                 new child process boots, spawned from the test thread; [ledger].dir is kept"
                    .to_owned(),
            ),
            (
                _,
                Op::Restart {
                    persist: Persist::Torn { .. },
                    ..
                },
            ) => Some(
                "synthesized: each named log is cut inside its first record after the last sync \
                 marker, or, with no unsynced record, a partial record is appended; it takes \
                 effect when the node drops it as a torn tail at boot"
                    .to_owned(),
            ),
            _ => None,
        }
    }

    fn link_label(self) -> Label {
        match self {
            Self::Sim => Label::Native,
            Self::InProcess | Self::Udp => Label::Unsupported(
                "a whole-network latency or jitter is the sim's network model; a .link delay of \
                 at least the timer resolution runs on every backend",
            ),
        }
    }

    fn geo_label(self) -> Label {
        match self {
            Self::Sim => Label::Native,
            Self::InProcess | Self::Udp => Label::Unsupported(
                "a geographic network with a bounded uplink is the sim's network model",
            ),
        }
    }

    fn clock_label(self) -> Label {
        match self {
            Self::Sim => Label::Native,
            Self::InProcess | Self::Udp => Label::Unsupported(
                "a skewed clock needs a clock seam this backend does not have yet",
            ),
        }
    }

    fn fragment_label(self, kind: FragmentAttack) -> Label {
        match (self, kind) {
            (Self::Sim, FragmentAttack::SpamPartials) => Label::Unsupported(
                "needs honest partials in flight; the sim delivers a message's frames at once \
                 (UDP)",
            ),
            (Self::InProcess, FragmentAttack::SpamPartials) => Label::Unsupported(
                "needs honest partials in flight; the hub hands a message's frames to the \
                 victim's port in one burst, open only between two of its polls (UDP)",
            ),
            (Self::Sim | Self::InProcess, _) => Label::Native,
            (Self::Udp, _) => Label::Unsupported(
                "activation needs per-id reassembly outcomes from the hosted child, whose \
                 transport reassembles out of the harness's sight",
            ),
        }
    }

    fn txs_detail(self, txs: &Txs) -> String {
        let to = match &txs.target {
            Target::Nodes(targets) => format!("to {} in turn", nodes(targets)),
            Target::Random => "each to a node drawn from the seed".to_owned(),
            Target::RpcLike => "each to the node the rpc's choose_leader picks (mirrored: the \
                                most tenured proposer one lead ahead)"
                .to_owned(),
        };
        let resent = match txs.resend {
            Some(resend) => format!(
                ", each sent again {} times {:?} apart to the next target",
                resend.times, resend.after
            ),
            None => String::new(),
        };
        let stranded = match self {
            Self::Udp => {
                "; stranded per target is unsupported on UDP (a child reports no forwards)"
            }
            Self::Sim | Self::InProcess => "",
        };
        format!(
            "{} client txs as Tx messages {to}, evenly over the window{resent}, each claiming its \
             recipient's own id (the rpc's self-send case); judged by tx-committed, duplicate \
             commits counted{stranded}",
            txs.count
        )
    }

    fn inject_label(self, inject: &Inject) -> Label {
        match self {
            Self::InProcess | Self::Udp if !inject.frameable() => Label::Unsupported(
                "a message over the transport's largest message cannot be framed on this backend",
            ),
            _ => Label::Native,
        }
    }

    fn wire_label(self, scope: &WireScope) -> Label {
        let sub_timer = scope.delay.is_some_and(|by| by < TIMER_RESOLUTION);
        let unanchored = scope.jitter.is_some() && scope.delay == Some(Duration::ZERO);
        match (self, scope.action) {
            (Self::Sim, _) => Label::Native,
            (Self::InProcess | Self::Udp, _) if unanchored => Label::Unsupported(
                "a jitter with no base delay draws delays under the timer resolution, which \
                 cannot be released on time",
            ),
            (Self::InProcess, _) if sub_timer => Label::Unsupported(
                "a delay under the hub's timer resolution cannot be released on time",
            ),
            (Self::Udp, _)
                if scope
                    .kinds
                    .iter()
                    .any(|kind| FRAGMENTED_KINDS.contains(kind)) =>
            {
                Label::Unsupported(
                    "a kind matcher naming proposal-resp, metablock-resp or state-resp: they \
                     arrive on UDP as fragments the mux sees only by family",
                )
            }
            (Self::InProcess, _) | (Self::Udp, WireAction::Drop | WireAction::Duplicate) => {
                Label::Native
            }
            (Self::Udp, _) if sub_timer => Label::Unsupported(
                "a delay under the mux's timer resolution cannot be released on time",
            ),
            (Self::Udp, WireAction::Delay) => Label::Native,
            (Self::Udp, WireAction::Hold) => Label::Emulated(UDP_HOLD),
        }
    }

    fn wire_detail(self, scope: &WireScope) -> String {
        let detail = self.action_detail(scope);
        let reader = match self {
            Self::Sim => {
                "the rule turns on the sim transport, so each message is framed and each of its \
                 frames judged on its own: a message whose frames meet different fates arrives \
                 in parts"
            }
            Self::InProcess | Self::Udp => {
                "each datagram is judged by its length and fragment header alone"
            }
        };
        match scope.frames {
            Some(_) => format!("{detail}; {reader}"),
            None => detail,
        }
    }

    fn action_detail(self, scope: &WireScope) -> String {
        match (self, scope.action) {
            (Self::InProcess, WireAction::Delay) => format!(
                "{}; the hub holds each delayed datagram and one release thread, on a \
                 {TIMER_RESOLUTION:?} timer, hands it to the recipient's queue when due; a \
                 recipient down by then loses it; {}",
                scope.role,
                in_process_release()
            ),
            (Self::InProcess, WireAction::Hold) => format!(
                "{}; the hub keeps each held datagram until the node's boot fires the trigger, \
                 seen at once from the node thread, or the cap; its release thread then hands it \
                 to the recipient's queue, and a recipient down by then loses it; {}",
                scope.role,
                in_process_release()
            ),
            (Self::Udp, _) => format!(
                "{}; the mux judges each datagram as it arrives, after recording any vote in it \
                 as sent; every fragment of one message to one recipient is judged at its first \
                 fragment's time, so all share its window, while a frame rule (.mtu, \
                 .drop_last_fragment, .delay_past_ttl) still judges each fragment; a fragment of a Cadence, chain-sync or state-sync message shows only \
                 its family (cadence-fragment, chain-sync-fragment, state-sync-fragment): a \
                 kind matcher naming proposal-resp, metablock-resp or state-resp is refused, and \
                 one naming another of their kinds makes the run inconclusive when a fragment it \
                 would have matched on sender, recipient and window arrives{}",
                scope.role,
                match scope.action {
                    WireAction::Delay => format!(
                        "; one mux release thread, on a {TIMER_RESOLUTION:?} timer, forwards each \
                         delayed datagram when due, one at a time, so a burst due together \
                         (fragments, a pre-up flush) is judged by the run's lateness gate; it \
                         sends outside the mux's lock, so a recipient restarting in that \
                         microsecond loses the datagram"
                    ),
                    WireAction::Hold => format!(
                        "; a held datagram waits until the mux binds the restarted child's ready \
                         address (up to the supervisor's {POLL:?} poll after the child is ready), \
                         which fires the trigger, or the cap; the mux's release thread \
                         then sends it on a {TIMER_RESOLUTION:?} timer, outside the mux's lock, \
                         and a recipient down (or restarting in that microsecond) loses it"
                    ),
                    WireAction::Drop | WireAction::Duplicate => String::new(),
                }
            ),
            (Self::Sim, WireAction::Hold) => format!(
                "{}; the trigger is the restart's scheduled time, so the release is \
                 deterministic and the parallel run keeps it",
                scope.role
            ),
            _ => scope.role.clone(),
        }
    }

    fn typed(self, needs: &Needs) -> Vec<NamedLabel> {
        let named = |op: &dyn fmt::Display, label| NamedLabel {
            op: op.to_string(),
            label,
            detail: None,
        };
        let mut labels: Vec<NamedLabel> = needs
            .links
            .iter()
            .map(|link| named(link, self.link_label()))
            .collect();
        if let Some(max) = needs.jitter {
            labels.push(named(&format!(".jitter({max:?})"), self.link_label()));
        }
        if let Some(net) = &needs.geo_network {
            labels.push(named(net, self.geo_label()));
        }
        labels.extend(
            needs
                .clock_offsets
                .iter()
                .map(|offset| named(offset, self.clock_label())),
        );
        labels.extend(
            needs
                .wire_rules
                .iter()
                .filter(|scope| !scope.hatch)
                .map(|scope| NamedLabel {
                    op: scope.rule.clone(),
                    label: self.wire_label(scope),
                    detail: Some(self.wire_detail(scope)),
                }),
        );
        labels.extend(needs.injects.iter().map(|inject| {
            let checked = match inject.sender_check(needs.nodes) {
                Some(_) => "; the receiving transport's sender check decides what reaches the node",
                None => "",
            };
            let observed = match self {
                Self::Udp => format!(
                    "; on UDP {} run their transport behind an observing relay in the child, which \
                     counts as accepted the first message from a claimed sender equal to one of \
                     its pending injections due by then, earliest first across ops, so a \
                     byte-identical honest message can be counted in its place; accepted is \
                     unknown for an op whose target crashed or did not stop cleanly",
                    nodes(&inject.to)
                ),
                Self::Sim | Self::InProcess => String::new(),
            };
            NamedLabel {
                op: inject.to_string(),
                label: self.inject_label(inject),
                detail: Some(format!(
                    "{}{checked}{observed}{}",
                    inject.summary(),
                    past_wire_rules(needs)
                )),
            }
        }));
        labels.extend(needs.fragment_injects.iter().map(|inject| NamedLabel {
            op: inject.to_string(),
            label: self.fragment_label(inject.kind),
            detail: Some(format!(
                "{}{}",
                fragment_detail(inject),
                past_wire_rules(needs)
            )),
        }));
        labels.extend(needs.txs.iter().map(|txs| NamedLabel {
            op: txs.to_string(),
            label: Label::Native,
            detail: Some(format!(
                "{}{}",
                self.txs_detail(txs),
                past_wire_rules(needs)
            )),
        }));
        labels.extend((0..needs.checks).map(|_| {
            NamedLabel {
            op: ".check(..)".to_owned(),
            label: Label::Native,
            detail: Some(
                "an author check, read-only over the run's records after judging, on whichever \
                 backend ran; it changes nothing in the run"
                    .to_owned(),
            ),
        }
        }));
        labels.extend(needs.behaviors.iter().map(|node| NamedLabel {
            op: format!(".behavior({node}, ..)"),
            label: Label::Native,
            detail: Some(format!(
                "node {node} is byzantine: counted toward f, scoped for the whole run, out of the \
                 clock quorum and left out of the safety oracles; what its router does is not \
                 checked by the harness"
            )),
        }));
        labels.extend(needs.double_votes.iter().map(|op| NamedLabel {
            op: op.to_string(),
            label: Label::Native,
            detail: Some(format!(
                "node {node} sends a second, different Cadence vote (entries flipped), signed \
                 with its own key, for the first slot at or after {from} it votes in, once per \
                 incarnation; counted toward f but not byzantine, so the safety oracles judge it; it stays in the \
                 clock quorum and scopes nothing; activation: double votes it emitted",
                node = op.node,
                from = op.from.0
            )),
        }));
        labels.extend(needs.restart_hazards.iter().map(|node| NamedLabel {
            op: format!(".expect_restart_hazard({node})"),
            label: Label::Native,
            detail: Some(format!(
                "a declared milestone: after each restart of node {node} that keeps its persist, \
                 the new incarnation must have been eligible to vote again at or below its last \
                 vote before the restart, or the run is vacuous; eligible = it sent a vote, not a \
                 finalized message, at or below that slot, or a slot it voted on was above the \
                 highest slot final at any correct node when it booted; the hazard is a vote that \
                 differs from one its persist holds under the same key; judged from the \
                 harness's own-vote, boot and finalization records"
            )),
        }));
        labels.extend(needs.open_revotes.iter().map(|node| NamedLabel {
            op: format!(".expect_open_revote({node})"),
            label: Label::Native,
            detail: Some(format!(
                "a declared milestone: after each restart of node {node}, the new incarnation \
                 must have re-voted under a vote key it voted on before while that slot was \
                 still open at a peer, or the run is vacuous; over lost persist only a vote that \
                 differs counts, over kept persist a replay counts too; judged from the \
                 harness's own-vote, boot and finalization records"
            )),
        }));
        labels.extend(needs.node_configs.iter().map(|node| {
            let judged = match needs.byzantine.contains(node) {
                true => "it is byzantine, so the safety oracles leave it out",
                false => "the safety oracles still judge it as correct",
            };
            NamedLabel {
                op: format!(".node_config({node}, ..)"),
                label: Label::Native,
                detail: Some(format!(
                    "an opaque change to node {node}'s config, not checked by the harness and \
                     not seen by its needs analysis; node {node} counts as a suspect toward f, it \
                     scopes nothing, and {judged}"
                )),
            }
        }));
        labels
    }

    fn labels(self, needs: &Needs) -> Vec<NamedLabel> {
        let ops = needs.schedule.iter().map(|step| NamedLabel {
            op: step.to_string(),
            label: self.op_label(&step.op, needs.storage),
            detail: self.op_detail(&step.op),
        });
        ops.chain(self.typed(needs)).collect()
    }

    fn unmet(self, needs: &Needs) -> Vec<String> {
        let mut unmet = Vec::new();
        if let Some(pin) = needs.pin.filter(|pin| *pin != self) {
            unmet.push(format!("the scenario is pinned to {pin}"));
        }
        if !self.serves(needs.question) {
            unmet.push(format!(
                "does not serve {} {} question",
                article(needs.question),
                needs.question
            ));
        }
        if self == Self::Udp && needs.question == Question::Operations {
            unmet.push(
                "an operations question needs the stock binary, which the UDP backend does not \
                 run yet"
                    .to_owned(),
            );
        }
        if let Some(limits) = self.limits()
            && needs.nodes > limits.max_nodes
        {
            unmet.push(format!(
                "n = {} is above the {self} ceiling of {} ({MEASURED})",
                needs.nodes, limits.max_nodes
            ));
        }
        if self == Self::Udp && is_hollow(needs.scheme) {
            unmet.push(format!(
                "scheme {} is unsupported: the stock binary is built without enable_hollow",
                scheme_name(needs.scheme)
            ));
        }
        for step in &needs.schedule {
            match self.op_label(&step.op, needs.storage) {
                Label::Native => {}
                Label::Emulated(_) if needs.allow_emulated.contains(&step.op.kind()) => {}
                Label::Emulated(why) => unmet.push(format!(
                    "{step} runs emulated ({why}); allow it with .allow_emulated(OpKind::{:?})",
                    step.op.kind()
                )),
                Label::Unsupported(why) => unmet.push(format!("{step} is unsupported: {why}")),
            }
        }
        for typed in self.typed(needs) {
            if let Label::Unsupported(why) = typed.label {
                unmet.push(format!("{} is unsupported: {why}", typed.op));
            }
        }
        for scope in needs.wire_rules.iter().filter(|scope| !scope.hatch) {
            let kind = match scope.action {
                WireAction::Hold => OpKind::Hold,
                WireAction::Drop | WireAction::Delay | WireAction::Duplicate => OpKind::Delay,
            };
            if let Label::Emulated(why) = self.wire_label(scope)
                && !needs.allow_emulated.contains(&kind)
            {
                unmet.push(format!(
                    "{scope} runs emulated ({why}); allow it with .allow_emulated(OpKind::{kind:?})"
                ));
            }
        }
        if self != Self::Sim {
            unmet.extend(
                needs
                    .sim_hatches
                    .iter()
                    .map(|hatch| format!("{} acts on the sim's swarm", hatch.name)),
            );
        }
        unmet
    }
}

impl fmt::Display for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Sim => "sim",
            Self::InProcess => "in-process",
            Self::Udp => "udp",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "label", content = "reason", rename_all = "snake_case")]
pub(crate) enum Label {
    Native,
    Emulated(&'static str),
    Unsupported(&'static str),
}

impl fmt::Display for Label {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Native => f.write_str("native"),
            Self::Emulated(why) => write!(f, "emulated: {why}"),
            Self::Unsupported(why) => write!(f, "unsupported: {why}"),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Env {
    vars: BTreeMap<String, String>,
    pub host: Option<HostEnv>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct HostEnv {
    pub tmpdir: PathBuf,
    pub tmpdir_fs: String,
    pub admission_dir: AdmissionDir,
    pub solo: bool,
    pub stagger: Option<Duration>,
    pub cpu: String,
    pub cores: usize,
    pub kernel: String,
}

impl HostEnv {
    pub(crate) fn key(&self) -> String {
        format!(
            "{}, {} cores, kernel {}, TMPDIR on {}",
            self.cpu, self.cores, self.kernel, self.tmpdir_fs
        )
    }
}

fn cpu_model() -> String {
    let cpuinfo = fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let model = cpuinfo
        .lines()
        .find_map(|line| line.strip_prefix("model name")?.split_once(':'));
    model.map_or("unknown cpu".to_owned(), |(_, model)| {
        model.trim().to_owned()
    })
}

fn kernel() -> String {
    let release = fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
    match release.trim() {
        "" => "unknown".to_owned(),
        release => release.to_owned(),
    }
}

impl Env {
    pub(crate) fn ambient() -> Self {
        let tmpdir = env::temp_dir();
        let host = HostEnv {
            tmpdir_fs: admission::filesystem(&tmpdir),
            tmpdir,
            admission_dir: AdmissionDir::ambient(),
            solo: env::var_os(admission::SOLO_ENV).is_some_and(|solo| solo == "1"),
            stagger: env::var(admission::STAGGER_ENV).ok().map(|ms| {
                let ms = ms.parse().unwrap_or_else(|_| {
                    panic!("{}={ms} is no millisecond count", admission::STAGGER_ENV)
                });
                Duration::from_millis(ms)
            }),
            cpu: cpu_model(),
            cores: thread::available_parallelism().map_or(1, |cores| cores.get()),
            kernel: kernel(),
        };
        Self {
            host: Some(host),
            ..Self::from_vars(env::vars_os())
        }
    }

    pub(crate) fn solo(&self) -> bool {
        self.host.as_ref().is_some_and(|host| host.solo)
    }

    pub(crate) fn cross_backend(&self) -> bool {
        self.vars.get(CROSS_ENV).is_some_and(|cross| cross == "1")
    }

    pub(crate) fn from_vars(vars: impl IntoIterator<Item = (OsString, OsString)>) -> Self {
        let vars = vars.into_iter().filter_map(|(name, value)| {
            let name = name.into_string().ok()?;
            let ours = name.starts_with("PQ_") && !name.starts_with("PQ_HARNESS_");
            ours.then(|| (name, value.to_string_lossy().into_owned()))
        });
        Self {
            vars: vars.collect(),
            ..Self::default()
        }
    }

    fn contradiction(&self, needs: &Needs) -> Option<String> {
        let value = self.vars.get(SIM_SCHEME_ENV)?;
        match parse_scheme(value) {
            Some(scheme) if scheme == needs.scheme => None,
            Some(_) => Some(format!(
                "{SIM_SCHEME_ENV}={value} contradicts the scenario's scheme {}: unset it, \
                 the scenario value names the scheme",
                scheme_name(needs.scheme)
            )),
            None if needs_hollow(value) => Some(format!(
                "{SIM_SCHEME_ENV}={value} needs monad-pq-harness's `hollow` feature: unset it, or \
                 build the harness with that feature"
            )),
            None => Some(format!(
                "{SIM_SCHEME_ENV}={value} names no scheme: unset it, or spell one of {}",
                scheme_spellings()
            )),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct NamedLabel {
    pub op: String,
    pub label: Label,
    pub detail: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Selection {
    pub backend: Backend,
    pub reason: String,
    pub labels: Vec<NamedLabel>,
    pub preconditions: Vec<String>,
    #[serde(skip)]
    pub env: Env,
    #[serde(skip)]
    pub needs: Needs,
    #[serde(skip)]
    pub crossed: bool,
}

impl Selection {
    pub(crate) fn reselect(&self, needs: Needs) -> Result<Selection, Refusal> {
        match self.crossed {
            true => crossing(self.backend, needs, self.env.clone()),
            false => select(needs, self.env.clone()),
        }
    }

    pub(crate) fn host_bound(&self) -> bool {
        self.backend.limits().is_some_and(|limits| {
            self.needs.timing == TimingPreset::Sim
                && self.needs.nodes > limits.timing_faithful_nodes
        })
    }

    pub(crate) fn variant(&self) -> String {
        match (self.backend, &self.needs.sim_transport) {
            (Backend::Sim, Some(_)) => "sim (transport)".to_owned(),
            (backend, _) => backend.to_string(),
        }
    }

    fn model(&self) -> String {
        match (self.backend, &self.needs.sim_transport) {
            (Backend::Sim, Some(why)) => format!(
                "the sans-IO transport per node: real frames, fragments, reassembly and sender \
                 check; a .sim_drop, .sim_delay or link loss acts on a whole message before \
                 framing, and every frame of a message arrives at once and in order (no partial \
                 loss, reordering or reassembly timeout for honest traffic) unless a typed wire \
                 rule judges its frames apart; compute cost not modelled, virtual time \
                 (transport derived: {why})"
            ),
            (backend, _) => backend.model().to_owned(),
        }
    }
}

impl fmt::Display for Selection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{}: {}", self.variant(), self.reason)?;
        writeln!(f, "  seed {}, n = {}", self.needs.seed, self.needs.nodes)?;
        writeln!(f, "  model: {}", self.model())?;
        for NamedLabel { op, label, detail } in &self.labels {
            match detail {
                Some(detail) => writeln!(f, "  {op}: {label}; {detail}")?,
                None => writeln!(f, "  {op}: {label}")?,
            }
        }
        for hatch in &self.needs.sim_hatches {
            writeln!(f, "  {hatch}")?;
        }
        if self.backend == Backend::Sim {
            if self.needs.sim_parallel_check {
                writeln!(
                    f,
                    "  determinism: the checks run on the sequential run, and a parallel run on \
                     {} threads must give its run_digest (.sim_sequential() opts out)",
                    parallel_check_threads()
                )?;
            } else {
                writeln!(f, "  determinism: sequential only (.sim_sequential())")?;
            }
        }
        for precondition in &self.preconditions {
            writeln!(f, "  precondition: {precondition}")?;
        }
        for (name, value) in &self.env.vars {
            writeln!(f, "  env: {name}={value}")?;
        }
        if let Some(host) = &self.env.host {
            writeln!(
                f,
                "  env: TMPDIR {} on {}; leases in {}{}{}; admission numbers {}",
                host.tmpdir.display(),
                host.tmpdir_fs,
                host.admission_dir,
                match host.solo {
                    true => format!(
                        "; {}=1, so the run holds the host alone",
                        admission::SOLO_ENV
                    ),
                    false => String::new(),
                },
                match host.stagger {
                    Some(stagger) => format!(
                        "; {}={}, so run starts are {stagger:?} apart",
                        admission::STAGGER_ENV,
                        stagger.as_millis()
                    ),
                    None => String::new(),
                },
                admission::PROVISIONAL
            )?;
            if self.backend != Backend::Sim {
                writeln!(f, "  envelope: host {}; provisional defaults", host.key())?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Refusal {
    Scenario(Vec<String>),
    NoBackend {
        backends: Vec<(Backend, Vec<String>)>,
        hint: Option<String>,
    },
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scenario(reasons) => {
                writeln!(f, "refused before genesis:")?;
                for reason in reasons {
                    writeln!(f, "  {reason}")?;
                }
            }
            Self::NoBackend { backends, hint } => {
                writeln!(f, "refused: no backend meets the scenario's needs")?;
                if let Some(hint) = hint {
                    writeln!(f, "  {hint}")?;
                }
                for (backend, unmet) in backends {
                    writeln!(f, "  {backend}: {}", unmet.join("; "))?;
                }
            }
        }
        Ok(())
    }
}

fn preconditions(backend: Backend, needs: &Needs) -> Vec<String> {
    let sync = match &needs.sync.derived_reason {
        Some(why) => format!("sync profile {}, derived: {why}", needs.sync.profile),
        None => format!("sync profile {}", needs.sync.profile),
    };
    let mut preconditions = vec![
        format!("scheme {}", scheme_name(needs.scheme)),
        format!("timing {}", needs.timing),
        sync,
    ];
    if let Some(repeater) = needs.repeater {
        let delta = needs.delta();
        let warns = match repeater.backoff_limit >= delta * 5 {
            true => " (the node warns: back-off limit not below the 5 delta view timeout)",
            false => "",
        };
        preconditions.push(format!(
            "repeater {repeater}, not the node's defaults ({:?}, {:?} at delta {delta:?}){warns}",
            delta * 2,
            delta * 4
        ));
    }
    preconditions.extend(needs.sync.restarts.iter().cloned());
    preconditions.extend(quorum_lost(needs));
    preconditions.extend(counted_correct(needs));
    if let Some(max) = needs.jitter
        && backend == Backend::Sim
    {
        preconditions.push(format!(
            "network: every link {LATENCY:?} plus up to {max:?} of jitter hashed from the link \
             and send time, under any .link_latency delay too (.jitter({max:?})); the network \
             model, so it scopes nothing"
        ));
    }
    if let Some(net) = &needs.geo_network
        && backend == Backend::Sim
    {
        preconditions.push(format!(
            "network: the validators placed over {:?}, up to {:?} of jitter, a {} bit/s uplink \
             with priority classes, {:?} vote sizes; the network model, so it scopes nothing",
            net.table, net.jitter, net.uplink_bps, net.vote_size
        ));
    }
    if !needs.clock_offsets.is_empty() {
        let offsets = needs.clock_offsets.iter().map(|offset| {
            let by = offset.offset.magnitude();
            let way = if offset.offset < Offset::ZERO {
                "behind"
            } else {
                "ahead"
            };
            format!("node {} {by:?} {way}", offset.node)
        });
        preconditions.push(format!(
            "clocks: {} of true time (.clock_offset), constant; part of the timing model, not a \
             disruption: not counted toward f, and it scopes nothing",
            list(offsets)
        ));
    }
    if let Some(tail) = &needs.clock_tail {
        let f = needs.f();
        let behind = match tail.silent.len() {
            0 => format!("{} behind, more than f = {f}", clocks(tail.behind)),
            silent => format!(
                "{} behind and {} {} down at the run's end or may stay silent (a .crash never \
                 restarted, .byzantine, .sim_node or a whole-run .sim_drop), so every quorum of \
                 n - f = {} counts a clock behind",
                clocks(tail.behind),
                nodes(&tail.silent),
                if silent == 1 { "is" } else { "are" },
                needs.nodes - f,
            ),
        };
        preconditions.push(format!(
            "run end: {behind}, so finality runs at the pace of the quorum's clocks, {:?} behind; \
             the run goes on {:?} past its usual end (that lag and {CLOCK_TAIL_DELTAS} delta), so \
             the last slots finalize within it and stay judged",
            tail.lag, tail.extension
        ));
    }
    for inject in &needs.injects {
        if !inject.signed_as_honest.is_empty() {
            preconditions.push(format!(
                "{inject} carries the signature of {}, not declared .byzantine: outside the \
                 threat model: assumes forgeable signatures",
                nodes(&inject.signed_as_honest)
            ));
        }
    }
    for scope in &needs.wire_rules {
        let acts_on = match scope.frames {
            None => continue,
            Some(FrameMatch::LastFragment { .. }) => "fragmented messages".to_owned(),
            Some(FrameMatch::LongerThan(limit)) => format!("frames over {limit} bytes"),
        };
        preconditions.push(format!(
            "{scope} acts only on {acts_on}, which need a fragmenting scheme: only a message \
             over one frame fragments (leanSig signed headers, large chain-sync responses), and \
             under scheme {} the run reports it vacuous if none was sent",
            scheme_name(needs.scheme)
        ));
    }
    for inject in &needs.fragment_injects {
        preconditions.push(format!(
            "{inject} needs a fragmenting scheme: it acts only on messages node {} fragments, \
             and under scheme {} the run reports it vacuous if no poisoned id took effect",
            inject.claimed,
            scheme_name(needs.scheme)
        ));
    }
    let lanes = || {
        let generator = needs.config_gen();
        let lanes = (0..needs.nodes).map(|node| generator.node(node).node.proposal.num_lanes);
        lanes.max().unwrap_or_default() as u64
    };
    if !needs.txs.is_empty() && needs.nodes > lanes() {
        preconditions.push(format!(
            "txs: n = {} is above the {} lanes, so a node with no lane soon forwards a tx to an \
             upcoming lane holder (F-prop-forward): forwarded txs cross sim links, so link and \
             drop rules apply to them, and a re-forward can commit a tx twice",
            needs.nodes,
            lanes()
        ));
    }
    match (backend, needs.storage) {
        (Backend::Sim, Storage::Memory) => preconditions
            .push("persist logs in memory: the file format is not exercised".to_owned()),
        (Backend::Sim, Storage::File) => {
            preconditions.push(format!(
                "persist logs in files under {}, a dir per run and node: every \
                 restart reopens them from disk, so the file format, torn-tail recovery and \
                 compaction run; fsync cost is not modelled",
                env::temp_dir().display()
            ));
        }
        (Backend::InProcess | Backend::Udp, _) => preconditions.push(format!(
            "persist logs and the ledger in files under {}, a dir per run and node, whatever \
             the storage op says",
            env::temp_dir().display()
        )),
    }
    match backend {
        Backend::Sim => return preconditions,
        Backend::InProcess => preconditions.push(
            "executor: one current-thread tokio runtime per node, on its own thread, which \
             the node shares with its hub port; production runs the node on main's runtime"
                .to_owned(),
        ),
        Backend::Udp => preconditions.push(format!(
            "node kind: a hosted child per node, this test binary re-executed, which runs the \
             node on its test thread and its transport on {} tokio workers; production runs \
             main's multi-thread runtime",
            crate::child::WORKERS
        )),
    }
    preconditions.push(format!(
        "timing is faithful only in the timing lane: at most {} timing runs on the host and \
         no bulk run beside them",
        admission::TIMING_LANE_RUNS
    ));
    if let Some(limits) = backend.limits() {
        match needs.timing {
            TimingPreset::Sim if needs.nodes > limits.timing_faithful_nodes => {
                preconditions.push(format!(
                    "advisory, not judged: timing results may not be faithful above n = {} \
                     ({MEASURED})",
                    limits.timing_faithful_nodes
                ));
            }
            TimingPreset::Sim => {}
            timing => preconditions.push(format!(
                "advisory, not judged: the timing-faithful n is unmeasured for the {timing} \
                 timing preset"
            )),
        }
    }
    let debug = match cfg!(debug_assertions) {
        true => "debug assertions on, so timing is not faithful",
        false => "debug assertions off",
    };
    match build_profile() {
        Some(profile) if profile == "harness" => {
            preconditions.push(format!("build: profile {profile}, {debug}"));
        }
        Some(profile) => preconditions.push(format!(
            "build: profile {profile}, {debug}; run under --cargo-profile harness for \
             timing-faithful results"
        )),
        None => preconditions.push(format!(
            "build: profile unknown, {debug}; run under --cargo-profile harness for \
             timing-faithful results"
        )),
    }
    preconditions
}

fn build_profile() -> Option<String> {
    let exe = env::current_exe().ok()?;
    let deps = exe.parent().filter(|dir| dir.ends_with("deps"))?;
    Some(deps.parent()?.file_name()?.to_string_lossy().into_owned())
}

fn in_process_release() -> String {
    format!(
        "native by the per-run lateness gate, not separately measured; a burst released at once \
         beyond the receiver's inbound queue ({INBOUND_QUEUE} datagrams) surfaces as queue_full"
    )
}

fn past_wire_rules(needs: &Needs) -> &'static str {
    match needs.wire_rules.is_empty() {
        true => "",
        false => PAST_WIRE_RULES,
    }
}

fn fragment_detail(inject: &InjectFragment) -> String {
    let forged = match inject.kind {
        FragmentAttack::Conflicting => {
            "a first fragment of the last seen count and kind, with other bytes".to_owned()
        }
        FragmentAttack::CountMismatch => {
            "a first fragment of the last seen kind whose count disagrees".to_owned()
        }
        FragmentAttack::SpamPartials => format!(
            "a partial message each, sized to fill the per-sender budget of {MAX_IN_FLIGHT} \
             messages and {} KiB",
            MAX_BYTES_PER_SENDER / 1024
        ),
    };
    format!(
        "attacker observes the claimed sender's fragment ids (a sequential counter visible on \
         the path) and forges from an off-path host, an upper bound: zero observation lag, every \
         outbound id seen, and the poison bypasses the network model; every {:?} it forges, \
         under node {}, the next {} ids at {}: {forged}; node {} is the victim, not the forger: \
         not counted toward f, and judged correct by the safety oracles",
        inject.refresh,
        inject.claimed,
        inject.ahead,
        nodes(&inject.to),
        inject.claimed
    )
}

fn clocks(behind: u64) -> String {
    match behind {
        1 => "1 clock runs".to_owned(),
        behind => format!("{behind} clocks run"),
    }
}

fn counted_correct(needs: &Needs) -> Vec<String> {
    let undeclared: BTreeSet<u64> = needs
        .sim_nodes
        .difference(&needs.byzantine)
        .copied()
        .collect();
    let mut labels = Vec::new();
    if !undeclared.is_empty() {
        let (carry, are, them) = match undeclared.len() {
            1 => ("carries", "is", "it"),
            _ => ("carry", "are", "them"),
        };
        labels.push(format!(
            "counted correct: {} {carry} a .sim_node, which may carry a behavior, and {are} not \
             declared .byzantine, so the safety oracles judge {them}",
            nodes(&undeclared)
        ));
    }
    let withholding = needs
        .wire_rules
        .iter()
        .flat_map(|scope| scope.withholds.iter().copied());
    let spoofed = needs
        .injects
        .iter()
        .flat_map(|inject| inject.spoofed.iter().copied())
        .filter(|node| *node < needs.nodes);
    let lost = outages(&needs.schedule)
        .into_iter()
        .filter(|outage| matches!(outage.restart, Some((_, Persist::Lost))))
        .map(|outage| outage.node);
    let suspect: BTreeSet<u64> = needs
        .sim_nodes
        .iter()
        .chain(&needs.byzantine)
        .copied()
        .chain(withholding)
        .chain(spoofed)
        .chain(lost)
        .chain(needs.node_configs.iter().copied())
        .chain(needs.double_votes.iter().map(|op| op.node))
        .collect();
    let f = needs.f();
    if suspect.len() as u64 > f {
        let (carry, have, are, restart) = match suspect.len() {
            1 => ("carries", "has", "is", "restarts"),
            _ => ("carry", "have", "are", "restart"),
        };
        let configured = match needs.node_configs.is_empty() {
            true => String::new(),
            false => format!(" {carry} a .node_config,"),
        };
        labels.push(format!(
            "{} {carry} a .sim_node, {have} sends a drop rule may withhold, {are} a claimed sender \
             of an .inject, {restart} over lost persist,{configured} or {}: {} exceeds f = {f}, \
             beyond the fault threshold the protocol tolerates if they misbehave",
            nodes(&suspect),
            declared_byzantine(
                are,
                carry,
                !needs.behaviors.is_empty(),
                !needs.double_votes.is_empty()
            ),
            suspect.len()
        ));
    }
    let behaved: BTreeSet<u64> = needs
        .sim_nodes
        .iter()
        .chain(&needs.behaviors)
        .copied()
        .chain(
            needs
                .wire_rules
                .iter()
                .flat_map(|scope| scope.nodes.iter().copied()),
        )
        .chain(
            needs
                .injects
                .iter()
                .flat_map(|inject| inject.signed_as.iter().copied()),
        )
        .collect();
    let idle: BTreeSet<u64> = needs.byzantine.difference(&behaved).copied().collect();
    if !idle.is_empty() {
        let (has, it, runs) = match idle.len() {
            1 => ("has", "it", "it runs as a correct validator"),
            _ => ("have", "them", "they run as correct validators"),
        };
        labels.push(format!(
            "declared .byzantine with no behavior: {} {has} no .behavior, no .sim_node, no wire \
             rule and no injection signed as {it}, so {runs} the safety oracles leave out",
            nodes(&idle)
        ));
    }
    labels
}

fn quorum_lost(needs: &Needs) -> Vec<String> {
    let mut changes: Vec<(u64, i64)> = Vec::new();
    for outage in outages(&needs.schedule) {
        changes.push((outage.down.0, 1));
        if let Some((step, _)) = outage.restart {
            changes.push((step.at.0, -1));
        }
    }
    for step in &needs.schedule {
        if let Op::Join { stores, .. } = step.op {
            changes.push((stores.frozen_at().0, 1));
            changes.push((step.at.0, -1));
        }
    }
    changes.sort();
    let f = needs.f();
    let mut down = 0;
    let mut lost: Option<(i64, u64)> = None;
    let mut labels = Vec::new();
    for (slot, change) in changes {
        down += change;
        match &mut lost {
            None if down as u64 > f => lost = Some((down, slot)),
            Some((most, from)) if down as u64 <= f => {
                labels.push(format!(
                    "{most} of {} down from slot {from} exceeds f = {f}: finalization stalls \
                     from slot {from} until slot {slot}, when a quorum is back",
                    needs.nodes
                ));
                lost = None;
            }
            Some((most, _)) => *most = (*most).max(down),
            None => {}
        }
    }
    if let Some((most, from)) = lost {
        let consequence = match needs.outcome {
            Outcome::Assert => "the floor will fail",
            Outcome::ExpectViolation(_) | Outcome::Characterize => "no slot finalizes after it",
        };
        labels.push(format!(
            "{most} of {} down from slot {from} exceeds f = {f}: {consequence}",
            needs.nodes
        ));
    }
    labels
}

fn article(question: Question) -> &'static str {
    match question {
        Question::Operations => "an",
        Question::Protocol | Question::Runtime => "a",
    }
}

pub(crate) fn select(needs: Needs, env: Env) -> Result<Selection, Refusal> {
    if let Some(contradiction) = env.contradiction(&needs) {
        return Err(Refusal::Scenario(vec![contradiction]));
    }
    let mut backends = Vec::new();
    for backend in Backend::CHEAPEST_FIRST {
        let unmet = backend.unmet(&needs);
        if unmet.is_empty() {
            let reason = match needs.pin {
                Some(_) => "pinned by the scenario".to_owned(),
                None => format!(
                    "the cheapest backend for a {} question on which every op runs",
                    needs.question
                ),
            };
            return Ok(Selection {
                backend,
                reason,
                labels: backend.labels(&needs),
                preconditions: preconditions(backend, &needs),
                env,
                needs,
                crossed: false,
            });
        }
        backends.push((backend, unmet));
    }
    let protocol = Needs {
        question: Question::Protocol,
        ..needs.clone()
    };
    let hint = (!Backend::Sim.serves(needs.question) && Backend::Sim.unmet(&protocol).is_empty())
        .then(|| {
            format!(
                "refused by the question alone: no op in this scenario needs {} {} backend; state \
                 the attack's op, or ask a protocol question for the sim",
                article(needs.question),
                needs.question
            )
        });
    Err(Refusal::NoBackend { backends, hint })
}

pub(crate) fn crossing(backend: Backend, needs: Needs, env: Env) -> Result<Selection, Refusal> {
    let labels = backend.labels(&needs);
    let mut unmet = backend.unmet(&Needs {
        pin: None,
        ..needs.clone()
    });
    unmet.extend(
        labels
            .iter()
            .filter(|named| matches!(named.label, Label::Emulated(_)))
            .map(|named| format!("{} runs {}", named.op, named.label)),
    );
    if !unmet.is_empty() {
        return Err(Refusal::NoBackend {
            backends: vec![(backend, unmet)],
            hint: None,
        });
    }
    Ok(Selection {
        backend,
        reason: format!("a cross-backend rerun ({CROSS_ENV}=1): every op is native here"),
        labels,
        preconditions: preconditions(backend, &needs),
        env,
        needs,
        crossed: true,
    })
}

pub(crate) fn crossable(selection: &Selection) -> Vec<Selection> {
    let others = Backend::CHEAPEST_FIRST
        .into_iter()
        .filter(|backend| *backend != selection.backend);
    others
        .filter_map(|backend| {
            crossing(backend, selection.needs.clone(), selection.env.clone()).ok()
        })
        .collect()
}

#[cfg(test)]
mod catalog;

#[cfg(test)]
mod tests {
    use std::{ops::Range, os::unix::ffi::OsStringExt as _, time::Duration};

    use monad_mcp_node::config::SourceKind;
    use monad_pq_api::{Entry, Lanes, NodeId, Slot};
    use monad_pq_cadence::CadenceWireMsg;
    use monad_pq_net::wire::{MAX_FRAME_LEN, MAX_MESSAGE_LEN, WireMessage};
    use monad_pq_node::config::Config;

    use super::*;
    use crate::{
        configgen::SyncProfile,
        needs::ClockTail,
        oracle::{Safety, Until},
        rules::{Action, Hold, Match, Rule, Trigger},
        runner::sequential_run,
        scenario::{
            FragmentAttack, Injection, LinkFault, OpKind, Outcome, PersistLog, Scenario, Source,
            Stores, TimingPreset,
        },
        sim::{Mute, WIRE_KINDS, cadence_message},
    };

    fn plan(scenario: &Scenario, env: Env) -> Result<Selection, Refusal> {
        select(scenario.needs()?, env)
    }

    pub(super) fn plain(nodes: u64) -> Scenario {
        Scenario::new(Question::Protocol, nodes)
            .seed(1)
            .slots(100)
            .scheme(Scheme::D33LeanSig)
    }

    fn env(name: &str, value: &str) -> Env {
        Env::from_vars([(name.into(), value.into())])
    }

    fn refused(scenario: Scenario) -> Vec<String> {
        match scenario.needs().expect_err("refused") {
            Refusal::Scenario(reasons) => reasons,
            refusal => panic!("not a scenario refusal: {refusal}"),
        }
    }

    fn unmet(refusal: &Refusal, backend: Backend) -> Vec<String> {
        let Refusal::NoBackend { backends, .. } = refusal else {
            panic!("not a backend refusal: {refusal}");
        };
        backends
            .iter()
            .find(|(each, _)| *each == backend)
            .expect("a row per backend")
            .1
            .clone()
    }

    #[test]
    fn a_plain_protocol_scenario_runs_on_the_sim() {
        let selection = plan(&plain(4), Env::default()).expect("selected");
        assert_eq!(selection.backend, Backend::Sim);
        assert_eq!(selection.needs.sync.profile, SyncProfile::Default);
        assert!(selection.needs.sync.derived_reason.is_none());
        assert_eq!(
            selection.preconditions[..3],
            ["scheme d33_leansig", "timing sim", "sync profile default"]
        );
        let header = selection.to_string();
        assert!(header.contains("seed 1, n = 4"), "{header}");
        assert!(header.contains("protocol question"), "{header}");
    }

    fn has(lines: &[String], line: &str) -> bool {
        lines.iter().any(|each| each == line)
    }

    #[test]
    fn a_repeater_setting_reaches_the_node_config_and_is_labelled() {
        let ms = Duration::from_millis;
        let selection =
            plan(&plain(4).repeater(ms(100), ms(400)), Env::default()).expect("selected");
        let repeater = selection.needs.config_gen().node(0).repeater();
        assert_eq!(repeater.interval.as_duration(), ms(100));
        assert_eq!(repeater.backoff_limit.as_duration(), ms(400));
        let lines = &selection.preconditions;
        assert!(
            has(
                lines,
                "repeater .repeater(100ms, 400ms), not the node's defaults (300ms, 600ms at delta \
                 150ms)"
            ),
            "{lines:?}"
        );
        let past = plan(&plain(4).repeater(ms(800), ms(800)), Env::default()).expect("selected");
        let lines = &past.preconditions;
        assert!(
            has(
                lines,
                "repeater .repeater(800ms, 800ms), not the node's defaults (300ms, 600ms at delta \
                 150ms) (the node warns: back-off limit not below the 5 delta view timeout)"
            ),
            "{lines:?}"
        );
        let defaults = plan(&plain(4), Env::default()).expect("selected");
        let lines = &defaults.preconditions;
        assert!(
            !lines.iter().any(|line| line.starts_with("repeater")),
            "{lines:?}"
        );
    }

    #[test]
    fn a_malformed_repeater_setting_is_refused() {
        let ms = Duration::from_millis;
        assert_eq!(
            refused(plain(4).repeater(ms(0), ms(100))),
            [".repeater(0ns, 100ms): the node rejects a zero [pq].repeater_interval_ms"]
        );
        assert_eq!(
            refused(plain(4).repeater(ms(200), ms(100))),
            [".repeater(200ms, 100ms): the node rejects a back-off limit below the interval"]
        );
        assert_eq!(
            refused(plain(4).repeater(Duration::from_micros(100_500), ms(200))),
            [".repeater(100.5ms, 200ms): the node takes whole milliseconds"]
        );
    }

    #[test]
    fn a_repeater_past_the_view_timeout_is_refused_where_recovery_is_judged() {
        let ms = Duration::from_millis;
        let tail = ": the back-off limit must stay below Coda's 5 delta view timeout (750ms) \
                    where the floor judges recovery within the recovery allowance";
        let restarted = || {
            plain(4)
                .crash(Slot(10), 2, Loses::Memory)
                .restart(Slot(20), 2, Persist::Lost)
        };
        let reasons = refused(restarted().repeater(ms(800), ms(800)));
        assert_eq!(reasons.len(), 1, "{reasons:?}");
        assert!(
            reasons[0].starts_with(".repeater(800ms, 800ms) with .crash(Slot(10), 2, ..)")
                && reasons[0].ends_with(tail),
            "{reasons:?}"
        );
        assert_eq!(refused(restarted().repeater(ms(300), ms(750))).len(), 1);
        restarted()
            .repeater(ms(300), ms(749))
            .needs()
            .expect("below the view timeout");
        let partitioned = plain(4).partition(Slot(10)..Slot(20), [[0, 1], [2, 3]]);
        let reasons = refused(partitioned.repeater(ms(800), ms(800)));
        assert_eq!(reasons.len(), 1, "{reasons:?}");
        assert!(
            reasons[0].starts_with(".repeater(800ms, 800ms) with .partition(")
                && reasons[0].ends_with(tail),
            "{reasons:?}"
        );
        plain(4)
            .repeater(ms(800), ms(800))
            .needs()
            .expect("no recovery judged");
    }

    #[test]
    fn crash_and_restart_label_native_on_the_sim() {
        let scenario =
            plain(4)
                .crash(Slot(10), 2, Loses::Memory)
                .restart(Slot(20), 2, Persist::Lost);
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert_eq!(selection.backend, Backend::Sim);
        let labels: Vec<Label> = selection.labels.iter().map(|op| op.label).collect();
        assert_eq!(labels, [Label::Native, Label::Native]);
        let header = selection.to_string();
        assert!(
            header.contains(".restart(Slot(20), 2, Persist::Lost): native"),
            "{header}"
        );
    }

    #[test]
    fn a_scenario_without_a_scheme_is_refused_listing_the_schemes() {
        let reasons = refused(Scenario::new(Question::Protocol, 4).slots(10));
        assert_eq!(reasons.len(), 1);
        assert!(reasons[0].contains("names no DA scheme"), "{reasons:?}");
        assert!(reasons[0].contains("Scheme::D33HollowSecp"), "{reasons:?}");
    }

    #[test]
    fn an_ambient_scheme_that_contradicts_the_value_is_refused() {
        let refusal = plan(&plain(4), env(SIM_SCHEME_ENV, "d33_hollow")).expect_err("refused");
        assert!(refusal.to_string().contains("contradicts"), "{refusal}");
        let selection = plan(&plain(4), env(SIM_SCHEME_ENV, "d33")).expect("the same scheme");
        assert_eq!(
            selection.env.vars.get(SIM_SCHEME_ENV).map(String::as_str),
            Some("d33")
        );
        let refusal = plan(&plain(4), env(SIM_SCHEME_ENV, "rot13")).expect_err("refused");
        assert!(refusal.to_string().contains("d33_hollow_secp"), "{refusal}");
    }

    #[test]
    fn the_ambient_env_skips_harness_and_non_utf8_names() {
        let bad = OsString::from_vec(vec![b'P', b'Q', b'_', 0xff]);
        let env = Env::from_vars([
            ("PQ_SIM_THREADS".into(), "4".into()),
            ("PQ_HARNESS_DESCRIBE".into(), "/tmp/x".into()),
            ("HOME".into(), "/home".into()),
            (bad.clone(), "1".into()),
            ("PQ_ODD".into(), bad),
        ]);
        let names: Vec<&str> = env.vars.keys().map(String::as_str).collect();
        assert_eq!(names, ["PQ_ODD", "PQ_SIM_THREADS"]);
        assert_eq!(env.vars["PQ_ODD"], "PQ_\u{fffd}");
    }

    #[test]
    fn n_past_the_validator_bound_is_refused_citing_it() {
        let reasons = refused(plain(500));
        assert_eq!(reasons.len(), 1);
        assert!(
            reasons[0].contains("monad_mcp_common::MAX_VALIDATORS = 300"),
            "{reasons:?}"
        );
        let reasons = refused(Scenario::new(Question::Protocol, 0));
        assert_eq!(
            reasons,
            [
                "the scenario has no nodes",
                "the scenario runs no slots: set .slots(n)"
            ]
        );
    }

    #[test]
    fn a_queued_writes_crash_skips_the_sim_and_emulation_and_runs_natively_on_udp() {
        let scenario =
            plain(4)
                .crash(Slot(10), 1, Loses::QueuedWrites)
                .restart(Slot(20), 1, Persist::Kept);
        let selection = plan(&scenario, Env::default()).expect("udp");
        assert_eq!(selection.backend, Backend::Udp);
        assert_eq!(selection.labels[0].label, Label::Native);
        assert!(Backend::Sim.unmet(&selection.needs)[0].contains("no ledger writer queue"));
        assert_eq!(
            Backend::InProcess.unmet(&selection.needs),
            [
                ".crash(Slot(10), 1, Loses::QueuedWrites) runs emulated (the ledger writer \
                 finishes the block in hand); allow it with .allow_emulated(OpKind::Crash)"
            ]
        );
    }

    #[test]
    fn a_torn_restart_on_memory_stores_runs_in_process_and_on_the_sim_only_over_files() {
        let torn = Persist::Torn {
            logs: vec![PersistLog::Ledger],
        };
        let scenario = plain(4)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, torn);
        let in_process = plan(&scenario, Env::default()).expect("in-process");
        assert_eq!(in_process.backend, Backend::InProcess);
        assert!(Backend::Sim.unmet(&in_process.needs)[0].contains("in memory"));
        let selection =
            plan(&scenario.storage(Storage::File), Env::default()).expect("file stores");
        assert_eq!(selection.backend, Backend::Sim);
        assert_eq!(selection.labels[1].label, Label::Native);
        let files = "persist logs in files under";
        assert!(
            selection
                .preconditions
                .iter()
                .any(|line| line.starts_with(files)),
            "{selection}"
        );
        assert!(
            !selection
                .preconditions
                .iter()
                .any(|line| line.contains("in memory")),
            "{selection}"
        );
    }

    #[test]
    fn allowing_emulation_admits_a_queued_writes_crash_in_process_with_a_torn_restart() {
        let scenario = plain(4)
            .crash(Slot(10), 1, Loses::QueuedWrites)
            .restart(Slot(20), 1, Persist::Kept)
            .allow_emulated(OpKind::Crash);
        let selection = plan(&scenario, Env::default()).expect("in-process");
        assert_eq!(selection.backend, Backend::InProcess);
        assert_eq!(
            selection.labels[0].label,
            Label::Emulated("the ledger writer finishes the block in hand")
        );
        assert_eq!(selection.labels[1].label, Label::Native);
        let torn = Persist::Torn {
            logs: vec![PersistLog::Cadence],
        };
        let scenario = plain(4)
            .crash(Slot(10), 1, Loses::QueuedWrites)
            .restart(Slot(20), 1, torn)
            .allow_emulated(OpKind::Crash);
        let selection = plan(&scenario, Env::default()).expect("in-process");
        assert_eq!(selection.backend, Backend::InProcess);
        assert_eq!(selection.labels[1].label, Label::Native);
        assert!(
            selection.labels[1]
                .detail
                .as_ref()
                .is_some_and(|detail| detail.starts_with("synthesized")),
            "{selection}"
        );
        assert!(Backend::Udp.unmet(&selection.needs).is_empty());
    }

    #[test]
    fn runtime_questions_and_pins_skip_the_sim() {
        let scenario = Scenario::new(Question::Runtime, 4)
            .slots(10)
            .scheme(Scheme::D33LeanSig);
        let selection = plan(&scenario, Env::default()).expect("in-process");
        assert_eq!(selection.backend, Backend::InProcess);
        assert_eq!(
            selection.reason,
            "the cheapest backend for a runtime question on which every op runs"
        );
        let header = selection.to_string();
        assert!(
            header.contains("precondition: executor: one current-thread"),
            "{header}"
        );
        assert!(header.contains("precondition: build: profile "), "{header}");
        let pinned = plan(&plain(4).pin(Backend::InProcess), Env::default()).expect("pinned");
        assert_eq!(pinned.backend, Backend::InProcess);
        let refusal = plan(
            &plain(4).pin(Backend::InProcess).sim_check(|_, _| {}),
            Env::default(),
        )
        .expect_err("refused");
        assert_eq!(
            unmet(&refusal, Backend::Sim),
            ["the scenario is pinned to in-process"]
        );
        let refusal = plan(&plain(41).pin(Backend::Udp), Env::default()).expect_err("refused");
        assert!(unmet(&refusal, Backend::Sim)[0].contains("pinned to udp"));
        let selection = plan(&plain(4).pin(Backend::Sim), Env::default()).expect("pinned");
        assert_eq!(selection.reason, "pinned by the scenario");
    }

    #[test]
    fn n_past_the_measured_ceiling_is_refused_there() {
        for (backend, ceiling) in [(Backend::InProcess, 96), (Backend::Udp, 40)] {
            let runtime = |nodes| {
                Scenario::new(Question::Runtime, nodes)
                    .slots(10)
                    .scheme(Scheme::D33LeanSig)
                    .pin(backend)
            };
            let selection = plan(&runtime(ceiling), Env::default()).expect("selected");
            assert_eq!(selection.backend, backend);
            let refusal = plan(&runtime(ceiling + 1), Env::default()).expect_err("refused");
            assert_eq!(
                unmet(&refusal, backend),
                [format!(
                    "n = {} is above the {backend} ceiling of {ceiling} ({MEASURED})",
                    ceiling + 1
                )]
            );
        }
    }

    #[test]
    fn timing_is_advisory_above_the_timing_faithful_n_and_unmeasured_off_the_sim_preset() {
        for (backend, faithful) in [(Backend::InProcess, 80), (Backend::Udp, 32)] {
            let inconclusive = |nodes| {
                let scenario = Scenario::new(Question::Runtime, nodes)
                    .slots(10)
                    .scheme(Scheme::D33LeanSig)
                    .pin(backend);
                plan(&scenario, Env::default())
                    .expect("selected")
                    .preconditions
                    .contains(&format!(
                        "advisory, not judged: timing results may not be faithful above n = \
                         {faithful} ({MEASURED})"
                    ))
            };
            assert!(!inconclusive(faithful), "{backend}");
            assert!(inconclusive(faithful + 1), "{backend}");
        }
        let wan = Scenario::new(Question::Runtime, 4)
            .slots(10)
            .scheme(Scheme::D33LeanSig)
            .timing(TimingPreset::Wan { delta_ms: 400 })
            .pin(Backend::InProcess);
        let preconditions = plan(&wan, Env::default()).expect("selected").preconditions;
        assert!(
            preconditions.contains(
                &"advisory, not judged: the timing-faithful n is unmeasured for the wan \
                  (delta_ms 400) timing preset"
                    .to_owned()
            ),
            "{preconditions:?}"
        );
    }

    #[test]
    fn a_hollow_scheme_rules_out_udp() {
        let scenario = plain(4).scheme(Scheme::D33HollowLeanSig).pin(Backend::Udp);
        let refusal = plan(&scenario, Env::default()).expect_err("refused");
        let udp = unmet(&refusal, Backend::Udp);
        assert!(udp.iter().any(|why| why.contains("enable_hollow")));
    }

    #[test]
    fn a_sim_hatch_keeps_the_scenario_on_the_sim_and_is_labelled() {
        let scenario = plain(4)
            .pin(Backend::InProcess)
            .sim_check(|_, _| {})
            .sim_node(2, |node| node.validator())
            .sim_at(Slot(5), |_, _| {});
        let refusal = plan(&scenario, Env::default()).expect_err("refused");
        let in_process = unmet(&refusal, Backend::InProcess);
        assert!(in_process.contains(&".sim_check(..) acts on the sim's swarm".to_owned()));
        assert!(in_process.contains(&".sim_node(2, ..) acts on the sim's swarm".to_owned()));
        assert!(in_process.contains(&".sim_at(Slot(5), ..) acts on the sim's swarm".to_owned()));
        let scenario = plain(4).sim_network(|_| crate::sim::reliable());
        let header = plan(&scenario, Env::default())
            .expect("selected")
            .to_string();
        assert!(
            header.contains(".sim_network(..): a sim-only closure, not minimizable"),
            "{header}"
        );
    }

    #[test]
    fn hatches_out_of_range_are_refused() {
        let reasons = refused(
            plain(4)
                .sim_node(4, |node| node.validator())
                .sim_node(1, |node| node.validator())
                .sim_node(1, |node| node.validator())
                .sim_at(Slot(100), |_, _| {}),
        );
        assert_eq!(
            reasons,
            [
                ".sim_node(4, ..): node ids are 0..4",
                ".sim_node(1, ..): a node takes one .sim_node",
                ".sim_at(Slot(100), ..): the run ends at slot 100",
            ]
        );
    }

    #[test]
    fn a_second_network_is_refused() {
        let reasons = refused(
            plain(4)
                .sim_network(|_| crate::sim::reliable())
                .sim_network(|_| crate::sim::reliable()),
        );
        assert_eq!(
            reasons,
            [
                ".sim_network(..) is given more than once: a run has one network, so combine its \
                 drop rules with drop_any"
            ]
        );
    }

    #[test]
    fn the_header_says_where_the_checks_run() {
        let header = plan(&plain(4), Env::default())
            .expect("selected")
            .to_string();
        assert!(
            header.contains("the checks run on the sequential run, and a parallel run"),
            "{header}"
        );
        let header = plan(&plain(4).sim_sequential(), Env::default())
            .expect("selected")
            .to_string();
        assert!(header.contains("sequential only"), "{header}");
    }

    #[test]
    fn a_runtime_header_names_the_host_key_and_provisional_envelope_defaults() {
        let env = Env::ambient();
        let host = env.host.clone().expect("the ambient host");
        assert!(!host.cpu.is_empty() && host.cores > 0 && !host.kernel.is_empty());
        let runtime = Scenario::new(Question::Runtime, 4)
            .slots(30)
            .scheme(Scheme::D33LeanSig);
        let runtime = plan(&runtime, env.clone()).expect("selected");
        assert_ne!(runtime.backend, Backend::Sim);
        let runtime = runtime.to_string();
        assert!(
            runtime.contains(&format!(
                "  envelope: host {}; provisional defaults\n",
                host.key()
            )),
            "{runtime}"
        );
        assert!(runtime.contains(&host.tmpdir_fs), "{runtime}");
        let sim = plan(&plain(4), env).expect("selected").to_string();
        assert!(!sim.contains("  envelope: "), "{sim}");
    }

    #[test]
    fn the_needs_expose_the_timing_as_durations() {
        let needs = plain(4).needs().expect("needs");
        assert_eq!(needs.delta(), crate::preset::DELTA);
        assert_eq!(needs.slot_interval(), crate::preset::SLOT_INTERVAL);
    }

    #[test]
    fn every_outcome_mode_is_selected() {
        for outcome in [
            Outcome::ExpectViolation(None),
            Outcome::ExpectViolation(Some(Safety::NoEquivocation)),
            Outcome::Characterize,
        ] {
            let selection = plan(&plain(4).outcome(outcome), Env::default()).expect("selected");
            assert_eq!(selection.needs.outcome, outcome);
        }
    }

    #[test]
    fn byzantine_nodes_are_at_most_f() {
        let needs = plain(4).byzantine(3).needs().expect("one of four");
        assert_eq!(needs.byzantine, BTreeSet::from([3]));
        assert_eq!(needs.scopes[0].why, "declared byzantine");
        let reasons = refused(plain(4).byzantine(2).byzantine(3).byzantine(9));
        assert_eq!(
            reasons,
            [
                ".byzantine(9): node ids are 0..4",
                "3 nodes are declared .byzantine, and n = 4 tolerates at most f = 1"
            ]
        );
    }

    #[test]
    fn scopes_are_derived_from_the_ops_and_the_hatches() {
        let needs = plain(4)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept)
            .crash(Slot(30), 2, Loses::Memory)
            .sim_at(Slot(40), |_, _| {})
            .needs()
            .expect("needs");
        let scopes: Vec<String> = needs.scopes.iter().map(|scope| scope.to_string()).collect();
        assert_eq!(
            scopes,
            [
                "every node, slots 40.., by .sim_at(Slot(40), ..): a closure over the whole swarm",
                "node 1, slots 8..40, by .crash(Slot(10), 1, ..) and .restart(Slot(20), 1, \
                 Persist::Kept): 2 slots in flight before the crash, then the recovery allowance \
                 (10 slots) and K (10 slots) after the restart",
                "node 2, slots 28.., by .crash(Slot(30), 2, ..): 2 slots in flight before the \
                 crash, never restarted",
            ]
        );
    }

    #[test]
    fn more_than_f_down_at_once_is_labelled_never_refused() {
        let scenario = plain(4)
            .slots(61)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept)
            .crash(Slot(20), 2, Loses::Memory)
            .crash(Slot(30), 3, Loses::Memory);
        let selection = plan(&scenario, Env::default()).expect("selected");
        let label = "2 of 4 down from slot 30 exceeds f = 1: the floor will fail".to_owned();
        assert!(selection.preconditions.contains(&label), "{selection}");
        let scenario = scenario.restart(Slot(40), 3, Persist::Kept);
        let selection = plan(&scenario, Env::default()).expect("selected");
        let label = "2 of 4 down from slot 30 exceeds f = 1: finalization stalls from slot 30 \
                     until slot 40, when a quorum is back"
            .to_owned();
        assert!(selection.preconditions.contains(&label), "{selection}");
        let scenario = scenario
            .crash(Slot(50), 1, Loses::Memory)
            .crash(Slot(50), 3, Loses::Memory);
        let selection = plan(&scenario, Env::default()).expect("selected");
        let quorum: Vec<&String> = selection
            .preconditions
            .iter()
            .filter(|precondition| precondition.contains("exceeds f"))
            .collect();
        assert_eq!(
            quorum,
            [
                &label,
                &"3 of 4 down from slot 50 exceeds f = 1: the floor will fail".to_owned()
            ],
            "{selection}"
        );
        let scenario = plain(4)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept)
            .crash(Slot(20), 2, Loses::Memory);
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert!(
            !selection
                .preconditions
                .iter()
                .any(|precondition| precondition.contains("exceeds f")),
            "{selection}"
        );
    }

    #[test]
    fn a_restart_far_behind_is_labelled_never_refused() {
        let scenario = plain(4)
            .slots(3_200)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(3_100), 1, Persist::Kept)
            .crash(Slot(20), 2, Loses::Memory)
            .restart(Slot(30), 2, Persist::Lost);
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert_eq!(selection.needs.sync.profile, SyncProfile::Default);
        assert_eq!(selection.needs.sync.restarts.len(), 1);
        let label = &selection.needs.sync.restarts[0];
        assert!(label.contains("3090 slots behind"), "{label}");
        assert!(label.contains("expected to State Sync"), "{label}");
        assert!(selection.preconditions.contains(label));
    }

    #[test]
    fn a_join_short_of_the_default_threshold_derives_the_small_profile() {
        let scenario = plain(4).slots(600).join(Slot(400), 3, Stores::Empty);
        let needs = scenario.needs().expect("needs");
        assert_eq!(needs.sync.profile, SyncProfile::Small);
        assert!(needs.sync.derived_reason.is_some());
        let selection = select(needs, Env::default()).expect("selected");
        assert!(
            selection
                .preconditions
                .iter()
                .any(|line| line.starts_with("sync profile small, derived: .join(Slot(400)"))
        );
    }

    #[test]
    fn a_join_past_the_default_threshold_keeps_the_default_profile() {
        let scenario = plain(4).slots(3_200).join(
            Slot(3_100),
            2,
            Stores::Stale {
                frozen_at: Slot(50),
            },
        );
        let needs = scenario.needs().expect("needs");
        assert_eq!(needs.sync.profile, SyncProfile::Default);
        assert!(needs.sync.derived_reason.is_none());
    }

    #[test]
    fn the_sync_threshold_needs_a_margin() {
        let pinned = |join: u64| {
            plain(4)
                .slots(600)
                .sync_profile(SyncProfile::Small)
                .join(Slot(join), 3, Stores::Empty)
        };
        let reasons = refused(pinned(310));
        assert_eq!(
            reasons,
            [
                ".join(Slot(310), 3, Stores::Empty) is 310 slots behind, from 50 slots below to 10 \
                 slots above the small sync profile's threshold of 300: it may catch up by Chain \
                 Sync or by State Sync, so neither its catch-up allowance nor its anchored \
                 milestone is known; join at Slot(249) or earlier to catch up by Chain Sync, or \
                 join at Slot(311) or later to State Sync, or remove .sync_profile(..) to let the \
                 runner derive the default profile"
            ]
        );
        for within in [250, 288] {
            assert!(!refused(pinned(within))[0].is_empty());
        }
        let chain = pinned(249).needs().expect("short of the margin");
        assert_eq!(chain.sync.profile, SyncProfile::Small);
        assert_eq!(chain.scopes[0].until, Until::Slot(269));
        let default = |join: u64| {
            plain(4)
                .slots(3_100)
                .sync_profile(SyncProfile::Default)
                .join(Slot(join), 3, Stores::Empty)
        };
        for within in [2_950, 2_968] {
            assert!(
                refused(default(within))[0].contains("join at Slot(2949) or earlier"),
                "{within}"
            );
        }
        let chain = default(2_949).needs().expect("short of the margin");
        assert_eq!(chain.scopes[0].until, Until::Slot(2_969));
        let state = pinned(311).needs().expect("past the margin");
        assert_eq!(state.scopes[0].until, Until::Anchored { bound: 361 });
        let derived = plain(4)
            .slots(600)
            .join(Slot(311), 3, Stores::Empty)
            .needs()
            .expect("derived");
        assert_eq!(derived.sync.profile, SyncProfile::Small);
        let derived = plain(4)
            .slots(600)
            .join(Slot(310), 3, Stores::Empty)
            .needs()
            .expect("a Chain Sync catch-up under the default profile");
        assert_eq!(derived.sync.profile, SyncProfile::Default);
        assert_eq!(derived.scopes[0].until, Until::Slot(330));
    }

    #[test]
    fn a_join_that_state_syncs_needs_room_to_sync() {
        let reasons = refused(plain(4).slots(360).join(Slot(320), 3, Stores::Empty));
        assert_eq!(
            reasons,
            [
                ".join(Slot(320), 3, Stores::Empty) leaves 40 slots after the join, and a join \
                 that State Syncs needs 50: set .slots(370) or more"
            ]
        );
        let reasons = refused(plain(4).slots(45).join(Slot(25), 3, Stores::Empty));
        assert_eq!(
            reasons,
            [
                ".join(Slot(25), 3, Stores::Empty): the recovery allowance (10 slots) and K (10 \
                 slots) after slot 25 runs to the end of the run at slot 45, so the floor judges \
                 nothing after it: set .slots(46) or more"
            ]
        );
        let needs = plain(4)
            .slots(46)
            .join(Slot(25), 3, Stores::Empty)
            .needs()
            .expect("a Chain Sync catch-up leaves a slot judged");
        assert_eq!(needs.scopes[0].until, Until::Slot(45));
    }

    #[test]
    fn a_short_late_start_catches_up_by_chain_sync_with_no_milestone() {
        let needs = plain(4)
            .join(Slot(15), 3, Stores::Empty)
            .join(
                Slot(40),
                2,
                Stores::Stale {
                    frozen_at: Slot(20),
                },
            )
            .needs()
            .expect("a short late start");
        assert_eq!(needs.sync.profile, SyncProfile::Default);
        assert!(needs.sync.derived_reason.is_none());
        let scopes: Vec<String> = needs.scopes.iter().map(|scope| scope.to_string()).collect();
        assert_eq!(
            scopes,
            [
                "node 3, slots 0..35, by .join(Slot(15), 3, Stores::Empty): a late start that \
                 catches up by Chain Sync: the recovery allowance (10 slots) and K (10 slots) \
                 after the join",
                "node 2, slots 18..60, by .join(Slot(40), 2, Stores::Stale { frozen_at: Slot(20) \
                 }): a late start that catches up by Chain Sync: the recovery allowance (10 \
                 slots) and K (10 slots) after the join",
            ]
        );
        assert_eq!(
            needs.sync.restarts,
            [
                ".join(Slot(15), 3, Stores::Empty) is 15 slots behind, under the default \
                 profile's threshold of 3000: a late start that catches up by Chain Sync, with no \
                 anchored milestone",
                ".join(Slot(40), 2, Stores::Stale { frozen_at: Slot(20) }) is 20 slots behind, \
                 under the default profile's threshold of 3000: a late start that catches up by \
                 Chain Sync, with no anchored milestone",
            ]
        );
        let selection = select(needs, Env::default()).expect("selected");
        assert!(
            selection
                .preconditions
                .contains(&selection.needs.sync.restarts[0])
        );
    }

    #[test]
    fn a_join_within_the_margin_is_refused_naming_what_would_work() {
        let stale = Stores::Stale {
            frozen_at: Slot(200),
        };
        let reasons = refused(
            plain(4)
                .slots(3_300)
                .sync_profile(SyncProfile::Default)
                .join(Slot(3_200), 3, stale),
        );
        assert_eq!(reasons.len(), 1);
        let why = &reasons[0];
        assert!(!why.contains(".crash(Slot(0)"), "{why}");
        for fix in [
            "3000 slots behind, from 50 slots below to 10 slots above the default sync profile's \
             threshold of 3000",
            "join at Slot(3149) or earlier to catch up by Chain Sync, or freeze its stores at \
             Slot(189) or earlier, or join at Slot(3211) or later to State Sync, or remove \
             .sync_profile(..) to let the runner derive the small profile",
        ] {
            assert!(why.contains(fix), "{fix}\n{why}");
        }
        let derived = plain(4)
            .slots(3_300)
            .join(Slot(3_200), 3, stale)
            .needs()
            .expect("the small profile syncs it");
        assert_eq!(derived.sync.profile, SyncProfile::Small);
        let reasons = refused(plain(4).slots(340).sync_profile(SyncProfile::Small).join(
            Slot(300),
            3,
            Stores::Empty,
        ));
        assert!(
            reasons[0].contains("join at Slot(311) or later with .slots(361) to State Sync"),
            "{reasons:?}"
        );
    }

    #[test]
    fn a_malformed_schedule_is_refused_with_each_reason() {
        let reasons = refused(
            plain(4)
                .restart(Slot(10), 1, Persist::Kept)
                .crash(Slot(20), 2, Loses::Memory)
                .crash(Slot(30), 2, Loses::Memory)
                .crash(Slot(40), 9, Loses::Memory)
                .crash(Slot(200), 0, Loses::Memory),
        );
        assert_eq!(
            reasons,
            [
                ".restart(Slot(10), 1, Persist::Kept): node 1 was not crashed",
                ".crash(Slot(30), 2, Loses::Memory): node 2 is down since Slot(20)",
                ".crash(Slot(40), 9, Loses::Memory): node ids are 0..4",
                ".crash(Slot(200), 0, Loses::Memory): the run ends at slot 100",
            ]
        );
    }

    #[test]
    fn restarts_and_crashes_need_a_live_incarnation_between_them() {
        let reasons = refused(
            plain(4)
                .crash(Slot(10), 1, Loses::Memory)
                .restart(Slot(10), 1, Persist::Kept)
                .crash(Slot(20), 2, Loses::Memory)
                .restart(Slot(30), 2, Persist::Kept)
                .crash(Slot(30), 2, Loses::Memory),
        );
        assert_eq!(
            reasons,
            [
                ".restart(Slot(10), 1, Persist::Kept): not after its crash at Slot(10); restart \
                 at Slot(11) or later",
                ".crash(Slot(30), 2, Loses::Memory): node 2 came up at Slot(30), a zero-length \
                 incarnation",
            ]
        );
    }

    #[test]
    fn joins_are_first_ops_and_happen_once() {
        let stale = Stores::Stale {
            frozen_at: Slot(400),
        };
        let reasons = refused(
            plain(4)
                .slots(1_000)
                .crash(Slot(5), 1, Loses::Memory)
                .join(Slot(400), 1, Stores::Empty)
                .join(Slot(500), 1, Stores::Empty)
                .join(Slot(400), 2, stale)
                .join(Slot(400), 3, Stores::Empty)
                .crash(Slot(400), 3, Loses::Memory),
        );
        assert_eq!(
            reasons,
            [
                ".crash(Slot(5), 1, Loses::Memory): node 1 joins later, and its join is its \
                 first op",
                ".join(Slot(400), 2, Stores::Stale { frozen_at: Slot(400) }): its stores must \
                 freeze before it joins, at a slot below Slot(400)",
                ".crash(Slot(400), 3, Loses::Memory): node 3 came up at Slot(400), a \
                 zero-length incarnation",
                ".join(Slot(500), 1, Stores::Empty): node 1 was up before; a join is a node's \
                 first op, and a node joins once",
            ]
        );
    }

    #[test]
    fn torn_restarts_name_each_log_once() {
        let torn = |logs| Persist::Torn { logs };
        let reasons = refused(
            plain(4)
                .crash(Slot(10), 1, Loses::Memory)
                .restart(Slot(20), 1, torn(vec![]))
                .crash(Slot(10), 2, Loses::Memory)
                .restart(
                    Slot(20),
                    2,
                    torn(vec![PersistLog::Cadence, PersistLog::Cadence]),
                ),
        );
        assert_eq!(reasons.len(), 2, "{reasons:?}");
        assert!(reasons[0].ends_with("a torn restart names the logs it tears"));
        assert!(reasons[1].ends_with("a log is named twice"));
    }

    #[test]
    fn a_node_source_past_n_is_refused() {
        let reasons = refused(plain(4).node_source(4, Source::Mempool));
        assert_eq!(reasons, [".node_source(4, ..): node ids are 0..4"]);
    }

    #[test]
    fn txs_need_mempool_targets_and_label_each_backend() {
        let window = Offset::deadline(10)..Offset::deadline(20);
        let reasons = refused(plain(4).node_source(1, Source::Mempool).txs(
            [1, 2],
            window.clone(),
            8,
        ));
        assert_eq!(
            reasons,
            [
                ".txs([1, 2], 1.2s..2.2s, 8): target 2's proposal source is Source::Random, and only a \
              mempool takes a client tx: set .source(Source::Mempool) or .node_source(2, \
              Source::Mempool)"
            ]
        );
        let scenario = plain(6).source(Source::Mempool).txs([0], window, 8);
        let needs = scenario.needs().expect("needs");
        let label = |backend: Backend| backend.labels(&needs)[0].label;
        assert_eq!(label(Backend::Sim), Label::Native);
        assert_eq!(label(Backend::InProcess), Label::Native);
        assert_eq!(label(Backend::Udp), Label::Native);
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert!(
            selection
                .preconditions
                .iter()
                .any(|line| line.starts_with("txs: n = 6 is above the 5 lanes")),
            "{selection}"
        );
    }

    #[test]
    fn txs_read_a_configured_target_s_source_from_its_node_config() {
        let window = Offset::deadline(10)..Offset::deadline(20);
        let mempool = |config: &mut Config| config.node.proposal.source = SourceKind::Mempool;
        let scenario = plain(4).node_config(1, mempool).txs([1], window.clone(), 8);
        assert!(scenario.needs().is_ok());
        let reasons = refused(plain(4).node_config(2, |_| {}).txs([2], window, 8));
        assert_eq!(
            reasons,
            [
                ".txs([2], 1.2s..2.2s, 8): target 2's proposal source is Source::Random, and only a \
              mempool takes a client tx: set .source(Source::Mempool) or set it in node 2's \
              .node_config"
            ]
        );
    }

    #[test]
    fn tx_workloads_and_their_oracles_refuse_what_cannot_be_judged() {
        let window = Offset::deadline(10)..Offset::deadline(20);
        let mempools = || plain(4).source(Source::Mempool);
        let reasons = refused(
            mempools()
                .workload(Txs::new(Target::Random, window.clone(), 4).size(2_000))
                .workload(Txs::new(Target::RpcLike, window.clone(), 4).senders(0))
                .workload(
                    Txs::new(Target::nodes([1]), window.clone(), 4)
                        .resend(Duration::from_secs(10), 1),
                ),
        );
        assert_eq!(
            reasons,
            [
                ".workload(Txs::new(Target::Random, 1.2s..2.2s, 4).size(2000)): a payload over \
                 1024 bytes is invalid at every node",
                ".workload(Txs::new(Target::RpcLike, 1.2s..2.2s, 4).senders(0)): give it at least \
                 one sender",
                ".workload(Txs::new(Target::nodes([1]), 1.2s..2.2s, 4).resend(10s, 1)): the \
                 window, with its resends, must be non-empty and end before the run ends at slot \
                 100",
            ]
        );
        let reasons = refused(plain(4).node_source(1, Source::Mempool).workload(Txs::new(
            Target::RpcLike,
            window.clone(),
            4,
        )));
        let expected: Vec<String> = [0, 2, 3]
            .iter()
            .map(|to| {
                format!(
                    ".workload(Txs::new(Target::RpcLike, 1.2s..2.2s, 4)): target {to}'s proposal \
                     source is Source::Random, and only a mempool takes a client tx: set \
                     .source(Source::Mempool) or .node_source({to}, Source::Mempool)"
                )
            })
            .collect();
        assert_eq!(reasons, expected);
        let tweaked = mempools().node_config(2, |_| {}).workload(Txs::new(
            Target::RpcLike,
            window.clone(),
            4,
        ));
        assert_eq!(
            refused(tweaked),
            [
                ".workload(Txs::new(Target::RpcLike, 1.2s..2.2s, 4)): Target::RpcLike routes by \
                 the generated config, which a .node_config may change"
            ]
        );
        let duplicates = Outcome::ExpectViolation(Some(Safety::TxDuplicates));
        assert_eq!(
            refused(mempools().txs([1], window.clone(), 4).outcome(duplicates)),
            [
                "expect-violation of tx-duplicates: it fires only above a declared \
                 .max_duplicate_commits(n)"
            ]
        );
        assert_eq!(
            refused(plain(4).max_duplicate_commits(0).judge_scoped_txs()),
            [
                ".max_duplicate_commits(0): the scenario sends no tx",
                ".judge_scoped_txs(): the scenario sends no tx",
            ]
        );
        let bounded = mempools()
            .txs([1], window, 4)
            .max_duplicate_commits(0)
            .outcome(duplicates);
        assert!(bounded.needs().is_ok());
    }

    #[test]
    fn the_needs_and_the_refusal_serialize() {
        let scenario = plain(4)
            .crash(Slot(10), 2, Loses::Memory)
            .restart(Slot(20), 2, Persist::Lost)
            .join(
                Slot(3_050),
                3,
                Stores::Stale {
                    frozen_at: Slot(20),
                },
            )
            .slots(3_200)
            .node_source(1, Source::Mempool)
            .sim_check(|_, _| {});
        let needs = serde_json::to_value(scenario.needs().expect("needs")).expect("serializes");
        assert_eq!(needs["scheme"], "d33_leansig");
        assert_eq!(needs["sync"]["profile"], "default");
        assert_eq!(needs["schedule"][0]["at"], 10);
        assert_eq!(needs["schedule"][0]["op"]["kind"], "crash");
        assert_eq!(
            needs["schedule"][2]["op"]["stores"]["stale"]["frozen_at"],
            20
        );
        assert_eq!(needs["sim_hatches"][0]["name"], ".sim_check(..)");
        assert_eq!(needs["node_sources"]["1"], "mempool");
        let refusal = plan(&plain(41).pin(Backend::Udp), Env::default()).expect_err("refused");
        let refusal = serde_json::to_value(&refusal).expect("serializes");
        assert_eq!(refusal["no_backend"]["backends"][0][0], "sim");
    }

    #[test]
    fn a_question_alone_that_refuses_says_so() {
        let operations = Scenario::new(Question::Operations, 4)
            .slots(10)
            .scheme(Scheme::D33LeanSig);
        let hint = "refused by the question alone: no op in this scenario needs an operations \
                    backend; state the attack's op, or ask a protocol question for the sim";
        let refusal = plan(&operations, Env::default()).expect_err("refused");
        assert!(refusal.to_string().contains(hint), "{refusal}");
        let refusal = plan(
            &operations
                .crash(Slot(5), 1, Loses::QueuedWrites)
                .restart(Slot(8), 1, Persist::Kept),
            Env::default(),
        )
        .expect_err("refused");
        assert!(!refusal.to_string().contains("question alone"), "{refusal}");
        let refusal = plan(&plain(41).pin(Backend::Udp), Env::default()).expect_err("refused");
        assert!(!refusal.to_string().contains("question alone"), "{refusal}");
    }

    #[test]
    fn nodes_with_a_sim_node_are_labelled_counted_correct_and_past_f() {
        let selection = plan(
            &plain(4).sim_node(2, |node| node.validator()),
            Env::default(),
        )
        .expect("selected");
        let labels: Vec<&String> = selection
            .preconditions
            .iter()
            .filter(|line| line.contains(".sim_node"))
            .collect();
        assert_eq!(labels.len(), 1, "{selection}");
        assert!(
            labels[0].starts_with(
                "counted correct: node 2 carries a .sim_node, which may carry a \
                 behavior, and is not declared .byzantine, so the safety oracles judge it"
            ),
            "{selection}"
        );
        let selection = plan(
            &plain(4).byzantine(2).sim_node(2, |node| node.validator()),
            Env::default(),
        )
        .expect("selected");
        assert!(
            !selection
                .preconditions
                .iter()
                .any(|line| line.contains(".sim_node")),
            "{selection}"
        );
        let selection = plan(
            &plain(4)
                .byzantine(1)
                .sim_node(2, |node| node.validator())
                .sim_node(3, |node| node.validator()),
            Env::default(),
        )
        .expect("selected");
        let header = selection.to_string();
        assert!(
            header.contains("counted correct: nodes 2, 3 carry a .sim_node"),
            "{header}"
        );
        assert!(
            header.contains(
                "nodes 1, 2, 3 carry a .sim_node, have sends a drop rule may withhold, are a \
                 claimed sender of an .inject, restart over lost persist, or are declared .byzantine: 3 \
                 exceeds f = 1"
            ),
            "{header}"
        );
    }

    #[test]
    fn link_latency_is_native_on_the_sim_and_refused_when_malformed() {
        let slow = std::time::Duration::from_millis(500);
        let selection = plan(
            &plain(4).link_latency(Slot(10), Slot(20), slow),
            Env::default(),
        )
        .expect("selected");
        assert_eq!(selection.labels[0].label, Label::Native);
        let refusal = plan(
            &plain(4)
                .link_latency(Slot(10), Slot(20), slow)
                .pin(Backend::InProcess),
            Env::default(),
        )
        .expect_err("refused");
        assert!(
            unmet(&refusal, Backend::InProcess)
                .iter()
                .any(|why| why
                    .contains("a whole-network latency or jitter is the sim's network model")),
            "{refusal}"
        );
        let reasons = refused(
            plain(4)
                .link_latency(Slot(30), Slot(20), slow)
                .link_latency(Slot(40), Slot(60), std::time::Duration::from_millis(10))
                .link_latency(Slot(50), Slot(100), slow),
        );
        assert_eq!(reasons.len(), 4, "{reasons:?}");
        assert!(
            reasons[0].contains("restore after it starts"),
            "{reasons:?}"
        );
        assert!(reasons[1].contains("at or below the sim's base link latency of 10ms"));
        assert!(reasons[2].starts_with(".link_latency(Slot(50), Slot(100), 500ms): restore"));
        assert_eq!(
            reasons[3],
            ".link_latency(Slot(50), Slot(100), 500ms) overlaps .link_latency(Slot(40), \
             Slot(60), 10ms)"
        );
        let reasons = refused(
            plain(4)
                .link_latency(Slot(10), Slot(20), slow)
                .sim_network(|_| crate::sim::reliable()),
        );
        assert!(
            reasons[0].contains("would replace .sim_network"),
            "{reasons:?}"
        );
        for at in [5, 15] {
            let reasons = refused(plain(4).sim_at(Slot(at), |_, _| {}).link_latency(
                Slot(10),
                Slot(20),
                slow,
            ));
            assert_eq!(
                reasons,
                [format!(
                    ".link_latency(Slot(10), Slot(20), 500ms) sets the network at Slot(10) and \
                     Slot(20), and would replace any network .sim_at(Slot({at}), ..) sets: give \
                     the .sim_at at Slot(20) or later"
                )]
            );
        }
        let after = plain(4)
            .sim_at(Slot(20), |_, _| {})
            .link_latency(Slot(10), Slot(20), slow);
        assert!(after.needs().is_ok());
    }

    #[test]
    fn windows_whose_recovery_runs_past_the_end_are_refused_naming_the_slots() {
        let slow = std::time::Duration::from_millis(500);
        let reasons = refused(
            plain(4)
                .slots(40)
                .link_latency(Slot(20), Slot(35), slow)
                .link_latency(Slot(5), Slot(10), slow)
                .sim_drop_during(Slot(10), Slot(30), [1], |_| Box::new(|_, _| true))
                .sim_delay_during(Slot(10), Slot(29), [2], |_| Box::new(|_, _, _| None)),
        );
        assert_eq!(
            reasons,
            [
                ".sim_drop_during(Slot(10), Slot(30), [1], ..): the recovery allowance (10 slots) \
                 after slot 30 runs to the end of the run at slot 40, so the floor judges nothing \
                 after it: set .slots(41) or more",
                ".link_latency(Slot(20), Slot(35), 500ms): the recovery allowance (10 slots) after \
                 slot 35 runs to the end of the run at slot 40, so the floor judges nothing after \
                 it: set .slots(46) or more",
            ]
        );
        let needs = plain(4)
            .slots(40)
            .outcome(Outcome::Characterize)
            .crash(Slot(30), 1, Loses::Memory)
            .restart(Slot(35), 1, Persist::Kept)
            .needs()
            .expect("needs");
        assert!(
            needs.scopes[0]
                .to_string()
                .starts_with("node 1, slots 28..40, by"),
            "{:?}",
            needs.scopes
        );
    }

    #[test]
    fn a_restart_without_room_for_its_catch_up_is_refused_when_asserted() {
        let late = plain(4)
            .slots(40)
            .crash(Slot(15), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept);
        assert_eq!(
            refused(late),
            [
                ".restart(Slot(20), 1, Persist::Kept): the recovery allowance (10 slots) and K \
                 (10 slots) after slot 20 runs to the end of the run at slot 40, so the floor \
                 judges nothing after it: set .slots(41) or more"
            ]
        );
        let roomy = plain(4)
            .slots(41)
            .crash(Slot(15), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept);
        assert!(roomy.needs().is_ok());
        let characterized = plain(4)
            .slots(40)
            .outcome(Outcome::Characterize)
            .crash(Slot(15), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept);
        assert!(characterized.needs().is_ok());
    }

    #[test]
    fn a_scoped_delay_is_labelled_and_refused_when_malformed() {
        let header = plan(
            &plain(4).sim_delay([1, 2], |_| Box::new(|_, _, _| None)),
            Env::default(),
        )
        .expect("selected")
        .to_string();
        assert!(
            header.contains(
                ".sim_delay([1, 2], ..): a send delay the harness applies only to what nodes 1, 2 \
                 send, and counts; not a behavior, and not counted toward f"
            ),
            "{header}"
        );
        assert!(!header.contains("exceeds f"), "{header}");
        let reasons = refused(
            plain(4)
                .sim_delay([], |_| Box::new(|_, _, _| None))
                .sim_delay_during(Slot(20), Slot(10), [5], |_| Box::new(|_, _, _| None)),
        );
        assert_eq!(
            reasons,
            [
                ".sim_delay([], ..): name the nodes whose sends it may delay",
                ".sim_delay_during(Slot(20), Slot(10), [5], ..): node 5 is out of range, node ids \
                 are 0..4",
                ".sim_delay_during(Slot(20), Slot(10), [5], ..): the window must be non-empty and \
                 end by slot 100",
            ]
        );
    }

    #[test]
    fn crossing_ignores_the_pin_refuses_emulated_rows_even_allowed_and_keeps_the_cap() {
        let cross = |scenario: &Scenario, backend| {
            crossing(backend, scenario.needs().expect("needs"), Env::default())
        };
        let refused = |scenario: &Scenario, backend| match cross(scenario, backend) {
            Ok(selection) => panic!("crossed: {selection}"),
            Err(refusal) => unmet(&refusal, backend),
        };
        let pinned = cross(&plain(4).pin(Backend::InProcess), Backend::Udp).expect("crossed");
        assert!(pinned.crossed);
        assert_eq!(pinned.needs.pin, Some(Backend::InProcess));
        let crashed = plain(4)
            .crash(Slot(10), 1, Loses::QueuedWrites)
            .restart(Slot(20), 1, Persist::Kept)
            .allow_emulated(OpKind::Crash);
        assert_eq!(
            refused(&crashed, Backend::InProcess),
            [
                ".crash(Slot(10), 1, Loses::QueuedWrites) runs emulated: the ledger writer \
              finishes the block in hand"
            ]
        );
        cross(&crashed, Backend::Udp).expect("native on udp");
        let held = Hold {
            until: Trigger::Booted {
                node: 2,
                incarnation: 1,
            },
            after: std::time::Duration::from_millis(5),
            cap: Offset::deadline(19),
        };
        let holding = plain(4)
            .crash(Slot(11), 2, Loses::Memory)
            .restart(Slot(12), 2, Persist::Kept)
            .hold_until(
                Slot(10)..Slot(20),
                Match::any().from([0]).to([1]).kinds(["vote"]),
                held,
            )
            .allow_emulated(OpKind::Hold);
        assert!(
            refused(&holding, Backend::Udp)
                .iter()
                .any(|why| why.ends_with(&format!("runs emulated: {UDP_HOLD}"))),
            "{:?}",
            refused(&holding, Backend::Udp)
        );
        cross(&holding, Backend::InProcess).expect("native in-process");
        assert!(
            refused(&plain(41), Backend::Udp)
                .iter()
                .any(|why| why.starts_with("n = 41 is above the udp ceiling of 40")),
            "{:?}",
            refused(&plain(41), Backend::Udp)
        );
    }

    #[test]
    fn typed_wire_rules_count_outbound_drops_toward_f_and_are_labelled_per_backend() {
        let window = Slot(10)..Slot(20);
        let by = std::time::Duration::from_millis(5);
        let withheld = plan(
            &plain(4)
                .byzantine(1)
                .drop_kind(window.clone(), [2], [0], ["vote"]),
            Env::default(),
        )
        .expect("selected");
        assert!(
            withheld.to_string().contains(
                "nodes 1, 2 carry a .sim_node, have sends a drop rule may withhold, are a claimed \
                 sender of an .inject, restart over lost persist, or are declared .byzantine: 2 \
                 exceeds f = 1"
            ),
            "{withheld}"
        );
        let typed = || {
            plain(4)
                .byzantine(1)
                .partition(window.clone(), [[0, 1], [2, 3]])
                .isolate(window.clone(), 2)
                .delay(window.clone(), [2], [0], ["vote"], by)
                .late_votes(window.clone(), 3, by)
        };
        let needs = typed().needs().expect("needs");
        let scoped: Vec<Vec<u64>> = needs
            .wire_rules
            .iter()
            .map(|scope| scope.nodes.iter().copied().collect())
            .collect();
        assert_eq!(scoped, [vec![0, 1, 2, 3], vec![2], vec![2], vec![3]]);
        let selection = plan(&typed(), Env::default()).expect("selected");
        assert_eq!(selection.backend, Backend::Sim);
        assert!(!selection.to_string().contains("exceeds f"), "{selection}");
        let udp = plan(&typed().pin(Backend::Udp), Env::default()).expect("selected");
        let labels: Vec<Label> = udp.labels.iter().map(|named| named.label).collect();
        assert_eq!(labels, [Label::Native; 4], "{udp}");
        let held = Hold {
            until: Trigger::Booted {
                node: 2,
                incarnation: 1,
            },
            after: by,
            cap: Offset::deadline(19),
        };
        let holding = || {
            plain(4)
                .crash(Slot(11), 2, Loses::Memory)
                .restart(Slot(12), 2, Persist::Kept)
                .hold_until(
                    window.clone(),
                    Match::any().from([0]).to([1]).kinds(["vote"]),
                    held,
                )
                .pin(Backend::Udp)
        };
        let refusal = plan(&holding(), Env::default()).expect_err("refused");
        assert!(
            unmet(&refusal, Backend::Udp)
                .iter()
                .any(|why| why.contains(&format!("runs emulated ({UDP_HOLD})"))),
            "{refusal}"
        );
        let udp = plan(&holding().allow_emulated(OpKind::Hold), Env::default()).expect("selected");
        assert!(
            udp.to_string()
                .contains("a held datagram waits until the mux binds the restarted child"),
            "{udp}"
        );
        let large = plain(4)
            .drop_kind(window.clone(), [1], [0], ["proposal-resp"])
            .pin(Backend::Udp);
        let refusal = plan(&large, Env::default()).expect_err("refused");
        assert!(
            unmet(&refusal, Backend::Udp).contains(
                &".drop_kind(Slot(10)..Slot(20), [1], [0], {\"proposal-resp\"}) is unsupported: a \
                  kind matcher naming proposal-resp, metablock-resp or state-resp: they arrive on \
                  UDP as fragments the mux sees only by family"
                    .to_owned()
            ),
            "{refusal}"
        );
        let sub_timer = plain(4)
            .delay(
                window.clone(),
                [2],
                [0],
                ["vote"],
                std::time::Duration::from_micros(900),
            )
            .pin(Backend::Udp);
        let refusal = plan(&sub_timer, Env::default()).expect_err("refused");
        assert!(
            unmet(&refusal, Backend::Udp).contains(
                &".delay(Slot(10)..Slot(20), [2], [0], {\"vote\"}, 900µs) is unsupported: a \
                  delay under the mux's timer resolution cannot be released on time"
                    .to_owned()
            ),
            "{refusal}"
        );
        let in_process = plan(&typed().pin(Backend::InProcess), Env::default()).expect("selected");
        assert!(
            in_process
                .to_string()
                .contains("the hub holds each delayed datagram"),
            "{in_process}"
        );
        let fine = plain(4)
            .delay(
                window.clone(),
                [2],
                [0],
                ["vote"],
                std::time::Duration::from_micros(900),
            )
            .pin(Backend::InProcess);
        let refusal = plan(&fine, Env::default()).expect_err("refused");
        assert!(
            unmet(&refusal, Backend::InProcess).contains(
                &".delay(Slot(10)..Slot(20), [2], [0], {\"vote\"}, 900µs) is unsupported: a \
                  delay under the hub's timer resolution cannot be released on time"
                    .to_owned()
            ),
            "{refusal}"
        );
        let zero = Rule {
            name: "zero".to_owned(),
            window: window.clone(),
            matcher: Match::any().kinds([]),
            action: Action::Delay(std::time::Duration::ZERO),
        };
        let reasons = refused(
            plain(4)
                .partition(window.clone(), [vec![0, 1], vec![1, 2, 3]])
                .partition(window.clone(), [vec![0, 1, 2, 3]])
                .partition(window.clone(), [[0], [1]])
                .partition(window.clone(), [vec![0, 1], vec![], vec![2, 3]])
                .drop_kind(window.clone(), [], [0], ["vote"])
                .drop_kind(window.clone(), [1], [0], ["votes"])
                .delay(window.clone(), [], [7], ["vote"], by)
                .late_votes(window, 1, std::time::Duration::ZERO)
                .rule(zero),
        );
        assert_eq!(
            reasons,
            [
                ".partition(Slot(10)..Slot(20), [[0, 1], [1, 2, 3]]): a node belongs to one group"
                    .to_owned(),
                ".partition(Slot(10)..Slot(20), [[0, 1, 2, 3]]): a partition needs two sides"
                    .to_owned(),
                ".partition(Slot(10)..Slot(20), [[0], [1]]): nodes 2, 3 in no group; name every \
                 node, or one group to cut from the rest"
                    .to_owned(),
                ".partition(Slot(10)..Slot(20), [[0, 1], [], [2, 3]]): a group is empty".to_owned(),
                ".drop_kind(Slot(10)..Slot(20), [], [0], {\"vote\"}): name its senders".to_owned(),
                format!(
                    ".drop_kind(Slot(10)..Slot(20), [1], [0], {{\"votes\"}}): \"votes\" is not a \
                     wire kind, which are {}",
                    WIRE_KINDS.join(", ")
                ),
                ".delay(Slot(10)..Slot(20), [], [7], {\"vote\"}, 5ms): name its senders".to_owned(),
                ".delay(Slot(10)..Slot(20), [], [7], {\"vote\"}, 5ms): node 7 is out of range, \
                 node ids are 0..4"
                    .to_owned(),
                ".late_votes(Slot(10)..Slot(20), 1, 0ns): a zero delay changes nothing".to_owned(),
                ".rule(\"zero\"): name its kinds".to_owned(),
                ".rule(\"zero\"): a zero delay changes nothing".to_owned(),
            ]
        );
    }

    #[test]
    fn a_slot_matcher_needs_named_cadence_kinds_and_a_slot() {
        let about = |name: &str, matcher: Match, slots: Range<u64>| Rule {
            name: name.to_owned(),
            window: Slot(10)..Slot(20),
            matcher: matcher.about(Slot(slots.start)..Slot(slots.end)),
            action: Action::Drop,
        };
        let reasons = refused(
            plain(4)
                .rule(about("unnamed", Match::any(), 12..13))
                .rule(about("tx", Match::any().kinds(["vote", "tx"]), 12..13))
                .rule(about(
                    "malformed",
                    Match::any().kinds(["cadence-malformed"]),
                    12..13,
                ))
                .rule(about("empty", Match::any().kinds(["vote"]), 12..12))
                .rule(about(
                    "votes",
                    Match::any().kinds(["vote", "coda-vote1"]),
                    12..13,
                )),
        );
        let no_slot = "a slot matcher on kinds that carry no slot; name Cadence kinds";
        assert_eq!(
            reasons,
            [
                format!(".rule(\"unnamed\"): {no_slot}"),
                format!(".rule(\"tx\"): {no_slot}"),
                format!(".rule(\"malformed\"): {no_slot}"),
                ".rule(\"empty\"): an empty slot range matches nothing".to_owned(),
            ]
        );
        let hold = Hold {
            until: Trigger::Booted {
                node: 2,
                incarnation: 1,
            },
            after: Duration::from_millis(10),
            cap: Offset::deadline(19),
        };
        let unnamed = refused(plain(4).hold_until(Slot(10)..Slot(20), Match::any(), hold));
        for what in ["senders", "recipients", "kinds"] {
            let named = format!(": name its {what}");
            assert!(
                unnamed.iter().any(|reason| reason.ends_with(&named)),
                "{unnamed:?}"
            );
        }
        let framed = Rule {
            name: "framed".to_owned(),
            window: Slot(10)..Slot(20),
            matcher: Match::any().frame(FrameMatch::LongerThan(100)),
            action: Action::Hold(hold),
        };
        let reasons = refused(plain(4).rule(framed));
        for reason in [
            "name its senders",
            "name its recipients",
            "name its kinds",
            "a hold takes no frame matcher",
        ] {
            let reason = format!(".rule(\"framed\"): {reason}");
            assert!(reasons.contains(&reason), "{reasons:?}");
        }
    }

    #[test]
    fn drop_rule_nodes_count_toward_f_and_delay_nodes_do_not() {
        let selection = plan(
            &plain(4)
                .byzantine(1)
                .sim_drop([2], |_| Box::new(|_, _| true))
                .sim_delay([3], |_| Box::new(|_, _, _| None)),
            Env::default(),
        )
        .expect("selected");
        let header = selection.to_string();
        assert!(
            header.contains(
                "nodes 1, 2 carry a .sim_node, have sends a drop rule may withhold, are a claimed \
                 sender of an .inject, restart over lost persist, or are declared .byzantine: 2 \
                 exceeds f = 1"
            ),
            "{header}"
        );
        assert!(!header.contains("counted correct"), "{header}");
        assert!(
            header.contains(
                "precondition: declared .byzantine with no behavior: node 1 has no .behavior, no \
                 .sim_node, no wire rule and no injection signed as it, so it runs as a correct \
                 validator the safety oracles leave out\n"
            ),
            "{header}"
        );
        for behaved in [
            plain(4).byzantine(1).sim_node(1, |node| node.validator()),
            plain(4)
                .byzantine(1)
                .sim_delay([1], |_| Box::new(|_, _, _| None)),
        ] {
            let behaved = plan(&behaved, Env::default()).expect("selected");
            assert!(!behaved.to_string().contains("no behavior"), "{behaved}");
        }
        let lost = plan(
            &plain(4)
                .sim_drop([2], |_| Box::new(|_, _| true))
                .crash(Slot(10), 3, Loses::Memory)
                .restart(Slot(20), 3, Persist::Lost),
            Env::default(),
        )
        .expect("selected");
        assert!(
            lost.to_string().contains(
                "nodes 2, 3 carry a .sim_node, have sends a drop rule may withhold, are a claimed \
                 sender of an .inject, restart over lost persist, or are declared .byzantine: 2 \
                 exceeds f = 1"
            ),
            "{lost}"
        );
    }

    #[test]
    fn jitter_is_the_network_model_labelled_and_refused_beside_a_sim_network() {
        let jitter = std::time::Duration::from_millis(1);
        let selection = plan(&plain(4).jitter(jitter), Env::default()).expect("selected");
        assert!(selection.needs.scopes.is_empty());
        assert!(
            selection.preconditions.contains(
                &"network: every link 10ms plus up to 1ms of jitter hashed from the link and send \
                  time, under any .link_latency delay too (.jitter(1ms)); the network model, so \
                  it scopes nothing"
                    .to_owned()
            ),
            "{selection}"
        );
        let refusal =
            plan(&plain(4).jitter(jitter).pin(Backend::Udp), Env::default()).expect_err("refused");
        assert!(
            unmet(&refusal, Backend::Udp).contains(
                &".jitter(1ms) is unsupported: a whole-network latency or jitter is the sim's \
                  network model; a .link delay of at least the timer resolution runs on every \
                  backend"
                    .to_owned()
            ),
            "{refusal}"
        );
        let reasons = refused(
            plain(4)
                .jitter(std::time::Duration::ZERO)
                .sim_network(|_| crate::sim::reliable()),
        );
        assert_eq!(
            reasons,
            [
                ".jitter(0ns): a zero jitter changes nothing",
                ".jitter(0ns) sets the base network and would replace .sim_network(..)'s: give \
                 one of them",
            ]
        );
        assert_eq!(
            refused(plain(4).jitter(std::time::Duration::from_nanos(500))),
            [
                ".jitter(500ns): jitter is drawn in whole microseconds, so under 1µs it changes nothing"
            ]
        );
    }

    #[test]
    fn a_geo_network_is_the_network_model_labelled_and_refused_beside_other_networks() {
        use crate::scenario::{GeoNet, GeoTable, VoteSize};
        let net = GeoNet {
            table: GeoTable::McpTestnet,
            jitter: std::time::Duration::from_millis(3),
            uplink_bps: 16_000_000,
            vote_size: VoteSize::Wire,
        };
        let selection = plan(&plain(4).geo_network(net), Env::default()).expect("selected");
        assert!(selection.needs.scopes.is_empty());
        assert!(
            selection.preconditions.contains(
                &"network: the validators placed over McpTestnet, up to 3ms of jitter, a 16000000 \
                  bit/s uplink with priority classes, Wire vote sizes; the network model, so it \
                  scopes nothing"
                    .to_owned()
            ),
            "{selection}"
        );
        for backend in [Backend::InProcess, Backend::Udp] {
            let refusal =
                plan(&plain(4).geo_network(net).pin(backend), Env::default()).expect_err("refused");
            assert!(
                unmet(&refusal, backend).contains(&format!(
                    "{net} is unsupported: a geographic network with a bounded uplink is the \
                     sim's network model"
                )),
                "{refusal}"
            );
        }
        let beside = refused(
            plain(4)
                .geo_network(net)
                .geo_network(net)
                .jitter(std::time::Duration::from_millis(1))
                .link_latency(Slot(10), Slot(20), std::time::Duration::from_millis(500))
                .sim_network(|_| crate::sim::reliable()),
        );
        let geo = format!("{net}");
        let beside: Vec<&String> = beside
            .iter()
            .filter(|reason| reason.contains(".geo_network("))
            .collect();
        assert_eq!(
            beside,
            [
                ".geo_network(..) is given 2 times: a run has one network, so give one".to_owned(),
                format!(
                    "{geo} sets the base network and would replace .sim_network(..)'s: give one \
                     of them"
                ),
                format!(
                    "{geo} sets the base network and would replace .jitter(1ms)'s: give the \
                     jitter in the GeoNet"
                ),
                format!(
                    ".link_latency(Slot(10), Slot(20), 500ms) sets the network at its slots and \
                     would replace {geo}: give one of them"
                ),
            ]
            .iter()
            .collect::<Vec<_>>()
        );
    }

    #[test]
    fn probes_observers_and_drop_rules_out_of_range_are_refused() {
        let reasons = refused(
            plain(4)
                .sim_probe(Slot(100), |_, _| {})
                .sim_observe(4, |_, _| {})
                .sim_drop([], |_| Box::new(|_, _| true))
                .sim_drop_during(Slot(5), Slot(101), [7], |_| Box::new(|_, _| true)),
        );
        assert_eq!(
            reasons,
            [
                ".sim_probe(Slot(100), ..): the run ends at slot 100",
                ".sim_observe(4, ..): node ids are 0..4",
                ".sim_drop([], ..): name the nodes whose messages it may drop",
                ".sim_drop_during(Slot(5), Slot(101), [7], ..): node 7 is out of range, node ids \
                 are 0..4",
                ".sim_drop_during(Slot(5), Slot(101), [7], ..): the window must be non-empty and \
                 end by slot 100",
            ]
        );
    }

    fn offset_ms(ms: i64) -> Offset {
        Offset::from_millis(ms)
    }

    #[test]
    fn a_clock_offset_is_native_on_the_sim_a_precondition_and_scopes_nothing() {
        let scenario = plain(4)
            .clock_offset(2, offset_ms(-150))
            .clock_offset(0, offset_ms(150));
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert_eq!(selection.backend, Backend::Sim);
        assert!(selection.needs.scopes.is_empty(), "{selection}");
        assert_eq!(
            selection
                .needs
                .clock_offsets
                .iter()
                .map(|o| o.node)
                .collect::<Vec<_>>(),
            [0, 2]
        );
        let header = selection.to_string();
        for line in [
            "  .clock_offset(0, 150ms): native\n",
            "  .clock_offset(2, -150ms): native\n",
            "  precondition: clocks: node 0 150ms ahead, node 2 150ms behind of true time \
             (.clock_offset), constant; part of the timing model, not a disruption: not counted \
             toward f, and it scopes nothing\n",
        ] {
            assert!(header.contains(line), "{line}\n{header}");
        }
        assert!(!header.contains("exceeds f"), "{header}");
        assert!(!header.contains("run end"), "{header}");
        assert_eq!(selection.needs.clock_tail, None);
        let lagging = plain(4)
            .timing(TimingPreset::Wan { delta_ms: 400 })
            .clock_offset(2, offset_ms(-3_000))
            .clock_offset(0, offset_ms(-1_000))
            .clock_offset(1, offset_ms(2_000));
        let needs = lagging.needs().expect("needs");
        assert!(needs.scopes.is_empty());
        assert_eq!(
            needs.clock_tail,
            Some(ClockTail {
                behind: 2,
                silent: BTreeSet::new(),
                lag: std::time::Duration::from_secs(1),
                extension: std::time::Duration::from_millis(2_200),
            })
        );
        let runtime = Scenario::new(Question::Runtime, 4)
            .seed(1)
            .slots(100)
            .scheme(Scheme::D33LeanSig)
            .clock_offset(0, offset_ms(150));
        let refusal = plan(&runtime, Env::default()).expect_err("no runtime clock seam");
        assert!(
            unmet(&refusal, Backend::InProcess).contains(
                &".clock_offset(0, 150ms) is unsupported: a skewed clock needs a clock seam this \
                  backend does not have yet"
                    .to_owned()
            ),
            "{refusal}"
        );
        let value = serde_json::to_value(&selection.needs).expect("serializes");
        assert_eq!(
            value["clock_offsets"][1],
            serde_json::json!({ "node": 2, "offset_ns": -150_000_000 })
        );
    }

    #[test]
    fn a_malformed_clock_offset_is_refused() {
        let reasons = refused(
            plain(4)
                .clock_offset(4, offset_ms(1))
                .clock_offset(1, offset_ms(1))
                .clock_offset(1, offset_ms(2))
                .clock_offset(3, Offset::ZERO),
        );
        assert_eq!(
            reasons,
            [
                ".clock_offset(4, 1ms): node ids are 0..4",
                ".clock_offset(1, ..) is given twice: a node has one clock",
                ".clock_offset(3, 0ns): a zero offset changes nothing",
            ]
        );
    }

    pub(super) fn injection(at: Offset, to: u64, claimed: u64) -> Injection {
        let message = CadenceWireMsg::Finalized {
            slot: Slot(20),
            metablock: Lanes::new(4, |_| Entry::Excluded),
        };
        Injection {
            at,
            to,
            claimed,
            message: cadence_message(message),
        }
    }

    #[test]
    fn an_injection_is_native_on_the_sim_and_scopes_its_recipients_for_its_window() {
        let at = Offset::deadline(12);
        let scenario = plain(4).inject((0..4).map(|to| injection(at, to, (to + 1) % 4)));
        let selection = plan(&scenario, Env::default()).expect("selected");
        let header = selection.to_string();
        assert!(
            header.contains(
                "  .inject(..) at 1.4s: native; 4 finalized to nodes 0, 1, 2, 3, under claimed \
                 senders 0, 1, 2, 3\n"
            ),
            "{header}"
        );
        let scopes: Vec<String> = selection
            .needs
            .scopes
            .iter()
            .map(|scope| scope.to_string())
            .collect();
        assert_eq!(scopes.len(), 4);
        assert_eq!(
            scopes[0],
            "node 0, slots 10..22, by .inject(..) at 1.4s: it receives messages under claimed \
             senders (2 slots in flight before the first), then the recovery allowance (10 \
             slots) after the last"
        );
        assert!(
            header.contains(
                "nodes 0, 1, 2, 3 carry a .sim_node, have sends a drop rule may withhold, are a \
                 claimed sender of an .inject, restart over lost persist, or are declared .byzantine: 4 \
                 exceeds f = 1"
            ),
            "{header}"
        );
        let one = plan(
            &plain(4).inject((1..4).map(|to| injection(at, to, 0))),
            Env::default(),
        )
        .expect("selected");
        assert!(!one.to_string().contains("exceeds f"), "{one}");
        let spread = plain(4).inject([injection(Offset::deadline(5), 1, 0), injection(at, 2, 0)]);
        let needs = spread.needs().expect("needs");
        assert_eq!(
            needs.injects[0].to_string(),
            ".inject(..) from 700ms to 1.4s"
        );
        assert_eq!(
            (needs.scopes[0].from, needs.scopes[0].until),
            (3, Until::Slot(22))
        );
        let value = serde_json::to_value(&needs.injects[0]).expect("serializes");
        assert_eq!(value["kinds"], serde_json::json!({ "finalized": 2 }));
        assert_eq!(value["first_ns"], 700_000_000);
    }

    #[test]
    fn a_frame_template_derives_the_sim_transport_and_runs_natively_everywhere() {
        let window = Slot(10)..Slot(20);
        let framed = || plain(4).drop_last_fragment(window.clone(), 3);
        let needs = framed().needs().expect("needs");
        assert_eq!(
            needs.sim_transport.as_deref(),
            Some(
                ".drop_last_fragment(Slot(10)..Slot(20), 3) acts on frames, which only a \
                 transport makes"
            )
        );
        for backend in [Backend::Sim, Backend::InProcess, Backend::Udp] {
            let selection = plan(&framed().pin(backend), Env::default());
            let selection = selection.expect("selected");
            assert_eq!(selection.labels[0].label, Label::Native, "{backend}");
            assert!(
                selection
                    .preconditions
                    .iter()
                    .any(|line| line.contains("fragmenting scheme")),
                "{selection}"
            );
        }
    }

    #[test]
    fn a_link_or_mtu_that_changes_nothing_or_too_little_is_refused() {
        let window = Slot(10)..Slot(20);
        let link = |link: LinkFault| plain(4).link(window.clone(), [0], [1], link);
        let on_hub = |fault: LinkFault| plan(&link(fault).pin(Backend::InProcess), Env::default());
        let unanchored = on_hub(LinkFault {
            jitter: Duration::from_millis(5),
            ..LinkFault::default()
        });
        let refusal = unanchored.expect_err("refused");
        assert!(
            unmet(&refusal, Backend::InProcess)
                .iter()
                .any(|why| why.contains("a jitter with no base delay")),
            "{refusal}"
        );
        let short = on_hub(LinkFault {
            delay: Duration::from_micros(500),
            jitter: Duration::from_millis(5),
            ..LinkFault::default()
        });
        assert!(
            unmet(&short.expect_err("refused"), Backend::InProcess)
                .iter()
                .any(|why| why.contains("under the hub's timer resolution"))
        );
        on_hub(LinkFault {
            delay: Duration::from_millis(5),
            jitter: Duration::from_micros(500),
            ..LinkFault::default()
        })
        .expect("a base delay over the timer carries a short jitter");
        assert_eq!(
            refused(link(LinkFault::default())),
            [
                ".link(Slot(10)..Slot(20), [0], [1], LinkFault { delay: 0ns, jitter: 0ns, loss: 0.0, \
                 duplicate: 0.0 }): a link with no delay, jitter, loss or duplicate changes nothing"
            ]
        );
        assert!(
            refused(link(LinkFault {
                duplicate: 1.5,
                ..LinkFault::default()
            }))[0]
                .ends_with("a duplicate is a chance between 0 and 1")
        );
        let duplicate = LinkFault {
            duplicate: 0.5,
            ..LinkFault::default()
        };
        let twice = link(duplicate).link(window.clone(), [0, 2], [1], duplicate);
        assert!(refused(twice)[0].ends_with(
            "both duplicates may match one message; give them disjoint windows, senders, \
                 recipients, kinds or slots"
        ));
        let networked = |scenario: Scenario| scenario.sim_network(|_| crate::sim::reliable());
        plan(&networked(link(duplicate)), Env::default())
            .expect("a duplicate without the sim transport keeps its network");
        let framed = networked(link(duplicate).drop_last_fragment(window.clone(), 2));
        assert!(refused(framed).iter().any(|why| why.ends_with(
            "a duplicate on the sim transport with a .sim_network(..), which may lose the \
             original, can't tell a copy from a delivery; drop one"
        )));
        assert!(
            refused(link(LinkFault {
                loss: 1.5,
                ..LinkFault::default()
            }))[0]
                .ends_with("a loss is a chance between 0 and 1")
        );
        assert!(
            refused(link(LinkFault {
                loss: 1e-7,
                ..LinkFault::default()
            }))[0]
                .ends_with("a loss under one in a million rounds to none")
        );
        assert!(
            refused(plain(4).mtu(window.clone(), MAX_FRAME_LEN))[0]
                .ends_with("so it drops nothing")
        );
    }

    #[test]
    fn a_full_loss_counts_its_senders_toward_f_and_a_partial_one_does_not() {
        let window = Slot(10)..Slot(20);
        let lossy = |loss| {
            let link = LinkFault {
                loss,
                ..LinkFault::default()
            };
            let needs = plain(4).link(window.clone(), [0], [1], link).needs();
            needs.expect("needs").wire_rules[0].withholds.clone()
        };
        assert_eq!(lossy(1.0), BTreeSet::from([0]));
        assert!(lossy(0.5).is_empty());
    }

    #[test]
    fn an_injection_a_real_transport_would_drop_derives_the_sim_transport() {
        let at = Offset::deadline(12);
        let derived = |injections: Vec<Injection>| {
            let needs = plain(4).inject(injections).needs().expect("needs");
            needs.sim_transport
        };
        let tx = Injection {
            message: WireMessage::Tx(Default::default()),
            ..injection(at, 2, 2)
        };
        assert_eq!(derived(vec![injection(at, 2, 1)]), None);
        assert_eq!(derived(vec![tx.clone()]), None);
        assert_eq!(plain(4).needs().expect("needs").sim_transport, None);
        assert_eq!(
            derived(vec![injection(at, 2, 2)]).as_deref(),
            Some(
                ".inject(..) at 1.4s claims the recipient's own id, which a real transport's \
                 sender check drops"
            )
        );
        assert_eq!(
            derived(vec![injection(at, 2, 2), injection(at, 1, 9)]).as_deref(),
            Some(
                ".inject(..) at 1.4s claims a non-member's id, which a real transport's sender \
                 check drops"
            )
        );
        let both = plain(4)
            .inject([injection(at, 1, 0)])
            .inject([tx, injection(Offset::deadline(14), 3, 3)])
            .needs()
            .expect("needs");
        assert!(
            both.sim_transport
                .as_deref()
                .is_some_and(|why| why.starts_with(".inject(..) from 1.4s to 1.6s claims the")),
            "{:?}",
            both.sim_transport
        );
        assert!(
            both.config_gen().node(0).node.validators[1].address.port() > 0,
            "the transport's configs carry synthetic addresses"
        );

        for claimed in [2, 9] {
            let scenario = plain(4).inject([injection(at, 2, claimed)]);
            let selection = plan(&scenario, Env::default()).expect("selected");
            assert_eq!(selection.backend, Backend::Sim);
            assert_eq!(selection.variant(), "sim (transport)");
            assert_eq!(
                selection.labels.last().map(|named| &named.label),
                Some(&Label::Native)
            );
            let header = selection.to_string();
            assert!(header.starts_with("sim (transport): "), "{header}");
            assert!(
                header.contains(
                    "  model: the sans-IO transport per node: real frames, fragments, reassembly \
                     and sender check; a .sim_drop, .sim_delay or link loss acts on a whole \
                     message before framing, and every frame of a message arrives at once and in \
                     order"
                ),
                "{header}"
            );
            assert!(
                header.contains(
                    "under claimed senders 2; the receiving transport's sender check decides what \
                     reaches the node"
                ) || claimed == 9,
                "{header}"
            );
        }
        let plain_header = plan(&plain(4), Env::default())
            .expect("selected")
            .to_string();
        assert!(plain_header.starts_with("sim: "), "{plain_header}");
        assert!(
            plain_header.contains("  model: no transport (whole messages"),
            "{plain_header}"
        );
    }

    fn fragments(
        scenario: Scenario,
        claimed: u64,
        to: impl IntoIterator<Item = u64>,
        ahead: u64,
        refresh_ms: u64,
    ) -> Scenario {
        let window = Offset::deadline(12)..Offset::deadline(20);
        let refresh = std::time::Duration::from_millis(refresh_ms);
        let kind = FragmentAttack::Conflicting;
        scenario.inject_fragment(kind, claimed, to, window, ahead, refresh)
    }

    #[test]
    fn a_fragment_inject_derives_the_sim_transport_and_labels_each_backend() {
        let scenario = fragments(plain(4), 0, [1, 2], 7, 50);
        let op = ".inject_fragment(FragmentAttack::Conflicting, 0, [1, 2], 1.4s..2.2s, 7, 50ms)";
        let needs = scenario.needs().expect("needs");
        assert_eq!(
            needs.sim_transport.as_deref(),
            Some(format!("{op} forges fragments, which only a transport reassembles").as_str())
        );
        let label = |backend: Backend| {
            backend
                .labels(&needs)
                .into_iter()
                .find(|named| named.op == op)
                .expect("labelled")
                .label
        };
        assert_eq!(label(Backend::Sim), Label::Native);
        assert_eq!(label(Backend::InProcess), Label::Native);
        assert_eq!(
            label(Backend::Udp),
            Label::Unsupported(
                "activation needs per-id reassembly outcomes from the hosted child, whose \
                 transport reassembles out of the harness's sight"
            )
        );
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert_eq!(selection.variant(), "sim (transport)");
        let header = selection.to_string();
        assert!(
            header.contains(&format!(
                "  {op}: native; attacker observes the claimed sender's fragment ids (a sequential \
                 counter visible on the path)"
            )),
            "{header}"
        );
        assert!(
            header.contains(&format!(
                "  precondition: {op} needs a fragmenting scheme: it acts only on messages node 0 \
                 fragments"
            )),
            "{header}"
        );
        let scopes: Vec<(Option<u64>, u64)> = needs
            .scopes
            .iter()
            .map(|scope| (scope.nodes, scope.from))
            .collect();
        assert_eq!(scopes, [(Some(1), 12), (Some(2), 12)]);
    }

    #[test]
    fn spam_partials_are_unsupported_on_the_sim_and_in_process() {
        let window = Offset::deadline(12)..Offset::deadline(20);
        let refresh = std::time::Duration::from_millis(50);
        let spam =
            plain(4).inject_fragment(FragmentAttack::SpamPartials, 0, [1], window, 7, refresh);
        let refusal = plan(&spam, Env::default()).expect_err("refused");
        assert!(
            unmet(&refusal, Backend::Sim).contains(
                &".inject_fragment(FragmentAttack::SpamPartials, 0, [1], 1.4s..2.2s, 7, 50ms) is \
                  unsupported: needs honest partials in flight; the sim delivers a message's \
                  frames at once (UDP)"
                    .to_owned()
            ),
            "{refusal}"
        );
        assert!(
            unmet(&refusal, Backend::InProcess).contains(
                &".inject_fragment(FragmentAttack::SpamPartials, 0, [1], 1.4s..2.2s, 7, 50ms) is \
                  unsupported: needs honest partials in flight; the hub hands a message's frames \
                  to the victim's port in one burst, open only between two of its polls (UDP)"
                    .to_owned()
            ),
            "{refusal}"
        );
    }

    #[test]
    fn the_claimed_sender_of_forged_fragments_is_not_counted_toward_f() {
        let at = Offset::deadline(12);
        let forged = plan(
            &fragments(plain(4).byzantine(1), 0, [2, 3], 7, 50),
            Env::default(),
        )
        .expect("selected");
        let header = forged.to_string();
        assert!(!header.contains("exceeds f"), "{header}");
        assert!(
            header.contains("node 0 is the victim, not the forger: not counted toward f"),
            "{header}"
        );
        let injected = plan(
            &plain(4).byzantine(1).inject([injection(at, 2, 0)]),
            Env::default(),
        )
        .expect("selected");
        assert!(injected.to_string().contains("exceeds f"), "{injected}");
    }

    #[test]
    fn a_byzantine_or_behaved_claimed_sender_is_refused() {
        let op = ".inject_fragment(FragmentAttack::Conflicting, 0, [2], 1.4s..2.2s, 7, 50ms)";
        assert_eq!(
            refused(fragments(plain(4).byzantine(0), 0, [2], 7, 50)),
            [format!(
                "{op}: claimed sender 0 is declared .byzantine, and the attack forges as a \
                 correct node that the safety oracles judge: claim a node that is neither"
            )]
        );
        assert_eq!(
            refused(fragments(plain(4).behavior(0, Mute::new), 0, [2], 7, 50)),
            [format!(
                "{op}: claimed sender 0 carries a .behavior, and the attack forges as a correct \
                 node that the safety oracles judge: claim a node that is neither"
            )]
        );
    }

    #[test]
    fn a_fragment_inject_outside_the_transports_limits_is_refused() {
        let op = |claimed: u64, to: &str, ahead: u64, refresh: &str| {
            format!(
                ".inject_fragment(FragmentAttack::Conflicting, {claimed}, [{to}], 1.4s..2.2s, \
                 {ahead}, {refresh})"
            )
        };
        let reasons = refused(fragments(
            fragments(fragments(plain(4), 1, [1, 7], 8, 1_000), 4, [], 0, 0),
            0,
            [1],
            7,
            999,
        ));
        let (first, second) = (op(1, "1, 7", 8, "1s"), op(4, "", 0, "0ns"));
        assert_eq!(
            reasons,
            [
                format!("{first}: victim 7 is out of range, node ids are 0..4"),
                format!(
                    "{first}: node 1 is both the claimed sender and a victim, and a node never \
                     reassembles its own messages"
                ),
                format!(
                    "{first}: ahead must be 1..=7: the forged partials and one honest message in \
                     flight then fit the 8 partial messages a victim holds per sender, so the \
                     forgeries evict nothing honest and every kill is a contradiction"
                ),
                format!(
                    "{first}: the refresh must be above zero and under the transport's \
                     reassembly timeout of 1s, the plan's bound: the attacker re-reads the \
                     sender's ids only at a refresh, and the sender may spend past the poisoned \
                     ones in between"
                ),
                format!(
                    "{second}: claimed sender 4 is out of range, node ids are 0..4: the attack \
                     poisons a member's fragment ids"
                ),
                format!("{second}: name the victims"),
                format!(
                    "{second}: ahead must be 1..=7: the forged partials and one honest message in \
                     flight then fit the 8 partial messages a victim holds per sender, so the \
                     forgeries evict nothing honest and every kill is a contradiction"
                ),
                format!(
                    "{second}: the refresh must be above zero and under the transport's \
                     reassembly timeout of 1s, the plan's bound: the attacker re-reads the \
                     sender's ids only at a refresh, and the sender may spend past the poisoned \
                     ones in between"
                ),
            ]
        );
        let twice = refused(fragments(fragments(plain(4), 0, [1], 7, 50), 0, [2], 7, 50));
        assert_eq!(
            twice,
            [format!(
                "{}: node 0 is already the claimed sender of another .inject_fragment: give one \
                 op per claimed sender, with all its victims",
                op(0, "2", 7, "50ms")
            )]
        );
        let late = Scenario::new(Question::Protocol, 4)
            .seed(1)
            .slots(25)
            .scheme(Scheme::D33LeanSig);
        let reasons = refused(fragments(late, 0, [1], 7, 50));
        assert_eq!(
            reasons,
            [format!(
                "{}: the recovery allowance (10 slots) after slot 20 runs to the end of the run \
                 at slot 25, so the floor judges nothing after it: set .slots(31) or more",
                op(0, "1", 7, "50ms")
            )]
        );
    }

    fn vote(signer: u64) -> WireMessage {
        let message = CadenceWireMsg::signed_vote(
            Slot(20),
            Lanes::new(4, |_| Entry::Excluded),
            &NodeId::dummy(signer).keypair(),
        );
        cadence_message(message)
    }

    #[test]
    fn an_injection_signed_as_a_correct_validator_is_refused_only_when_asserted() {
        let signed = |claimed: u64, signer: u64| Injection {
            message: vote(signer),
            ..injection(Offset::deadline(12), 2, claimed)
        };
        let reasons = refused(plain(4).inject([signed(1, 1)]));
        assert_eq!(
            reasons,
            [
                ".inject(..) at 1.4s carries the signature of node 1, not declared .byzantine: \
                 signing as a correct validator assumes forgeable signatures, outside the threat \
                 model, so it runs only under Outcome::Characterize or \
                 Outcome::ExpectViolation; declare the signer .byzantine, or sign with another key"
            ]
        );
        let expected = plan(
            &plain(4)
                .outcome(Outcome::ExpectViolation(None))
                .inject([signed(1, 1)]),
            Env::default(),
        )
        .expect("expect-violation");
        assert!(
            expected.to_string().contains("outside the threat model"),
            "{expected}"
        );
        let selection = plan(
            &plain(4)
                .outcome(Outcome::Characterize)
                .inject([signed(1, 1)]),
            Env::default(),
        )
        .expect("characterize");
        assert!(
            selection.preconditions.contains(
                &".inject(..) at 1.4s carries the signature of node 1, not declared .byzantine: \
                  outside the threat model: assumes forgeable signatures"
                    .to_owned()
            ),
            "{selection}"
        );
        let byzantine = plan(
            &plain(4).byzantine(1).inject([signed(1, 1)]),
            Env::default(),
        )
        .expect("a byzantine signer");
        assert!(!byzantine.to_string().contains("forgeable"), "{byzantine}");
        let foreign = plan(
            &plain(4).inject([signed(0, 9), signed(1, 9), signed(3, 9)]),
            Env::default(),
        )
        .expect("a foreign key fails its signature");
        let header = foreign.to_string();
        assert!(!header.contains("forgeable"), "{header}");
        assert!(!header.contains("exceeds f"), "{header}");
    }

    fn signed_header(signer: u64) -> WireMessage {
        let (run, _) = sequential_run(&mut plain(4).slots(12));
        run.swarm.with_node(&NodeId::dummy(signer), |node| {
            node.sends()
                .iter()
                .find(|sent| matches!(sent.message, WireMessage::SignedHeader(_)))
                .expect("a signed header")
                .message
                .clone()
        })
    }

    #[test]
    fn an_injected_signed_header_counts_as_signed_only_by_its_signer() {
        let header = signed_header(1);
        let at = Offset::deadline(12);
        let reasons = refused(plain(4).inject([Injection {
            message: header.clone(),
            ..injection(at, 2, 1)
        }]));
        assert!(
            reasons[0].starts_with(".inject(..) at 1.4s carries the signature of node 1"),
            "{reasons:?}"
        );
        let needs = plain(4)
            .inject([Injection {
                message: header,
                ..injection(at, 2, 3)
            }])
            .needs()
            .expect("node 3 did not sign it");
        assert!(needs.injects[0].signed_as.is_empty());
        assert!(needs.injects[0].spoofed.is_empty());
    }

    #[test]
    fn a_malformed_injection_is_refused() {
        let reasons = refused(
            plain(4)
                .inject([])
                .inject([injection(Offset::deadline(12), 4, 0)])
                .inject([injection(Offset::from_nanos(-1), 1, 0)])
                .inject([injection(Offset::deadline(95), 1, 0)]),
        );
        assert_eq!(
            reasons,
            [
                ".inject(..) injects nothing: give it at least one Injection",
                ".inject(..) at 1.4s: recipient 4 is out of range, node ids are 0..4",
                ".inject(..) at -1ns: an injection at -1ns comes before genesis",
                ".inject(..) at 9.7s: the recovery allowance (10 slots) after slot 95 runs to the \
                 end of the run at slot 100, so the floor judges nothing after it: set \
                 .slots(106) or more",
            ]
        );
    }

    #[test]
    fn an_injection_to_a_node_the_schedule_has_down_is_refused() {
        let reasons = refused(
            plain(4)
                .crash(Slot(14), 3, Loses::Memory)
                .restart(Slot(18), 3, Persist::Kept)
                .join(
                    Slot(40),
                    2,
                    Stores::Stale {
                        frozen_at: Slot(30),
                    },
                )
                .join(Slot(50), 1, Stores::Empty)
                .inject([injection(Offset::deadline(14), 3, 0)])
                .inject([
                    injection(Offset::ZERO, 1, 0),
                    injection(Offset::deadline(35), 2, 0),
                ]),
        );
        assert_eq!(
            reasons,
            [
                ".inject(..) at 1.6s: recipient 3 is down at 1.6s (it crashed at Slot(14)), and a \
                 down node takes no message: inject while it is up",
                ".inject(..) from 0ns to 3.7s: recipient 1 is down at 0ns (it joins at Slot(50)), \
                 and a down node takes no message: inject while it is up",
                ".inject(..) from 0ns to 3.7s: recipient 2 is down at 3.7s (it joins at \
                 Slot(40)), and a down node takes no message: inject while it is up",
            ]
        );
        let up = plain(4)
            .crash(Slot(14), 3, Loses::Memory)
            .restart(Slot(18), 3, Persist::Kept)
            .join(
                Slot(40),
                2,
                Stores::Stale {
                    frozen_at: Slot(30),
                },
            )
            .inject([
                injection(Offset::deadline(13), 3, 0),
                injection(Offset::deadline(18), 3, 0),
            ])
            .inject([
                injection(Offset::deadline(29), 2, 0),
                injection(Offset::deadline(40), 2, 0),
            ]);
        assert!(up.needs().is_ok());
    }

    #[test]
    fn a_restart_over_a_lost_ledger_store_is_native_on_the_sim_and_behind_from_its_crash() {
        let restart = |crash: u64| {
            plain(4)
                .slots(400)
                .sync_profile(SyncProfile::Small)
                .crash(Slot(crash), 3, Loses::Memory)
                .restart(Slot(340), 3, Persist::LedgerLost)
        };
        let selection = plan(&restart(330), Env::default()).expect("selected");
        assert_eq!(selection.labels[1].label, Label::Native);
        assert!(selection.needs.sync.restarts.is_empty());
        let header = selection.to_string();
        assert!(
            header.contains(".restart(Slot(340), 3, Persist::LedgerLost): native"),
            "{header}"
        );
        let far = plan(&restart(20), Env::default()).expect("selected");
        assert_eq!(
            far.needs.sync.restarts,
            [
                ".restart(Slot(340), 3, Persist::LedgerLost) is 320 slots behind against the small \
                 profile's threshold of 300: it is expected to State Sync, and its scope runs at \
                 least to its anchor"
            ]
        );
        let runtime = Scenario::new(Question::Runtime, 4)
            .seed(1)
            .slots(100)
            .scheme(Scheme::D33LeanSig)
            .crash(Slot(30), 3, Loses::Memory)
            .restart(Slot(40), 3, Persist::LedgerLost);
        let in_process = plan(&runtime, Env::default()).expect("in-process");
        assert_eq!(in_process.backend, Backend::InProcess);
        assert_eq!(in_process.labels[1].label, Label::Native);
        assert!(Backend::Udp.unmet(&in_process.needs).is_empty());
        let value = serde_json::to_value(&selection.needs.schedule[1]).expect("serializes");
        assert_eq!(value["op"]["persist"], "ledger_lost");
    }

    #[test]
    fn a_behavior_is_a_native_byzantine_member() {
        let selection = plan(&plain(4).behavior(1, Mute::new), Env::default()).expect("selected");
        let needs = &selection.needs;
        assert_eq!(needs.byzantine, BTreeSet::from([1]));
        let scopes: Vec<(&str, &str)> = needs
            .scopes
            .iter()
            .map(|scope| (scope.by.as_str(), scope.why.as_str()))
            .collect();
        assert_eq!(scopes, [(".behavior(1, ..)", "it carries a behavior")]);
        assert!(Backend::InProcess.unmet(needs).is_empty());
        assert!(Backend::Udp.unmet(needs).is_empty());
        let header = selection.to_string();
        assert!(
            header.contains(".behavior(1, ..): native; node 1 is byzantine"),
            "{header}"
        );
        assert!(!header.contains("no behavior"), "{header}");
        let selection = plan(
            &plain(4).byzantine(1).behavior(1, Mute::new),
            Env::default(),
        )
        .expect("selected");
        assert_eq!(selection.needs.scopes.len(), 1);
        assert!(!selection.to_string().contains("no behavior"));
        let selection = plan(
            &plain(4)
                .behavior(1, Mute::new)
                .sim_drop([2], |_| Box::new(|_, _| false)),
            Env::default(),
        )
        .expect("selected");
        let header = selection.to_string();
        assert!(
            header.contains(
                "restart over lost persist, or are declared .byzantine or carry a .behavior: 2 \
                 exceeds f = 1"
            ),
            "{header}"
        );
    }

    #[test]
    fn a_node_config_is_native_scopes_nothing_and_is_a_suspect() {
        let selection = plan(&plain(4).node_config(2, |_| {}), Env::default()).expect("selected");
        assert!(selection.needs.scopes.is_empty());
        assert!(selection.needs.byzantine.is_empty());
        let header = selection.to_string();
        assert!(
            header.contains(
                ".node_config(2, ..): native; an opaque change to node 2's config, not checked by \
                 the harness"
            ),
            "{header}"
        );
        assert!(!header.contains("exceeds f"), "{header}");
        let selection = plan(
            &plain(4).node_config(1, |_| {}).node_config(2, |_| {}),
            Env::default(),
        )
        .expect("selected");
        let header = selection.to_string();
        assert!(
            header.contains(
                "nodes 1, 2 carry a .sim_node, have sends a drop rule may withhold, are a claimed \
                 sender of an .inject, restart over lost persist, carry a .node_config, or are \
                 declared .byzantine: 2 exceeds f = 1"
            ),
            "{header}"
        );
        assert_eq!(
            refused(
                plain(4)
                    .node_source(1, Source::Fixed)
                    .node_config(1, |_| {})
            ),
            [
                ".node_config(1, ..) and .node_source(1, ..): both write node 1's proposal source; \
              set it in the .node_config"
            ]
        );
    }

    #[test]
    fn a_behavior_counts_toward_f_and_takes_its_node_alone() {
        let mute = Mute::new;
        assert_eq!(
            refused(plain(4).byzantine(2).behavior(1, mute)),
            [
                "2 nodes are declared .byzantine or carry a .behavior, and n = 4 tolerates at most \
              f = 1"
            ]
        );
        assert_eq!(
            refused(plain(4).behavior(1, mute).behavior(1, mute)),
            [".behavior(1, ..): a node takes one .behavior; stack its routers in one closure"]
        );
        assert_eq!(
            refused(
                plain(4)
                    .behavior(1, mute)
                    .sim_node(1, |node| node.validator())
            ),
            [
                ".sim_node(1, ..) and .behavior(1, ..): the .sim_node builds the node, so wrap its \
              router there"
            ]
        );
        assert_eq!(
            refused(plain(4).behavior(4, mute).node_config(5, |_| {})),
            [
                ".behavior(4, ..): node ids are 0..4",
                ".node_config(5, ..): node ids are 0..4"
            ]
        );
    }

    fn double_voting(scenario: Scenario) -> Scenario {
        scenario.outcome(Outcome::ExpectViolation(Some(Safety::NoEquivocation)))
    }

    #[test]
    fn a_double_vote_is_native_judged_in_the_clock_quorum_and_scopes_nothing() {
        let scenario = double_voting(plain(4).double_vote(1, Slot(10)));
        let selection = plan(&scenario, Env::default()).expect("selected");
        let needs = &selection.needs;
        assert!(needs.byzantine.is_empty());
        assert!(needs.scopes.is_empty());
        assert!(Backend::InProcess.unmet(needs).is_empty());
        assert!(Backend::Udp.unmet(needs).is_empty());
        let header = selection.to_string();
        assert!(
            header.contains(
                ".double_vote(1, Slot(10)): native; node 1 sends a second, different Cadence vote \
                 (entries flipped), signed with its own key, for the first slot at or after 10 it \
                 votes in, once per incarnation; counted toward f but not byzantine, so the safety oracles judge it; it \
                 stays in the clock quorum and scopes nothing; activation: double votes it emitted"
            ),
            "{header}"
        );
        assert!(!header.contains("exceeds f"), "{header}");
        let value = serde_json::to_value(needs).expect("serializes");
        assert_eq!(
            value["double_votes"],
            serde_json::json!([{ "node": 1, "from": 10 }])
        );
        let behind = Offset::from_millis(-150);
        let skewed = |scenario: Scenario| {
            let scenario = scenario.clock_offset(2, behind).clock_offset(3, behind);
            let needs = scenario.needs().expect("needs");
            needs.clock_tail.expect("a tail").silent
        };
        assert_eq!(
            skewed(double_voting(plain(4).double_vote(1, Slot(10)))),
            BTreeSet::new()
        );
        assert_eq!(skewed(plain(4).behavior(1, Mute::new)), BTreeSet::from([1]));
        let scenario = double_voting(plain(4).double_vote(1, Slot(10)).node_config(2, |_| {}));
        let header = plan(&scenario, Env::default())
            .expect("selected")
            .to_string();
        assert!(
            header.contains(
                "nodes 1, 2 carry a .sim_node, have sends a drop rule may withhold, are a claimed \
                 sender of an .inject, restart over lost persist, carry a .node_config, or are \
                 declared .byzantine or carry a .double_vote: 2 exceeds f = 1"
            ),
            "{header}"
        );
    }

    #[test]
    fn a_double_vote_is_refused_where_it_cannot_be_judged() {
        let op = ".double_vote(1, Slot(10))";
        let by_construction = format!(
            "{op} fails no-equivocation by construction, so it runs only under \
             Outcome::ExpectViolation"
        );
        assert_eq!(
            refused(plain(4).double_vote(1, Slot(10))),
            [by_construction.as_str()]
        );
        assert_eq!(
            refused(
                plain(4)
                    .double_vote(1, Slot(10))
                    .outcome(Outcome::Characterize)
            ),
            [by_construction.as_str()]
        );
        assert_eq!(
            refused(double_voting(
                plain(4)
                    .double_vote(4, Slot(10))
                    .double_vote(1, Slot(100))
                    .double_vote(1, Slot(10))
            )),
            [
                ".double_vote(4, Slot(10)): node ids are 0..4",
                ".double_vote(1, Slot(100)): the run ends at slot 100",
                ".double_vote(1, Slot(10)): a node takes one .double_vote"
            ]
        );
        assert_eq!(
            refused(double_voting(
                plain(4).byzantine(1).double_vote(1, Slot(10))
            )),
            [format!(
                "{op} and .byzantine(1): a double voter is judged by the safety oracles, a \
                 .byzantine node is not"
            )]
        );
        assert_eq!(
            refused(double_voting(
                plain(4).behavior(1, Mute::new).double_vote(1, Slot(10))
            )),
            [format!(
                "{op} and .behavior(1, ..): a .behavior node is byzantine and not judged, so it \
                 cannot also be a judged double voter"
            )]
        );
        assert_eq!(
            refused(double_voting(
                plain(4)
                    .sim_node(1, |node| node.validator())
                    .double_vote(1, Slot(10))
            )),
            [format!(
                "{op} and .sim_node(1, ..): the .sim_node builds the node, so the double vote has \
                 no router to wrap"
            )]
        );
        assert_eq!(
            refused(double_voting(
                fragments(plain(4), 1, [2, 3], 7, 50).double_vote(1, Slot(10))
            )),
            [format!(
                "{op}: node 1 is the claimed sender of .inject_fragment(FragmentAttack::Conflicting, \
                 1, [2, 3], 1.4s..2.2s, 7, 50ms); give the double vote to another node"
            )]
        );
        assert_eq!(
            refused(double_voting(
                plain(4).double_vote(1, Slot(10)).double_vote(2, Slot(10))
            )),
            [
                "2 nodes are declared .byzantine or carry a .double_vote, and n = 4 tolerates at most \
              f = 1"
            ]
        );
        assert_eq!(
            refused(double_voting(
                plain(4).behavior(3, Mute::new).double_vote(1, Slot(10))
            )),
            [
                "2 nodes are declared .byzantine or carry a .behavior or .double_vote, and n = 4 \
              tolerates at most f = 1"
            ]
        );
    }

    #[test]
    fn a_check_is_native_everywhere_and_an_oversized_injection_is_refused_at_runtime() {
        let at = Offset::deadline(10);
        let checked = plain(4)
            .inject([injection(at, 2, 1)])
            .check(|_, _| {})
            .pin(Backend::InProcess);
        let selection = plan(&checked, Env::default()).expect("in-process");
        let check = selection
            .labels
            .iter()
            .find(|label| label.op == ".check(..)")
            .expect("labelled");
        assert_eq!(check.label, Label::Native);
        assert!(
            check
                .detail
                .as_ref()
                .is_some_and(|detail| detail.contains("read-only")),
            "{selection}"
        );
        let oversized = || {
            plain(4).inject([Injection {
                message: WireMessage::ChainSync(vec![0; MAX_MESSAGE_LEN + 1].into()),
                ..injection(at, 2, 1)
            }])
        };
        assert_eq!(
            plan(&oversized(), Env::default()).expect("sim").backend,
            Backend::Sim
        );
        let why = "a message over the transport's largest message cannot be framed on this backend";
        for backend in [Backend::InProcess, Backend::Udp] {
            let refusal = plan(&oversized().pin(backend), Env::default()).expect_err("refused");
            let unmet = unmet(&refusal, backend);
            assert!(unmet.iter().any(|line| line.ends_with(why)), "{refusal}");
        }
    }
}
