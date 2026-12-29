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
    sync::Arc,
    time::Duration,
};

use monad_mcp_common::MAX_VALIDATORS;
use monad_mcp_ledger::{Hash, MAX_TX_PAYLOAD};
use monad_mcp_node::config::SourceKind;
use monad_pq_api::{Slot, da::Scheme};
use monad_pq_net::transport::{MAX_IN_FLIGHT, REASSEMBLY_TIMEOUT};
use monad_pq_node::config::DEFAULT_SCHEME;
use serde::Serialize;

use crate::{
    configgen::{ConfigGen, SyncProfile, schemes},
    offset::Offset,
    oracle::{CATCH_UP_K, IN_FLIGHT, Incarnations, RECOVERY_ALLOWANCE, Safety, Scope, Until},
    rules::{Action, Hold, Rule, Trigger},
    scenario::{
        ClockOffset, DoubleVoteOp, GeoNet, Hatch, Inject, InjectFragment, LinkLatency, Op, OpKind,
        Outcome, Persist, Question, Repeater, Scenario, Source, Step, Storage, Stores, Target,
        TimingPreset, Txs, WireAction, WireScope, boots, f, millis, serialize_scheme, some_micros,
    },
    select::{Backend, Refusal},
    sim::LATENCY,
    text::{declared_byzantine, nodes},
    workload::{Routes, TxSend},
};

const SYNC_MARGIN: u64 = 10;
const CHAIN_SYNC_MARGIN: u64 = 50;
const SYNC_ROOM: u64 = 50;
pub(crate) const CLOCK_TAIL_DELTAS: u32 = 3;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ClockTail {
    pub behind: u64,
    pub silent: BTreeSet<u64>,
    #[serde(serialize_with = "millis", rename = "lag_ms")]
    pub lag: Duration,
    #[serde(serialize_with = "millis", rename = "extension_ms")]
    pub extension: Duration,
}

impl Scenario {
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
        if self.repeat == 0 {
            reasons.push("the scenario runs no reps: .repeat(n) takes n of 1 or more".to_owned());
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
        let mut behaved = BTreeSet::new();
        for (node, _) in &self.behaviors {
            if *node >= self.nodes {
                reasons.push(format!(".behavior({node}, ..): {ids}"));
            } else if !behaved.insert(*node) {
                reasons.push(format!(
                    ".behavior({node}, ..): a node takes one .behavior; stack its routers in one \
                     closure"
                ));
            }
        }
        let configured: BTreeSet<u64> = self.node_configs.iter().map(|(node, _)| *node).collect();
        for node in &configured {
            if *node >= self.nodes {
                reasons.push(format!(".node_config({node}, ..): {ids}"));
            } else if self.node_sources.contains_key(node) {
                reasons.push(format!(
                    ".node_config({node}, ..) and .node_source({node}, ..): both write node \
                     {node}'s proposal source; set it in the .node_config"
                ));
            }
        }
        reasons.extend(self.double_vote_errors());
        reasons.extend(self.restart_hazard_errors(&behaved));
        let double_voters: BTreeSet<u64> = self
            .double_votes
            .iter()
            .map(|op| op.node)
            .filter(|node| *node < self.nodes)
            .collect();
        let f = f(self.nodes);
        let byzantine: BTreeSet<u64> = self.byzantine.union(&behaved).copied().collect();
        let counted = byzantine.union(&double_voters).count();
        if counted as u64 > f {
            reasons.push(format!(
                "{counted} nodes {}, and n = {} tolerates at most f = {f}",
                declared_byzantine(
                    "are",
                    "carry",
                    !behaved.is_empty(),
                    !double_voters.is_empty()
                ),
                self.nodes
            ));
        }
        for node in self.node_sources.keys().filter(|node| **node >= self.nodes) {
            reasons.push(format!(".node_source({node}, ..): {ids}"));
        }
        if self.sim.network_again {
            reasons.push(
                ".sim_network(..) is given more than once: a run has one network, so combine its \
                 drop rules with drop_any"
                    .to_owned(),
            );
        }
        let mut hatched = BTreeSet::new();
        for (node, _) in &self.sim.nodes {
            if *node >= self.nodes {
                reasons.push(format!(".sim_node({node}, ..): {ids}"));
            } else if !hatched.insert(*node) {
                reasons.push(format!(".sim_node({node}, ..): a node takes one .sim_node"));
            } else if behaved.contains(node) {
                reasons.push(format!(
                    ".sim_node({node}, ..) and .behavior({node}, ..): the .sim_node builds the \
                     node, so wrap its router there"
                ));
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
        reasons.extend(self.wire.iter().flat_map(|op| op.refusals.iter().cloned()));
        for scope in self.wire_scopes() {
            if scope.hatch && scope.nodes.is_empty() {
                let whose = match scope.action {
                    WireAction::Drop => "whose messages it may drop",
                    WireAction::Delay | WireAction::Hold => "whose sends it may delay",
                    WireAction::Duplicate => "whose sends it may duplicate",
                };
                reasons.push(format!("{scope}: name the nodes {whose}"));
            }
            if let Some(node) = scope.nodes.iter().find(|node| **node >= self.nodes)
                && scope.hatch
            {
                reasons.push(format!("{scope}: node {node} is out of range, {ids}"));
            }
            if let Some((from, to)) = scope.window {
                if from >= to || to > self.slots {
                    reasons.push(format!(
                        "{scope}: the window must be non-empty and end by slot {}",
                        self.slots
                    ));
                } else if let Some(short) =
                    self.recovery_past_end(&scope, scope.released_by(to, self.slots), 0)
                {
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
            if self.sim.network.is_some() {
                reasons.push(format!(
                    ".jitter({max:?}) sets the base network and would replace .sim_network(..)'s: \
                     give one of them"
                ));
            }
        }
        reasons.extend(self.geo_network_errors());
        reasons.extend(self.link_errors());
        reasons.extend(self.clock_errors());
        let mut schedule = self.schedule.clone();
        schedule.sort_by_key(|step| step.at);
        let injects = self.injects(&byzantine);
        reasons.extend(self.inject_errors(&injects, &schedule));
        reasons.extend(self.fragment_errors());
        reasons.extend(self.tx_errors());
        reasons.extend(self.schedule_errors(&schedule));
        reasons.extend(self.repeater_errors());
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
        let scopes = self.scopes(&schedule, profile, &injects, &behaved, &byzantine);
        reasons.extend(self.repeater_recovery_errors(&scopes));
        let sim_transport = transport_need(
            injects.iter().flatten(),
            &self.fragment_injects,
            self.wire_scopes(),
            self.nodes,
        );
        let clock_tail = self.clock_tail(&schedule, &byzantine);
        reasons.extend(self.hold_errors(&schedule, clock_tail.as_ref()));
        reasons.extend(self.duplicate_errors(sim_transport.is_some()));
        reasons.extend(self.open_revote_errors(&behaved));
        match (self.scheme, sync) {
            (Some(scheme), Some(sync)) if reasons.is_empty() => Ok(Needs::planned(Needs {
                question: self.question,
                outcome: self.outcome,
                nodes: self.nodes,
                seed: self.seed,
                slots: self.slots,
                scheme,
                timing: self.timing,
                repeater: self.repeater,
                source: self.source,
                node_sources: self.node_sources.clone(),
                sync,
                schedule,
                links: self.sorted_links(),
                wire_rules: self.wire_scopes().cloned().collect(),
                jitter: self.jitter,
                geo_network: self.geo_networks.first().copied(),
                clock_offsets: self.sorted_clock_offsets(),
                clock_tail,
                injects: injects.into_iter().flatten().collect(),
                fragment_injects: self.fragment_injects.clone(),
                txs: self.txs.clone(),
                max_duplicate_commits: self.max_duplicate_commits,
                judge_scoped_txs: self.judge_scoped_txs,
                tx_plan: Vec::new(),
                sim_transport,
                byzantine,
                behaviors: behaved,
                double_votes: self.sorted_double_votes(),
                restart_hazards: self.restart_hazards.clone(),
                open_revotes: self.open_revotes.clone(),
                node_configs: configured,
                sim_nodes: self.sim.nodes.iter().map(|(node, _)| *node).collect(),
                scopes,
                allow_emulated: self.allow_emulated.clone(),
                pin: self.pin,
                storage: self.storage,
                sim_hatches: self.sim.names(),
                sim_parallel_check: !self.sim_sequential,
                checks: self.checks.len() as u64,
            })),
            _ => Err(Refusal::Scenario(reasons)),
        }
    }

    fn double_vote_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        let mut voters = BTreeSet::new();
        for op in &self.double_votes {
            let node = op.node;
            if node >= self.nodes {
                errors.push(format!("{op}: node ids are 0..{}", self.nodes));
                continue;
            }
            if !voters.insert(node) {
                errors.push(format!("{op}: a node takes one .double_vote"));
            }
            if op.from.0 >= self.slots {
                errors.push(format!("{op}: the run ends at slot {}", self.slots));
            }
            if self.byzantine.contains(&node) {
                errors.push(format!(
                    "{op} and .byzantine({node}): a double voter is judged by the safety \
                     oracles, a .byzantine node is not"
                ));
            }
            if self.behaviors.iter().any(|(behaved, _)| *behaved == node) {
                errors.push(format!(
                    "{op} and .behavior({node}, ..): a .behavior node is byzantine and not judged, \
                     so it cannot also be a judged double voter"
                ));
            }
            if self.sim.nodes.iter().any(|(hatched, _)| *hatched == node) {
                errors.push(format!(
                    "{op} and .sim_node({node}, ..): the .sim_node builds the node, so the double \
                     vote has no router to wrap"
                ));
            }
            if let Some(inject) = self
                .fragment_injects
                .iter()
                .find(|inject| inject.claimed == node)
            {
                errors.push(format!(
                    "{op}: node {node} is the claimed sender of {inject}; give the double vote to \
                     another node"
                ));
            }
            if !matches!(self.outcome, Outcome::ExpectViolation(_)) {
                errors.push(format!(
                    "{op} fails no-equivocation by construction, so it runs only under \
                     Outcome::ExpectViolation"
                ));
            }
        }
        errors
    }

    fn restart_hazard_errors(&self, behaved: &BTreeSet<u64>) -> Vec<String> {
        let mut errors = Vec::new();
        for node in &self.restart_hazards {
            let op = format!(".expect_restart_hazard({node})");
            if *node >= self.nodes {
                errors.push(format!("{op}: node ids are 0..{}", self.nodes));
                continue;
            }
            if self.byzantine.contains(node) || behaved.contains(node) {
                errors.push(format!(
                    "{op}: node {node} is byzantine and left out of the safety oracles"
                ));
            }
            let kept = self.schedule.iter().any(|step| {
                matches!(
                    &step.op,
                    Op::Restart { node: restarted, persist } if restarted == node
                        && !matches!(persist, Persist::Lost)
                )
            });
            if !kept {
                errors.push(format!(
                    "{op}: node {node} has no .restart(..) that keeps its persist (Kept, Torn or \
                     LedgerLost) to judge"
                ));
            }
        }
        errors
    }

    fn hold_errors(&self, schedule: &[Step], tail: Option<&ClockTail>) -> Vec<String> {
        let end = Offset::end_of(self.slots) + tail.map_or(Duration::ZERO, |tail| tail.extension);
        let boots = boots(schedule);
        let mut errors = Vec::new();
        let mut holds: Vec<(&WireScope, &Rule)> = Vec::new();
        for op in &self.wire {
            for rule in &op.rules {
                let Action::Hold(Hold { until, after, cap }) = rule.action else {
                    continue;
                };
                let scope = &op.scope;
                holds.push((scope, rule));
                if cap >= end {
                    errors.push(format!(
                        "{scope}: its cap {cap:?} must fall before the run's end {end:?}"
                    ));
                }
                let Trigger::Booted { node, .. } = until;
                if self.sim.nodes.iter().any(|(built, _)| *built == node) {
                    errors.push(format!(
                        "{scope}: node {node} carries a .sim_node(..), which may restart it \
                         outside the schedule, so {until:?} cannot be placed"
                    ));
                }
                match boots.get(&until) {
                    None => errors.push(format!(
                        "{scope}: {until:?} never fires: no .restart(..) or .join(..) boots it"
                    )),
                    Some(at) if *at >= end => errors.push(format!(
                        "{scope}: {until:?} boots at {at:?}, at or after the run's end {end:?}"
                    )),
                    Some(at) if *at + after >= cap => errors.push(format!(
                        "{scope}: {until:?} boots at {at:?}, so its release at {:?} is not before \
                         its cap {cap:?}",
                        *at + after
                    )),
                    Some(_) => {}
                }
            }
        }
        errors.extend(overlapping(&holds, "holds"));
        errors
    }

    fn duplicate_errors(&self, sim_transport: bool) -> Vec<String> {
        let duplicates: Vec<(&WireScope, &Rule)> = self
            .wire
            .iter()
            .flat_map(|op| op.rules.iter().map(move |rule| (&op.scope, rule)))
            .filter(|(_, rule)| matches!(rule.action, Action::Duplicate { .. }))
            .collect();
        let mut errors = overlapping(&duplicates, "duplicates");
        if sim_transport && self.sim.network.is_some() {
            errors.extend(duplicates.iter().map(|(scope, _)| {
                format!(
                    "{scope}: a duplicate on the sim transport with a .sim_network(..), which may \
                     lose the original, can't tell a copy from a delivery; drop one"
                )
            }));
        }
        errors
    }

    fn open_revote_errors(&self, behaved: &BTreeSet<u64>) -> Vec<String> {
        let mut errors = Vec::new();
        for node in &self.open_revotes {
            let op = format!(".expect_open_revote({node})");
            if *node >= self.nodes {
                errors.push(format!("{op}: node ids are 0..{}", self.nodes));
                continue;
            }
            if self.byzantine.contains(node) || behaved.contains(node) {
                errors.push(format!(
                    "{op}: node {node} is byzantine and left out of the safety oracles"
                ));
            }
            let restarts = self.schedule.iter().any(
                |step| matches!(&step.op, Op::Restart { node: restarted, .. } if restarted == node),
            );
            if !restarts {
                errors.push(format!("{op}: node {node} has no .restart(..) to judge"));
            }
        }
        errors
    }

    fn repeater_errors(&self) -> Vec<String> {
        let Some(repeater) = self.repeater else {
            return Vec::new();
        };
        let Repeater {
            interval,
            backoff_limit,
        } = repeater;
        let mut errors = Vec::new();
        if interval.is_zero() {
            errors.push(format!(
                "{repeater}: the node rejects a zero [pq].repeater_interval_ms"
            ));
        }
        if backoff_limit < interval {
            errors.push(format!(
                "{repeater}: the node rejects a back-off limit below the interval"
            ));
        }
        if [interval, backoff_limit]
            .iter()
            .any(|value| value.subsec_nanos() % 1_000_000 != 0)
        {
            errors.push(format!("{repeater}: the node takes whole milliseconds"));
        }
        errors
    }

    fn repeater_recovery_errors(&self, scopes: &[Scope]) -> Vec<String> {
        let view_timeout = self.timing.delta() * 5;
        let Some(repeater) = self
            .repeater
            .filter(|repeater| repeater.backoff_limit >= view_timeout)
        else {
            return Vec::new();
        };
        scopes
            .iter()
            .find(|scope| scope.until != Until::End)
            .map(|scope| {
                format!(
                    "{repeater} with {}: the back-off limit must stay below Coda's 5 delta view \
                     timeout ({view_timeout:?}) where the floor judges recovery within the \
                     recovery allowance",
                    scope.by
                )
            })
            .into_iter()
            .collect()
    }

    fn sorted_double_votes(&self) -> Vec<DoubleVoteOp> {
        let mut double_votes = self.double_votes.clone();
        double_votes.sort_by_key(|op| op.node);
        double_votes
    }

    fn wire_scopes(&self) -> impl Iterator<Item = &WireScope> {
        let drops = self.sim.drops.iter().map(|(scope, _)| scope);
        let hatches = drops.chain(self.sim.delays.iter().map(|(scope, _)| scope));
        hatches.chain(self.wire.iter().map(|op| &op.scope))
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
            if offset.offset == Offset::ZERO {
                errors.push(format!("{offset}: a zero offset changes nothing"));
            }
        }
        errors
    }

    fn clock_tail(&self, schedule: &[Step], byzantine: &BTreeSet<u64>) -> Option<ClockTail> {
        let down = outages(schedule)
            .into_iter()
            .filter(|outage| outage.restart.is_none())
            .map(|outage| outage.node);
        let withheld = self
            .wire_scopes()
            .filter(|scope| scope.window.is_none())
            .flat_map(|scope| scope.withholds.iter().copied());
        let silent: BTreeSet<u64> = down
            .chain(byzantine.iter().copied())
            .chain(self.sim.nodes.iter().map(|(node, _)| *node))
            .chain(withheld)
            .collect();
        let mut lags: Vec<Duration> = (0..self.nodes)
            .filter(|node| !silent.contains(node))
            .map(|node| {
                self.clock_offsets
                    .iter()
                    .find(|offset| offset.node == node && offset.offset < Offset::ZERO)
                    .map_or(Duration::ZERO, |offset| offset.offset.magnitude())
            })
            .collect();
        lags.sort_unstable();
        let quorum = (self.nodes - f(self.nodes)) as usize;
        let lag = *lags.get(quorum.checked_sub(1)?)?;
        if lag.is_zero() {
            return None;
        }
        let delta = self.timing.timing().delta.as_duration();
        Some(ClockTail {
            behind: lags.iter().filter(|lag| !lag.is_zero()).count() as u64,
            silent,
            lag,
            extension: lag + delta * CLOCK_TAIL_DELTAS,
        })
    }

    fn injects(&self, byzantine: &BTreeSet<u64>) -> Vec<Option<Inject>> {
        self.injections
            .iter()
            .map(|injections| Inject::of(injections, self.nodes, byzantine))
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
            let mut down: BTreeMap<u64, (Offset, String)> = BTreeMap::new();
            for injection in injections {
                if let Some(why) = down_at(schedule, injection.to, injection.at) {
                    down.entry(injection.to).or_insert((injection.at, why));
                }
            }
            for (to, (at, why)) in down {
                errors.push(format!(
                    "{inject}: recipient {to} is down at {:?} ({why}), and a down node takes \
                     no message: inject while it is up",
                    at
                ));
            }
            if let Some(to) = inject.to.iter().find(|to| **to >= self.nodes) {
                errors.push(format!(
                    "{inject}: recipient {to} is out of range, node ids are 0..{}",
                    self.nodes
                ));
            }
            if inject.first < Offset::ZERO {
                errors.push(format!(
                    "{inject}: an injection at {:?} comes before genesis",
                    inject.first
                ));
            }
            if let Some(short) = self.recovery_past_end(inject, inject.slots().1, 0) {
                errors.push(short);
            }
            if !inject.signed_as_honest.is_empty() && self.outcome == Outcome::Assert {
                errors.push(format!(
                    "{inject} carries the signature of {}, not declared .byzantine: signing as a \
                     correct validator assumes forgeable signatures, outside the threat model, so \
                     it runs only under Outcome::Characterize or Outcome::ExpectViolation; declare \
                     the signer .byzantine, or sign with another key",
                    nodes(&inject.signed_as_honest)
                ));
            }
        }
        errors
    }

    fn fragment_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        let ids = format!("node ids are 0..{}", self.nodes);
        let most = MAX_IN_FLIGHT as u64 - 1;
        let timeout = REASSEMBLY_TIMEOUT.as_duration();
        let mut claimed = BTreeSet::new();
        for inject in &self.fragment_injects {
            if !claimed.insert(inject.claimed) {
                errors.push(format!(
                    "{inject}: node {} is already the claimed sender of another \
                     .inject_fragment: give one op per claimed sender, with all its victims",
                    inject.claimed
                ));
            }
            if inject.claimed >= self.nodes {
                errors.push(format!(
                    "{inject}: claimed sender {} is out of range, {ids}: the attack poisons a \
                     member's fragment ids",
                    inject.claimed
                ));
            }
            let behaved = self
                .behaviors
                .iter()
                .any(|(node, _)| *node == inject.claimed);
            if behaved || self.byzantine.contains(&inject.claimed) {
                let how = match behaved {
                    true => "carries a .behavior",
                    false => "is declared .byzantine",
                };
                errors.push(format!(
                    "{inject}: claimed sender {} {how}, and the attack forges as a correct \
                     node that the safety oracles judge: claim a node that is neither",
                    inject.claimed
                ));
            }
            if inject.to.is_empty() {
                errors.push(format!("{inject}: name the victims"));
            }
            if let Some(to) = inject.to.iter().find(|to| **to >= self.nodes) {
                errors.push(format!("{inject}: victim {to} is out of range, {ids}"));
            }
            if inject.to.contains(&inject.claimed) {
                errors.push(format!(
                    "{inject}: node {} is both the claimed sender and a victim, and a node never \
                     reassembles its own messages",
                    inject.claimed
                ));
            }
            if inject.ahead == 0 || inject.ahead > most {
                errors.push(format!(
                    "{inject}: ahead must be 1..={most}: the forged partials and one honest \
                     message in flight then fit the {MAX_IN_FLIGHT} partial messages a victim \
                     holds per sender, so the forgeries evict nothing honest and every kill \
                     is a contradiction"
                ));
            }
            if inject.refresh.is_zero() || inject.refresh >= timeout {
                errors.push(format!(
                    "{inject}: the refresh must be above zero and under the transport's \
                     reassembly timeout of {timeout:?}, the plan's bound: the attacker re-reads the \
                     sender's ids only at a refresh, and the sender may spend past the poisoned \
                     ones in between"
                ));
            }
            if inject.from < Offset::ZERO {
                errors.push(format!("{inject}: the window starts before genesis"));
            }
            if inject.from >= inject.until || inject.until.slot() >= self.slots {
                errors.push(format!(
                    "{inject}: the window must be non-empty and end before the run ends at slot {}",
                    self.slots
                ));
            } else if let Some(short) = self.recovery_past_end(inject, inject.slots().1, 0) {
                errors.push(short);
            }
        }
        errors
    }

    fn tx_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        if self.txs.is_empty() {
            if let Some(max) = self.max_duplicate_commits {
                errors.push(format!(
                    ".max_duplicate_commits({max}): the scenario sends no tx"
                ));
            }
            if self.judge_scoped_txs {
                errors.push(".judge_scoped_txs(): the scenario sends no tx".to_owned());
            }
        }
        match self.outcome {
            Outcome::ExpectViolation(Some(
                oracle @ (Safety::TxCommitted | Safety::TxDuplicates),
            )) if self.txs.is_empty() => {
                errors.push(format!(
                    "expect-violation of {oracle}: the scenario sends no tx"
                ));
            }
            Outcome::ExpectViolation(Some(Safety::TxDuplicates))
                if self.max_duplicate_commits.is_none() =>
            {
                errors.push(
                    "expect-violation of tx-duplicates: it fires only above a declared \
                     .max_duplicate_commits(n)"
                        .to_owned(),
                );
            }
            _ => {}
        }
        for txs in &self.txs {
            if txs.count == 0 {
                errors.push(format!("{txs}: sends no tx"));
            }
            if txs.senders == 0 {
                errors.push(format!("{txs}: give it at least one sender"));
            }
            if txs.size.is_some_and(|size| size > MAX_TX_PAYLOAD) {
                errors.push(format!(
                    "{txs}: a payload over {MAX_TX_PAYLOAD} bytes is invalid at every node"
                ));
            }
            if txs.target == Target::RpcLike && !self.node_configs.is_empty() {
                errors.push(format!(
                    "{txs}: Target::RpcLike routes by the generated config, which a .node_config \
                     may change"
                ));
            }
            if txs.resend.is_some_and(|resend| resend.times == 0) {
                errors.push(format!("{txs}: resend at least once"));
            }
            let targets: Vec<u64> = match &txs.target {
                Target::Nodes(nodes) => nodes.iter().copied().collect(),
                Target::Random | Target::RpcLike => (0..self.nodes).collect(),
            };
            if targets.is_empty() {
                errors.push(format!("{txs}: name the target nodes"));
            }
            for to in targets {
                if to >= self.nodes {
                    errors.push(format!(
                        "{txs}: target {to} is out of range, node ids are 0..{}",
                        self.nodes
                    ));
                    continue;
                }
                let (source, fix) = match self.configured_source(to) {
                    Some(source) => (source, format!("set it in node {to}'s .node_config")),
                    None => (
                        self.node_sources
                            .get(&to)
                            .copied()
                            .unwrap_or(self.source)
                            .kind(),
                        format!(".node_source({to}, Source::Mempool)"),
                    ),
                };
                if source != SourceKind::Mempool {
                    errors.push(format!(
                        "{txs}: target {to}'s proposal source is Source::{source:?}, and only a \
                         mempool takes a client tx: set .source(Source::Mempool) or {fix}"
                    ));
                }
            }
            if txs.from < Offset::ZERO {
                errors.push(format!("{txs}: the window starts before genesis"));
            }
            if txs.from >= txs.until || txs.last_send().slot() >= self.slots {
                errors.push(format!(
                    "{txs}: the window, with its resends, must be non-empty and end before the \
                     run ends at slot {}",
                    self.slots
                ));
            }
        }
        errors
    }

    fn configured_source(&self, node: u64) -> Option<SourceKind> {
        let mut tweaks = self
            .node_configs
            .iter()
            .filter(|(configured, _)| *configured == node)
            .peekable();
        tweaks.peek()?;
        let scheme = self.scheme.unwrap_or(DEFAULT_SCHEME);
        let generator =
            ConfigGen::sim_with(self.nodes, self.seed, scheme).source(self.source.kind());
        let generator = tweaks.fold(generator, |generator, (_, tweak)| {
            generator.node_config(node, Arc::clone(tweak))
        });
        Some(generator.node(node).node.proposal.source)
    }

    fn geo_network_errors(&self) -> Vec<String> {
        let Some(net) = self.geo_networks.first() else {
            return Vec::new();
        };
        let mut errors = Vec::new();
        if self.geo_networks.len() > 1 {
            errors.push(format!(
                ".geo_network(..) is given {} times: a run has one network, so give one",
                self.geo_networks.len()
            ));
        }
        if net.uplink_bps == 0 {
            errors.push(format!("{net}: an uplink of 0 bit/s carries nothing"));
        }
        if self.sim.network.is_some() {
            errors.push(format!(
                "{net} sets the base network and would replace .sim_network(..)'s: give one of \
                 them"
            ));
        }
        if let Some(max) = self.jitter {
            errors.push(format!(
                "{net} sets the base network and would replace .jitter({max:?})'s: give the \
                 jitter in the GeoNet"
            ));
        }
        for link in &self.links {
            errors.push(format!(
                "{link} sets the network at its slots and would replace {net}: give one of them"
            ));
        }
        errors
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
            if self.sim.network.is_some() {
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
        behaved: &BTreeSet<u64>,
        byzantine: &BTreeSet<u64>,
    ) -> Vec<Scope> {
        let until = |end: u64| Until::Slot(end.min(self.slots));
        let mut scopes: Vec<Scope> = byzantine
            .iter()
            .map(|&node| match behaved.contains(&node) {
                true => {
                    let by = format!(".behavior({node}, ..)");
                    Scope::node(node, 0, Until::End, by, "it carries a behavior".to_owned())
                }
                false => {
                    let by = format!(".byzantine({node})");
                    Scope::node(node, 0, Until::End, by, "declared byzantine".to_owned())
                }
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
        if self.sim.network.is_some() {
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
                WireAction::Hold => "its sends may be held",
                WireAction::Duplicate => "its sends may be duplicated",
            };
            let (from, end, why) = match scope.window {
                None => (0, Until::End, what.to_owned()),
                Some((from, to)) => (
                    from.saturating_sub(IN_FLIGHT),
                    until(to.max(scope.held_to.unwrap_or(to)) + RECOVERY_ALLOWANCE),
                    format!(
                        "{what} ({IN_FLIGHT} slots in flight before it), then the recovery \
                         allowance ({RECOVERY_ALLOWANCE} slots)"
                    ),
                ),
            };
            for node in &scope.nodes {
                let rule = Scope::node(*node, from, end, scope.to_string(), why.clone());
                scopes.push(match scope.window {
                    Some((_, to)) => {
                        let to = to.max(scope.held_to.unwrap_or(to));
                        rule.anchored_in(Incarnations::ALL, to + SYNC_ROOM)
                    }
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
        for inject in &self.fragment_injects {
            let (from, last) = inject.slots();
            let why = format!(
                "node {}'s fragments to it are poisoned through the window, then the recovery \
                 allowance ({RECOVERY_ALLOWANCE} slots); judging extends it to the poison's \
                 tail",
                inject.claimed
            );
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
                let catch_up = catch_up(behind(step, stores), profile);
                let (until, why) = match catch_up {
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
                let scope = Scope::node(node, from, until, by, why)
                    .anchored_in(incarnations(schedule, step), step.at.0 + SYNC_ROOM);
                scopes.push(scope.joined(step.at, catch_up));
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CatchUp {
    ChainSync,
    Either,
    StateSync,
}

pub(crate) fn catch_up(behind: u64, profile: SyncProfile) -> CatchUp {
    let threshold = profile.live_to_statesync();
    if behind + CHAIN_SYNC_MARGIN < threshold {
        CatchUp::ChainSync
    } else if behind > threshold + SYNC_MARGIN {
        CatchUp::StateSync
    } else {
        CatchUp::Either
    }
}

pub(crate) fn behind(step: &Step, stores: Stores) -> u64 {
    step.at.0.saturating_sub(stores.frozen_at().0)
}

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

fn down_at(schedule: &[Step], node: u64, at: Offset) -> Option<String> {
    let mut changes: Vec<(Offset, Option<String>)> = Vec::new();
    for step in schedule.iter().filter(|step| step.op.node() == node) {
        let when = Offset::deadline(step.at.0);
        match step.op {
            Op::Crash { .. } => changes.push((when, Some(format!("it crashed at {:?}", step.at)))),
            Op::Restart { .. } => changes.push((when, None)),
            Op::Join { stores, .. } => {
                let frozen = match stores {
                    Stores::Empty => Offset::ZERO,
                    Stores::Stale { frozen_at } => Offset::deadline(frozen_at.0),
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
pub(crate) struct SyncNeed {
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

fn overlapping(rules: &[(&WireScope, &Rule)], what: &str) -> Vec<String> {
    let mut errors = Vec::new();
    for (index, (first, one)) in rules.iter().enumerate() {
        for (second, other) in &rules[index + 1..] {
            if one.window.start < other.window.end
                && other.window.start < one.window.end
                && one.matcher.overlaps(&other.matcher)
            {
                errors.push(format!(
                    "{first} and {second}: both {what} may match one message; give them \
                     disjoint windows, senders, recipients, kinds or slots"
                ));
            }
        }
    }
    errors
}

fn transport_need<'a>(
    injects: impl Iterator<Item = &'a Inject>,
    fragments: &[InjectFragment],
    mut wire: impl Iterator<Item = &'a WireScope>,
    nodes: u64,
) -> Option<String> {
    let mut claims = injects.filter_map(|inject| {
        let claim = inject.sender_check(nodes)?;
        Some(format!(
            "{inject} claims {claim}, which a real transport's sender check drops"
        ))
    });
    claims
        .next()
        .or_else(|| {
            fragments.first().map(|inject| {
                format!("{inject} forges fragments, which only a transport reassembles")
            })
        })
        .or_else(|| {
            wire.find(|scope| scope.frames.is_some())
                .map(|scope| format!("{scope} acts on frames, which only a transport makes"))
        })
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Needs {
    pub(crate) question: Question,
    pub(crate) outcome: Outcome,
    pub(crate) nodes: u64,
    pub(crate) seed: u64,
    pub(crate) slots: u64,
    #[serde(serialize_with = "serialize_scheme")]
    pub(crate) scheme: Scheme,
    pub(crate) timing: TimingPreset,
    pub(crate) repeater: Option<Repeater>,
    pub(crate) source: Source,
    pub(crate) node_sources: BTreeMap<u64, Source>,
    pub(crate) sync: SyncNeed,
    pub(crate) schedule: Vec<Step>,
    pub(crate) links: Vec<LinkLatency>,
    pub(crate) wire_rules: Vec<WireScope>,
    #[serde(serialize_with = "some_micros", rename = "jitter_us")]
    pub(crate) jitter: Option<Duration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) geo_network: Option<GeoNet>,
    pub(crate) clock_offsets: Vec<ClockOffset>,
    pub(crate) clock_tail: Option<ClockTail>,
    pub(crate) injects: Vec<Inject>,
    pub(crate) fragment_injects: Vec<InjectFragment>,
    pub(crate) txs: Vec<Txs>,
    pub(crate) max_duplicate_commits: Option<u64>,
    pub(crate) judge_scoped_txs: bool,
    #[serde(skip)]
    pub(crate) tx_plan: Vec<Vec<TxSend>>,
    pub(crate) sim_transport: Option<String>,
    pub(crate) byzantine: BTreeSet<u64>,
    pub(crate) behaviors: BTreeSet<u64>,
    pub(crate) double_votes: Vec<DoubleVoteOp>,
    pub(crate) restart_hazards: BTreeSet<u64>,
    pub(crate) open_revotes: BTreeSet<u64>,
    pub(crate) node_configs: BTreeSet<u64>,
    pub(crate) sim_nodes: BTreeSet<u64>,
    pub(crate) scopes: Vec<Scope>,
    pub(crate) allow_emulated: BTreeSet<OpKind>,
    pub(crate) pin: Option<Backend>,
    pub(crate) storage: Storage,
    pub(crate) sim_hatches: Vec<Hatch>,
    pub(crate) sim_parallel_check: bool,
    pub(crate) checks: u64,
}

impl Needs {
    pub(crate) fn delaying(&self) -> bool {
        self.wire_rules
            .iter()
            .any(|scope| matches!(scope.action, WireAction::Delay | WireAction::Hold))
    }

    pub(crate) fn config_gen(&self) -> ConfigGen {
        let mut timing = self.timing.timing();
        if let Some(repeater) = self.repeater {
            timing.repeater_interval_ms = Some(repeater.interval.as_millis() as u64);
            timing.repeater_backoff_limit_ms = Some(repeater.backoff_limit.as_millis() as u64);
        }
        let generator = ConfigGen::sim_with(self.nodes, self.seed, self.scheme)
            .timing(timing)
            .source(self.source.kind())
            .sync_profile(self.sync.profile);
        let generator = match self.sim_transport {
            Some(_) => generator.synthetic_addresses(),
            None => generator,
        };
        self.node_sources
            .iter()
            .fold(generator, |generator, (node, source)| {
                generator.node_source(*node, source.kind())
            })
    }

    pub fn slots(&self) -> u64 {
        self.slots
    }

    pub fn injected_txs(&self) -> Vec<Hash> {
        (0..self.txs.len()).flat_map(|op| self.txs_of(op)).collect()
    }

    pub fn txs_of(&self, op: usize) -> Vec<Hash> {
        let txs = &self.txs[op];
        (0..txs.count)
            .map(|index| txs.tx(op, index).hash())
            .collect()
    }

    fn planned(mut self) -> Self {
        let rpc_like = self.txs.iter().any(|txs| txs.target == Target::RpcLike);
        let config = rpc_like.then(|| self.config_gen().node(0));
        self.tx_plan = Routes::new(self.nodes, self.seed, config).plan(&self.txs);
        self
    }

    pub(crate) fn tx_plan(&self) -> &[Vec<TxSend>] {
        &self.tx_plan
    }

    pub fn f(&self) -> u64 {
        f(self.nodes)
    }

    pub fn delta(&self) -> Duration {
        self.timing.timing().delta.as_duration()
    }

    pub fn slot_interval(&self) -> Duration {
        self.timing.timing().slot_interval.as_duration()
    }

    pub fn run_end(&self) -> Offset {
        let end = Offset::end_of(self.slots);
        self.clock_tail
            .as_ref()
            .map_or(end, |tail| end + tail.extension)
    }
}
